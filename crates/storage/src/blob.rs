use std::{
    io::{Error as IoError, ErrorKind, Result as IoResult},
    path::Path,
};

use mk_core::{
    Error,
    account::AccountId,
    crypto::{CipherService, Ciphertext},
    types::ContentHash,
};
use tokio::fs;

use crate::{atomic::atomic_write_all, path::blob_path};

enum Stored {
    Nothing,
    Complete,
    /// A file of another size.
    Damaged,
}

/// What is at `path`, where a file of `size` bytes belongs.
///
/// Fails if something else is there, because a rename would delete a link. A
/// link to a complete file is fine.
async fn stored(path: &Path, size: usize) -> IoResult<Stored> {
    let found = match fs::symlink_metadata(path).await {
        Ok(found) => found,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Stored::Nothing),
        Err(e) => return Err(e),
    };
    let is_link = found.is_symlink();
    let file = if is_link { fs::metadata(path).await? } else { found };
    match file.is_file() {
        true if file.len() == size as u64 => Ok(Stored::Complete),
        true if !is_link => Ok(Stored::Damaged),
        _ => Err(IoError::from(ErrorKind::AlreadyExists)),
    }
}

/// Encrypts `plaintext` and stores it under its hash, unless a file of the
/// right size is there already.
///
/// Doesn't decrypt that file: with a wrong secret, every file would look
/// damaged.
pub(crate) async fn put_if_absent(root: &Path, cipher: &dyn CipherService, account_id: AccountId, plaintext: &[u8]) -> Result<ContentHash, Error> {
    let hash = ContentHash::compute(plaintext);
    let path = blob_path(root, account_id, &hash);
    let size = plaintext.len() + Ciphertext::OVERHEAD;
    let replaces = match stored(&path, size).await.map_err(|e| Error::Infrastructure(e.to_string()))? {
        Stored::Complete => return Ok(hash),
        Stored::Damaged => true,
        Stored::Nothing => false,
    };
    let ct = cipher.encrypt(account_id, plaintext);
    atomic_write_all(root.to_path_buf(), path, ct).await?;
    if replaces {
        tracing::warn!(account_id, content_hash = %hash, "replaced a damaged file in storage");
    }
    Ok(hash)
}

#[cfg(test)]
mod tests {
    use std::{
        fmt::Write,
        fs,
        path::PathBuf,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };

    use mk_core::crypto::create_cipher_service;
    use tempfile::TempDir;
    use tokio::runtime::Runtime;
    use tracing::{
        Event, Metadata, Subscriber,
        field::{Field, Visit},
        span::{Attributes, Id, Record},
        subscriber::DefaultGuard,
    };

    use super::*;
    use crate::{ATTACHMENTS_DIR, FilesystemStorage, RAW_DIR, create_filesystem_storage};

    const ACCOUNT: AccountId = 7;
    const CONTENT: &[u8] = b"the only copy of a message";
    const SIZE: usize = CONTENT.len() + Ciphertext::OVERHEAD;

    /// The storage for messages or for attachments, and what it logs.
    struct Storage {
        dir: TempDir,
        services: FilesystemStorage,
        kind: &'static str,
        logs: Logs,
        _guard: DefaultGuard,
    }

    impl Storage {
        async fn new(kind: &'static str) -> Self {
            let dir = TempDir::new().unwrap();
            let services = create_filesystem_storage(dir.path(), create_cipher_service("test-secret")).await.unwrap();
            let logs = Logs::default();
            let guard = tracing::subscriber::set_default(logs.clone());
            Self {
                dir,
                services,
                kind,
                logs,
                _guard: guard,
            }
        }

        /// Where `CONTENT` belongs. The folder exists.
        fn path(&self) -> PathBuf {
            let path = blob_path(&self.dir.path().join(self.kind), ACCOUNT, &ContentHash::compute(CONTENT));
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            path
        }

        async fn put(&self) -> Result<ContentHash, Error> {
            if self.kind == RAW_DIR {
                self.services.raw_storage_service.put_if_absent(ACCOUNT, CONTENT).await
            } else {
                self.services.attachment_storage_service.put_if_absent(ACCOUNT, CONTENT).await
            }
        }

        async fn get(&self) -> Result<Vec<u8>, Error> {
            let hash = ContentHash::compute(CONTENT);
            if self.kind == RAW_DIR {
                self.services.raw_storage_service.get(ACCOUNT, &hash).await
            } else {
                self.services.attachment_storage_service.get(ACCOUNT, &hash).await
            }
        }

        /// How many entries the folder of `CONTENT` has.
        fn entries(&self) -> usize {
            fs::read_dir(self.path().parent().unwrap()).unwrap().count()
        }
    }

    const KINDS: [&str; 2] = [RAW_DIR, ATTACHMENTS_DIR];

    #[tokio::test]
    async fn file_of_another_size_is_replaced() {
        for kind in KINDS {
            for size in [0, 1, Ciphertext::OVERHEAD, CONTENT.len(), SIZE - 1, SIZE + 1, SIZE * 3] {
                let storage = Storage::new(kind).await;
                storage.put().await.unwrap();
                let mut bytes = fs::read(storage.path()).unwrap();
                bytes.resize(size, 0);
                fs::write(storage.path(), bytes).unwrap();

                let hash = storage.put().await.unwrap();

                assert_eq!(hash, ContentHash::compute(CONTENT));
                assert_eq!(storage.get().await.unwrap(), CONTENT, "{kind}, {size}");
                assert_eq!(storage.entries(), 1);
                let line = format!("WARN replaced a damaged file in storage account_id=7 content_hash={hash}");
                assert_eq!(storage.logs.take(), [line], "{kind}, {size}");

                // Once is enough.
                storage.put().await.unwrap();
                assert_eq!(storage.logs.take(), [""; 0]);
            }
        }
    }

    /// The second one can't be decrypted, as every file with a wrong secret.
    #[tokio::test]
    async fn file_of_the_right_size_is_left_alone() {
        for kind in KINDS {
            for damaged in [false, true] {
                let storage = Storage::new(kind).await;
                storage.put().await.unwrap();
                if damaged {
                    fs::write(storage.path(), vec![b'x'; SIZE]).unwrap();
                }
                let before = fs::read(storage.path()).unwrap();

                storage.put().await.unwrap();

                assert_eq!(fs::read(storage.path()).unwrap(), before, "{kind}");
                assert_eq!(storage.logs.take(), [""; 0], "a missing file is normal too");
            }
        }
    }

    #[tokio::test]
    async fn two_writers_that_find_a_damaged_file_both_succeed() {
        for kind in KINDS {
            let storage = Storage::new(kind).await;
            fs::write(storage.path(), "").unwrap();

            let (one, other) = tokio::join!(storage.put(), storage.put());

            assert_eq!(one.unwrap(), other.unwrap());
            assert_eq!(storage.get().await.unwrap(), CONTENT);
            assert_eq!(storage.entries(), 1);
        }
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn damaged_file_stays_if_it_cannot_be_replaced() {
        for kind in KINDS {
            let storage = Storage::new(kind).await;
            let path = storage.path();
            fs::write(&path, "cut off").unwrap();

            set_mode(path.parent().unwrap(), 0o500);
            let result = storage.put().await;
            set_mode(path.parent().unwrap(), 0o700);

            assert!(matches!(result, Err(Error::Infrastructure(_))), "{kind}: {result:?}");
            assert_eq!(fs::read(path).unwrap(), b"cut off");
            assert_eq!(storage.logs.take(), [""; 0]);
        }
    }

    /// A crash at any moment must leave one of the two files.
    #[test]
    fn damaged_file_stays_until_it_is_replaced() {
        let runtime = Runtime::new().unwrap();
        let storage = runtime.block_on(Storage::new(RAW_DIR));
        let path = storage.path();
        fs::write(&path, "").unwrap();
        let done = AtomicBool::new(false);

        /// Ends the watcher also after a panic, or the scope waits forever.
        struct SetOnDrop<'a>(&'a AtomicBool);
        impl Drop for SetOnDrop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        std::thread::scope(|scope| {
            let guard = SetOnDrop(&done);
            let watcher = scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    fs::symlink_metadata(&path)?;
                }
                Ok::<_, IoError>(())
            });
            let results: Vec<_> = (0..20)
                .map(|_| {
                    fs::write(&path, "").unwrap();
                    runtime.block_on(storage.put())
                })
                .collect();
            drop(guard);
            watcher.join().unwrap().unwrap();
            assert!(results.iter().all(Result::is_ok), "{results:?}");
        });
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unreachable_file_is_an_error() {
        for kind in KINDS {
            let storage = Storage::new(kind).await;
            storage.put().await.unwrap();
            let path = storage.path();
            let before = fs::read(&path).unwrap();

            set_mode(path.parent().unwrap(), 0o000);
            let result = storage.put().await;
            set_mode(path.parent().unwrap(), 0o700);

            assert!(matches!(result, Err(Error::Infrastructure(_))), "{kind}: {result:?}");
            assert_eq!(fs::read(path).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn folder_in_the_way_is_an_error_and_stays() {
        for kind in KINDS {
            for empty in [true, false] {
                let storage = Storage::new(kind).await;
                fs::create_dir(storage.path()).unwrap();
                if !empty {
                    fs::write(storage.path().join("a"), "").unwrap();
                }

                let result = storage.put().await;

                assert!(matches!(result, Err(Error::Infrastructure(_))), "{kind}: {result:?}");
                assert_eq!(fs::read_dir(storage.path()).unwrap().count(), usize::from(!empty));
                assert_eq!(storage.entries(), 1);
                assert_eq!(storage.logs.take(), [""; 0]);
            }
        }
    }

    /// A folder has a size too, which could be the right one.
    #[tokio::test]
    async fn folder_is_never_taken_for_a_file() {
        let dir = TempDir::new().unwrap();
        let size = fs::metadata(dir.path()).unwrap().len().try_into().unwrap();

        for size in [size, size + 1] {
            assert!(stored(dir.path(), size).await.is_err());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn link_to_a_complete_file_is_left_alone() {
        for kind in KINDS {
            let storage = Storage::new(kind).await;
            storage.put().await.unwrap();
            let (path, target) = (storage.path(), storage.dir.path().join("elsewhere"));
            fs::rename(&path, &target).unwrap();
            std::os::unix::fs::symlink(&target, &path).unwrap();
            let before = fs::read(&target).unwrap();

            storage.put().await.unwrap();

            assert_eq!(fs::read_link(path).unwrap(), target);
            assert_eq!(fs::read(target).unwrap(), before);
            assert_eq!(storage.logs.take(), [""; 0]);
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn any_other_link_is_an_error_and_stays() {
        for kind in KINDS {
            for (name, content) in [("missing", None), ("cut off", Some("cut off"))] {
                let storage = Storage::new(kind).await;
                let (path, target) = (storage.path(), storage.dir.path().join(name));
                if let Some(content) = content {
                    fs::write(&target, content).unwrap();
                }
                std::os::unix::fs::symlink(&target, &path).unwrap();

                let result = storage.put().await;

                assert!(matches!(result, Err(Error::Infrastructure(_))), "{kind}, {name}: {result:?}");
                assert_eq!(fs::read_link(path).unwrap(), target);
                assert_eq!(fs::read_to_string(target).ok().as_deref(), content);
                assert_eq!(storage.entries(), 1);
                assert_eq!(storage.logs.take(), [""; 0]);
            }
        }
    }

    fn missing(kind: &str) -> String {
        format!("Storage unavailable: the folder {kind} is missing. Check that the mail storage is mounted.")
    }

    impl Storage {
        async fn delete_account(&self) -> Result<(), Error> {
            if self.kind == RAW_DIR {
                self.services.raw_storage_service.delete_account(ACCOUNT).await
            } else {
                self.services.attachment_storage_service.delete_account(ACCOUNT).await
            }
        }

        async fn assert_unavailable(&self) {
            for error in [self.put().await.unwrap_err(), self.delete_account().await.unwrap_err()] {
                assert_eq!(error.to_string(), missing(self.kind));
                assert!(error.is_transient(), "{error:?}");
            }
        }
    }

    #[tokio::test]
    async fn missing_main_folder_is_not_created() {
        for kind in KINDS {
            let storage = Storage::new(kind).await;
            storage.put().await.unwrap();
            let (root, away) = (storage.dir.path().join(kind), storage.dir.path().join("away"));
            fs::rename(&root, &away).unwrap();

            storage.assert_unavailable().await;
            storage.assert_unavailable().await;
            assert!(!root.exists(), "{kind}");

            fs::rename(&away, &root).unwrap();
            storage.put().await.unwrap();
            assert_eq!(storage.get().await.unwrap(), CONTENT);
            storage.delete_account().await.unwrap();
            storage.put().await.unwrap();
            assert_eq!(storage.get().await.unwrap(), CONTENT);
        }
    }

    #[tokio::test]
    async fn missing_storage_folder_is_not_created() {
        for kind in KINDS {
            let storage = Storage::new(kind).await;
            fs::remove_dir_all(storage.dir.path()).unwrap();

            storage.assert_unavailable().await;

            assert!(!storage.dir.path().exists(), "{kind}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn main_folder_can_be_a_link() {
        for kind in KINDS {
            let storage = Storage::new(kind).await;
            let elsewhere = TempDir::new().unwrap();
            let (root, target) = (storage.dir.path().join(kind), elsewhere.path().join("disk"));
            fs::remove_dir(&root).unwrap();
            std::os::unix::fs::symlink(&target, &root).unwrap();

            storage.assert_unavailable().await;
            assert!(!target.exists(), "{kind}");

            fs::create_dir(&target).unwrap();
            storage.put().await.unwrap();
            assert_eq!(storage.get().await.unwrap(), CONTENT);
            assert!(fs::symlink_metadata(&root).unwrap().is_symlink());
            assert!(target.join(ACCOUNT.to_string()).is_dir());
        }
    }

    /// The log lines of this crate, such as `WARN stopped account_id=1`.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<String>>>);

    impl Logs {
        /// The lines since the last call.
        fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.0.lock().unwrap())
        }
    }

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                write!(self.0, " {value:?}").unwrap();
            } else {
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
    }

    impl Subscriber for Logs {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target().starts_with("mk_storage")
        }

        fn event(&self, event: &Event<'_>) {
            let mut line = Line(event.metadata().level().to_string());
            event.record(&mut line);
            self.0.lock().unwrap().push(line.0);
        }

        // Spans aren't captured.
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _: &Id, _: &Record<'_>) {}

        fn record_follows_from(&self, _: &Id, _: &Id) {}

        fn enter(&self, _: &Id) {}

        fn exit(&self, _: &Id) {}
    }
}

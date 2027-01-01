use std::{
    collections::BTreeSet,
    fs, io,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use mk_core::{
    Error,
    account::AccountId,
    crypto::{CipherService, Ciphertext},
    storage::{FileCheck, StorageCheckService, StoredFile, StoredFileKind, StoredFiles, UnreadableFolder},
    types::ContentHash,
};
use tokio::task;

use crate::{
    ATTACHMENTS_DIR, RAW_DIR, StorageOpenError,
    path::{blob_path, parse_account_dir},
    scan::{AccountItem, Folder, ensure_storage, walk_account},
};

/// Open existing storage at `data_dir` to find damaged and missing files.
///
/// Creates nothing, so storage that isn't mounted is
/// `StorageOpenError::NotFound`.
pub async fn open_filesystem_storage_check(data_dir: &Path, cipher_service: Arc<dyn CipherService>) -> Result<Arc<dyn StorageCheckService>, StorageOpenError> {
    ensure_storage(data_dir).await?;
    Ok(Arc::new(FilesystemStorageCheck {
        data_dir: data_dir.to_path_buf(),
        cipher: cipher_service,
    }))
}

struct FilesystemStorageCheck {
    data_dir: PathBuf,
    cipher: Arc<dyn CipherService>,
}

#[async_trait]
impl StorageCheckService for FilesystemStorageCheck {
    async fn accounts(&self) -> Result<BTreeSet<AccountId>, Error> {
        let roots = [self.root(StoredFileKind::Message), self.root(StoredFileKind::Attachment)];
        in_background(move || {
            let mut accounts = BTreeSet::new();
            for root in roots {
                unless_lost(&root, || add_accounts(&root, &mut accounts))?;
            }
            Ok(accounts)
        })
        .await
    }

    async fn files(&self, account_id: AccountId) -> Result<StoredFiles, Error> {
        let roots = [StoredFileKind::Message, StoredFileKind::Attachment].map(|kind| (kind, self.root(kind)));
        in_background(move || {
            let mut found = StoredFiles::default();
            for (kind, root) in roots {
                unless_lost(&root, || list_files(&root, account_id, kind, &mut found))?;
            }
            Ok(found)
        })
        .await
    }

    async fn check(&self, account_id: AccountId, kind: StoredFileKind, hash: &ContentHash) -> Result<FileCheck, Error> {
        let (root, cipher, hash) = (self.root(kind), self.cipher.clone(), *hash);
        in_background(move || unless_lost(&root, || check_file(&root, &*cipher, account_id, &hash))).await
    }

    fn relative_path(&self, account_id: AccountId, kind: StoredFileKind, hash: &ContentHash) -> String {
        blob_path(Path::new(root_name(kind)), account_id, hash).display().to_string()
    }
}

impl FilesystemStorageCheck {
    fn root(&self, kind: StoredFileKind) -> PathBuf {
        self.data_dir.join(root_name(kind))
    }
}

fn root_name(kind: StoredFileKind) -> &'static str {
    match kind {
        StoredFileKind::Message => RAW_DIR,
        StoredFileKind::Attachment => ATTACHMENTS_DIR,
    }
}

async fn in_background<T: Send + 'static>(work: impl FnOnce() -> Result<T, Error> + Send + 'static) -> Result<T, Error> {
    task::spawn_blocking(work)
        .await
        .map_err(|e| Error::Infrastructure(format!("storage check stopped: {e}")))?
}

/// The result of `look`, unless `root` is gone afterwards: then that is the
/// error, because whatever `look` didn't find may not be missing at all.
fn unless_lost<T>(root: &Path, look: impl FnOnce() -> Result<T, Error>) -> Result<T, Error> {
    let result = look();
    match fs::metadata(root) {
        Ok(metadata) if metadata.is_dir() => result,
        Err(e) if !matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory) => {
            Err(Error::StorageUnavailable(format!("checking storage directory {}: {e}", root.display())))
        }
        _ => Err(Error::StorageLost(root.display().to_string())),
    }
}

fn add_accounts(root: &Path, accounts: &mut BTreeSet<AccountId>) -> Result<(), Error> {
    Folder::root(root.to_path_buf()).read(|entry, file_type| {
        if file_type.is_dir() {
            accounts.extend(parse_account_dir(&entry.file_name()));
        }
        Ok(())
    })?;
    Ok(())
}

/// Add what is stored for the account under `root` to `found`.
fn list_files(root: &Path, account_id: AccountId, kind: StoredFileKind, found: &mut StoredFiles) -> Result<(), Error> {
    let root = Folder::root(root.to_path_buf());
    let account = root.child(account_id.to_string().as_ref());
    match account.path.symlink_metadata() {
        Ok(metadata) if !metadata.is_dir() => return Ok(()),
        // Without access to `root`, nothing in it can be looked at.
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => return Err(root.unreadable(&e)),
        // The walk meets any other error again.
        _ => {}
    }
    walk_account(&account, |folder, item| {
        match item {
            Ok((entry, AccountItem::Blob(hash))) => {
                let bytes = match entry.metadata() {
                    Ok(metadata) => Some(metadata.len()),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
                    Err(_) => None,
                };
                found.files.push(StoredFile { kind, hash, bytes });
            }
            Ok(_) => {}
            Err(e) => {
                let below_root = folder.path.strip_prefix(&root.path).unwrap_or(&folder.path);
                let path = Path::new(root_name(kind)).join(below_root).display().to_string();
                // Several items in one folder can fail.
                if found.unreadable.iter().all(|other| other.path != path) {
                    found.unreadable.push(UnreadableFolder { path, reason: reason(&e) });
                }
            }
        }
        Ok(())
    })?;
    Ok(())
}

fn check_file(root: &Path, cipher: &dyn CipherService, account_id: AccountId, hash: &ContentHash) -> Result<FileCheck, Error> {
    let bytes = match read_file(root, &blob_path(root, account_id, hash)) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(FileCheck::Missing),
        Err(e) => return Ok(FileCheck::Unreadable(reason(&e))),
    };
    match cipher.decrypt(account_id, &Ciphertext::from_raw(bytes)) {
        Ok(content) if ContentHash::compute(&content) == *hash => Ok(FileCheck::Good),
        Ok(_) | Err(Error::DecryptionFailed) => Ok(FileCheck::Damaged),
        Err(e) => Err(e),
    }
}

/// Read the file at `path`, unless it or a folder above it, up to but not
/// including `root`, is a link.
///
/// Goes down from `root`, so that a link that leads nowhere isn't taken for a
/// missing file.
fn read_file(root: &Path, path: &Path) -> io::Result<Vec<u8>> {
    let mut item = root.to_path_buf();
    for name in path.strip_prefix(root).map_err(io::Error::other)? {
        item.push(name);
        let file_type = item.symlink_metadata()?.file_type();
        if file_type.is_symlink() {
            return Err(io::Error::other("Links are not followed"));
        }
        if item != path && !file_type.is_dir() {
            return Err(io::Error::other("Not a folder"));
        }
        if item == path && !file_type.is_file() {
            return Err(io::Error::other("Not a regular file"));
        }
    }
    fs::read(path)
}

/// The text of `e` without the ` (os error 13)` at its end.
fn reason(e: &io::Error) -> String {
    let text = e.to_string();
    let number = e.raw_os_error().map(|code| format!(" (os error {code})")).unwrap_or_default();
    text.strip_suffix(&number).unwrap_or(&text).to_owned()
}

#[cfg(test)]
mod tests {
    use std::{
        os::unix::fs::{PermissionsExt, symlink},
        time::SystemTime,
    };

    use StoredFileKind::{Attachment, Message};
    use mk_core::{crypto::create_cipher_service, storage::ACCEPT_FILE};
    use tempfile::TempDir;

    use super::*;
    use crate::{FilesystemStorage, WRITE_TEST_FILE, setup::testing::prepared_storage};

    const ACCOUNT: AccountId = 7;
    const CONTENT: &[u8] = b"the only copy of a message";
    const KINDS: [(StoredFileKind, &str); 2] = [(Message, RAW_DIR), (Attachment, ATTACHMENTS_DIR)];

    struct Storage {
        dir: TempDir,
        services: FilesystemStorage,
        check: Arc<dyn StorageCheckService>,
    }

    impl Storage {
        async fn new() -> Self {
            let dir = TempDir::new().unwrap();
            let services = prepared_storage(&dir).await;
            let check = open(dir.path()).await.unwrap();
            Self { dir, services, check }
        }

        /// Save `content` as the server does. Returns where it is.
        async fn put(&self, account_id: AccountId, kind: StoredFileKind, content: &[u8]) -> PathBuf {
            let hash = match kind {
                Message => self.services.raw_storage_service.put_if_absent(account_id, content).await,
                Attachment => self.services.attachment_storage_service.put_if_absent(account_id, content).await,
            };
            self.dir.path().join(self.check.relative_path(account_id, kind, &hash.unwrap()))
        }

        async fn try_check(&self, kind: StoredFileKind) -> Result<FileCheck, Error> {
            self.check.check(ACCOUNT, kind, &ContentHash::compute(CONTENT)).await
        }

        /// What is found where `CONTENT` belongs.
        async fn check(&self, kind: StoredFileKind) -> FileCheck {
            self.try_check(kind).await.unwrap()
        }

        /// The account's files, sorted. Every folder can be read.
        async fn files(&self, account_id: AccountId) -> Vec<StoredFile> {
            let found = self.check.files(account_id).await.unwrap();
            assert_eq!(found.unreadable, []);
            sorted(found.files)
        }
    }

    async fn open(dir: &Path) -> Result<Arc<dyn StorageCheckService>, StorageOpenError> {
        open_filesystem_storage_check(dir, create_cipher_service("test-secret")).await
    }

    fn stored(kind: StoredFileKind, content: &[u8]) -> StoredFile {
        StoredFile {
            kind,
            hash: ContentHash::compute(content),
            bytes: Some((content.len() + Ciphertext::OVERHEAD) as u64),
        }
    }

    fn sorted(mut files: Vec<StoredFile>) -> Vec<StoredFile> {
        files.sort_by_key(|file| (file.kind != Message, *file.hash.as_bytes()));
        files
    }

    fn unreadable(reason: &str) -> FileCheck {
        FileCheck::Unreadable(reason.into())
    }

    fn no_access(path: &str) -> UnreadableFolder {
        UnreadableFolder {
            path: path.into(),
            reason: "Permission denied".into(),
        }
    }

    fn set_mode(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    /// Every item below `dir`, with its date and the content of files.
    fn snapshot(dir: &Path) -> Vec<(PathBuf, SystemTime, Vec<u8>)> {
        let mut items = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let (path, metadata) = entry.map(|e| (e.path(), e.metadata().unwrap())).unwrap();
            if metadata.is_dir() {
                items.extend(snapshot(&path));
            }
            let content = if metadata.is_file() { fs::read(&path).unwrap() } else { Vec::new() };
            items.push((path, metadata.modified().unwrap(), content));
        }
        items.sort();
        items
    }

    #[tokio::test]
    async fn good_files_are_good() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            for content in [CONTENT, b"", &vec![7; 300_000]] {
                storage.put(ACCOUNT, kind, content).await;
                let result = storage.check.check(ACCOUNT, kind, &ContentHash::compute(content)).await.unwrap();
                assert_eq!(result, FileCheck::Good, "{kind:?}, {} bytes", content.len());
            }
        }
    }

    #[tokio::test]
    async fn empty_cut_off_and_changed_files_are_damaged() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            let path = storage.put(ACCOUNT, kind, CONTENT).await;
            let good = fs::read(&path).unwrap();
            let mut changed = good.clone();
            changed[20] ^= 1;
            let too_long = [&*good, b"x"].concat();

            for bytes in [b"", &good[..5], &good[..Ciphertext::OVERHEAD], &good[..good.len() - 1], &changed, &too_long] {
                fs::write(&path, bytes).unwrap();
                assert_eq!(storage.check(kind).await, FileCheck::Damaged, "{kind:?}, {} bytes", bytes.len());
            }
        }
    }

    /// Two writers of the same content, each with its own nonce.
    #[tokio::test]
    async fn file_mixed_from_two_writers_is_damaged() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            let path = storage.put(ACCOUNT, kind, CONTENT).await;
            let one = fs::read(&path).unwrap();
            fs::remove_file(&path).unwrap();
            storage.put(ACCOUNT, kind, CONTENT).await;
            let other = fs::read(&path).unwrap();
            let half = one.len() / 2;

            fs::write(&path, [&one[..half], &other[half..]].concat()).unwrap();

            assert_eq!(storage.check(kind).await, FileCheck::Damaged);
        }
    }

    /// It can be decrypted, so only its hash shows this.
    #[tokio::test]
    async fn another_files_content_is_damaged() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            let path = storage.put(ACCOUNT, kind, CONTENT).await;
            let other = storage.put(ACCOUNT, kind, b"another message").await;

            fs::copy(other, path).unwrap();

            assert_eq!(storage.check(kind).await, FileCheck::Damaged);
        }
    }

    #[tokio::test]
    async fn another_accounts_file_is_damaged() {
        let storage = Storage::new().await;
        let path = storage.put(ACCOUNT, Message, CONTENT).await;
        fs::copy(storage.put(8, Message, CONTENT).await, path).unwrap();

        assert_eq!(storage.check(Message).await, FileCheck::Damaged);
    }

    #[tokio::test]
    async fn absent_file_is_missing_whichever_folder_is_gone() {
        for (kind, other) in [(Message, Attachment), (Attachment, Message)] {
            let storage = Storage::new().await;
            assert_eq!(storage.check(kind).await, FileCheck::Missing, "no account folder");

            storage.put(ACCOUNT, other, CONTENT).await;
            assert_eq!(storage.check(kind).await, FileCheck::Missing, "only the other kind");

            let path = storage.put(ACCOUNT, kind, CONTENT).await;
            fs::remove_file(&path).unwrap();
            for folder in path.ancestors().skip(1).take(3) {
                assert_eq!(storage.check(kind).await, FileCheck::Missing);
                fs::remove_dir(folder).unwrap();
            }
            assert_eq!(storage.check(kind).await, FileCheck::Missing);
        }
    }

    #[tokio::test]
    async fn file_without_access_is_unreadable_and_not_damaged() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            let path = storage.put(ACCOUNT, kind, CONTENT).await;
            // The file, and each folder up to the account's.
            for item in path.ancestors().take(4) {
                let mode = fs::metadata(item).unwrap().permissions().mode();
                set_mode(item, 0o000);
                let result = storage.try_check(kind).await;
                set_mode(item, mode);

                assert_eq!(result.unwrap(), unreadable("Permission denied"), "{}", item.display());
            }
            assert_eq!(storage.check(kind).await, FileCheck::Good);
        }
    }

    /// Also if they lead to a good file, or nowhere.
    #[tokio::test]
    async fn links_are_unreadable_and_never_followed() {
        for (kind, _) in KINDS {
            for depth in 0..4 {
                let storage = Storage::new().await;
                let path = storage.put(ACCOUNT, kind, CONTENT).await;
                let item = path.ancestors().nth(depth).unwrap();
                let target = storage.dir.path().join("elsewhere");
                fs::rename(item, &target).unwrap();
                symlink(&target, item).unwrap();

                assert_eq!(storage.check(kind).await, unreadable("Links are not followed"), "{}", item.display());
                assert_eq!(storage.files(ACCOUNT).await, []);

                fs::rename(target, storage.dir.path().join("away")).unwrap();
                assert_eq!(storage.check(kind).await, unreadable("Links are not followed"), "{}", item.display());
            }
        }
    }

    #[tokio::test]
    async fn something_else_in_the_place_of_a_file_or_folder_is_unreadable() {
        let storage = Storage::new().await;
        let path = storage.put(ACCOUNT, Message, CONTENT).await;
        fs::remove_file(&path).unwrap();
        fs::create_dir(&path).unwrap();
        assert_eq!(storage.check(Message).await, unreadable("Not a regular file"));

        fs::remove_dir(&path).unwrap();
        for folder in path.ancestors().skip(1).take(3) {
            fs::remove_dir(folder).unwrap();
            fs::write(folder, "a file").unwrap();
            assert_eq!(storage.check(Message).await, unreadable("Not a folder"));
            assert_eq!(storage.files(ACCOUNT).await, []);
            fs::remove_file(folder).unwrap();
        }
    }

    #[tokio::test]
    async fn files_of_one_account_are_listed_with_their_sizes() {
        let storage = Storage::new().await;
        for content in [CONTENT, b"", b"another"] {
            storage.put(ACCOUNT, Message, content).await;
        }
        storage.put(ACCOUNT, Attachment, CONTENT).await;
        storage.put(8, Message, b"of account 8").await;

        let files = storage.check.files(ACCOUNT).await.unwrap().files;

        assert_eq!(files.last(), Some(&stored(Attachment, CONTENT)), "messages come first");
        let expected = vec![
            stored(Message, CONTENT),
            stored(Message, b""),
            stored(Message, b"another"),
            stored(Attachment, CONTENT),
        ];
        assert_eq!(sorted(files), sorted(expected));
        assert_eq!(storage.files(8).await, [stored(Message, b"of account 8")]);
        assert_eq!(storage.files(9).await, []);
    }

    #[tokio::test]
    async fn damaged_files_are_listed_too() {
        let storage = Storage::new().await;
        fs::write(storage.put(ACCOUNT, Message, CONTENT).await, "").unwrap();

        let expected = StoredFile {
            bytes: Some(0),
            ..stored(Message, CONTENT)
        };
        assert_eq!(storage.files(ACCOUNT).await, [expected]);
    }

    #[tokio::test]
    async fn partly_written_and_unknown_files_are_not_listed() {
        let storage = Storage::new().await;
        let path = storage.put(ACCOUNT, Message, CONTENT).await;
        let name = path.file_name().unwrap().to_str().unwrap();
        for other in [
            format!(".{name}.tmp"),
            format!(".{name}.0123456789abcdef0123456789abcdef.tmp"),
            format!("{name}.bak"),
            name.to_uppercase(),
            format!("{}.bin", ContentHash::compute(b"of another folder")),
        ] {
            // macOS doesn't tell upper from lower case.
            if !path.with_file_name(&other).exists() {
                fs::write(path.with_file_name(other), "x").unwrap();
            }
        }
        let account = storage.dir.path().join("raw/7");
        fs::write(account.join(name), "x").unwrap();
        fs::create_dir(account.join("photos")).unwrap();
        fs::write(account.join("photos").join(name), "x").unwrap();

        assert_eq!(storage.files(ACCOUNT).await, [stored(Message, CONTENT)]);
    }

    #[tokio::test]
    async fn folder_without_access_is_reported_beside_the_other_files() {
        for (kind, name) in KINDS {
            let storage = Storage::new().await;
            let path = storage.put(ACCOUNT, kind, b"hello").await;
            storage.put(ACCOUNT, kind, CONTENT).await;
            for (folder, relative, files) in [
                (path.ancestors().nth(1).unwrap(), "7/2c/f2", vec![stored(kind, CONTENT)]),
                (path.ancestors().nth(2).unwrap(), "7/2c", vec![stored(kind, CONTENT)]),
                (path.ancestors().nth(3).unwrap(), "7", vec![]),
            ] {
                set_mode(folder, 0o000);
                let result = storage.check.files(ACCOUNT).await;
                set_mode(folder, 0o755);

                let unreadable = vec![no_access(&format!("{name}/{relative}"))];
                assert_eq!(result.unwrap(), StoredFiles { files, unreadable });
            }
        }
    }

    #[tokio::test]
    async fn every_folder_without_access_is_reported() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            storage.put(ACCOUNT, kind, b"hello").await;
            storage.put(ACCOUNT, kind, CONTENT).await;
        }
        let root = storage.dir.path();
        let second = root.join("raw/7/00");
        fs::create_dir(&second).unwrap();
        let folders = [root.join("attachments/7"), second, root.join("raw/7/2c/f2")];

        for folder in &folders {
            set_mode(folder, 0o000);
        }
        let result = storage.check.files(ACCOUNT).await;
        for folder in &folders {
            set_mode(folder, 0o755);
        }

        let mut found = result.unwrap();
        found.unreadable.sort();
        assert_eq!(found.files, [stored(Message, CONTENT)]);
        assert_eq!(found.unreadable, ["attachments/7", "raw/7/00", "raw/7/2c/f2"].map(no_access));
    }

    /// The folder can be listed, but nothing in it can be looked at.
    #[tokio::test]
    async fn file_whose_size_cannot_be_read_is_still_listed() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            let path = storage.put(ACCOUNT, kind, CONTENT).await;
            let folder = path.parent().unwrap();

            set_mode(folder, 0o444);
            let found = storage.check.files(ACCOUNT).await;
            let result = storage.try_check(kind).await;
            set_mode(folder, 0o755);

            let file = StoredFile {
                bytes: None,
                ..stored(kind, CONTENT)
            };
            let found = found.unwrap();
            assert!(found.files.contains(&file), "{found:?}");
            assert_eq!(found.unreadable, []);
            assert_eq!(result.unwrap(), unreadable("Permission denied"));
        }
    }

    #[tokio::test]
    async fn main_folder_without_access_is_an_error() {
        for (kind, name) in KINDS {
            let storage = Storage::new().await;
            storage.put(ACCOUNT, kind, CONTENT).await;
            let root = storage.dir.path().join(name);

            set_mode(&root, 0o000);
            let results = [storage.check.files(ACCOUNT).await.err(), storage.check.accounts().await.err()];
            set_mode(&root, 0o755);

            for error in results {
                let expected = format!("Storage unavailable: reading {}: Permission denied (os error 13)", root.display());
                assert_eq!(error.unwrap().to_string(), expected);
            }
        }
    }

    #[tokio::test]
    async fn accounts_are_those_with_a_folder() {
        let storage = Storage::new().await;
        assert!(storage.check.accounts().await.unwrap().is_empty());

        storage.put(ACCOUNT, Message, CONTENT).await;
        storage.put(ACCOUNT, Attachment, CONTENT).await;
        storage.put(8, Attachment, CONTENT).await;
        let raw = storage.dir.path().join(RAW_DIR);
        for name in ["9", "007", "photos"] {
            fs::create_dir(raw.join(name)).unwrap();
        }
        symlink(raw.join("7"), raw.join("10")).unwrap();
        fs::write(raw.join("11"), "a file").unwrap();
        fs::write(raw.join(WRITE_TEST_FILE), "ok").unwrap();
        fs::write(storage.dir.path().join(ACCEPT_FILE), "").unwrap();

        assert_eq!(storage.check.accounts().await.unwrap(), BTreeSet::from([7, 8, 9]));
    }

    #[tokio::test]
    async fn lost_main_folder_is_its_own_error() {
        for (kind, name) in KINDS {
            for replaced_by_file in [false, true] {
                let storage = Storage::new().await;
                storage.put(ACCOUNT, kind, CONTENT).await;
                let root = storage.dir.path().join(name);
                fs::remove_dir_all(&root).unwrap();
                if replaced_by_file {
                    fs::write(&root, "a file").unwrap();
                }

                for error in [
                    storage.check.accounts().await.unwrap_err(),
                    storage.check.files(ACCOUNT).await.unwrap_err(),
                    storage.try_check(kind).await.unwrap_err(),
                ] {
                    assert!(matches!(&error, Error::StorageLost(path) if path == root.to_str().unwrap()), "{error:?}");
                }
                assert_eq!(root.exists(), replaced_by_file);
            }
        }
    }

    #[tokio::test]
    async fn lost_storage_folder_is_the_same_error() {
        let storage = Storage::new().await;
        fs::remove_dir_all(storage.dir.path()).unwrap();

        let error = storage.try_check(Message).await.unwrap_err();

        assert!(matches!(error, Error::StorageLost(_)), "{error:?}");
        assert!(!storage.dir.path().exists());
    }

    #[tokio::test]
    async fn main_folders_may_be_links() {
        let storage = Storage::new().await;
        storage.put(ACCOUNT, Message, CONTENT).await;
        let (root, target) = (storage.dir.path().join(RAW_DIR), storage.dir.path().join("disk"));
        fs::rename(&root, &target).unwrap();
        symlink(&target, &root).unwrap();

        assert_eq!(storage.check.accounts().await.unwrap(), BTreeSet::from([ACCOUNT]));
        assert_eq!(storage.files(ACCOUNT).await, [stored(Message, CONTENT)]);
        assert_eq!(storage.check(Message).await, FileCheck::Good);
    }

    #[tokio::test]
    async fn nothing_is_changed() {
        let storage = Storage::new().await;
        for (kind, _) in KINDS {
            storage.put(ACCOUNT, kind, CONTENT).await;
            fs::write(storage.put(ACCOUNT, kind, b"damaged").await, "cut off").unwrap();
        }
        let before = snapshot(storage.dir.path());

        let check = open(storage.dir.path()).await.unwrap();
        for account_id in check.accounts().await.unwrap() {
            for file in check.files(account_id).await.unwrap().files {
                check.check(account_id, file.kind, &file.hash).await.unwrap();
            }
        }
        let absent = check.check(9, Message, &ContentHash::compute(CONTENT)).await.unwrap();

        assert_eq!(absent, FileCheck::Missing);
        assert_eq!(snapshot(storage.dir.path()), before);
    }

    #[tokio::test]
    async fn relative_path_is_where_storage_puts_the_file() {
        let storage = Storage::new().await;
        let hash = ContentHash::compute(b"hello");
        for (kind, name) in KINDS {
            let path = storage.check.relative_path(ACCOUNT, kind, &hash);
            assert_eq!(path, format!("{name}/7/2c/f2/{hash}.bin"));
            assert!(storage.put(ACCOUNT, kind, b"hello").await.is_file());
        }
    }

    #[tokio::test]
    async fn opening_fails_and_creates_nothing_when_a_folder_is_missing() {
        for (_, present) in KINDS {
            let dir = TempDir::new().unwrap();
            fs::create_dir(dir.path().join(present)).unwrap();

            let error = open(dir.path()).await.err().unwrap();

            assert!(matches!(error, StorageOpenError::NotFound { .. }), "{error:?}");
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        }
    }
}

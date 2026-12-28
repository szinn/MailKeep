use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use mk_core::{
    Error,
    account::AccountId,
    storage::{ACCEPT_FILE, StorageSetupService},
    types::ContentHash,
};
use tokio::fs;

use crate::{ATTACHMENTS_DIR, RAW_DIR, WRITE_TEST_FILE, path::blob_path};

pub(crate) struct FilesystemStorageSetup {
    data_dir: PathBuf,
}

impl FilesystemStorageSetup {
    pub(crate) fn new(data_dir: PathBuf) -> Self {
        Self { data_dir }
    }
}

#[async_trait]
impl StorageSetupService for FilesystemStorageSetup {
    fn location(&self) -> String {
        self.data_dir.display().to_string()
    }

    fn message_location(&self, account_id: AccountId, hash: &ContentHash) -> String {
        blob_path(&self.data_dir.join(RAW_DIR), account_id, hash).display().to_string()
    }

    async fn is_accepted(&self) -> Result<bool, Error> {
        let path = self.data_dir.join(ACCEPT_FILE);
        match fs::metadata(&path).await {
            Ok(found) => Ok(found.is_file()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
            Err(e) => Err(Error::Infrastructure(e.to_string())),
        }
    }

    /// Creates `data_dir`, `raw/` and `attachments/` if missing, and writes and
    /// deletes a test file in the last two.
    async fn prepare(&self) -> Result<(), Error> {
        let roots = [self.data_dir.join(RAW_DIR), self.data_dir.join(ATTACHMENTS_DIR)];
        for dir in [&self.data_dir, &roots[0], &roots[1]] {
            fs::create_dir_all(dir)
                .await
                .map_err(|e| Error::StorageUnavailable(format!("creating data directory {}: {e}", dir.display())))?;
        }
        for root in &roots {
            probe_writable(root).await?;
        }
        Ok(())
    }
}

async fn probe_writable(dir: &Path) -> Result<(), Error> {
    let probe = dir.join(WRITE_TEST_FILE);
    fs::write(&probe, b"ok")
        .await
        .map_err(|e| Error::StorageUnavailable(format!("data directory {} is not writable: {e}", dir.display())))?;
    let _ = fs::remove_file(&probe).await;
    Ok(())
}

#[cfg(test)]
pub(crate) mod testing {
    use mk_core::crypto::create_cipher_service;
    use tempfile::TempDir;

    use crate::{FilesystemStorage, create_filesystem_storage};

    /// Storage in `dir`, ready for use.
    pub(crate) async fn prepared_storage(dir: &TempDir) -> FilesystemStorage {
        let storage = create_filesystem_storage(dir.path(), create_cipher_service("test-secret"));
        storage.storage_setup_service.prepare().await.unwrap();
        storage
    }
}

#[cfg(test)]
mod tests {
    use mk_core::crypto::create_cipher_service;
    use tempfile::TempDir;

    use super::*;
    use crate::create_filesystem_storage;

    #[tokio::test]
    async fn only_prepare_creates_anything() {
        let dir = TempDir::new().unwrap();
        let data_dir = dir.path().join("a/storage");
        let storage = create_filesystem_storage(&data_dir, create_cipher_service("test-secret"));
        let (raw, attachments, setup) = (storage.raw_storage_service, storage.attachment_storage_service, storage.storage_setup_service);

        assert!(!setup.is_accepted().await.unwrap());
        assert!(!raw.exists(7, &ContentHash::compute(b"a")).await.unwrap());
        raw.put_if_absent(7, b"a").await.unwrap_err();
        attachments.put_if_absent(7, b"a").await.unwrap_err();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);

        // The second time, everything is there already.
        for _ in 0..2 {
            setup.prepare().await.unwrap();
            for name in [RAW_DIR, ATTACHMENTS_DIR] {
                assert_eq!(std::fs::read_dir(data_dir.join(name)).unwrap().count(), 0);
            }
            assert!(!setup.is_accepted().await.unwrap(), "never placed by MailKeep");
        }
        raw.put_if_absent(7, b"a").await.unwrap();
        attachments.put_if_absent(7, b"a").await.unwrap();
    }

    #[tokio::test]
    async fn accept_file_is_found_and_stays() {
        let dir = TempDir::new().unwrap();
        let setup = FilesystemStorageSetup::new(dir.path().into());
        let path = dir.path().join("mailkeep-accept-storage");

        std::fs::create_dir(&path).unwrap();
        assert!(!setup.is_accepted().await.unwrap(), "a folder isn't a file");
        std::fs::remove_dir(&path).unwrap();
        std::fs::write(&path, "").unwrap();

        assert!(setup.is_accepted().await.unwrap());
        setup.prepare().await.unwrap();
        assert!(path.is_file());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn read_only_storage_is_an_error() {
        use std::os::unix::fs::PermissionsExt;
        let set_mode = |dir: &Path, mode| std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
        let dir = TempDir::new().unwrap();
        let (root, raw) = (dir.path(), dir.path().join(RAW_DIR));
        let setup = FilesystemStorageSetup::new(root.into());

        set_mode(root, 0o555);
        let cannot_create = setup.prepare().await;
        set_mode(root, 0o755);
        setup.prepare().await.unwrap();
        set_mode(&raw, 0o555);
        let cannot_write = setup.prepare().await;
        set_mode(&raw, 0o755);

        let raw = raw.display();
        for (result, problem) in [
            (cannot_create, format!("creating data directory {raw}")),
            (cannot_write, format!("data directory {raw} is not writable")),
        ] {
            let error = result.unwrap_err().to_string();
            assert_eq!(error, format!("Storage unavailable: {problem}: Permission denied (os error 13)"));
        }
    }
}

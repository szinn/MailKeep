//! Filesystem adapter implementing `mk_core::storage` traits.
//!
//! `create_filesystem_storage` returns both storage services with a shared
//! cipher, the one that creates the data directory layout and validates
//! writability, and the one that checks writing later. It creates nothing
//! itself.
//! `open_filesystem_storage_scan` opens existing storage to list what it holds,
//! without a key and without changing anything.
//! `open_filesystem_storage_check` opens it to find damaged and missing files,
//! and changes nothing either.

mod atomic;
mod attachment;
mod blob;
mod check;
mod error;
mod health;
mod path;
mod raw;
mod scan;
mod setup;

use std::{path::Path, sync::Arc};

pub use check::open_filesystem_storage_check;
pub use error::StorageOpenError;
use mk_core::{
    crypto::CipherService,
    health::StorageHealthService,
    storage::{AttachmentStorageService, RawStorageService, StorageSetupService},
};
pub use scan::open_filesystem_storage_scan;

use crate::{attachment::FilesystemAttachmentStorage, health::FilesystemStorageHealth, raw::FilesystemRawStorage, setup::FilesystemStorageSetup};

const RAW_DIR: &str = "raw";
const ATTACHMENTS_DIR: &str = "attachments";

/// Written directly under each root to test writing, and removed at once.
const WRITE_TEST_FILE: &str = ".mailkeep-write-test";

/// Bundle returned by `create_filesystem_storage`.
pub struct FilesystemStorage {
    pub raw_storage_service: Arc<dyn RawStorageService>,
    pub attachment_storage_service: Arc<dyn AttachmentStorageService>,
    pub storage_setup_service: Arc<dyn StorageSetupService>,
    pub storage_health_service: Arc<dyn StorageHealthService>,
}

/// Build the storage services for `data_dir`, with a shared cipher.
///
/// Neither reads nor creates anything. Until
/// `mk_core::storage::prepare_storage` has prepared the storage, nothing can be
/// stored if its main folders are missing.
#[must_use]
pub fn create_filesystem_storage(data_dir: &Path, cipher_service: Arc<dyn CipherService>) -> FilesystemStorage {
    FilesystemStorage {
        raw_storage_service: Arc::new(FilesystemRawStorage::new(data_dir.join(RAW_DIR), cipher_service.clone())),
        attachment_storage_service: Arc::new(FilesystemAttachmentStorage::new(data_dir.join(ATTACHMENTS_DIR), cipher_service)),
        storage_setup_service: Arc::new(FilesystemStorageSetup::new(data_dir.to_path_buf())),
        storage_health_service: Arc::new(FilesystemStorageHealth::new(data_dir.to_path_buf())),
    }
}

#[cfg(test)]
mod tests {
    use mk_core::{Error, types::ContentHash};
    use tempfile::TempDir;
    use tokio::{fs, sync::Barrier};

    use super::*;
    use crate::{path::blob_path, setup::testing::prepared_storage};

    const ACCOUNT_A: u64 = 100;
    const ACCOUNT_B: u64 = 200;

    #[tokio::test]
    async fn put_and_get_roundtrip_raw() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"raw message body";
        let hash = storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();

        let back = storage.raw_storage_service.get(ACCOUNT_A, &hash).await.unwrap();
        assert_eq!(back, plaintext);
    }

    #[tokio::test]
    async fn put_and_get_roundtrip_attachment() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"attachment payload";
        let hash = storage.attachment_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();

        let back = storage.attachment_storage_service.get(ACCOUNT_A, &hash).await.unwrap();
        assert_eq!(back, plaintext);
    }

    #[tokio::test]
    async fn put_if_absent_is_idempotent() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"identical";
        let h1 = storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();
        let h2 = storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();
        assert_eq!(h1, h2);
    }

    /// Forces what the INBOX task and the task for the other folders can do.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_writers_of_one_content_all_succeed() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        for round in 0..10 {
            let plaintext: Arc<[u8]> = vec![round; 3_000_000].into();
            let start = Arc::new(Barrier::new(4));
            let writers: Vec<_> = (0..4)
                .map(|_| {
                    let (service, plaintext, start) = (storage.raw_storage_service.clone(), plaintext.clone(), start.clone());
                    tokio::spawn(async move {
                        start.wait().await;
                        let hash = service.put_if_absent(ACCOUNT_A, &plaintext).await.unwrap();
                        assert!(service.get(ACCOUNT_A, &hash).await.unwrap() == *plaintext, "readable at once");
                        hash
                    })
                })
                .collect();
            for writer in writers {
                assert_eq!(writer.await.unwrap(), ContentHash::compute(&plaintext));
            }

            let blob = blob_path(&dir.path().join("raw"), ACCOUNT_A, &ContentHash::compute(&plaintext));
            let names: Vec<_> = std::fs::read_dir(blob.parent().unwrap()).unwrap().map(|entry| entry.unwrap().path()).collect();
            assert_eq!(names, [blob]);
        }
    }

    /// Puts something that isn't a folder where the innermost folder for
    /// `plaintext` belongs.
    #[cfg(unix)]
    async fn block_folder(root: &Path, plaintext: &[u8], with_link: bool) {
        let path = blob_path(root, ACCOUNT_A, &ContentHash::compute(plaintext));
        let folder = path.parent().unwrap();
        fs::create_dir_all(folder.parent().unwrap()).await.unwrap();
        if with_link {
            fs::symlink("missing", folder).await.unwrap();
        } else {
            fs::write(folder, "a file").await.unwrap();
        }
    }

    // A plain file already fails the check whether the content exists. A link
    // that leads nowhere passes it, so only the write can fail.

    #[cfg(unix)]
    #[tokio::test]
    async fn failed_put_is_reported_for_messages() {
        for with_link in [false, true] {
            let dir = TempDir::new().unwrap();
            let storage = prepared_storage(&dir).await;
            block_folder(&dir.path().join("raw"), b"hello", with_link).await;

            let result = storage.raw_storage_service.put_if_absent(ACCOUNT_A, b"hello").await;

            assert!(matches!(result, Err(Error::Infrastructure(_))), "link: {with_link}, {result:?}");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn failed_put_is_reported_for_attachments() {
        for with_link in [false, true] {
            let dir = TempDir::new().unwrap();
            let storage = prepared_storage(&dir).await;
            block_folder(&dir.path().join("attachments"), b"hello", with_link).await;

            let result = storage.attachment_storage_service.put_if_absent(ACCOUNT_A, b"hello").await;

            assert!(matches!(result, Err(Error::Infrastructure(_))), "link: {with_link}, {result:?}");
        }
    }

    #[tokio::test]
    async fn put_writes_under_expected_sharded_path() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"hello";
        let hash = storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();
        assert_eq!(hash, ContentHash::compute(plaintext));

        let (ab, cd) = hash.shard_dirs();
        let expected = dir
            .path()
            .join("raw")
            .join(ACCOUNT_A.to_string())
            .join(&ab)
            .join(&cd)
            .join(format!("{}.bin", hash.as_hex()));
        assert!(expected.is_file(), "expected file at {}", expected.display());
    }

    #[tokio::test]
    async fn exists_reflects_put() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"existence-check";
        let hash = ContentHash::compute(plaintext);

        assert!(!storage.raw_storage_service.exists(ACCOUNT_A, &hash).await.unwrap());
        storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();
        assert!(storage.raw_storage_service.exists(ACCOUNT_A, &hash).await.unwrap());
    }

    #[tokio::test]
    async fn get_missing_returns_blob_not_found() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let hash = ContentHash::compute(b"never put");
        let err = storage.raw_storage_service.get(ACCOUNT_A, &hash).await.unwrap_err();
        assert!(matches!(err, Error::BlobNotFound { .. }));
    }

    #[tokio::test]
    async fn get_with_other_account_returns_blob_not_found() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"private to A";
        let hash = storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();

        // Per-account sharding: B looks under raw/<B>/... — that subtree
        // doesn't exist, so this is a NotFound, not a decrypt attempt
        // with wrong AAD.
        let err = storage.raw_storage_service.get(ACCOUNT_B, &hash).await.unwrap_err();
        assert!(matches!(err, Error::BlobNotFound { .. }));
    }

    #[tokio::test]
    async fn tampered_file_yields_decryption_failed() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"unmodified content";
        let hash = storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();

        let (ab, cd) = hash.shard_dirs();
        let path = dir
            .path()
            .join("raw")
            .join(ACCOUNT_A.to_string())
            .join(&ab)
            .join(&cd)
            .join(format!("{}.bin", hash.as_hex()));
        let mut bytes = fs::read(&path).await.unwrap();
        bytes[20] ^= 0xff;
        fs::write(&path, &bytes).await.unwrap();

        let err = storage.raw_storage_service.get(ACCOUNT_A, &hash).await.unwrap_err();
        assert!(matches!(err, Error::DecryptionFailed));
    }

    #[tokio::test]
    async fn delete_account_removes_subtree_and_is_idempotent() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        storage.raw_storage_service.put_if_absent(ACCOUNT_A, b"one").await.unwrap();
        storage.raw_storage_service.put_if_absent(ACCOUNT_A, b"two").await.unwrap();
        storage.attachment_storage_service.put_if_absent(ACCOUNT_A, b"att").await.unwrap();

        storage.raw_storage_service.delete_account(ACCOUNT_A).await.unwrap();
        storage.attachment_storage_service.delete_account(ACCOUNT_A).await.unwrap();

        assert!(!dir.path().join("raw").join(ACCOUNT_A.to_string()).exists());
        assert!(!dir.path().join("attachments").join(ACCOUNT_A.to_string()).exists());

        storage.raw_storage_service.delete_account(ACCOUNT_A).await.unwrap();
        storage.attachment_storage_service.delete_account(ACCOUNT_A).await.unwrap();
    }

    #[tokio::test]
    async fn deleting_an_unknown_raw_account_succeeds_while_the_root_exists() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        storage.raw_storage_service.delete_account(ACCOUNT_A).await.unwrap();
    }

    #[tokio::test]
    async fn deleting_an_unknown_attachment_account_succeeds_while_the_root_exists() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        storage.attachment_storage_service.delete_account(ACCOUNT_A).await.unwrap();
    }

    #[tokio::test]
    async fn deleting_a_raw_account_fails_when_the_root_is_missing() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;
        let root = dir.path().join("raw");
        fs::remove_dir_all(&root).await.unwrap();

        let err = storage.raw_storage_service.delete_account(ACCOUNT_A).await.unwrap_err();

        assert!(matches!(err, Error::StorageUnavailable(_)), "{err}");
        assert!(!err.to_string().contains(&*dir.path().to_string_lossy()), "{err}");
        assert!(!root.exists(), "the root must not be recreated");
    }

    #[tokio::test]
    async fn deleting_an_attachment_account_fails_when_the_root_is_missing() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;
        let root = dir.path().join("attachments");
        fs::remove_dir_all(&root).await.unwrap();

        let err = storage.attachment_storage_service.delete_account(ACCOUNT_A).await.unwrap_err();

        assert!(matches!(err, Error::StorageUnavailable(_)), "{err}");
        assert!(!err.to_string().contains(&*dir.path().to_string_lossy()), "{err}");
        assert!(!root.exists(), "the root must not be recreated");
    }

    #[tokio::test]
    async fn two_accounts_with_identical_plaintext_have_independent_blobs() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;

        let plaintext = b"shared content";
        let h_a = storage.raw_storage_service.put_if_absent(ACCOUNT_A, plaintext).await.unwrap();
        let h_b = storage.raw_storage_service.put_if_absent(ACCOUNT_B, plaintext).await.unwrap();
        assert_eq!(h_a, h_b);

        assert_eq!(storage.raw_storage_service.get(ACCOUNT_A, &h_a).await.unwrap(), plaintext);
        assert_eq!(storage.raw_storage_service.get(ACCOUNT_B, &h_b).await.unwrap(), plaintext);
    }
}

use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use async_trait::async_trait;
use mk_core::{Error, health::StorageHealthService};
use tokio::task;

use crate::{ATTACHMENTS_DIR, RAW_DIR, WRITE_TEST_FILE, path::missing_root};

const WRITE_TEST_SIZE: usize = 64 * 1024;

pub(crate) struct FilesystemStorageHealth {
    data_dir: PathBuf,
}

impl FilesystemStorageHealth {
    pub(crate) fn new(data_dir: PathBuf) -> Self {
        Self { data_dir }
    }
}

#[async_trait]
impl StorageHealthService for FilesystemStorageHealth {
    fn location(&self) -> String {
        self.data_dir.display().to_string()
    }

    async fn check(&self) -> Result<(), Error> {
        let roots = [self.data_dir.join(RAW_DIR), self.data_dir.join(ATTACHMENTS_DIR)];
        // On NFS this can hang for ever.
        task::spawn_blocking(move || roots.iter().try_for_each(|root| check_root(root)))
            .await
            .map_err(|e| Error::Infrastructure(e.to_string()))?
    }
}

fn check_root(root: &Path) -> Result<(), Error> {
    write_test_file(root, write_synced).map_err(|e| match e.kind() {
        io::ErrorKind::NotFound if matches!(root.try_exists(), Ok(false)) => missing_root(root),
        _ => Error::StorageUnavailable(format!("{}: {e}", root.display())),
    })
}

/// `mk-database` has the same for its own folder.
fn write_test_file(folder: &Path, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    let path = folder.join(WRITE_TEST_FILE);
    // A crash can have left one. Replacing it works whatever its permissions
    // are, and never writes through a link.
    match fs::remove_file(&path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut file = File::create_new(&path)?;
    let written = write(&mut file);
    drop(file);
    let removed = fs::remove_file(&path);
    written.and(removed)
}

fn write_synced(file: &mut File) -> io::Result<()> {
    // Random, because some file systems store zeros without using space.
    let mut bytes = vec![0; WRITE_TEST_SIZE];
    rand::fill(&mut bytes);
    file.write_all(&bytes)?;
    // Some file systems report a full disk only now.
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use std::{fs::Permissions, os::unix::fs::PermissionsExt};

    use tempfile::TempDir;

    use super::*;
    use crate::setup::testing::prepared_storage;

    fn set_mode(path: &Path, mode: u32) {
        fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
    }

    /// Everything in `dir` and the folders in it.
    fn names(dir: &Path) -> Vec<String> {
        let mut names = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            names.push(path.file_name().unwrap().to_str().unwrap().to_owned());
            if path.is_dir() {
                names.extend(self::names(&path));
            }
        }
        names.sort();
        names
    }

    #[tokio::test]
    async fn working_storage_passes_and_no_file_stays_behind() {
        let dir = TempDir::new().unwrap();
        let health = prepared_storage(&dir).await.storage_health_service;

        for _ in 0..2 {
            health.check().await.unwrap();
        }

        assert_eq!(names(dir.path()), ["attachments", "raw"]);
        assert_eq!(health.location(), dir.path().display().to_string());
    }

    #[tokio::test]
    async fn a_read_only_folder_fails() {
        for name in ["raw", "attachments"] {
            let dir = TempDir::new().unwrap();
            let health = prepared_storage(&dir).await.storage_health_service;
            let root = dir.path().join(name);

            set_mode(&root, 0o555);
            let result = health.check().await;
            set_mode(&root, 0o755);

            let expected = format!("Storage unavailable: {}: Permission denied (os error 13)", root.display());
            assert_eq!(result.unwrap_err().to_string(), expected);
            assert_eq!(names(dir.path()), ["attachments", "raw"]);
            health.check().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_missing_folder_fails_and_is_not_created() {
        for (missing, left) in [("raw", "attachments"), ("attachments", "raw")] {
            let dir = TempDir::new().unwrap();
            let health = prepared_storage(&dir).await.storage_health_service;
            fs::remove_dir(dir.path().join(missing)).unwrap();

            let error = health.check().await.unwrap_err();

            assert!(matches!(&error, Error::StorageUnavailable(e) if e.contains(missing)), "{error:?}");
            assert_eq!(names(dir.path()), [left]);
        }

        let dir = TempDir::new().unwrap();
        let data_dir = dir.path().join("storage");
        FilesystemStorageHealth::new(data_dir.clone()).check().await.unwrap_err();
        assert!(!data_dir.exists());
    }

    /// Whatever a crash left there, and whatever its permissions.
    #[tokio::test]
    async fn a_leftover_test_file_is_replaced_and_a_link_not_followed() {
        for name in ["raw", "attachments"] {
            let dir = TempDir::new().unwrap();
            let health = prepared_storage(&dir).await.storage_health_service;
            let (test_file, other) = (dir.path().join(name).join(WRITE_TEST_FILE), dir.path().join("other"));

            fs::write(&test_file, "cut off").unwrap();
            set_mode(&test_file, 0o444);
            health.check().await.unwrap();
            assert_eq!(names(dir.path()), ["attachments", "raw"]);

            fs::write(&other, "another file").unwrap();
            std::os::unix::fs::symlink(&other, &test_file).unwrap();
            health.check().await.unwrap();
            assert_eq!(names(dir.path()), ["attachments", "other", "raw"]);
            assert_eq!(fs::read(&other).unwrap(), b"another file");
        }
    }

    #[test]
    fn a_failed_write_is_reported_and_leaves_no_file() {
        let dir = TempDir::new().unwrap();
        let full = |file: &mut File| {
            file.write_all(b"half")?;
            Err(io::Error::other("disk full"))
        };

        let error = write_test_file(dir.path(), full).unwrap_err();

        assert_eq!(error.to_string(), "disk full");
        assert_eq!(names(dir.path()), [""; 0]);
    }

    /// `/dev/null` accepts every write but can't be synced, on Linux and macOS.
    #[test]
    fn the_test_file_has_64_kb_and_is_saved_to_disk() {
        let mut file = tempfile::tempfile().unwrap();
        write_synced(&mut file).unwrap();
        assert_eq!(file.metadata().unwrap().len(), 65_536);

        let mut null = File::options().write(true).open("/dev/null").unwrap();
        write_synced(&mut null).unwrap_err();
    }
}

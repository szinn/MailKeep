//! Helpers for tests that make index writes fail.

use std::{
    fs::{File, Permissions},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

/// Makes writes to a real index directory fail while it exists. Dropping it,
/// also when a test fails, puts the directory back as it was.
pub(crate) enum WriteFailure {
    /// The directory can be read but not written, as when the disk is full.
    ReadOnly { dir: PathBuf, permissions: Permissions },
    /// The directory is gone, as when its volume was unmounted. Then a writer
    /// can't be rolled back or opened either, because both read the index.
    Gone { dir: PathBuf, away: PathBuf },
}

impl WriteFailure {
    pub(crate) fn read_only(dir: &Path) -> Self {
        let permissions = std::fs::metadata(dir).unwrap().permissions();
        std::fs::set_permissions(dir, Permissions::from_mode(0o555)).unwrap();
        let failure = Self::ReadOnly {
            dir: dir.to_path_buf(),
            permissions,
        };
        let probe = dir.join("probe");
        if File::create(&probe).is_ok() {
            // Permissions don't stop root.
            std::fs::remove_file(probe).unwrap();
            drop(failure);
            return Self::gone(dir);
        }
        failure
    }

    pub(crate) fn gone(dir: &Path) -> Self {
        let away = dir.with_extension("away");
        std::fs::rename(dir, &away).unwrap();
        Self::Gone { dir: dir.to_path_buf(), away }
    }
}

impl Drop for WriteFailure {
    fn drop(&mut self) {
        // Not unwrapped: a second panic would abort the test run.
        let restored = match self {
            Self::ReadOnly { dir, permissions } => std::fs::set_permissions(dir, permissions.clone()),
            Self::Gone { dir, away } => std::fs::rename(away, dir),
        };
        if let Err(e) = restored {
            eprintln!("could not restore the index directory: {e}");
        }
    }
}

use std::path::PathBuf;

/// Errors from `open_filesystem_storage_scan` and
/// `open_filesystem_storage_check`. Never crosses a core trait.
#[derive(thiserror::Error, Debug)]
pub enum StorageOpenError {
    /// There is no storage at `path`: it, or a folder it must hold, is missing.
    #[error("Storage not found at {path}")]
    NotFound { path: PathBuf },

    #[error("checking storage directory {path}: {source}")]
    Unreadable { path: PathBuf, source: std::io::Error },
}

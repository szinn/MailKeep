use std::path::PathBuf;

/// Init-time errors from `create_filesystem_storage`. Never crosses a core
/// trait — only returned from the factory at startup, where the binary
/// converts to anyhow via `?`.
#[derive(thiserror::Error, Debug)]
pub enum StorageInitError {
    #[error("creating data directory {path}: {source}")]
    CreateDir { path: PathBuf, source: std::io::Error },

    #[error("data directory {path} is not writable: {source}")]
    NotWritable { path: PathBuf, source: std::io::Error },
}

/// Errors from `open_filesystem_storage_scan`. Never crosses a core trait.
#[derive(thiserror::Error, Debug)]
pub enum StorageOpenError {
    /// There is no storage at `path`: it, or a folder it must hold, is missing.
    #[error("Storage not found at {path}")]
    NotFound { path: PathBuf },

    #[error("checking storage directory {path}: {source}")]
    Unreadable { path: PathBuf, source: std::io::Error },
}

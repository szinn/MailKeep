//! Opens the mail storage for the server.

use std::{path::Path, sync::Arc};

use anyhow::anyhow;
use mk_core::{Error, crypto::CipherService, repository::RepositoryService, storage::prepare_storage};
use mk_storage::{FilesystemStorage, create_filesystem_storage};

/// Opens the storage, unless none of the mail that the database knows is found
/// there. Nothing was written to it if this fails for that reason.
///
/// # Errors
///
/// If the server mustn't start with this storage. The error says why.
pub async fn open_storage(
    storage_path: &Path,
    cipher_service: Arc<dyn CipherService>,
    repository_service: Arc<RepositoryService>,
) -> anyhow::Result<FilesystemStorage> {
    let storage = create_filesystem_storage(storage_path, cipher_service);
    prepare_storage(repository_service, storage.raw_storage_service.clone(), &*storage.storage_setup_service)
        .await
        .map_err(storage_error)?;
    Ok(storage)
}

/// Core doesn't know what the setting is called.
fn storage_error(error: Error) -> anyhow::Error {
    match error {
        Error::KnownMailNotFound { .. } => anyhow!(
            "{error} Check that the storage is mounted and that MAILKEEP__STORAGE_PATH is right. See \"If MailKeep doesn't find its mail\" in the README."
        ),
        // Says it all, with the path.
        Error::KnownMailUnreadable { .. } => error.into(),
        _ => anyhow::Error::new(error).context("Couldn't initialize storage"),
    }
}

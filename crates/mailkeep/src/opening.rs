//! What a command says if it can't open MailKeep's data.

use anyhow::anyhow;
use mk_core::RepositoryError;
use mk_database::DatabaseOpenError;
use mk_storage::StorageOpenError;

pub(crate) const READ_ONLY: &str = "The database is read-only. Run this as the same user as the server.";

/// The adapters don't know what their settings are called.
pub(crate) fn storage_error(error: &StorageOpenError) -> anyhow::Error {
    match error {
        StorageOpenError::NotFound { .. } => anyhow!("{error}. Check MAILKEEP__STORAGE_PATH and that it's mounted."),
        StorageOpenError::Unreadable { .. } => anyhow!("Storage unavailable: {error}"),
    }
}

pub(crate) fn database_error(error: &DatabaseOpenError) -> anyhow::Error {
    match error {
        DatabaseOpenError::NotFound { .. } | DatabaseOpenError::Empty { .. } | DatabaseOpenError::NotADatabase { .. } => {
            anyhow!("{error}. Check MAILKEEP__METADATA_PATH.")
        }
        DatabaseOpenError::Unusable(RepositoryError::ReadOnly) => anyhow!("Couldn't open the database: {READ_ONLY}"),
        DatabaseOpenError::DifferentVersion | DatabaseOpenError::Unusable(_) => anyhow!("{error}"),
    }
}

#[cfg(test)]
mod tests {
    use std::{io, path::PathBuf};

    use super::*;

    #[test]
    fn errors_say_which_setting_to_check() {
        let path = || PathBuf::from("/config/mailkeep.db");
        let denied = || io::Error::from_raw_os_error(13);
        let errors = [
            database_error(&DatabaseOpenError::NotFound { path: path() }),
            database_error(&DatabaseOpenError::Empty { path: path() }),
            database_error(&DatabaseOpenError::NotADatabase { path: path() }),
            database_error(&DatabaseOpenError::DifferentVersion),
            database_error(&DatabaseOpenError::Unusable(RepositoryError::Busy("database is locked".into()))),
            database_error(&DatabaseOpenError::Unusable(RepositoryError::ReadOnly)),
            storage_error(&StorageOpenError::NotFound { path: "/library".into() }),
            storage_error(&StorageOpenError::Unreadable {
                path: "/library/raw".into(),
                source: denied(),
            }),
        ];
        let lines: Vec<_> = errors.iter().map(ToString::to_string).collect();
        insta::assert_snapshot!(lines.join("\n"), @"
        No database found at /config/mailkeep.db. Check MAILKEEP__METADATA_PATH.
        The database at /config/mailkeep.db is empty. Check MAILKEEP__METADATA_PATH.
        /config/mailkeep.db is not a database. Check MAILKEEP__METADATA_PATH.
        The database is from a different version of MailKeep. Run the same version as the server.
        Couldn't open the database: Database busy: database is locked
        Couldn't open the database: The database is read-only. Run this as the same user as the server.
        Storage not found at /library. Check MAILKEEP__STORAGE_PATH and that it's mounted.
        Storage unavailable: checking storage directory /library/raw: Permission denied (os error 13)
        ");
    }
}

use crate::account::AccountToken;

/// Categorizes errors for response mapping in adapters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Resource not found.
    NotFound,
    /// Resource conflict, e.g., optimistic locking failure.
    Conflict,
    /// Invalid input or constraint violation.
    InvalidInput,
    /// Malformed request data.
    BadRequest,
    /// The caller isn't allowed to do this.
    Forbidden,
    /// Internal or infrastructure error.
    Internal,
    /// Service temporarily unavailable (transient — DB or storage unreachable).
    ServiceUnavailable,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    #[error("Invalid ID: {0}")]
    InvalidId(u64),

    #[error("Invalid page size: {0}")]
    InvalidPageSize(u64),

    #[error("Validation error: {0}")]
    Validation(String),

    /// The caller isn't allowed to do this. Holds the message to show.
    #[error("{0}")]
    Forbidden(String),

    #[error("Invalid transaction type")]
    InvalidTransactionType,

    #[error("Invalid token: {0}")]
    InvalidToken(String),

    #[error("Infrastructure error: {0}")]
    Infrastructure(String),

    /// A port method that is defined but not yet implemented in this milestone.
    /// Returned by IMAP lifecycle stubs
    /// (`start_account`/`stop_account`/`status`) until MK-7 fills them in.
    /// Never panics the runtime.
    #[error("Not implemented: {0}")]
    Unimplemented(&'static str),

    /// Storage system unreachable (NFS gone, library path missing). Transient.
    #[error("Storage unavailable: {0}")]
    StorageUnavailable(String),

    /// While storage was being checked, the folder for messages or attachments
    /// disappeared. Holds its path.
    #[error("Storage became unavailable during the check: storage directory {0} is missing")]
    StorageLost(String),

    /// None of the saved account passwords opens with the encryption secret, so
    /// no stored file would either.
    #[error(
        "MAILKEEP__ENCRYPTION_SECRET is not the secret that this archive was saved with. Use the same secret as the server. Nothing was checked, and this \
         doesn't mean that files are damaged."
    )]
    WrongEncryptionSecret,

    /// None of the saved account passwords can be read, so it can't be told
    /// whether the encryption secret is right.
    #[error("No account's password could be read from the database, so the encryption secret couldn't be tested. Nothing was checked.")]
    EncryptionSecretUntested,

    /// Without any account, no stored file would be expected.
    #[error("The database has no accounts, so it may be new or incomplete. Nothing was checked.")]
    NoAccountsToCheck,

    /// At start, none of the messages looked for was in storage, which is
    /// probably not mounted.
    #[error(
        "None of the mail in the database was found in the storage at {location} (looked for {looked_for} {}). MailKeep didn't start and wrote nothing there.",
        if *looked_for == 1 { "message" } else { "messages" }
    )]
    KnownMailNotFound { location: String, looked_for: usize },

    /// At start, a message couldn't be looked for in storage, and none of the
    /// others was found.
    #[error("Couldn't look for known mail at {location}: {cause}")]
    KnownMailUnreadable { location: String, cause: String },

    /// Encrypted blob not present in the store.
    #[error("Blob not found for account {account_id}")]
    BlobNotFound { account_id: u64, hash: String },

    /// A configured IMAP folder no longer exists on the server (renamed or
    /// deleted since it was last synced). Distinct from
    /// [`Self::Infrastructure`] so sync loops can skip the folder instead
    /// of treating it as transient.
    #[error("mailbox not found on server: {0}")]
    FolderNotFound(String),

    /// A folder's row is gone from our database, as when its account was
    /// deleted while it was being synced. Holds the folder's path.
    #[error("Not found: folder \"{0}\" is no longer in the database")]
    FolderRowNotFound(String),

    /// An account's row is gone from our database, as when it was deleted while
    /// it was being synced, or an older copy of the database was restored.
    #[error("Not found: the account is no longer in the database")]
    AccountRowNotFound,

    /// The work was told to stop before it was done. Not a failure: it says
    /// nothing about the server, a message or the account.
    #[error("Cancelled")]
    Cancelled,

    /// A background job panicked. Holds only what
    /// [`crash_text`](crate::crash::crash_text) lets through. Not transient,
    /// because the same job probably panics again.
    #[error("the job crashed: {0}")]
    JobCrashed(&'static str),

    #[error("Frontend error: {0}")]
    FrontendError(String),

    #[error("Crypto error: {0}")]
    CryptoError(String),

    /// AEAD decryption failed (AAD mismatch, tag mismatch, or tamper).
    /// Uniform — distinguishing causes would leak oracle information.
    #[error("Decryption failed")]
    DecryptionFailed,

    #[error("failed to deserialize credentials after decrypt: {0}")]
    CredentialsDeserialize(String),

    #[error(transparent)]
    RepositoryError(#[from] RepositoryError),

    #[error(transparent)]
    LeftoverRefusal(#[from] LeftoverRefusal),

    /// Committing failed, so the changes may or may not have been saved. Only
    /// from calls that say so: others return the cause itself.
    #[error("Couldn't tell whether the changes were saved: {0}")]
    OutcomeUnknown(Box<Self>),

    #[cfg(any(test, feature = "test-support"))]
    #[error("Mock not configured: {0}")]
    MockNotConfigured(&'static str),
}

impl Error {
    /// Returns the error kind for response mapping in adapters.
    #[must_use]
    pub fn kind(&self) -> ErrorKind {
        match self {
            Self::InvalidId(_) | Self::InvalidPageSize(_) | Self::InvalidToken(_) => ErrorKind::BadRequest,
            Self::Validation(_) => ErrorKind::InvalidInput,
            Self::Forbidden(_) => ErrorKind::Forbidden,
            Self::InvalidTransactionType
            | Self::Infrastructure(_)
            | Self::CryptoError(_)
            | Self::DecryptionFailed
            | Self::CredentialsDeserialize(_)
            | Self::Unimplemented(_)
            | Self::Cancelled
            | Self::EncryptionSecretUntested
            | Self::JobCrashed(_) => ErrorKind::Internal,
            Self::StorageUnavailable(_) | Self::StorageLost(_) | Self::KnownMailNotFound { .. } | Self::KnownMailUnreadable { .. } => {
                ErrorKind::ServiceUnavailable
            }
            Self::BlobNotFound { .. } | Self::FolderNotFound(_) | Self::FolderRowNotFound(_) | Self::AccountRowNotFound => ErrorKind::NotFound,
            Self::RepositoryError(e) => e.kind(),
            Self::LeftoverRefusal(_) | Self::WrongEncryptionSecret | Self::NoAccountsToCheck => ErrorKind::Conflict,
            Self::OutcomeUnknown(cause) => cause.kind(),
            Self::FrontendError(_) => ErrorKind::Internal,
            #[cfg(any(test, feature = "test-support"))]
            Self::MockNotConfigured(_) => ErrorKind::Internal,
        }
    }

    /// Returns `true` for errors caused by transient infrastructure failures
    /// (DB connectivity loss, NFS unavailable). The server can recover without
    /// a restart; subsystems should retry rather than propagating these. Others
    /// may be worth retrying too: the job worker retries every error of its own
    /// database calls.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::RepositoryError(RepositoryError::Connection(_) | RepositoryError::Busy(_)) | Self::StorageUnavailable(_) | Self::StorageLost(_)
        )
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum RepositoryError {
    #[error("Constraint Error - {0}")]
    Constraint(String),

    #[error("Conflict Error")]
    Conflict,

    #[error("Not found")]
    NotFound,

    #[error("Read-only Transaction")]
    ReadOnly,

    #[error("Database error: {0}")]
    Database(String),

    #[error("Query canceled")]
    QueryCanceled,

    /// Database connection lost (DNS failure, network partition, pool
    /// exhausted). Transient — callers should retry.
    #[error("Connection Error: {0}")]
    Connection(String),

    /// Database temporarily locked/busy (SQLite `SQLITE_BUSY`/`SQLITE_LOCKED`,
    /// or an equivalent serialization conflict). Transient — the lock clears
    /// once the holding transaction commits, so callers should retry.
    #[error("Database busy: {0}")]
    Busy(String),
}

impl RepositoryError {
    /// Returns the error kind for response mapping in adapters.
    #[must_use]
    pub fn kind(&self) -> ErrorKind {
        match self {
            Self::NotFound => ErrorKind::NotFound,
            Self::Conflict => ErrorKind::Conflict,
            Self::Constraint(_) => ErrorKind::InvalidInput,
            Self::ReadOnly | Self::Database(_) | Self::QueryCanceled => ErrorKind::Internal,
            Self::Connection(_) | Self::Busy(_) => ErrorKind::ServiceUnavailable,
        }
    }
}

/// Why the mail left behind by an account may not be deleted. If one of the
/// accounts named is refused, nothing is queued for any of them.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LeftoverRefusal {
    /// With no accounts at all, any stored mail would look like a leftover.
    #[error("The database has no accounts, so it may be new or incomplete. Nothing was changed.")]
    NoAccounts,

    /// Nothing in the database shows that this account was ever in it.
    #[error("{0} is unrecognized and can't be deleted here. Nothing was changed.")]
    Unrecognized(AccountToken),

    /// There is no such mail, or the account still exists.
    #[error("{0} has no leftover mail. Nothing was changed.")]
    NoLeftoverMail(AccountToken),

    /// A cleanup of this account is waiting or running.
    #[error("{0} already has a cleanup waiting. Nothing was changed.")]
    CleanupWaiting(AccountToken),

    /// A link or a file is where this account's folder would be. Holds its
    /// name, such as `raw/7`.
    #[error("{account} can't be deleted here, because {item} is not a folder. Nothing was changed.")]
    NotAFolder { account: AccountToken, item: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_transient_connection_error() {
        let e = Error::RepositoryError(RepositoryError::Connection("timeout".into()));
        assert!(e.is_transient());
    }

    #[test]
    fn is_transient_storage_unavailable() {
        let e = Error::StorageUnavailable("NFS gone".into());
        assert!(e.is_transient());
    }

    #[test]
    fn is_transient_database_busy() {
        let e = Error::RepositoryError(RepositoryError::Busy("database is locked".into()));
        assert!(e.is_transient(), "SQLite busy/locked must be transient so the worker retries");
    }

    #[test]
    fn database_busy_kind_is_service_unavailable() {
        assert_eq!(RepositoryError::Busy("x".into()).kind(), ErrorKind::ServiceUnavailable);
    }

    #[test]
    fn is_transient_returns_false_for_other_errors() {
        assert!(!Error::Infrastructure("bad".into()).is_transient());
        assert!(!Error::JobCrashed("bug").is_transient());
        assert!(!Error::RepositoryError(RepositoryError::NotFound).is_transient());
        assert!(!Error::RepositoryError(RepositoryError::Constraint("dup".into())).is_transient());
        assert!(!Error::RepositoryError(RepositoryError::Database("boom".into())).is_transient());
    }

    #[test]
    fn forbidden_shows_only_its_message() {
        let e = Error::Forbidden("Insufficient permissions".into());
        assert_eq!(e.to_string(), "Insufficient permissions");
        assert_eq!(e.kind(), ErrorKind::Forbidden);
        assert!(!e.is_transient());
    }

    #[test]
    fn connection_error_kind_is_service_unavailable() {
        let e = RepositoryError::Connection("x".into());
        assert_eq!(e.kind(), ErrorKind::ServiceUnavailable);
    }

    #[test]
    fn storage_unavailable_kind_is_service_unavailable() {
        let e = Error::StorageUnavailable("x".into());
        assert_eq!(e.kind(), ErrorKind::ServiceUnavailable);
    }

    #[test]
    fn storage_lost_has_the_approved_wording() {
        let e = Error::StorageLost("/library/raw".into());
        assert_eq!(
            e.to_string(),
            "Storage became unavailable during the check: storage directory /library/raw is missing"
        );
        assert_eq!(e.kind(), ErrorKind::ServiceUnavailable);
        assert!(e.is_transient());
    }

    #[test]
    fn reasons_not_to_check_have_the_approved_wording() {
        assert_eq!(
            [Error::WrongEncryptionSecret, Error::NoAccountsToCheck, Error::EncryptionSecretUntested].map(|e| e.to_string()),
            [
                "MAILKEEP__ENCRYPTION_SECRET is not the secret that this archive was saved with. Use the same secret as the server. Nothing was checked, and \
                 this doesn't mean that files are damaged.",
                "The database has no accounts, so it may be new or incomplete. Nothing was checked.",
                "No account's password could be read from the database, so the encryption secret couldn't be tested. Nothing was checked.",
            ]
        );
    }

    #[test]
    fn leftover_refusals_have_the_approved_wording() {
        let account = AccountToken::new(7);
        let refusals = [
            LeftoverRefusal::NoAccounts,
            LeftoverRefusal::Unrecognized(account),
            LeftoverRefusal::NoLeftoverMail(account),
            LeftoverRefusal::CleanupWaiting(account),
            LeftoverRefusal::NotAFolder { account, item: "raw/7".into() },
        ];

        let shown = refusals.map(|refusal| Error::from(refusal).to_string());

        assert_eq!(
            shown,
            [
                "The database has no accounts, so it may be new or incomplete. Nothing was changed.",
                "A_YYYYYYYYYYYYA is unrecognized and can't be deleted here. Nothing was changed.",
                "A_YYYYYYYYYYYYA has no leftover mail. Nothing was changed.",
                "A_YYYYYYYYYYYYA already has a cleanup waiting. Nothing was changed.",
                "A_YYYYYYYYYYYYA can't be deleted here, because raw/7 is not a folder. Nothing was changed.",
            ]
        );
    }
}

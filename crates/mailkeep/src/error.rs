use config::ConfigError;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Any(#[from] Box<dyn std::error::Error + Send + Sync>),

    #[error(transparent)]
    ConfigError(#[from] ConfigError),

    #[error("MAILKEEP__ENCRYPTION_SECRET is not set. Use the same secret as the server. Nothing was checked.")]
    EncryptionSecretNotSet,

    /// It isn't UTF-8.
    #[error("MAILKEEP__ENCRYPTION_SECRET is not valid text. Use the same secret as the server. Nothing was checked.")]
    EncryptionSecretNotText,
}

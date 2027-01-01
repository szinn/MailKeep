use chrono::{DateTime, Utc};

use crate::{
    Error,
    account::{AccountId, AccountToken},
    crypto::Ciphertext,
    jobs::JobId,
    repository::Transaction,
    storage::StoredFileKind,
    types::ContentHash,
};

/// Tells which files the database expects in storage, and what it knows about
/// one of them. Only reads.
///
/// A value that can't be read never fails a call. If it identifies a row, the
/// row is counted as unreadable, and any other value is left out. Rows are
/// found by their account, and jobs by their type, so damage in those columns
/// isn't noticed.
///
/// The lists come in pages of at most `limit`. Start without a position, and
/// continue from `next` until there is none. Read each page in its own
/// transaction, so that a running server isn't held up. What is added or
/// removed meanwhile may or may not be included. A `limit` of 0 is an error.
#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait ExpectedFileRepository: Send + Sync {
    /// All accounts, enabled or not, across users, by ascending ID.
    async fn list_accounts(&self, transaction: &dyn Transaction) -> Result<ExpectedAccounts, Error>;

    /// The files that the account's recorded messages need, each once.
    ///
    /// Messages that were never processed aren't among them: see
    /// [`list_queued`](Self::list_queued).
    async fn list_hashes(
        &self,
        transaction: &dyn Transaction,
        account_id: AccountId,
        kind: StoredFileKind,
        from: HashPosition,
        limit: u32,
    ) -> Result<HashPage, Error>;

    /// The messages that `parse_message` jobs name, in the order of the jobs.
    ///
    /// Jobs of every status count, because a message is always stored before
    /// its job is queued, and removed only with its account. Jobs outlive
    /// their account, so leave out those whose account is gone.
    ///
    /// A message can have many jobs. Most are also in
    /// [`list_hashes`](Self::list_hashes).
    async fn list_queued(&self, transaction: &dyn Transaction, after: Option<JobId>, limit: u32) -> Result<QueuedPage, Error>;

    /// What is known about a message, or `None` if nothing is.
    ///
    /// If it isn't recorded, folders and date come from those of `job_ids` that
    /// name this message. Pass the ones from [`list_queued`](Self::list_queued).
    /// Jobs outlive their account, so a result doesn't show that it exists.
    async fn find_message(
        &self,
        transaction: &dyn Transaction,
        account_id: AccountId,
        hash: &ContentHash,
        job_ids: &[JobId],
    ) -> Result<Option<MessageDetails>, Error>;

    /// What is known about an attachment, or `None` if no message uses it.
    async fn find_attachment(&self, transaction: &dyn Transaction, account_id: AccountId, hash: &ContentHash) -> Result<Option<AttachmentDetails>, Error>;
}

/// The result of [`ExpectedFileRepository::list_accounts`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExpectedAccounts {
    pub accounts: Vec<ExpectedAccount>,
    /// Accounts left out because their ID can't be read.
    pub unreadable: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedAccount {
    pub id: AccountId,
    pub token: AccountToken,
    pub display_name: Option<String>,
    pub email_address: Option<String>,
    pub credentials: Option<Ciphertext>,
}

/// Where a [`HashPage`] starts. The default is the beginning.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HashPosition {
    /// The last hash before the page that could be read as text, whether or
    /// not it's valid.
    pub after: Option<String>,
    /// How many hashes that can't even be read as text to skip after that one.
    pub skip: u64,
}

/// Part of [`ExpectedFileRepository::list_hashes`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HashPage {
    pub hashes: Vec<ContentHash>,
    /// Rows whose hash can't be read.
    pub unreadable: u64,
    pub next: Option<HashPosition>,
}

/// Part of [`ExpectedFileRepository::list_queued`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueuedPage {
    pub messages: Vec<QueuedMessage>,
    /// One for each job whose account or hash can't be read, with the account
    /// if that can be.
    pub unreadable: Vec<Option<AccountId>>,
    /// The `after` for the next page.
    pub next: Option<JobId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedMessage {
    pub job_id: JobId,
    pub account_id: AccountId,
    pub hash: ContentHash,
}

/// What can be told about a message. Nothing here is safe to print as it is:
/// it can hold line breaks and control characters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageDetails {
    /// When the mail server received it. The earliest date if the folders
    /// differ, and `None` if it's in no folder.
    pub received: Option<DateTime<Utc>>,
    /// The paths of its folders: the inbox, then the others by name.
    pub folders: Vec<String>,
    /// Whether the database shows that it's in no folder. Without this, an
    /// empty `folders` only means that none could be read.
    pub in_no_folder: bool,
    /// The sender's address.
    pub sender: Option<String>,
    pub subject: Option<String>,
}

/// What can be told about an attachment. Its name isn't safe to print either.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttachmentDetails {
    /// Its name in `message`. It can have others elsewhere.
    pub file_name: Option<String>,
    /// The message that was first recorded with it.
    pub message: MessageDetails,
    pub message_hash: Option<ContentHash>,
    /// How many more messages use it.
    pub other_messages: u64,
}

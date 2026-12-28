use chrono::{DateTime, Utc};

use crate::{
    Error,
    account::AccountId,
    folder::FolderId,
    message::{Message, MessageAttachment, MessageAttachmentToken, MessageFlags, MessageId, MessageLocation, MessageLocationToken, MessageToken, NamedAddress},
    repository::Transaction,
    types::{ContentHash, EmailAddress},
};

#[derive(Debug, Clone)]
pub struct NewMessageRow {
    pub token: MessageToken,
    pub account_id: AccountId,
    pub rfc822_message_id: String,
    pub content_hash: ContentHash,
    pub subject: Option<String>,
    pub from_address: EmailAddress,
    pub from_name: Option<String>,
    pub to_addresses: Vec<NamedAddress>,
    pub cc_addresses: Vec<NamedAddress>,
    pub bcc_addresses: Vec<NamedAddress>,
    pub reply_to_addresses: Vec<NamedAddress>,
    pub sent_date: Option<DateTime<Utc>>,
    pub in_reply_to: Option<String>,
    pub references: Vec<String>,
    pub snippet: String,
    pub size_bytes: i64,
    pub has_attachments: bool,
    pub attachment_count: i32,
}

#[derive(Debug, Clone)]
pub struct NewMessageLocationRow {
    pub token: MessageLocationToken,
    pub message_id: MessageId,
    pub folder_id: FolderId,
    pub uid: u32,
    pub uidvalidity: u32,
    pub flags: MessageFlags,
    pub internal_date: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewMessageAttachmentRow {
    pub token: MessageAttachmentToken,
    pub message_id: MessageId,
    pub account_id: AccountId,
    pub content_hash: ContentHash,
    pub filename: Option<String>,
    pub content_type: String,
    pub size_bytes: i64,
    pub is_inline: bool,
    pub content_id: Option<String>,
}

#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait MessageRepository: Send + Sync {
    /// Look up a message by its raw-content hash, the archiver's identity key.
    /// Identical bytes are the same archived message regardless of Message-ID.
    async fn find_by_account_and_content_hash(
        &self,
        transaction: &dyn Transaction,
        account_id: AccountId,
        content_hash: ContentHash,
    ) -> Result<Option<Message>, Error>;

    async fn create(&self, transaction: &dyn Transaction, new: NewMessageRow) -> Result<Message, Error>;

    async fn find_by_id_for_account(&self, transaction: &dyn Transaction, account_id: AccountId, message_id: MessageId) -> Result<Option<Message>, Error>;

    async fn list_for_account(&self, transaction: &dyn Transaction, account_id: AccountId, limit: u32, offset: u32) -> Result<Vec<Message>, Error>;

    /// The content hashes of the account's messages with the oldest sent dates,
    /// oldest first, at most `limit`. Messages without a date come last.
    async fn list_oldest_content_hashes(&self, transaction: &dyn Transaction, account_id: AccountId, limit: u32) -> Result<Vec<ContentHash>, Error>;

    /// Fetch the given messages that belong to `user_id` (join through
    /// `accounts.user_id`), in no particular order. Ownership-scoped: ids not
    /// owned by the user, or not found, are omitted. Empty `ids` → empty vec.
    async fn list_by_ids_for_user(&self, transaction: &dyn Transaction, user_id: crate::user::UserId, ids: &[MessageId]) -> Result<Vec<Message>, Error>;

    /// Fetch a single message by id, scoped to `user_id` (the message's
    /// account must belong to the user). Ownership-scoped with the same
    /// `in_subquery` idiom as `list_by_ids_for_user`. Returns `None` when the
    /// id is unknown or not owned by the user.
    async fn find_by_id_for_user(&self, transaction: &dyn Transaction, user_id: crate::user::UserId, message_id: MessageId) -> Result<Option<Message>, Error>;

    /// List the user's messages by folder membership, newest first (by
    /// `sent_date` desc, nulls last, id desc), for a folder-only search. Each
    /// group in `include_groups` is a required `folder:` hint (a message must
    /// have a location in **at least one** folder of **every** group);
    /// `exclude` holds negated-folder ids (a message must have a location
    /// in **none** of them). Ownership-scoped to `user_id`. Returns the
    /// exact total count of qualifying messages alongside the requested
    /// page — no full-text window, so it paginates the whole folder
    /// correctly even past thousands of rows.
    async fn list_and_count_by_folders_for_user(
        &self,
        transaction: &dyn Transaction,
        user_id: crate::user::UserId,
        include_groups: &[Vec<FolderId>],
        exclude: &[FolderId],
        limit: u32,
        offset: u32,
    ) -> Result<(u64, Vec<Message>), Error>;

    /// Messages awaiting indexing (`indexed = false`) whose id is greater than
    /// `after`, capped at `limit`, in ascending id order. Pass 0 to start, then
    /// the last id of each result to walk all of them once. The order is NOT
    /// temporal: message ids are random token-derived values, so ascending id
    /// does not mean oldest-first.
    async fn list_unindexed(&self, transaction: &dyn Transaction, after: MessageId, limit: u32) -> Result<Vec<Message>, Error>;

    /// Flag the given messages as indexed. No-op for an empty slice.
    async fn mark_indexed(&self, transaction: &dyn Transaction, ids: &[MessageId]) -> Result<(), Error>;

    /// Reset every message's `indexed` flag to `false`, forcing a full
    /// re-index. Returns the number of rows affected. Used by the search
    /// subsystem's startup rebuild when the on-disk schema version changed.
    async fn reset_all_indexed(&self, transaction: &dyn Transaction) -> Result<u64, Error>;
}

#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait MessageLocationRepository: Send + Sync {
    async fn find_by_message_and_folder(
        &self,
        transaction: &dyn Transaction,
        message_id: MessageId,
        folder_id: FolderId,
    ) -> Result<Option<MessageLocation>, Error>;

    async fn upsert(&self, transaction: &dyn Transaction, new: NewMessageLocationRow) -> Result<MessageLocation, Error>;

    /// The UIDs of the messages located in a folder under `uidvalidity`, in no
    /// particular order.
    async fn list_uids(&self, transaction: &dyn Transaction, folder_id: FolderId, uidvalidity: u32) -> Result<Vec<u32>, Error>;

    /// Returns the number of rows deleted.
    async fn delete_by_folder_id(&self, transaction: &dyn Transaction, folder_id: FolderId) -> Result<u64, Error>;

    /// Subset of `message_ids` that have at least one location in `folder_ids`.
    /// Empty inputs return an empty vec. Used for the `folder:` search
    /// post-filter.
    async fn filter_message_ids_in_folders(
        &self,
        transaction: &dyn Transaction,
        message_ids: &[MessageId],
        folder_ids: &[FolderId],
    ) -> Result<Vec<MessageId>, Error>;
}

#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait MessageAttachmentRepository: Send + Sync {
    async fn create_many(&self, transaction: &dyn Transaction, rows: Vec<NewMessageAttachmentRow>) -> Result<Vec<MessageAttachment>, Error>;

    async fn list_for_message(&self, transaction: &dyn Transaction, message_id: MessageId) -> Result<Vec<MessageAttachment>, Error>;
}

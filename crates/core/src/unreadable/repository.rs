use std::collections::HashMap;

use chrono::{DateTime, Utc};

use crate::{Error, account::AccountId, folder::FolderId, repository::Transaction, unreadable::UnreadableMessage};

#[derive(Debug, Clone)]
pub struct NewUnreadableMessageRow {
    pub folder_id: FolderId,
    pub uidvalidity: u32,
    pub uid: u32,
    pub attempts: u32,
    pub next_try_at: DateTime<Utc>,
    pub last_error: String,
}

#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait UnreadableMessageRepository: Send + Sync {
    async fn find(&self, transaction: &dyn Transaction, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<Option<UnreadableMessage>, Error>;

    /// Under every UIDVALIDITY, in no particular order.
    async fn list_for_folder(&self, transaction: &dyn Transaction, folder_id: FolderId) -> Result<Vec<UnreadableMessage>, Error>;

    /// Adds the record, or updates the one for the same folder, UIDVALIDITY
    /// and UID.
    async fn upsert(&self, transaction: &dyn Transaction, row: NewUnreadableMessageRow) -> Result<UnreadableMessage, Error>;

    /// Does nothing if there is no such record.
    async fn delete(&self, transaction: &dyn Transaction, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<(), Error>;

    /// Deletes the folder's records under any other UIDVALIDITY than this one.
    /// Returns the number of rows deleted.
    async fn delete_outdated(&self, transaction: &dyn Transaction, folder_id: FolderId, uidvalidity: u32) -> Result<u64, Error>;

    /// Records per account, in its enabled folders. Accounts without any are
    /// absent from the map.
    async fn count_by_account(&self, transaction: &dyn Transaction, account_ids: &[AccountId]) -> Result<HashMap<AccountId, u64>, Error>;
}

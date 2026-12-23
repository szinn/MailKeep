use std::{collections::HashMap, sync::Arc};

use chrono::{DateTime, Utc};

use crate::{
    Error,
    account::AccountId,
    folder::FolderId,
    repository::RepositoryService,
    unreadable::{NewUnreadableMessageRow, UnreadableMessage, retry_delay},
    with_read_only_transaction, with_transaction,
};

#[async_trait::async_trait]
pub trait UnreadableMessageService: Send + Sync {
    /// The folder's records, including any left from an older UIDVALIDITY.
    async fn list_for_folder(&self, folder_id: FolderId) -> Result<Vec<UnreadableMessage>, Error>;

    /// Record that a message couldn't be downloaded, and when to try again
    /// (see [`retry_delay`]). Counts one more failure if it is already
    /// recorded.
    async fn record_failure(&self, folder_id: FolderId, uidvalidity: u32, uid: u32, error: &str, now: DateTime<Utc>) -> Result<UnreadableMessage, Error>;

    /// Forget a message that has arrived or no longer exists.
    async fn remove(&self, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<(), Error>;

    /// Forget the folder's messages under any other UIDVALIDITY than this one,
    /// since their UIDs mean nothing any more. Returns how many there were.
    async fn remove_outdated(&self, folder_id: FolderId, uidvalidity: u32) -> Result<u64, Error>;

    /// How many messages of each account couldn't be downloaded. Leaves out
    /// disabled folders, whose messages aren't tried again. Accounts without
    /// any are absent from the map.
    async fn count_by_account(&self, account_ids: &[AccountId]) -> Result<HashMap<AccountId, u64>, Error>;
}

pub(crate) struct UnreadableMessageServiceImpl {
    repository_service: Arc<RepositoryService>,
}

impl UnreadableMessageServiceImpl {
    #[must_use]
    pub(crate) fn new(repository_service: Arc<RepositoryService>) -> Self {
        Self { repository_service }
    }
}

#[async_trait::async_trait]
impl UnreadableMessageService for UnreadableMessageServiceImpl {
    async fn list_for_folder(&self, folder_id: FolderId) -> Result<Vec<UnreadableMessage>, Error> {
        with_read_only_transaction!(self, unreadable_message_repository, |tx| unreadable_message_repository
            .list_for_folder(tx, folder_id)
            .await)
    }

    async fn record_failure(&self, folder_id: FolderId, uidvalidity: u32, uid: u32, error: &str, now: DateTime<Utc>) -> Result<UnreadableMessage, Error> {
        let last_error = error.to_string();
        with_transaction!(self, unreadable_message_repository, |tx| {
            let known = unreadable_message_repository.find(tx, folder_id, uidvalidity, uid).await?;
            let attempts = known.map_or(0, |record| record.attempts).saturating_add(1);
            let row = NewUnreadableMessageRow {
                folder_id,
                uidvalidity,
                uid,
                attempts,
                next_try_at: now + retry_delay(attempts),
                last_error,
            };
            unreadable_message_repository.upsert(tx, row).await
        })
    }

    async fn remove(&self, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<(), Error> {
        with_transaction!(self, unreadable_message_repository, |tx| unreadable_message_repository
            .delete(tx, folder_id, uidvalidity, uid)
            .await)
    }

    async fn remove_outdated(&self, folder_id: FolderId, uidvalidity: u32) -> Result<u64, Error> {
        with_transaction!(self, unreadable_message_repository, |tx| unreadable_message_repository
            .delete_outdated(tx, folder_id, uidvalidity)
            .await)
    }

    async fn count_by_account(&self, account_ids: &[AccountId]) -> Result<HashMap<AccountId, u64>, Error> {
        let account_ids = account_ids.to_vec();
        with_read_only_transaction!(self, unreadable_message_repository, |tx| unreadable_message_repository
            .count_by_account(tx, &account_ids)
            .await)
    }
}

#[cfg(test)]
mod tests {
    use chrono::Duration;

    use super::*;
    use crate::{repository::testing::default_repository_service_builder, unreadable::repository::MockUnreadableMessageRepository};

    fn service(repository: MockUnreadableMessageRepository) -> UnreadableMessageServiceImpl {
        let repository_service = default_repository_service_builder()
            .unreadable_message_repository(Arc::new(repository))
            .build()
            .expect("all fields provided");
        UnreadableMessageServiceImpl::new(Arc::new(repository_service))
    }

    fn saved(row: NewUnreadableMessageRow) -> UnreadableMessage {
        UnreadableMessage {
            id: 1,
            version: 1,
            folder_id: row.folder_id,
            uidvalidity: row.uidvalidity,
            uid: row.uid,
            attempts: row.attempts,
            next_try_at: row.next_try_at,
            last_error: row.last_error,
            created_at: row.next_try_at,
            updated_at: row.next_try_at,
        }
    }

    #[tokio::test]
    async fn each_failure_waits_longer_than_the_last() {
        let now = Utc::now();
        for (attempts_before, hours) in [(None, 1), (Some(1), 2), (Some(5), 24), (Some(40), 24)] {
            let mut repository = MockUnreadableMessageRepository::new();
            repository
                .expect_find()
                .withf(|_, folder_id, uidvalidity, uid| (*folder_id, *uidvalidity, *uid) == (7, 100, 42))
                .returning(move |_, folder_id, uidvalidity, uid| {
                    let known = attempts_before.map(|attempts| {
                        saved(NewUnreadableMessageRow {
                            folder_id,
                            uidvalidity,
                            uid,
                            attempts,
                            next_try_at: now,
                            last_error: "old".into(),
                        })
                    });
                    Box::pin(async move { Ok(known) })
                });
            repository.expect_upsert().times(1).returning(|_, row| Box::pin(async move { Ok(saved(row)) }));

            let record = service(repository).record_failure(7, 100, 42, "new", now).await.unwrap();

            assert_eq!((record.folder_id, record.uidvalidity, record.uid), (7, 100, 42));
            assert_eq!(record.attempts, attempts_before.unwrap_or(0) + 1);
            assert_eq!(record.next_try_at, now + Duration::hours(hours));
            assert_eq!(record.last_error, "new");
        }
    }
}

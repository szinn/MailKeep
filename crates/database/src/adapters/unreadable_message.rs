use std::collections::HashMap;

use chrono::Utc;
use mk_core::{
    Error,
    account::AccountId,
    folder::FolderId,
    repository::Transaction,
    unreadable::{NewUnreadableMessageRow, UnreadableMessage, UnreadableMessageRepository},
};
use sea_orm::{ActiveModelBehavior, ActiveModelTrait, ActiveValue::Set, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect};

use crate::{
    entities::{folders, prelude, unreadable_messages},
    error::handle_dberr,
    transaction::TransactionImpl,
};

impl From<unreadable_messages::Model> for UnreadableMessage {
    fn from(model: unreadable_messages::Model) -> Self {
        Self {
            id: model.id,
            version: model.version,
            folder_id: model.folder_id as u64,
            uidvalidity: model.uidvalidity as u32,
            uid: model.uid as u32,
            attempts: model.attempts as u32,
            next_try_at: model.next_try_at.with_timezone(&Utc),
            last_error: model.last_error,
            created_at: model.created_at.with_timezone(&Utc),
            updated_at: model.updated_at.with_timezone(&Utc),
        }
    }
}

pub(crate) struct UnreadableMessageRepositoryAdapter;

impl UnreadableMessageRepositoryAdapter {
    pub(crate) fn new() -> Self {
        Self
    }
}

async fn find_row(transaction: &DatabaseTransaction, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<Option<unreadable_messages::Model>, Error> {
    Ok(prelude::UnreadableMessages::find()
        .filter(unreadable_messages::Column::FolderId.eq(folder_id as i64))
        .filter(unreadable_messages::Column::Uidvalidity.eq(i64::from(uidvalidity)))
        .filter(unreadable_messages::Column::Uid.eq(i64::from(uid)))
        .one(transaction)
        .await
        .map_err(handle_dberr)?)
}

#[async_trait::async_trait]
impl UnreadableMessageRepository for UnreadableMessageRepositoryAdapter {
    async fn find(&self, transaction: &dyn Transaction, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<Option<UnreadableMessage>, Error> {
        if folder_id == 0 {
            return Err(Error::InvalidId(folder_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        Ok(find_row(transaction, folder_id, uidvalidity, uid).await?.map(Into::into))
    }

    async fn list_for_folder(&self, transaction: &dyn Transaction, folder_id: FolderId) -> Result<Vec<UnreadableMessage>, Error> {
        if folder_id == 0 {
            return Err(Error::InvalidId(folder_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let rows = prelude::UnreadableMessages::find()
            .filter(unreadable_messages::Column::FolderId.eq(folder_id as i64))
            .all(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn upsert(&self, transaction: &dyn Transaction, row: NewUnreadableMessageRow) -> Result<UnreadableMessage, Error> {
        if row.folder_id == 0 {
            return Err(Error::InvalidId(row.folder_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let existing = find_row(transaction, row.folder_id, row.uidvalidity, row.uid).await?;
        let is_new = existing.is_none();

        let mut model = existing.map_or_else(unreadable_messages::ActiveModel::new, Into::into);
        model.attempts = Set(i64::from(row.attempts));
        model.next_try_at = Set(row.next_try_at.into());
        model.last_error = Set(row.last_error);
        let saved = if is_new {
            model.folder_id = Set(row.folder_id as i64);
            model.uidvalidity = Set(i64::from(row.uidvalidity));
            model.uid = Set(i64::from(row.uid));
            model.insert(transaction).await
        } else {
            model.update(transaction).await
        };
        Ok(saved.map_err(handle_dberr)?.into())
    }

    async fn delete(&self, transaction: &dyn Transaction, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<(), Error> {
        if folder_id == 0 {
            return Err(Error::InvalidId(folder_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        prelude::UnreadableMessages::delete_many()
            .filter(unreadable_messages::Column::FolderId.eq(folder_id as i64))
            .filter(unreadable_messages::Column::Uidvalidity.eq(i64::from(uidvalidity)))
            .filter(unreadable_messages::Column::Uid.eq(i64::from(uid)))
            .exec(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(())
    }

    async fn delete_outdated(&self, transaction: &dyn Transaction, folder_id: FolderId, uidvalidity: u32) -> Result<u64, Error> {
        if folder_id == 0 {
            return Err(Error::InvalidId(folder_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let res = prelude::UnreadableMessages::delete_many()
            .filter(unreadable_messages::Column::FolderId.eq(folder_id as i64))
            .filter(unreadable_messages::Column::Uidvalidity.ne(i64::from(uidvalidity)))
            .exec(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(res.rows_affected)
    }

    async fn count_by_account(&self, transaction: &dyn Transaction, account_ids: &[AccountId]) -> Result<HashMap<AccountId, u64>, Error> {
        if account_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let ids: Vec<i64> = account_ids.iter().map(|&id| id as i64).collect();
        // Starts from the folders, which know the account.
        let rows: Vec<(i64, i64)> = prelude::Folders::find()
            .select_only()
            .column(folders::Column::AccountId)
            .column_as(unreadable_messages::Column::Id.count(), "unreadable")
            .join(
                sea_orm::JoinType::InnerJoin,
                prelude::Folders::belongs_to(prelude::UnreadableMessages)
                    .from(folders::Column::Id)
                    .to(unreadable_messages::Column::FolderId)
                    .into(),
            )
            .filter(folders::Column::AccountId.is_in(ids))
            .filter(folders::Column::Enabled.eq(true))
            .group_by(folders::Column::AccountId)
            .into_tuple()
            .all(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(rows.into_iter().map(|(account_id, count)| (account_id as u64, count as u64)).collect())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use chrono::{DateTime, Duration, Utc};
    use mk_core::{
        account::{AccountToken, NewAccount},
        crypto::Ciphertext,
        folder::{FolderToken, NewFolderRow},
        imap::{ImapServerConfig, TlsMode},
        repository::RepositoryService,
        types::EmailAddress,
        unreadable::NewUnreadableMessageRow,
        user::NewUser,
    };
    use sea_orm::Database;

    use crate::{create_repository_service, open_database};

    async fn setup() -> Arc<RepositoryService> {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        create_repository_service(db).await.unwrap()
    }

    async fn make_user(svc: &Arc<RepositoryService>) -> u64 {
        let tx = svc.repository().begin().await.unwrap();
        let new_user = NewUser::new("alice", "hash", "alice@example.com", HashSet::new(), "Test", false).unwrap();
        let user = svc.user_repository().add_user(&*tx, new_user).await.unwrap();
        tx.commit().await.unwrap();
        user.id
    }

    /// An account with one folder per path. Returns the ids of both.
    async fn make_account(svc: &Arc<RepositoryService>, user_id: u64, host: &str, paths: &[&str]) -> (u64, Vec<u64>) {
        let tx = svc.repository().begin().await.unwrap();
        let account = NewAccount {
            user_id,
            display_name: host.to_string(),
            email_address: EmailAddress::new(format!("user@{host}")).unwrap(),
            server: ImapServerConfig {
                host: host.to_string(),
                port: 993,
                tls: TlsMode::Tls,
            },
            username: format!("user@{host}"),
            credentials: Ciphertext::from_raw(vec![0u8; 28]),
            token: AccountToken::generate(),
        };
        let account_id = svc.account_repository().insert(&*tx, account).await.unwrap().id;
        let rows = paths.iter().map(|path| NewFolderRow {
            token: FolderToken::generate(),
            account_id,
            path: (*path).to_string(),
            display_name: None,
            special_use: None,
            idle_enabled: false,
            uidvalidity: None,
        });
        let folders = svc.folder_repository().create_many(&*tx, account_id, rows.collect()).await.unwrap();
        tx.commit().await.unwrap();
        (account_id, folders.iter().map(|folder| folder.id).collect())
    }

    fn row(folder_id: u64, uidvalidity: u32, uid: u32) -> NewUnreadableMessageRow {
        NewUnreadableMessageRow {
            folder_id,
            uidvalidity,
            uid,
            attempts: 1,
            next_try_at: DateTime::UNIX_EPOCH,
            last_error: "refused".into(),
        }
    }

    #[tokio::test]
    async fn recording_the_same_message_again_updates_it() {
        let svc = setup().await;
        let user_id = make_user(&svc).await;
        let (_, folders) = make_account(&svc, user_id, "a.com", &["INBOX"]).await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.unreadable_message_repository();

        // The highest values IMAP allows must survive the round trip.
        let first = repo.upsert(&*tx, row(folders[0], u32::MAX, u32::MAX)).await.unwrap();
        assert_eq!((first.version, first.attempts), (1, 1));

        let later = DateTime::UNIX_EPOCH + Duration::hours(2);
        let again = NewUnreadableMessageRow {
            attempts: 2,
            next_try_at: later,
            last_error: "closed".into(),
            ..row(folders[0], u32::MAX, u32::MAX)
        };
        repo.upsert(&*tx, again).await.unwrap();

        let record = repo.find(&*tx, folders[0], u32::MAX, u32::MAX).await.unwrap().unwrap();
        assert_eq!((record.id, record.version), (first.id, 2));
        assert_eq!((record.folder_id, record.uidvalidity, record.uid), (folders[0], u32::MAX, u32::MAX));
        assert_eq!((record.attempts, record.next_try_at, record.last_error.as_str()), (2, later, "closed"));
        assert_eq!(repo.list_for_folder(&*tx, folders[0]).await.unwrap(), [record]);
    }

    #[tokio::test]
    async fn records_differ_by_folder_uidvalidity_and_uid() {
        let svc = setup().await;
        let user_id = make_user(&svc).await;
        let (_, folders) = make_account(&svc, user_id, "a.com", &["INBOX", "Sent"]).await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.unreadable_message_repository();
        let keys = [(folders[0], 1, 5), (folders[0], 1, 6), (folders[0], 2, 5), (folders[1], 1, 5)];
        for (folder_id, uidvalidity, uid) in keys {
            repo.upsert(&*tx, row(folder_id, uidvalidity, uid)).await.unwrap();
        }

        repo.delete(&*tx, folders[0], 1, 5).await.unwrap();

        for (folder_id, uidvalidity, uid) in keys {
            let found = repo.find(&*tx, folder_id, uidvalidity, uid).await.unwrap().is_some();
            assert_eq!(found, (folder_id, uidvalidity, uid) != keys[0]);
        }
    }

    #[tokio::test]
    async fn only_the_folders_outdated_records_are_deleted() {
        let svc = setup().await;
        let user_id = make_user(&svc).await;
        let (_, folders) = make_account(&svc, user_id, "a.com", &["INBOX", "Sent"]).await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.unreadable_message_repository();
        for (folder_id, uidvalidity) in [(folders[0], 1), (folders[0], 2), (folders[1], 1)] {
            repo.upsert(&*tx, row(folder_id, uidvalidity, 5)).await.unwrap();
        }

        assert_eq!(repo.delete_outdated(&*tx, folders[0], 2).await.unwrap(), 1);

        assert!(repo.find(&*tx, folders[0], 1, 5).await.unwrap().is_none());
        assert!(repo.find(&*tx, folders[0], 2, 5).await.unwrap().is_some());
        assert!(repo.find(&*tx, folders[1], 1, 5).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn records_are_counted_per_account() {
        let svc = setup().await;
        let user_id = make_user(&svc).await;
        let (a, a_folders) = make_account(&svc, user_id, "a.com", &["INBOX", "Sent"]).await;
        let (b, b_folders) = make_account(&svc, user_id, "b.com", &["INBOX"]).await;
        let (c, _) = make_account(&svc, user_id, "c.com", &["INBOX"]).await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.unreadable_message_repository();
        for (folder_id, uid) in [(a_folders[0], 1), (a_folders[0], 2), (a_folders[1], 1), (b_folders[0], 1)] {
            repo.upsert(&*tx, row(folder_id, 1, uid)).await.unwrap();
        }

        assert_eq!(repo.count_by_account(&*tx, &[a, c]).await.unwrap(), [(a, 3)].into());
        assert_eq!(repo.count_by_account(&*tx, &[a, b]).await.unwrap(), [(a, 3), (b, 1)].into());
        assert!(repo.count_by_account(&*tx, &[]).await.unwrap().is_empty());
    }

    /// They aren't tried again, so they would be counted forever.
    #[tokio::test]
    async fn records_of_disabled_folders_are_not_counted() {
        let svc = setup().await;
        let user_id = make_user(&svc).await;
        let (a, a_folders) = make_account(&svc, user_id, "a.com", &["INBOX", "Sent"]).await;
        let (b, b_folders) = make_account(&svc, user_id, "b.com", &["INBOX"]).await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.unreadable_message_repository();
        for (folder_id, uid) in [(a_folders[0], 1), (a_folders[1], 1), (a_folders[1], 2), (b_folders[0], 1)] {
            repo.upsert(&*tx, row(folder_id, 1, uid)).await.unwrap();
        }

        for folder_id in [a_folders[1], b_folders[0]] {
            svc.folder_repository().update_enabled(&*tx, folder_id, false).await.unwrap();
        }
        assert_eq!(repo.count_by_account(&*tx, &[a, b]).await.unwrap(), [(a, 1)].into());

        // The records are kept for when the folder is enabled again.
        svc.folder_repository().update_enabled(&*tx, a_folders[1], true).await.unwrap();
        assert_eq!(repo.count_by_account(&*tx, &[a, b]).await.unwrap(), [(a, 3)].into());
    }

    #[tokio::test]
    async fn records_go_with_their_folder() {
        let svc = setup().await;
        let user_id = make_user(&svc).await;
        let (_, folders) = make_account(&svc, user_id, "a.com", &["INBOX", "Sent"]).await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.unreadable_message_repository();
        for folder_id in &folders {
            repo.upsert(&*tx, row(*folder_id, 1, 5)).await.unwrap();
        }

        svc.folder_repository().delete_by_id(&*tx, folders[0]).await.unwrap();

        assert_eq!(repo.list_for_folder(&*tx, folders[0]).await.unwrap(), []);
        assert_eq!(repo.list_for_folder(&*tx, folders[1]).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn records_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
        let next_try_at = Utc::now() + Duration::hours(1);

        let svc = create_repository_service(open_database(&url).await.unwrap()).await.unwrap();
        let user_id = make_user(&svc).await;
        let (_, folders) = make_account(&svc, user_id, "a.com", &["INBOX"]).await;
        let tx = svc.repository().begin().await.unwrap();
        let new = NewUnreadableMessageRow {
            next_try_at,
            ..row(folders[0], 1, 5)
        };
        let recorded = svc.unreadable_message_repository().upsert(&*tx, new).await.unwrap();
        tx.commit().await.unwrap();
        svc.repository().close().await.unwrap();

        let svc = create_repository_service(open_database(&url).await.unwrap()).await.unwrap();
        let tx = svc.repository().begin().await.unwrap();
        let records = svc.unreadable_message_repository().list_for_folder(&*tx, folders[0]).await.unwrap();
        assert_eq!(records, [recorded]);
        assert_eq!(records[0].next_try_at, next_try_at);
    }
}

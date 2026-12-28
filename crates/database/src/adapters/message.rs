use chrono::Utc;
use mk_core::{
    Error,
    account::AccountId,
    folder::FolderId,
    message::{Message, MessageId, MessageRepository, MessageToken, NewMessageRow},
    repository::Transaction,
    types::{ContentHash, EmailAddress},
};
use sea_orm::{
    ActiveModelTrait,
    ActiveValue::Set,
    ColumnTrait, EntityTrait, ExprTrait, Order, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait,
    sea_query::{Expr, NullOrdering},
};

use crate::{
    entities::{accounts, message_locations, messages, prelude},
    error::handle_dberr,
    transaction::TransactionImpl,
};

impl From<messages::Model> for Message {
    fn from(model: messages::Model) -> Self {
        let token = MessageToken::new(model.id as u64);
        let content_hash = ContentHash::from_hex(&model.content_hash).expect("database content_hash should be 64-char hex");
        let from_address = EmailAddress::new(model.from_address).expect("database from_address should be valid");
        Self {
            id: model.id as u64,
            version: model.version as u64,
            token,
            account_id: model.account_id as u64,
            rfc822_message_id: model.rfc822_message_id,
            content_hash,
            subject: model.subject,
            from_address,
            from_name: model.from_name,
            to_addresses: serde_json::from_value(model.to_addresses).expect("database to_addresses JSON should be valid"),
            cc_addresses: serde_json::from_value(model.cc_addresses).expect("database cc_addresses JSON should be valid"),
            bcc_addresses: serde_json::from_value(model.bcc_addresses).expect("database bcc_addresses JSON should be valid"),
            reply_to_addresses: serde_json::from_value(model.reply_to_addresses).expect("database reply_to_addresses JSON should be valid"),
            sent_date: model.sent_date.map(|d| d.with_timezone(&Utc)),
            in_reply_to: model.in_reply_to,
            references: serde_json::from_value(model.references).expect("database references JSON should be valid"),
            snippet: model.snippet,
            size_bytes: model.size_bytes,
            has_attachments: model.has_attachments,
            attachment_count: model.attachment_count,
            created_at: model.created_at.with_timezone(&Utc),
            updated_at: model.updated_at.with_timezone(&Utc),
        }
    }
}

pub(crate) struct MessageRepositoryAdapter;

impl MessageRepositoryAdapter {
    pub(crate) fn new() -> Self {
        Self
    }
}

#[async_trait::async_trait]
impl MessageRepository for MessageRepositoryAdapter {
    async fn find_by_account_and_content_hash(
        &self,
        transaction: &dyn Transaction,
        account_id: AccountId,
        content_hash: ContentHash,
    ) -> Result<Option<Message>, Error> {
        if account_id == 0 {
            return Err(Error::InvalidId(account_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        Ok(prelude::Messages::find()
            .filter(messages::Column::AccountId.eq(account_id as i64))
            .filter(messages::Column::ContentHash.eq(content_hash.as_hex()))
            .one(transaction)
            .await
            .map_err(handle_dberr)?
            .map(Into::into))
    }

    async fn create(&self, transaction: &dyn Transaction, new: NewMessageRow) -> Result<Message, Error> {
        if new.account_id == 0 {
            return Err(Error::InvalidId(new.account_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();

        let to_addresses = serde_json::to_value(&new.to_addresses).map_err(|e| Error::Infrastructure(e.to_string()))?;
        let cc_addresses = serde_json::to_value(&new.cc_addresses).map_err(|e| Error::Infrastructure(e.to_string()))?;
        let bcc_addresses = serde_json::to_value(&new.bcc_addresses).map_err(|e| Error::Infrastructure(e.to_string()))?;
        let reply_to_addresses = serde_json::to_value(&new.reply_to_addresses).map_err(|e| Error::Infrastructure(e.to_string()))?;
        let references = serde_json::to_value(&new.references).map_err(|e| Error::Infrastructure(e.to_string()))?;

        let model = messages::ActiveModel {
            id: Set(new.token.id() as i64),
            version: Set(0),
            token: Set(new.token.to_string()),
            account_id: Set(new.account_id as i64),
            rfc822_message_id: Set(new.rfc822_message_id),
            content_hash: Set(new.content_hash.as_hex()),
            subject: Set(new.subject),
            from_address: Set(new.from_address.into_inner()),
            from_name: Set(new.from_name),
            to_addresses: Set(to_addresses),
            cc_addresses: Set(cc_addresses),
            bcc_addresses: Set(bcc_addresses),
            reply_to_addresses: Set(reply_to_addresses),
            sent_date: Set(new.sent_date.map(Into::into)),
            in_reply_to: Set(new.in_reply_to),
            references: Set(references),
            snippet: Set(new.snippet),
            size_bytes: Set(new.size_bytes),
            has_attachments: Set(new.has_attachments),
            attachment_count: Set(new.attachment_count),
            indexed: Set(false),
            created_at: Set(now.into()),
            updated_at: Set(now.into()),
        };
        let saved = model.insert(transaction).await.map_err(handle_dberr)?;
        Ok(saved.into())
    }

    async fn find_by_id_for_account(&self, transaction: &dyn Transaction, account_id: AccountId, message_id: MessageId) -> Result<Option<Message>, Error> {
        if account_id == 0 {
            return Err(Error::InvalidId(account_id));
        }
        if message_id == 0 {
            return Err(Error::InvalidId(message_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        Ok(prelude::Messages::find_by_id(message_id as i64)
            .filter(messages::Column::AccountId.eq(account_id as i64))
            .one(transaction)
            .await
            .map_err(handle_dberr)?
            .map(Into::into))
    }

    async fn list_for_account(&self, transaction: &dyn Transaction, account_id: AccountId, limit: u32, offset: u32) -> Result<Vec<Message>, Error> {
        if account_id == 0 {
            return Err(Error::InvalidId(account_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let rows = prelude::Messages::find()
            .filter(messages::Column::AccountId.eq(account_id as i64))
            // Newest sent first. sent_date is nullable; place NULLs last
            // explicitly so behavior matches across Postgres (defaults NULLs
            // first on DESC), MySQL, and SQLite. Id DESC is a stable tie-break.
            .order_by_with_nulls(messages::Column::SentDate, Order::Desc, NullOrdering::Last)
            .order_by_desc(messages::Column::Id)
            .limit(u64::from(limit))
            .offset(u64::from(offset))
            .all(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn list_oldest_content_hashes(&self, transaction: &dyn Transaction, account_id: AccountId, limit: u32) -> Result<Vec<ContentHash>, Error> {
        if account_id == 0 {
            return Err(Error::InvalidId(account_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        // No tie-break by ID: the index on account and sent date serves this
        // order without sorting.
        let hashes: Vec<String> = prelude::Messages::find()
            .select_only()
            .column(messages::Column::ContentHash)
            .filter(messages::Column::AccountId.eq(account_id as i64))
            .order_by_with_nulls(messages::Column::SentDate, Order::Asc, NullOrdering::Last)
            .limit(u64::from(limit))
            .into_tuple()
            .all(transaction)
            .await
            .map_err(handle_dberr)?;
        hashes.iter().map(ContentHash::from_hex).collect()
    }

    async fn list_by_ids_for_user(&self, transaction: &dyn Transaction, user_id: mk_core::user::UserId, ids: &[MessageId]) -> Result<Vec<Message>, Error> {
        if user_id == 0 {
            return Err(Error::InvalidId(user_id));
        }
        // Guard the empty IN () — return early rather than emit invalid SQL.
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let id_list: Vec<i64> = ids.iter().map(|id| *id as i64).collect();

        // Ownership scope as a portable subquery: messages whose account is one
        // of the user's accounts. No raw SQL, no entity Relation needed — works
        // across Postgres/MySQL/SQLite.
        let owned_accounts = prelude::Accounts::find()
            .select_only()
            .column(accounts::Column::Id)
            .filter(accounts::Column::UserId.eq(user_id as i64))
            .into_query();

        let rows = prelude::Messages::find()
            .filter(messages::Column::Id.is_in(id_list))
            .filter(messages::Column::AccountId.in_subquery(owned_accounts))
            .all(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn find_by_id_for_user(
        &self,
        transaction: &dyn Transaction,
        user_id: mk_core::user::UserId,
        message_id: MessageId,
    ) -> Result<Option<Message>, Error> {
        if user_id == 0 {
            return Err(Error::InvalidId(user_id));
        }
        if message_id == 0 {
            return Err(Error::InvalidId(message_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        // Ownership scope as a portable subquery: the message's account must be
        // one of the user's accounts. No raw SQL — works on PG/MySQL/SQLite.
        let owned_accounts = prelude::Accounts::find()
            .select_only()
            .column(accounts::Column::Id)
            .filter(accounts::Column::UserId.eq(user_id as i64))
            .into_query();

        Ok(prelude::Messages::find_by_id(message_id as i64)
            .filter(messages::Column::AccountId.in_subquery(owned_accounts))
            .one(transaction)
            .await
            .map_err(handle_dberr)?
            .map(Into::into))
    }

    async fn list_and_count_by_folders_for_user(
        &self,
        transaction: &dyn Transaction,
        user_id: mk_core::user::UserId,
        include_groups: &[Vec<FolderId>],
        exclude: &[FolderId],
        limit: u32,
        offset: u32,
    ) -> Result<(u64, Vec<Message>), Error> {
        if user_id == 0 {
            return Err(Error::InvalidId(user_id));
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        // Ownership scope: the user's accounts (portable subquery, no raw SQL).
        let owned_accounts = prelude::Accounts::find()
            .select_only()
            .column(accounts::Column::Id)
            .filter(accounts::Column::UserId.eq(user_id as i64))
            .into_query();
        let mut query = prelude::Messages::find().filter(messages::Column::AccountId.in_subquery(owned_accounts));

        // Each required folder group: the message must have a location in at
        // least one of the group's folders.
        for group in include_groups {
            let group_ids: Vec<i64> = group.iter().map(|id| *id as i64).collect();
            let sub = prelude::MessageLocations::find()
                .select_only()
                .column(message_locations::Column::MessageId)
                .filter(message_locations::Column::FolderId.is_in(group_ids))
                .into_query();
            query = query.filter(messages::Column::Id.in_subquery(sub));
        }

        // Negated folders: the message must have a location in none of them.
        if !exclude.is_empty() {
            let exclude_ids: Vec<i64> = exclude.iter().map(|id| *id as i64).collect();
            let sub = prelude::MessageLocations::find()
                .select_only()
                .column(message_locations::Column::MessageId)
                .filter(message_locations::Column::FolderId.is_in(exclude_ids))
                .into_query();
            query = query.filter(messages::Column::Id.not_in_subquery(sub));
        }

        // Exact total (no full-text window), then the requested page — newest
        // first, nulls last, id-desc tie-break, matching `list_for_account`.
        let total = query.clone().count(transaction).await.map_err(handle_dberr)?;
        let rows = query
            .order_by_with_nulls(messages::Column::SentDate, Order::Desc, NullOrdering::Last)
            .order_by_desc(messages::Column::Id)
            .limit(u64::from(limit))
            .offset(u64::from(offset))
            .all(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok((total, rows.into_iter().map(Into::into).collect()))
    }

    async fn list_unindexed(&self, transaction: &dyn Transaction, after: MessageId, limit: u32) -> Result<Vec<Message>, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let rows = prelude::Messages::find()
            .filter(messages::Column::Indexed.eq(false))
            .filter(messages::Column::Id.gt(after as i64))
            // Ascending id order, so that `after` can continue from the last
            // row of the previous call. Message ids are random token-derived
            // values, so this is NOT temporal / oldest-first order; do not read
            // recency into it.
            .order_by_asc(messages::Column::Id)
            .limit(u64::from(limit))
            .all(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn mark_indexed(&self, transaction: &dyn Transaction, ids: &[MessageId]) -> Result<(), Error> {
        if ids.is_empty() {
            return Ok(());
        }
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let id_list: Vec<i64> = ids.iter().map(|id| *id as i64).collect();
        // Bulk UPDATE bypasses the `before_save` hook, so raise `version` here.
        // `updated_at` stays: the message itself didn't change.
        prelude::Messages::update_many()
            .col_expr(messages::Column::Indexed, Expr::value(true))
            .col_expr(messages::Column::Version, Expr::col(messages::Column::Version).add(1))
            .filter(messages::Column::Id.is_in(id_list))
            .exec(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(())
    }

    async fn reset_all_indexed(&self, transaction: &dyn Transaction) -> Result<u64, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        // Unfiltered bulk UPDATE flips every row's watermark back to false so
        // the indexer goes through the entire corpus again. As in
        // `mark_indexed`, it bypasses the `before_save` hook, so raise
        // `version` here and leave `updated_at`.
        let result = prelude::Messages::update_many()
            .col_expr(messages::Column::Indexed, Expr::value(false))
            .col_expr(messages::Column::Version, Expr::col(messages::Column::Version).add(1))
            .exec(transaction)
            .await
            .map_err(handle_dberr)?;
        Ok(result.rows_affected)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use mk_core::{
        Error, RepositoryError,
        account::{AccountToken, NewAccount},
        crypto::Ciphertext,
        imap::{ImapServerConfig, TlsMode},
        message::{MessageToken, NamedAddress, NewMessageRow},
        repository::RepositoryService,
        types::{ContentHash, EmailAddress},
        user::NewUser,
    };
    use sea_orm::Database;

    use crate::create_repository_service;

    async fn setup() -> Arc<RepositoryService> {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        create_repository_service(db).await.unwrap()
    }

    async fn make_user(svc: &Arc<RepositoryService>, username: &str, email: &str) -> u64 {
        let tx = svc.repository().begin().await.unwrap();
        let new_user = NewUser::new(username, "hash", email, HashSet::new(), "Test", false).unwrap();
        let user = svc.user_repository().add_user(&*tx, new_user).await.unwrap();
        tx.commit().await.unwrap();
        user.id
    }

    async fn make_account(svc: &Arc<RepositoryService>, user_id: u64, host: &str) -> u64 {
        let tx = svc.repository().begin().await.unwrap();
        let token = AccountToken::generate();
        let na = NewAccount {
            user_id,
            display_name: format!("{host} Account"),
            email_address: EmailAddress::new(format!("user@{host}")).unwrap(),
            server: ImapServerConfig {
                host: host.to_string(),
                port: 993,
                tls: TlsMode::Tls,
            },
            username: format!("user@{host}"),
            credentials: Ciphertext::from_raw(vec![0u8; 28]),
            token,
        };
        let acct = svc.account_repository().insert(&*tx, na).await.unwrap();
        tx.commit().await.unwrap();
        acct.id
    }

    fn new_row(account_id: u64, rfc822_id: &str) -> NewMessageRow {
        NewMessageRow {
            token: MessageToken::generate(),
            account_id,
            rfc822_message_id: rfc822_id.to_string(),
            // Derive the hash from the (unique) id so distinct rows get
            // distinct content hashes — identity is now (account_id,
            // content_hash).
            content_hash: ContentHash::compute(rfc822_id.as_bytes()),
            subject: Some("Hello".into()),
            from_address: EmailAddress::new("alice@example.com").unwrap(),
            from_name: Some("Alice".into()),
            to_addresses: vec![NamedAddress {
                address: EmailAddress::new("bob@example.com").unwrap(),
                name: Some("Bob".into()),
            }],
            cc_addresses: vec![],
            bcc_addresses: vec![],
            reply_to_addresses: vec![],
            sent_date: None,
            in_reply_to: None,
            references: vec!["<a@x.com>".into(), "<b@x.com>".into()],
            snippet: "preview".into(),
            size_bytes: 1024,
            has_attachments: false,
            attachment_count: 0,
        }
    }

    #[tokio::test]
    async fn create_and_find_by_account_and_content_hash() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        let row = new_row(account_id, "<msg-1@example.com>");
        let inserted = svc.message_repository().create(&*tx, row).await.unwrap();
        assert_eq!(inserted.account_id, account_id);
        assert_eq!(inserted.rfc822_message_id, "<msg-1@example.com>");
        assert_eq!(inserted.to_addresses.len(), 1);
        assert_eq!(inserted.to_addresses[0].name.as_deref(), Some("Bob"));
        assert_eq!(inserted.references, vec!["<a@x.com>".to_string(), "<b@x.com>".to_string()]);
        assert_eq!(inserted.version, 1);

        let found = svc
            .message_repository()
            .find_by_account_and_content_hash(&*tx, account_id, ContentHash::compute(b"<msg-1@example.com>"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(found.id, inserted.id);
        assert_eq!(found.snippet, "preview");
    }

    #[tokio::test]
    async fn unique_account_content_hash_constraint() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        // Two rows with identical content (new_row derives the hash from the
        // id).
        let row = new_row(account_id, "<dup@example.com>");
        svc.message_repository().create(&*tx, row).await.unwrap();

        let row2 = new_row(account_id, "<dup@example.com>");
        let result = svc.message_repository().create(&*tx, row2).await;
        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Constraint(_)))));
    }

    #[tokio::test]
    async fn oldest_content_hashes_are_ordered_by_sent_date_with_nulls_last() {
        use chrono::{Duration, TimeZone, Utc};

        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let other_id = make_account(&svc, user_id, "example.org").await;
        let tx = svc.repository().begin().await.unwrap();
        let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        for (account_id, name, day) in [
            (account_id, "undated", None),
            (account_id, "third", Some(3)),
            (account_id, "first", Some(1)),
            (other_id, "other", Some(0)),
            (account_id, "second", Some(2)),
        ] {
            let row = NewMessageRow {
                sent_date: day.map(|day| base + Duration::days(day)),
                ..new_row(account_id, name)
            };
            svc.message_repository().create(&*tx, row).await.unwrap();
        }

        for limit in [1, 3, 20] {
            let hashes = svc.message_repository().list_oldest_content_hashes(&*tx, account_id, limit).await.unwrap();
            let expected = ["first", "second", "third", "undated"].map(|name| ContentHash::compute(name.as_bytes()));
            assert_eq!(hashes, expected[..expected.len().min(limit as usize)]);
        }
        let result = svc.message_repository().list_oldest_content_hashes(&*tx, 0, 20).await;
        assert!(matches!(result, Err(Error::InvalidId(0))));
    }

    #[tokio::test]
    async fn list_for_account_orders_by_sent_date_desc_nulls_last() {
        use chrono::{Duration, TimeZone, Utc};

        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();

        // Message ids come from the row's MessageToken (not DB auto-increment),
        // so assign them explicitly to make the ordering deterministic. Ids are
        // chosen so that id order does NOT match sent_date order — id ASC would
        // yield [newest, middle_a, middle_b, undated, oldest], which differs
        // from the expected result below, so this test fails against
        // `ORDER BY id ASC`. middle_a and middle_b share a date;
        // middle_b has the higher id, so the Id DESC tie-break must
        // place it first.
        let mut newest = new_row(account_id, "<newest@example.com>");
        newest.token = MessageToken::new(100);
        newest.sent_date = Some(base + Duration::days(3));
        let newest_id = svc.message_repository().create(&*tx, newest).await.unwrap().id;

        let mut middle_a = new_row(account_id, "<middle-a@example.com>");
        middle_a.token = MessageToken::new(200);
        middle_a.sent_date = Some(base + Duration::days(2));
        let middle_low_id = svc.message_repository().create(&*tx, middle_a).await.unwrap().id;

        let mut middle_b = new_row(account_id, "<middle-b@example.com>");
        middle_b.token = MessageToken::new(300);
        middle_b.sent_date = Some(base + Duration::days(2));
        let middle_high_id = svc.message_repository().create(&*tx, middle_b).await.unwrap().id;

        let mut undated = new_row(account_id, "<undated@example.com>");
        undated.token = MessageToken::new(400);
        undated.sent_date = None;
        let undated_id = svc.message_repository().create(&*tx, undated).await.unwrap().id;

        let mut oldest = new_row(account_id, "<oldest@example.com>");
        oldest.token = MessageToken::new(500);
        oldest.sent_date = Some(base + Duration::days(1));
        let oldest_id = svc.message_repository().create(&*tx, oldest).await.unwrap().id;

        // The tie-break check relies on middle_b having the higher id.
        assert!(middle_high_id > middle_low_id);

        // sent_date DESC, NULLS LAST, Id DESC tie-break for the equal (day+2)
        // pair.
        let all = svc.message_repository().list_for_account(&*tx, account_id, 10, 0).await.unwrap();
        let ids: Vec<_> = all.iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![newest_id, middle_high_id, middle_low_id, oldest_id, undated_id]);

        // Pagination applies over the same ordering (offset=1, limit=2),
        // including the tie-break within the equal-date pair.
        let page = svc.message_repository().list_for_account(&*tx, account_id, 2, 1).await.unwrap();
        let page_ids: Vec<_> = page.iter().map(|m| m.id).collect();
        assert_eq!(page_ids, vec![middle_high_id, middle_low_id]);
    }

    #[tokio::test]
    async fn list_unindexed_orders_by_id_asc_and_respects_limit() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        // Insert with explicit ids out of insertion order; list_unindexed must
        // return them in ascending id order, independent of insertion sequence.
        let mut c = new_row(account_id, "<c@example.com>");
        c.token = MessageToken::new(300);
        let c_id = svc.message_repository().create(&*tx, c).await.unwrap().id;

        let mut a = new_row(account_id, "<a@example.com>");
        a.token = MessageToken::new(100);
        let a_id = svc.message_repository().create(&*tx, a).await.unwrap().id;

        let mut b = new_row(account_id, "<b@example.com>");
        b.token = MessageToken::new(200);
        let b_id = svc.message_repository().create(&*tx, b).await.unwrap().id;

        let all = svc.message_repository().list_unindexed(&*tx, 0, 10).await.unwrap();
        let ids: Vec<_> = all.iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![a_id, b_id, c_id]);

        // limit caps the result to the oldest `limit` rows.
        let capped = svc.message_repository().list_unindexed(&*tx, 0, 2).await.unwrap();
        let capped_ids: Vec<_> = capped.iter().map(|m| m.id).collect();
        assert_eq!(capped_ids, vec![a_id, b_id]);
    }

    #[tokio::test]
    async fn list_unindexed_returns_only_ids_after_the_given_one() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();
        for id in [100, 200, 300, 400] {
            let mut row = new_row(account_id, &format!("<{id}@example.com>"));
            row.token = MessageToken::new(id);
            svc.message_repository().create(&*tx, row).await.unwrap();
        }
        svc.message_repository().mark_indexed(&*tx, &[300]).await.unwrap();

        for (after, expected) in [
            (0, vec![100, 200, 400]),
            (99, vec![100, 200, 400]),
            (100, vec![200, 400]),
            (200, vec![400]),
            (400, vec![]),
        ] {
            let rows = svc.message_repository().list_unindexed(&*tx, after, 10).await.unwrap();
            assert_eq!(rows.iter().map(|m| m.id).collect::<Vec<_>>(), expected, "after {after}");
        }
    }

    #[tokio::test]
    async fn mark_indexed_flips_only_targeted_rows_and_noop_on_empty() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        let m1 = svc.message_repository().create(&*tx, new_row(account_id, "<m1@example.com>")).await.unwrap().id;
        let m2 = svc.message_repository().create(&*tx, new_row(account_id, "<m2@example.com>")).await.unwrap().id;
        let m3 = svc.message_repository().create(&*tx, new_row(account_id, "<m3@example.com>")).await.unwrap().id;

        // Empty slice is a no-op: all three still unindexed.
        svc.message_repository().mark_indexed(&*tx, &[]).await.unwrap();
        let mut still: Vec<_> = svc
            .message_repository()
            .list_unindexed(&*tx, 0, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect();
        still.sort_unstable();
        let mut expected = vec![m1, m2, m3];
        expected.sort_unstable();
        assert_eq!(still, expected);

        // Flag m1 and m3 only; m2 remains the sole unindexed row.
        svc.message_repository().mark_indexed(&*tx, &[m1, m3]).await.unwrap();
        let remaining: Vec<_> = svc
            .message_repository()
            .list_unindexed(&*tx, 0, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(remaining, vec![m2]);
    }

    #[tokio::test]
    async fn reset_all_indexed_flips_every_row_back_to_unindexed() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        let m1 = svc.message_repository().create(&*tx, new_row(account_id, "<m1@example.com>")).await.unwrap().id;
        let m2 = svc.message_repository().create(&*tx, new_row(account_id, "<m2@example.com>")).await.unwrap().id;
        let m3 = svc.message_repository().create(&*tx, new_row(account_id, "<m3@example.com>")).await.unwrap().id;

        // Mark two of the three indexed so the reset has a mix to flip back.
        svc.message_repository().mark_indexed(&*tx, &[m1, m2]).await.unwrap();
        let unindexed_before: Vec<_> = svc
            .message_repository()
            .list_unindexed(&*tx, 0, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect();
        assert_eq!(unindexed_before, vec![m3], "only m3 remains unindexed before reset");

        // Reset flips all three rows back to unindexed and reports rows
        // affected.
        let affected = svc.message_repository().reset_all_indexed(&*tx).await.unwrap();
        assert_eq!(affected, 3, "every row is reported affected");

        let mut after: Vec<_> = svc
            .message_repository()
            .list_unindexed(&*tx, 0, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect();
        after.sort_unstable();
        let mut expected = vec![m1, m2, m3];
        expected.sort_unstable();
        assert_eq!(after, expected, "all rows are unindexed again after reset");
    }

    #[tokio::test]
    async fn mark_indexed_raises_version_of_targeted_rows_only() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.message_repository();
        let target = repo.create(&*tx, new_row(account_id, "<target@example.com>")).await.unwrap();
        let other = repo.create(&*tx, new_row(account_id, "<other@example.com>")).await.unwrap();

        repo.mark_indexed(&*tx, &[target.id]).await.unwrap();

        let marked = repo.find_by_id_for_account(&*tx, account_id, target.id).await.unwrap().unwrap();
        assert_eq!(marked.version, target.version + 1);
        assert_eq!(marked.updated_at, target.updated_at);
        let untouched = repo.find_by_id_for_account(&*tx, account_id, other.id).await.unwrap().unwrap();
        assert_eq!(untouched.version, other.version);
    }

    #[tokio::test]
    async fn reset_all_indexed_raises_version_of_every_row() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.message_repository();
        let first = repo.create(&*tx, new_row(account_id, "<first@example.com>")).await.unwrap();
        let second = repo.create(&*tx, new_row(account_id, "<second@example.com>")).await.unwrap();

        repo.reset_all_indexed(&*tx).await.unwrap();

        for before in [first, second] {
            let after = repo.find_by_id_for_account(&*tx, account_id, before.id).await.unwrap().unwrap();
            assert_eq!(after.version, before.version + 1);
            assert_eq!(after.updated_at, before.updated_at);
        }
    }

    #[tokio::test]
    async fn list_by_ids_for_user_returns_only_owned_and_handles_empty() {
        let svc = setup().await;
        let alice = make_user(&svc, "alice", "alice@example.com").await;
        let bob = make_user(&svc, "bob", "bob@example.com").await;
        let alice_acct = make_account(&svc, alice, "alice.example.com").await;
        let bob_acct = make_account(&svc, bob, "bob.example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        let a_msg = svc.message_repository().create(&*tx, new_row(alice_acct, "<a@example.com>")).await.unwrap().id;
        let b_msg = svc.message_repository().create(&*tx, new_row(bob_acct, "<b@example.com>")).await.unwrap().id;

        // Empty ids → empty, no query.
        assert_eq!(
            svc.message_repository().list_by_ids_for_user(&*tx, alice, &[]).await.unwrap(),
            [] as [mk_core::message::Message; 0]
        );

        // Requesting both ids as Alice returns only Alice's message.
        let got = svc.message_repository().list_by_ids_for_user(&*tx, alice, &[a_msg, b_msg]).await.unwrap();
        let ids: Vec<_> = got.iter().map(|m| m.id).collect();
        assert_eq!(ids, vec![a_msg]);

        // Bob sees only his own even when Alice's id is requested.
        let got_bob = svc.message_repository().list_by_ids_for_user(&*tx, bob, &[a_msg, b_msg]).await.unwrap();
        let ids_bob: Vec<_> = got_bob.iter().map(|m| m.id).collect();
        assert_eq!(ids_bob, vec![b_msg]);
    }

    #[tokio::test]
    async fn find_by_id_for_user_scopes_to_owner() {
        let svc = setup().await;
        let alice = make_user(&svc, "alice", "alice@example.com").await;
        let bob = make_user(&svc, "bob", "bob@example.com").await;
        let alice_acct = make_account(&svc, alice, "alice.example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        let a_msg = svc.message_repository().create(&*tx, new_row(alice_acct, "<a@example.com>")).await.unwrap().id;

        // Owner sees it.
        let got = svc.message_repository().find_by_id_for_user(&*tx, alice, a_msg).await.unwrap();
        assert_eq!(got.map(|m| m.id), Some(a_msg));

        // Foreign user does not.
        let none = svc.message_repository().find_by_id_for_user(&*tx, bob, a_msg).await.unwrap();
        assert!(none.is_none());

        // Unknown id is None.
        let missing = svc.message_repository().find_by_id_for_user(&*tx, alice, 9_999_999).await.unwrap();
        assert!(missing.is_none());
    }

    #[tokio::test]
    async fn cascade_on_account_delete_removes_messages() {
        let svc = setup().await;
        let user_id = make_user(&svc, "alice", "alice@example.com").await;
        let account_id = make_account(&svc, user_id, "example.com").await;
        let tx = svc.repository().begin().await.unwrap();

        let row = new_row(account_id, "<msg@example.com>");
        let inserted = svc.message_repository().create(&*tx, row).await.unwrap();

        let account = svc.account_repository().find_by_id_for_user(&*tx, user_id, account_id).await.unwrap().unwrap();
        svc.account_repository().delete(&*tx, account).await.unwrap();

        let after = svc.message_repository().find_by_id_for_account(&*tx, account_id, inserted.id).await.unwrap();
        assert!(after.is_none(), "FK cascade should have deleted the message row");
    }
}

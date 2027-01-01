//! Queries for checking storage against the database.
//!
//! They read only the columns they need, each on its own, because a row can
//! hold anything after a disk error, and SQLite accepts any value in any
//! column. Reading a whole entity would fail or panic.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use mk_core::{
    Error,
    account::{AccountId, AccountToken},
    crypto::Ciphertext,
    ingest::ParseMessageJob,
    jobs::{Enqueueable, JobId},
    repository::Transaction,
    storage::{
        AttachmentDetails, ExpectedAccount, ExpectedAccounts, ExpectedFileRepository, HashPage, HashPosition, MessageDetails, QueuedMessage, QueuedPage,
        StoredFileKind,
    },
    types::ContentHash,
};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, DbErr, EntityTrait, ExprTrait, FromQueryResult, QueryFilter, QueryOrder, QueryResult, QuerySelect, Select, TryGetable,
    prelude::{DateTimeWithTimeZone, Json},
    sea_query::Expr,
};

use crate::{
    entities::{accounts, folders, jobs, message_attachments, message_locations, messages, prelude},
    error::handle_dberr,
    transaction::TransactionImpl,
};

/// How many jobs to look up in one statement. Databases limit its parameters.
const JOBS_PER_STATEMENT: usize = 500;

/// A value, or `None` if it's null or can't be read.
fn readable<T: TryGetable>(res: &QueryResult, pre: &str, column: &str) -> Option<T> {
    res.try_get::<Option<T>>(pre, column).ok().flatten()
}

struct AccountRow {
    id: Option<AccountId>,
    display_name: Option<String>,
    email_address: Option<String>,
    credentials: Option<Vec<u8>>,
}

impl FromQueryResult for AccountRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Ok(Self {
            id: readable::<i64>(res, pre, "id").and_then(positive),
            display_name: readable(res, pre, "display_name"),
            email_address: readable(res, pre, "email_address"),
            credentials: readable(res, pre, "credentials"),
        })
    }
}

/// An ID as the domain has it, or `None` if it can't be one.
fn positive(id: i64) -> Option<u64> {
    u64::try_from(id).ok().filter(|id| *id > 0)
}

/// A hash, or `None` if it isn't exactly as MailKeep writes it. Parsing also
/// accepts uppercase and `+a`, but no file or query would match the value.
fn stored_hash(text: &str) -> Option<ContentHash> {
    ContentHash::from_hex(text).ok().filter(|hash| hash.as_hex() == text)
}

/// A hash and the number of rows that have it.
struct HashRow {
    text: Option<String>,
    row_count: i64,
}

impl FromQueryResult for HashRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Ok(Self {
            text: readable(res, pre, "content_hash"),
            row_count: res.try_get(pre, "row_count")?,
        })
    }
}

struct JobRow {
    id: JobId,
    /// Null if it isn't valid JSON.
    payload: Json,
}

impl JobRow {
    fn select() -> Select<jobs::Entity> {
        prelude::Jobs::find()
            .select_only()
            .columns([jobs::Column::Id, jobs::Column::Payload])
            .filter(jobs::Column::JobType.eq(ParseMessageJob::JOB_TYPE))
    }

    // One by one, unlike `ParseMessageJob`, which needs them all.

    fn account_id(&self) -> Option<AccountId> {
        self.payload.get("account_id")?.as_i64().and_then(positive)
    }

    fn hash(&self) -> Option<ContentHash> {
        stored_hash(self.payload.get("content_hash")?.as_str()?)
    }

    fn folder_id(&self) -> Option<i64> {
        self.payload.get("folder_id")?.as_i64()
    }

    fn received(&self) -> Option<DateTime<Utc>> {
        self.payload.get("internal_date")?.as_str()?.parse().ok()
    }
}

impl FromQueryResult for JobRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Ok(Self {
            id: res.try_get(pre, "id")?,
            payload: readable(res, pre, "payload").unwrap_or_default(),
        })
    }
}

struct MessageRow {
    id: Option<i64>,
    hash: Option<ContentHash>,
    sender: Option<String>,
    subject: Option<String>,
}

impl MessageRow {
    fn select() -> Select<messages::Entity> {
        prelude::Messages::find().select_only().columns([
            messages::Column::Id,
            messages::Column::ContentHash,
            messages::Column::FromAddress,
            messages::Column::Subject,
        ])
    }
}

impl FromQueryResult for MessageRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Ok(Self {
            id: readable(res, pre, "id"),
            hash: readable::<String>(res, pre, "content_hash").and_then(|text| stored_hash(&text)),
            sender: readable(res, pre, "from_address"),
            subject: readable(res, pre, "subject"),
        })
    }
}

struct LocationRow {
    folder_id: Option<i64>,
    received: Option<DateTime<Utc>>,
}

impl FromQueryResult for LocationRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Ok(Self {
            folder_id: readable(res, pre, "folder_id"),
            received: readable::<DateTimeWithTimeZone>(res, pre, "internal_date").map(|time| time.with_timezone(&Utc)),
        })
    }
}

struct FolderRow {
    path: Option<String>,
}

impl FromQueryResult for FolderRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Ok(Self {
            path: readable(res, pre, "path"),
        })
    }
}

struct AttachmentRow {
    message_id: Option<i64>,
    file_name: Option<String>,
}

impl FromQueryResult for AttachmentRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Ok(Self {
            message_id: readable(res, pre, "message_id"),
            file_name: readable(res, pre, "filename"),
        })
    }
}

pub(crate) struct ExpectedFileRepositoryAdapter;

impl ExpectedFileRepositoryAdapter {
    pub(crate) fn new() -> Self {
        Self
    }
}

/// One page of the hashes of an account's rows, with the number of rows that
/// have each.
///
/// Ordered by the hash and not by the ID, because both tables have an index on
/// account and hash, which answers this without reading the rows.
fn select_hashes<E: EntityTrait>(account: E::Column, hash: E::Column, account_id: AccountId, from: HashPosition, limit: u32) -> Select<E> {
    let mut query = E::find()
        .select_only()
        .column(hash)
        .column_as(hash.count(), "row_count")
        .filter(account.eq(account_id as i64));
    if let Some(after) = from.after {
        query = query.filter(hash.gt(after));
    }
    query.group_by(hash).order_by_asc(hash).offset(from.skip).limit(u64::from(limit))
}

/// The paths of those of the folders that belong to the account.
async fn folder_paths(db: &DatabaseTransaction, account_id: AccountId, folder_ids: BTreeSet<i64>) -> Result<Vec<String>, Error> {
    if folder_ids.is_empty() {
        return Ok(vec![]);
    }
    let rows = prelude::Folders::find()
        .select_only()
        .column(folders::Column::Path)
        .filter(folders::Column::AccountId.eq(account_id as i64))
        .filter(folders::Column::Id.is_in(folder_ids))
        .into_model::<FolderRow>()
        .all(db)
        .await
        .map_err(handle_dberr)?;
    let mut paths: Vec<String> = rows.into_iter().filter_map(|row| row.path).collect();
    paths.sort_by_cached_key(|path| (!path.eq_ignore_ascii_case("INBOX"), path.clone()));
    Ok(paths)
}

async fn recorded_details(db: &DatabaseTransaction, account_id: AccountId, message: MessageRow) -> Result<MessageDetails, Error> {
    let locations = match message.id {
        Some(message_id) => prelude::MessageLocations::find()
            .select_only()
            .columns([message_locations::Column::FolderId, message_locations::Column::InternalDate])
            .filter(message_locations::Column::MessageId.eq(message_id))
            .into_model::<LocationRow>()
            .all(db)
            .await
            .map_err(handle_dberr)?,
        None => vec![],
    };
    Ok(MessageDetails {
        in_no_folder: message.id.is_some() && locations.is_empty(),
        received: locations.iter().filter_map(|location| location.received).min(),
        folders: folder_paths(db, account_id, locations.iter().filter_map(|location| location.folder_id).collect()).await?,
        sender: message.sender,
        subject: message.subject,
    })
}

/// What those of the jobs that name the message say about it.
async fn queued_details(db: &DatabaseTransaction, account_id: AccountId, hash: &ContentHash, job_ids: &[JobId]) -> Result<Option<MessageDetails>, Error> {
    let mut found = false;
    let mut received = None;
    let mut folder_ids = BTreeSet::new();
    for job_ids in job_ids.chunks(JOBS_PER_STATEMENT) {
        let rows = JobRow::select()
            .filter(jobs::Column::Id.is_in(job_ids.iter().copied()))
            .into_model::<JobRow>()
            .all(db)
            .await
            .map_err(handle_dberr)?;
        for job in rows {
            if job.account_id() == Some(account_id) && job.hash().as_ref() == Some(hash) {
                found = true;
                received = received.into_iter().chain(job.received()).min();
                folder_ids.extend(job.folder_id());
            }
        }
    }
    if !found {
        return Ok(None);
    }
    Ok(Some(MessageDetails {
        received,
        folders: folder_paths(db, account_id, folder_ids).await?,
        in_no_folder: false,
        sender: None,
        subject: None,
    }))
}

#[async_trait::async_trait]
impl ExpectedFileRepository for ExpectedFileRepositoryAdapter {
    async fn list_accounts(&self, transaction: &dyn Transaction) -> Result<ExpectedAccounts, Error> {
        let db = TransactionImpl::get_db_transaction(transaction)?;
        let rows = prelude::Accounts::find()
            .select_only()
            .columns([
                accounts::Column::Id,
                accounts::Column::DisplayName,
                accounts::Column::EmailAddress,
                accounts::Column::Credentials,
            ])
            .order_by_asc(accounts::Column::Id)
            .into_model::<AccountRow>()
            .all(db)
            .await
            .map_err(handle_dberr)?;

        let mut result = ExpectedAccounts::default();
        for row in rows {
            let Some(id) = row.id else {
                result.unreadable += 1;
                continue;
            };
            result.accounts.push(ExpectedAccount {
                id,
                token: AccountToken::new(id),
                display_name: row.display_name,
                email_address: row.email_address,
                credentials: row.credentials.map(Ciphertext::from_raw),
            });
        }
        Ok(result)
    }

    async fn list_hashes(
        &self,
        transaction: &dyn Transaction,
        account_id: AccountId,
        kind: StoredFileKind,
        from: HashPosition,
        limit: u32,
    ) -> Result<HashPage, Error> {
        if account_id == 0 {
            return Err(Error::InvalidId(account_id));
        }
        if limit == 0 {
            return Err(Error::InvalidPageSize(0));
        }
        let db = TransactionImpl::get_db_transaction(transaction)?;

        let mut position = from.clone();
        let rows = match kind {
            StoredFileKind::Message => {
                select_hashes::<messages::Entity>(messages::Column::AccountId, messages::Column::ContentHash, account_id, from, limit)
                    .into_model::<HashRow>()
                    .all(db)
                    .await
            }
            StoredFileKind::Attachment => {
                let (account, hash) = (message_attachments::Column::AccountId, message_attachments::Column::ContentHash);
                select_hashes::<message_attachments::Entity>(account, hash, account_id, from, limit)
                    .into_model::<HashRow>()
                    .all(db)
                    .await
            }
        }
        .map_err(handle_dberr)?;

        let is_last = rows.len() < limit as usize;
        let mut page = HashPage::default();
        for row in rows {
            match row.text.as_deref().and_then(stored_hash) {
                Some(hash) => page.hashes.push(hash),
                None => page.unreadable += row.row_count as u64,
            }
            match row.text {
                Some(text) => position = HashPosition { after: Some(text), skip: 0 },
                None => position.skip += 1,
            }
        }
        page.next = (!is_last).then_some(position);
        Ok(page)
    }

    async fn list_queued(&self, transaction: &dyn Transaction, after: Option<JobId>, limit: u32) -> Result<QueuedPage, Error> {
        if limit == 0 {
            return Err(Error::InvalidPageSize(0));
        }
        let db = TransactionImpl::get_db_transaction(transaction)?;

        // As in `list_by_type`, this walks the primary key.
        let mut query = JobRow::select();
        if let Some(after) = after {
            query = query.filter(jobs::Column::Id.gt(after));
        }
        let rows = query
            .order_by_asc(jobs::Column::Id)
            .limit(u64::from(limit))
            .into_model::<JobRow>()
            .all(db)
            .await
            .map_err(handle_dberr)?;

        let mut page = QueuedPage::default();
        if rows.len() == limit as usize {
            page.next = rows.last().map(|job| job.id);
        }
        for job in rows {
            match (job.account_id(), job.hash()) {
                (Some(account_id), Some(hash)) => page.messages.push(QueuedMessage {
                    job_id: job.id,
                    account_id,
                    hash,
                }),
                (account_id, _) => page.unreadable.push(account_id),
            }
        }
        Ok(page)
    }

    async fn find_message(
        &self,
        transaction: &dyn Transaction,
        account_id: AccountId,
        hash: &ContentHash,
        job_ids: &[JobId],
    ) -> Result<Option<MessageDetails>, Error> {
        if account_id == 0 {
            return Err(Error::InvalidId(account_id));
        }
        let db = TransactionImpl::get_db_transaction(transaction)?;
        let message = MessageRow::select()
            .filter(messages::Column::AccountId.eq(account_id as i64))
            .filter(messages::Column::ContentHash.eq(hash.as_hex()))
            .into_model::<MessageRow>()
            .one(db)
            .await
            .map_err(handle_dberr)?;
        match message {
            Some(message) => recorded_details(db, account_id, message).await.map(Some),
            None => queued_details(db, account_id, hash, job_ids).await,
        }
    }

    async fn find_attachment(&self, transaction: &dyn Transaction, account_id: AccountId, hash: &ContentHash) -> Result<Option<AttachmentDetails>, Error> {
        if account_id == 0 {
            return Err(Error::InvalidId(account_id));
        }
        let db = TransactionImpl::get_db_transaction(transaction)?;
        let uses = || {
            prelude::MessageAttachments::find()
                .select_only()
                .filter(message_attachments::Column::AccountId.eq(account_id as i64))
                .filter(message_attachments::Column::ContentHash.eq(hash.as_hex()))
        };

        let first = uses()
            .columns([message_attachments::Column::MessageId, message_attachments::Column::Filename])
            .order_by_asc(message_attachments::Column::CreatedAt)
            .order_by_asc(message_attachments::Column::Id)
            .into_model::<AttachmentRow>()
            .one(db)
            .await
            .map_err(handle_dberr)?;
        let Some(first) = first else {
            return Ok(None);
        };
        // A message can have the same attachment twice.
        let message_count: Option<i64> = uses()
            .expr(Expr::col(message_attachments::Column::MessageId).count_distinct())
            .into_tuple()
            .one(db)
            .await
            .map_err(handle_dberr)?;

        let mut details = AttachmentDetails {
            file_name: first.file_name,
            other_messages: message_count.map_or(0, |count| (count as u64).saturating_sub(1)),
            ..AttachmentDetails::default()
        };
        let message = match first.message_id {
            Some(message_id) => MessageRow::select()
                .filter(messages::Column::Id.eq(message_id))
                .filter(messages::Column::AccountId.eq(account_id as i64))
                .into_model::<MessageRow>()
                .one(db)
                .await
                .map_err(handle_dberr)?,
            None => None,
        };
        if let Some(message) = message {
            details.message_hash = message.hash;
            details.message = recorded_details(db, account_id, message).await?;
        }
        Ok(Some(details))
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use chrono::TimeZone;
    use mk_core::{
        account::NewAccount,
        folder::{FolderId, FolderToken, NewFolderRow},
        imap::{ImapServerConfig, TlsMode},
        jobs::JobRepositoryExt,
        message::{
            MessageAttachmentToken, MessageFlags, MessageId, MessageLocationToken, MessageToken, NewMessageAttachmentRow, NewMessageLocationRow, NewMessageRow,
        },
        repository::RepositoryService,
        types::EmailAddress,
        user::NewUser,
        with_read_only_transaction, with_transaction,
    };
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection};

    use super::*;
    use crate::create_repository_service;

    /// Values that can't be read as text. SQLite sorts the second after all
    /// text.
    const NOT_TEXT: [&str; 2] = ["CAST(x'ff' AS TEXT)", "x'00ff'"];

    fn hash(name: &str) -> ContentHash {
        ContentHash::compute(name.as_bytes())
    }

    fn sorted(names: &[&str]) -> Vec<ContentHash> {
        let mut hashes: Vec<_> = names.iter().map(|name| hash(name)).collect();
        hashes.sort_unstable_by_key(ContentHash::as_hex);
        hashes
    }

    fn day(day: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, day, 14, 22, 0).unwrap()
    }

    struct Fixture {
        db: DatabaseConnection,
        repository_service: Arc<RepositoryService>,
        user_id: u64,
    }

    async fn setup() -> Fixture {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        let repository_service = create_repository_service(db.clone()).await.unwrap();
        let mut fixture = Fixture {
            db,
            repository_service,
            user_id: 0,
        };
        let user = NewUser::new("anna", "hash", "anna@example.com", HashSet::new(), "Anna", false).unwrap();
        fixture.user_id = with_transaction!(fixture, user_repository, |tx| user_repository.add_user(tx, user).await)
            .unwrap()
            .id;
        fixture
    }

    impl Fixture {
        async fn execute(&self, sql: &str) {
            self.db.execute_unprepared(sql).await.unwrap();
        }

        /// Any attempt to write fails from now on.
        async fn forbid_writing(&self) {
            self.execute("PRAGMA query_only = ON").await;
        }

        async fn add_account(&self, id: AccountId) {
            let account = NewAccount {
                user_id: self.user_id,
                display_name: format!("Account {id}"),
                email_address: EmailAddress::new(format!("{id}@example.com")).unwrap(),
                server: ImapServerConfig {
                    host: "example.com".into(),
                    port: 993,
                    tls: TlsMode::Tls,
                },
                username: "anna".into(),
                credentials: Ciphertext::from_raw(vec![id as u8; 28]),
                token: AccountToken::new(id),
            };
            with_transaction!(self, account_repository, |tx| account_repository.insert(tx, account).await).unwrap();
        }

        async fn add_folder(&self, account_id: AccountId, path: &str) -> FolderId {
            let folder = NewFolderRow {
                token: FolderToken::generate(),
                account_id,
                path: path.into(),
                display_name: None,
                special_use: None,
                idle_enabled: false,
                uidvalidity: None,
            };
            with_transaction!(self, folder_repository, |tx| folder_repository.create_many(tx, account_id, vec![folder]).await).unwrap()[0].id
        }

        /// A message with this content and subject, received in `folders`.
        async fn add_message(&self, account_id: AccountId, name: &str, folders: &[(FolderId, DateTime<Utc>)]) -> MessageId {
            let row = NewMessageRow {
                token: MessageToken::generate(),
                account_id,
                rfc822_message_id: name.into(),
                content_hash: hash(name),
                subject: Some(name.into()),
                from_address: EmailAddress::new("tom@example.org").unwrap(),
                from_name: Some("Tom".into()),
                to_addresses: vec![],
                cc_addresses: vec![],
                bcc_addresses: vec![],
                reply_to_addresses: vec![],
                sent_date: None,
                in_reply_to: None,
                references: vec![],
                snippet: String::new(),
                size_bytes: 1,
                has_attachments: false,
                attachment_count: 0,
            };
            let folders = folders.to_vec();
            with_transaction!(self, message_repository, message_location_repository, |tx| {
                let message_id = message_repository.create(tx, row).await?.id;
                for (folder_id, internal_date) in folders {
                    let location = NewMessageLocationRow {
                        token: MessageLocationToken::generate(),
                        message_id,
                        folder_id,
                        uid: 1,
                        uidvalidity: 1,
                        flags: MessageFlags::default(),
                        internal_date,
                    };
                    message_location_repository.upsert(tx, location).await?;
                }
                Ok(message_id)
            })
            .unwrap()
        }

        async fn add_attachment(&self, account_id: AccountId, message_id: MessageId, content: &str, file_name: &str) {
            let row = NewMessageAttachmentRow {
                token: MessageAttachmentToken::generate(),
                message_id,
                account_id,
                content_hash: hash(content),
                filename: Some(file_name.into()),
                content_type: "application/pdf".into(),
                size_bytes: 1,
                is_inline: false,
                content_id: None,
            };
            with_transaction!(self, message_attachment_repository, |tx| message_attachment_repository
                .create_many(tx, vec![row])
                .await)
            .unwrap();
        }

        async fn add_job(&self, account_id: AccountId, name: &str, folder_id: FolderId, internal_date: DateTime<Utc>) -> JobId {
            let job = ParseMessageJob {
                account_id,
                folder_id,
                uid: 1,
                uidvalidity: 1,
                content_hash: hash(name),
                internal_date,
                flags: MessageFlags::default(),
            };
            with_transaction!(self, job_repository, |tx| job_repository.enqueue(tx, &job).await).unwrap().id
        }

        async fn accounts(&self) -> ExpectedAccounts {
            with_read_only_transaction!(self, expected_file_repository, |tx| expected_file_repository.list_accounts(tx).await).unwrap()
        }

        async fn hash_page(&self, account_id: AccountId, kind: StoredFileKind, from: HashPosition, limit: u32) -> Result<HashPage, Error> {
            with_read_only_transaction!(self, expected_file_repository, |tx| expected_file_repository
                .list_hashes(tx, account_id, kind, from, limit)
                .await)
        }

        /// All hashes, and how many can't be read.
        async fn hashes(&self, account_id: AccountId, kind: StoredFileKind, limit: u32) -> (Vec<ContentHash>, u64) {
            let (mut hashes, mut unreadable, mut next) = (vec![], 0, Some(HashPosition::default()));
            while let Some(from) = next {
                let page = self.hash_page(account_id, kind, from.clone(), limit).await.unwrap();
                assert!(page.hashes.len() <= limit as usize);
                assert_ne!(page.next.as_ref(), Some(&from), "the next page is the same");
                hashes.extend(page.hashes);
                unreadable += page.unreadable;
                next = page.next;
            }
            (hashes, unreadable)
        }

        async fn queued_page(&self, after: Option<JobId>, limit: u32) -> Result<QueuedPage, Error> {
            with_read_only_transaction!(self, expected_file_repository, |tx| expected_file_repository
                .list_queued(tx, after, limit)
                .await)
        }

        async fn message(&self, account_id: AccountId, name: &str, job_ids: &[JobId]) -> Option<MessageDetails> {
            let (hash, job_ids) = (hash(name), job_ids.to_vec());
            with_read_only_transaction!(self, expected_file_repository, |tx| expected_file_repository
                .find_message(tx, account_id, &hash, &job_ids)
                .await)
            .unwrap()
        }

        async fn attachment(&self, account_id: AccountId, content: &str) -> Option<AttachmentDetails> {
            let hash = hash(content);
            with_read_only_transaction!(self, expected_file_repository, |tx| expected_file_repository
                .find_attachment(tx, account_id, &hash)
                .await)
            .unwrap()
        }
    }

    #[tokio::test]
    async fn an_account_is_listed_with_whatever_can_be_read() {
        let fixture = setup().await;
        for id in 1..=5 {
            fixture.add_account(id).await;
        }
        // Reading the second account as a whole panics.
        fixture
            .execute("UPDATE accounts SET enabled = 0, status = 'bad', server = 'bad' WHERE id = 2")
            .await;
        fixture
            .execute("UPDATE accounts SET email_address = 'not an address', display_name = x'ff' WHERE id = 3")
            .await;
        fixture.execute("UPDATE accounts SET credentials = 1.5 WHERE id = 4").await;
        fixture.execute("UPDATE accounts SET id = -5 WHERE id = 5").await;
        fixture.forbid_writing().await;

        let account = |id: AccountId| ExpectedAccount {
            id,
            token: AccountToken::new(id),
            display_name: Some(format!("Account {id}")),
            email_address: Some(format!("{id}@example.com")),
            credentials: Some(Ciphertext::from_raw(vec![id as u8; 28])),
        };
        let expected = ExpectedAccounts {
            accounts: vec![
                account(1),
                account(2),
                ExpectedAccount {
                    display_name: None,
                    email_address: Some("not an address".into()),
                    ..account(3)
                },
                ExpectedAccount {
                    credentials: None,
                    ..account(4)
                },
            ],
            unreadable: 1,
        };
        assert_eq!(fixture.accounts().await, expected);
    }

    #[tokio::test]
    async fn each_file_of_the_account_is_listed_once_over_all_pages() {
        let fixture = setup().await;
        for account_id in [1, 2, 3] {
            fixture.add_account(account_id).await;
        }
        for name in ["a", "b", "c", "d"] {
            let message_id = fixture.add_message(1, name, &[]).await;
            fixture.add_attachment(1, message_id, "shared", "logo.png").await;
            fixture.add_attachment(1, message_id, name, "own.pdf").await;
        }
        let other = fixture.add_message(2, "other", &[]).await;
        fixture.add_attachment(2, other, "other's", "x").await;
        fixture.forbid_writing().await;

        for limit in 1..=6 {
            assert_eq!(fixture.hashes(1, StoredFileKind::Message, limit).await, (sorted(&["a", "b", "c", "d"]), 0));
            let attachments = sorted(&["a", "b", "c", "d", "shared"]);
            assert_eq!(fixture.hashes(1, StoredFileKind::Attachment, limit).await, (attachments, 0));
        }
        assert_eq!(fixture.hashes(3, StoredFileKind::Message, 2).await, (vec![], 0));
    }

    #[tokio::test]
    async fn hashes_that_cannot_be_read_are_counted_and_hide_no_others() {
        let fixture = setup().await;
        fixture.add_account(1).await;
        for name in ["a", "b", "c", "d"] {
            let message_id = fixture.add_message(1, name, &[]).await;
            for content in ["shared", "shared too", name] {
                fixture.add_attachment(1, message_id, content, "x").await;
            }
        }
        let uppercase = format!("'{}'", hash("a").as_hex().to_uppercase());
        let signs = format!("'{}'", "+a".repeat(32));
        // Before, between and after the good ones.
        let bad = [
            // Rust reads these two as numbers all the same.
            uppercase.as_str(),
            &signs,
            "''",
            "'5'",
            "'zz'",
            "CAST(x'35ff' AS TEXT)",
            "CAST(x'35fe' AS TEXT)",
            NOT_TEXT[0],
            NOT_TEXT[1],
            "x'01'",
            "x'02'",
        ];
        for (n, value) in bad.iter().enumerate() {
            let message_id = fixture.add_message(1, &format!("bad {n}"), &[]).await;
            fixture.add_attachment(1, message_id, "bad", "x").await;
            fixture
                .execute(&format!("UPDATE messages SET content_hash = {value} WHERE id = {message_id}"))
                .await;
        }
        // Four rows with the same bad value, and four with one that isn't text.
        for (content, value) in [("shared too", "'5'"), ("bad", NOT_TEXT[1])] {
            fixture
                .execute(&format!(
                    "UPDATE message_attachments SET content_hash = {value} WHERE content_hash = '{}'",
                    hash(content)
                ))
                .await;
        }
        fixture.forbid_writing().await;

        for limit in 1..=15 {
            let messages = (sorted(&["a", "b", "c", "d"]), bad.len() as u64);
            assert_eq!(fixture.hashes(1, StoredFileKind::Message, limit).await, messages, "limit {limit}");
            let attachments = (sorted(&["a", "b", "c", "d", "shared"]), 4 + bad.len() as u64);
            assert_eq!(fixture.hashes(1, StoredFileKind::Attachment, limit).await, attachments, "limit {limit}");
        }
    }

    #[tokio::test]
    async fn jobs_of_every_status_and_account_are_listed_over_all_pages() {
        let fixture = setup().await;
        let mut expected = vec![];
        // Account 2 was deleted.
        for (account_id, name, status) in [
            (1, "a", "Pending"),
            (1, "b", "Running"),
            (2, "c", "Failed"),
            (1, "d", "Completed"),
            (1, "a", "unknown"),
        ] {
            let job_id = fixture.add_job(account_id, name, 3, day(1)).await;
            fixture.execute(&format!("UPDATE jobs SET status = '{status}' WHERE id = {job_id}")).await;
            expected.push(QueuedMessage {
                job_id,
                account_id,
                hash: hash(name),
            });
            let other = fixture.add_job(account_id, "other", 3, day(1)).await;
            fixture.execute(&format!("UPDATE jobs SET job_type = 'other' WHERE id = {other}")).await;
        }
        fixture.forbid_writing().await;

        for limit in 1..=6 {
            let (mut messages, mut after) = (vec![], None);
            loop {
                let page = fixture.queued_page(after, limit).await.unwrap();
                assert!(page.messages.len() <= limit as usize);
                assert_eq!(page.unreadable, []);
                messages.extend(page.messages);
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
            assert_eq!(messages, expected, "limit {limit}");
        }
    }

    #[tokio::test]
    async fn jobs_that_cannot_be_read_are_reported_with_their_account_if_known() {
        let fixture = setup().await;
        let good = hash("a");
        let payloads = [
            // Only what identifies the message matters.
            format!(r#"{{"account_id":1,"content_hash":"{good}","flags":5}}"#),
            r#"{"account_id":1,"content_hash":"5"}"#.into(),
            r#"{"account_id":2}"#.into(),
            format!(r#"{{"account_id":1,"content_hash":"{}"}}"#, good.as_hex().to_uppercase()),
            format!(r#"{{"account_id":1,"content_hash":"{}"}}"#, "+a".repeat(32)),
            format!(r#"{{"account_id":-1,"content_hash":"{good}"}}"#),
            format!(r#"{{"account_id":9223372036854775813,"content_hash":"{good}"}}"#),
            "[]".into(),
            "not JSON".into(),
        ];
        let mut ids = vec![];
        for payload in &payloads {
            let id = fixture.add_job(1, "x", 1, day(1)).await;
            fixture
                .execute(&format!("UPDATE jobs SET payload = '{payload}', scheduled_at = 'bad' WHERE id = {id}"))
                .await;
            ids.push(id);
        }
        fixture.forbid_writing().await;

        let page = fixture.queued_page(None, 100).await.unwrap();
        let expected = QueuedPage {
            messages: vec![QueuedMessage {
                job_id: ids[0],
                account_id: 1,
                hash: good,
            }],
            unreadable: vec![Some(1), Some(2), Some(1), Some(1), None, None, None, None],
            next: None,
        };
        assert_eq!(page, expected);
        // A page of nothing but bad jobs isn't the last.
        let page = fixture.queued_page(Some(ids[0]), 2).await.unwrap();
        assert_eq!((page.unreadable.len(), page.next), (2, Some(ids[2])));
    }

    #[tokio::test]
    async fn a_page_needs_a_size_and_an_account() {
        let fixture = setup().await;
        let from = HashPosition::default;
        let result = fixture.hash_page(1, StoredFileKind::Message, from(), 0).await;
        assert!(matches!(result, Err(Error::InvalidPageSize(0))));
        assert!(matches!(fixture.queued_page(None, 0).await, Err(Error::InvalidPageSize(0))));
        let result = fixture.hash_page(0, StoredFileKind::Message, from(), 1).await;
        assert!(matches!(result, Err(Error::InvalidId(0))));
    }

    #[tokio::test]
    async fn a_message_in_several_folders_has_them_all_and_the_earliest_date() {
        let fixture = setup().await;
        fixture.add_account(1).await;
        fixture.add_account(2).await;
        let mut folders = vec![];
        for (path, received) in [("Work", 5), ("Archive", 3), ("INBOX", 4)] {
            folders.push((fixture.add_folder(1, path).await, day(received)));
        }
        fixture.add_folder(1, "Empty").await;
        fixture.add_message(1, "Invoice", &folders).await;
        fixture.add_message(1, "Nowhere", &[]).await;
        fixture.forbid_writing().await;

        let details = |received, folders: &[&str], subject: &str| MessageDetails {
            received,
            folders: folders.iter().map(ToString::to_string).collect(),
            in_no_folder: folders.is_empty(),
            sender: Some("tom@example.org".into()),
            subject: Some(subject.into()),
        };
        assert_eq!(
            fixture.message(1, "Invoice", &[]).await,
            Some(details(Some(day(3)), &["INBOX", "Archive", "Work"], "Invoice"))
        );
        assert_eq!(fixture.message(1, "Nowhere", &[]).await, Some(details(None, &[], "Nowhere")));
        assert_eq!(fixture.message(1, "unknown", &[]).await, None);
        assert_eq!(fixture.message(2, "Invoice", &[]).await, None, "that's another account's");
    }

    #[tokio::test]
    async fn details_of_a_message_that_cannot_be_read_are_left_out() {
        let fixture = setup().await;
        fixture.add_account(1).await;
        let inbox = fixture.add_folder(1, "INBOX").await;
        let damaged = fixture.add_folder(1, "Damaged").await;
        let message_id = fixture.add_message(1, "Invoice", &[(inbox, day(3)), (damaged, day(2))]).await;
        fixture
            .execute("UPDATE messages SET to_addresses = 'bad', from_address = 'nobody', subject = x'ff'")
            .await;
        fixture
            .execute(&format!("UPDATE folders SET path = {} WHERE id = {damaged}", NOT_TEXT[0]))
            .await;
        fixture
            .execute(&format!("UPDATE message_locations SET internal_date = 'bad' WHERE folder_id = {damaged}"))
            .await;
        fixture.add_attachment(1, message_id, "plan", "plan.pdf").await;
        fixture.execute("UPDATE message_attachments SET filename = x'ff', created_at = 'bad'").await;
        fixture.forbid_writing().await;

        let message = MessageDetails {
            received: Some(day(3)),
            folders: vec!["INBOX".into()],
            in_no_folder: false,
            sender: Some("nobody".into()),
            subject: None,
        };
        assert_eq!(fixture.message(1, "Invoice", &[]).await, Some(message.clone()));
        let attachment = AttachmentDetails {
            file_name: None,
            message,
            message_hash: Some(hash("Invoice")),
            other_messages: 0,
        };
        assert_eq!(fixture.attachment(1, "plan").await, Some(attachment));
    }

    /// Not the same as being in no folder.
    #[tokio::test]
    async fn folders_that_cannot_be_read_are_not_taken_for_none() {
        let fixture = setup().await;
        fixture.add_account(1).await;
        let inbox = fixture.add_folder(1, "INBOX").await;
        let message_id = fixture.add_message(1, "Invoice", &[(inbox, day(3))]).await;
        fixture.add_attachment(1, message_id, "plan", "plan.pdf").await;
        fixture.execute("UPDATE message_locations SET internal_date = 'bad'").await;
        fixture.execute(&format!("UPDATE folders SET path = {}", NOT_TEXT[0])).await;
        fixture.forbid_writing().await;

        for message in [
            fixture.message(1, "Invoice", &[]).await.unwrap(),
            fixture.attachment(1, "plan").await.unwrap().message,
        ] {
            assert_eq!((message.received, message.folders.len(), message.in_no_folder), (None, 0, false));
        }
    }

    #[tokio::test]
    async fn the_message_of_an_attachment_has_no_hash_if_it_is_damaged() {
        let fixture = setup().await;
        fixture.add_account(1).await;
        let message_id = fixture.add_message(1, "Invoice", &[]).await;
        fixture.add_attachment(1, message_id, "plan", "plan.pdf").await;
        fixture.execute("UPDATE messages SET content_hash = UPPER(content_hash)").await;
        fixture.forbid_writing().await;

        assert_eq!(fixture.attachment(1, "plan").await.unwrap().message_hash, None);
    }

    #[tokio::test]
    async fn a_message_known_only_from_its_jobs_has_their_folders_and_date() {
        let fixture = setup().await;
        fixture.add_account(1).await;
        fixture.add_account(2).await;
        let archive = fixture.add_folder(1, "Archive").await;
        let inbox = fixture.add_folder(1, "INBOX").await;
        let others = fixture.add_folder(2, "Other's").await;
        let deleted = 999;
        let waiting = [
            fixture.add_job(1, "waiting", archive, day(7)).await,
            fixture.add_job(1, "waiting", inbox, day(5)).await,
            fixture.add_job(1, "waiting", inbox, day(6)).await,
            fixture.add_job(1, "waiting", deleted, day(8)).await,
        ];
        let no_details = fixture.add_job(1, "no details", others, day(1)).await;
        fixture
            .execute(&format!(
                "UPDATE jobs SET payload = json_set(payload, '$.internal_date', 'bad') WHERE id = {no_details}"
            ))
            .await;
        let unrelated = [
            fixture.add_job(1, "another", archive, day(1)).await,
            fixture.add_job(2, "waiting", others, day(1)).await,
            fixture.add_job(1, "waiting", archive, day(1)).await,
            fixture.add_job(1, "waiting", archive, day(1)).await,
        ];
        fixture
            .execute(&format!("UPDATE jobs SET job_type = 'other' WHERE id = {}", unrelated[2]))
            .await;
        fixture
            .execute(&format!("UPDATE jobs SET payload = 'not JSON' WHERE id = {}", unrelated[3]))
            .await;
        fixture.add_message(1, "processed", &[(inbox, day(2))]).await;
        let processed = fixture.add_job(1, "processed", archive, day(1)).await;
        fixture.forbid_writing().await;

        let expected = MessageDetails {
            received: Some(day(5)),
            folders: vec!["INBOX".into(), "Archive".into()],
            in_no_folder: false,
            sender: None,
            subject: None,
        };
        // More than one statement can take.
        let mut job_ids = vec![12_345; 40_000];
        job_ids.extend(unrelated);
        job_ids.extend(waiting);
        assert_eq!(fixture.message(1, "waiting", &job_ids).await, Some(expected));
        assert_eq!(fixture.message(1, "no details", &[no_details]).await, Some(MessageDetails::default()));
        assert_eq!(fixture.message(1, "waiting", &unrelated).await, None);
        let recorded = fixture.message(1, "processed", &[processed]).await.unwrap();
        assert_eq!((recorded.received, recorded.folders), (Some(day(2)), vec!["INBOX".to_owned()]));
    }

    #[tokio::test]
    async fn an_attachment_has_its_first_message_and_the_number_of_others() {
        let fixture = setup().await;
        fixture.add_account(1).await;
        fixture.add_account(2).await;
        let inbox = fixture.add_folder(1, "INBOX").await;
        // IDs are random, so the order of the rows must come from their time.
        for n in 1..=4 {
            let message_id = fixture.add_message(1, &format!("Message {n}"), &[(inbox, day(n))]).await;
            for copy in ["", " again"] {
                fixture.add_attachment(1, message_id, "plan", &format!("plan {n}{copy}.pdf")).await;
            }
        }
        let message_id = fixture.add_message(2, "Message 1", &[]).await;
        fixture.add_attachment(2, message_id, "plan", "theirs.pdf").await;
        fixture.forbid_writing().await;

        let expected = AttachmentDetails {
            file_name: Some("plan 1.pdf".into()),
            message: MessageDetails {
                received: Some(day(1)),
                folders: vec!["INBOX".into()],
                in_no_folder: false,
                sender: Some("tom@example.org".into()),
                subject: Some("Message 1".into()),
            },
            message_hash: Some(hash("Message 1")),
            other_messages: 3,
        };
        assert_eq!(fixture.attachment(1, "plan").await, Some(expected));
        let theirs = fixture.attachment(2, "plan").await.unwrap();
        assert_eq!((theirs.file_name.as_deref(), theirs.other_messages), (Some("theirs.pdf"), 0));
        assert_eq!(fixture.attachment(1, "unused").await, None);
    }
}

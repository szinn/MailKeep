//! End-to-end integration tests for the ingest pipeline.
//!
//! These tests wire real filesystem storage + sqlite::memory: + the real job
//! worker to prove the full raw-.eml → encrypted storage → DB rows path.

use std::{fs::Permissions, os::unix::fs::PermissionsExt, path::PathBuf, sync::Arc, time::Duration};

use bytes::Bytes;
use chrono::Utc;
use mk_core::{
    Error,
    account::{AccountId, CreateAccountParams, DeletedAccount, create_leftover_service},
    create_core_subsystem,
    folder::{Folder, NewFolderRequest, SpecialUse},
    imap::{ImapServerConfig, TlsMode},
    ingest::IngestRequest,
    jobs::PRIORITY_INGEST,
    message::{MessageFlags, MessageId},
    repository::{RepositoryService, transaction},
    storage::AttachmentStorageService,
    test_support::{default_external_services_builder, test_cipher_service},
    types::{ContentHash, EmailAddress},
    user::{NewUser, User},
};
use mk_database::create_repository_service;
use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement};
use secrecy::SecretString;
use tempfile::TempDir;
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle, Toplevel};

use crate::context::TestContext;

// ─── Harness ───────────────────────────────────────────────────────────────

async fn setup_fs() -> TestContext {
    let (ctx, _db, dir) = setup_parts().await;
    // `dir` is stored in the handle slot to keep the temp directory alive.
    TestContext::new(ctx.services, ctx.repos, dir)
}

async fn setup_parts() -> (TestContext, DatabaseConnection, TempDir) {
    setup_parts_with(|_, attachments| attachments).await
}

/// Like [`setup_parts`], with what `wrap` makes of the attachment storage.
async fn setup_parts_with(
    wrap: impl FnOnce(DatabaseConnection, Arc<dyn AttachmentStorageService>) -> Arc<dyn AttachmentStorageService>,
) -> (TestContext, DatabaseConnection, TempDir) {
    let dir = TempDir::new().unwrap();
    let cipher = test_cipher_service();
    let storage = mk_storage::create_filesystem_storage(dir.path(), cipher.clone());
    storage.storage_setup_service.prepare().await.unwrap();

    let db = Database::connect("sqlite::memory:").await.unwrap();
    let repository_service = create_repository_service(db.clone()).await.unwrap();

    let core = mk_core::create_services(
        default_external_services_builder()
            .repository_service(repository_service.clone())
            .cipher_service(cipher)
            .raw_storage_service(storage.raw_storage_service)
            .attachment_storage_service(wrap(db.clone(), storage.attachment_storage_service))
            .build()
            .unwrap(),
    )
    .unwrap();

    mk_parser::register_handlers(&core);

    (TestContext::new(core, repository_service, ()), db, dir)
}

// ─── Fixture helpers ────────────────────────────────────────────────────────

async fn make_user(ctx: &TestContext) -> User {
    let new_user = NewUser::new("alice", "password-hash", "alice@example.com", std::collections::HashSet::new(), "Alice", false).unwrap();
    ctx.services.user_service.add_user(new_user).await.unwrap()
}

async fn make_account(ctx: &TestContext, user_id: u64) -> AccountId {
    let params = CreateAccountParams {
        user_id,
        display_name: "Test Account".into(),
        email_address: EmailAddress::new("user@example.com").unwrap(),
        server: ImapServerConfig {
            host: "example.com".into(),
            port: 993,
            tls: TlsMode::Tls,
        },
        username: "user@example.com".into(),
        password: SecretString::from("hunter2".to_string()),
    };
    ctx.services.account_service.create_account(params).await.unwrap().id
}

async fn make_folder(ctx: &TestContext, account_id: AccountId, path: &str, special_use: Option<SpecialUse>) -> Folder {
    ctx.services
        .folder_service
        .create_folders_for_account(
            account_id,
            vec![NewFolderRequest {
                path: path.into(),
                display_name: None,
                special_use,
                uidvalidity: Some(1000),
            }],
        )
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
}

fn run_core(ctx: &TestContext) -> tokio::task::JoinHandle<()> {
    let core = ctx.services.clone();
    tokio::spawn(async move {
        Toplevel::new(async move |s: &mut SubsystemHandle| {
            s.start(SubsystemBuilder::new("Core", create_core_subsystem(&core).into_subsystem()));
        })
        .handle_shutdown_requests(Duration::from_secs(5))
        .await
        .unwrap();
    })
}

// ─── DB query helpers ───────────────────────────────────────────────────────

async fn message_count(repos: &Arc<RepositoryService>, account_id: AccountId) -> usize {
    transaction(&**repos.repository(), |tx| {
        let r = repos.message_repository().clone();
        Box::pin(async move { r.list_for_account(tx, account_id, 1000, 0).await })
    })
    .await
    .unwrap()
    .len()
}

async fn list_messages(repos: &Arc<RepositoryService>, account_id: AccountId) -> Vec<mk_core::message::Message> {
    transaction(&**repos.repository(), |tx| {
        let r = repos.message_repository().clone();
        Box::pin(async move { r.list_for_account(tx, account_id, 1000, 0).await })
    })
    .await
    .unwrap()
}

async fn list_attachments(repos: &Arc<RepositoryService>, message_id: MessageId) -> Vec<mk_core::message::MessageAttachment> {
    transaction(&**repos.repository(), |tx| {
        let r = repos.message_attachment_repository().clone();
        Box::pin(async move { r.list_for_message(tx, message_id).await })
    })
    .await
    .unwrap()
}

async fn location_exists(repos: &Arc<RepositoryService>, message_id: MessageId, folder_id: u64) -> bool {
    transaction(&**repos.repository(), |tx| {
        let r = repos.message_location_repository().clone();
        Box::pin(async move { r.find_by_message_and_folder(tx, message_id, folder_id).await })
    })
    .await
    .unwrap()
    .is_some()
}

/// Poll until the job queue has no pending or running jobs (i.e. all enqueued
/// work has drained), or panic after ~5 s.
async fn wait_for_jobs_drained(repos: &Arc<RepositoryService>) {
    for _ in 0..200 {
        let pending = {
            let r = repos.job_repository().clone();
            transaction(&**repos.repository(), |tx| {
                let r = r.clone();
                Box::pin(async move { r.count_all_pending(tx).await })
            })
            .await
            .unwrap()
        };
        if pending == 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("jobs did not drain within timeout");
}

// ─── Fixtures ────────────────────────────────────────────────────────────────

const SIMPLE_ATTACHMENT: &[u8] = include_bytes!("../fixtures/simple_attachment.eml");
const NO_FROM: &[u8] = include_bytes!("../fixtures/no_from.eml");
const DEDUP_A: &[u8] = include_bytes!("../fixtures/dedup_a.eml");
const DEDUP_B: &[u8] = include_bytes!("../fixtures/dedup_b.eml");

// ─── Tests ───────────────────────────────────────────────────────────────────

/// Ingest a multipart message with one attachment; assert the raw blob
/// round-trips via storage and a Message + MessageAttachment + MessageLocation
/// row appear in the DB.
#[tokio::test]
async fn ingest_parses_into_rows_and_blobs() {
    let ctx = setup_fs().await;
    let user = make_user(&ctx).await;
    let account_id = make_account(&ctx, user.id).await;
    let folder = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;

    let handle = run_core(&ctx);

    let result = ctx
        .services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: folder.id,
            uid: 1,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(SIMPLE_ATTACHMENT),
        })
        .await
        .unwrap();

    // Raw blob is retrievable (decrypted) using the returned content hash.
    let back = ctx.services.raw_storage_service.get(account_id, &result.content_hash).await.unwrap();
    assert_eq!(back.as_slice(), SIMPLE_ATTACHMENT);

    // Poll until the background parse job produces a message row.
    let mut recorded = false;
    for _ in 0..100 {
        if message_count(&ctx.repos, account_id).await == 1 {
            recorded = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(recorded, "parse job should produce a message row within ~5s");

    let msgs = list_messages(&ctx.repos, account_id).await;
    assert_eq!(msgs.len(), 1);
    let message_id = msgs[0].id;

    // One attachment row linked to this message.
    let attachments = list_attachments(&ctx.repos, message_id).await;
    assert_eq!(attachments.len(), 1, "simple_attachment.eml has one attachment");

    // A MessageLocation in the folder.
    assert!(location_exists(&ctx.repos, message_id, folder.id).await, "location in INBOX");

    // The attachment blob is retrievable from storage.
    let att_hash = attachments[0].content_hash;
    let att_bytes = ctx.services.attachment_storage_service.get(account_id, &att_hash).await.unwrap();
    assert!(!att_bytes.is_empty(), "attachment blob must be retrievable");

    handle.abort();
    let _ = handle.await;
}

/// Two different messages embedding the SAME attachment bytes produce one
/// shared blob (dedup via `put_if_absent`) and two `MessageAttachment` rows
/// pointing at the same `content_hash`.
#[tokio::test]
async fn dedup_shared_attachment() {
    let ctx = setup_fs().await;
    let user = make_user(&ctx).await;
    let account_id = make_account(&ctx, user.id).await;
    let folder = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;

    let handle = run_core(&ctx);

    ctx.services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: folder.id,
            uid: 1,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(DEDUP_A),
        })
        .await
        .unwrap();

    ctx.services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: folder.id,
            uid: 2,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(DEDUP_B),
        })
        .await
        .unwrap();

    // Wait for both parse jobs to complete.
    let mut ok = false;
    for _ in 0..100 {
        if message_count(&ctx.repos, account_id).await == 2 {
            ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ok, "both parse jobs should complete within ~5s");

    let msgs = list_messages(&ctx.repos, account_id).await;
    assert_eq!(msgs.len(), 2);

    // Collect attachment hashes for both messages.
    let atts_a = list_attachments(&ctx.repos, msgs[0].id).await;
    let atts_b = list_attachments(&ctx.repos, msgs[1].id).await;
    assert_eq!(atts_a.len(), 1, "message A should have one attachment");
    assert_eq!(atts_b.len(), 1, "message B should have one attachment");

    let hash_a: ContentHash = atts_a[0].content_hash;
    let hash_b: ContentHash = atts_b[0].content_hash;
    assert_eq!(hash_a, hash_b, "both messages share the same attachment blob");

    // The single blob is retrievable.
    let blob = ctx.services.attachment_storage_service.get(account_id, &hash_a).await.unwrap();
    assert!(!blob.is_empty(), "shared attachment blob must be retrievable from storage");

    handle.abort();
    let _ = handle.await;
}

/// Ingesting the same raw bytes into two different folders produces one Message
/// row and one MessageLocation per folder.
#[tokio::test]
async fn two_folders_one_message() {
    let ctx = setup_fs().await;
    let user = make_user(&ctx).await;
    let account_id = make_account(&ctx, user.id).await;
    let inbox = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;
    let archive = make_folder(&ctx, account_id, "Archive", Some(SpecialUse::Archive)).await;

    let handle = run_core(&ctx);

    // Ingest the same bytes into INBOX (uid=1).
    ctx.services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: inbox.id,
            uid: 1,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(SIMPLE_ATTACHMENT),
        })
        .await
        .unwrap();

    // Ingest the same bytes into Archive (uid=2 — different uid, same content).
    ctx.services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: archive.id,
            uid: 2,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(SIMPLE_ATTACHMENT),
        })
        .await
        .unwrap();

    // Wait until both parse jobs have fully drained before asserting counts.
    wait_for_jobs_drained(&ctx.repos).await;

    assert_eq!(message_count(&ctx.repos, account_id).await, 1, "same message content → single Message row");

    let msgs = list_messages(&ctx.repos, account_id).await;
    let message_id = msgs[0].id;

    assert!(location_exists(&ctx.repos, message_id, inbox.id).await, "location in INBOX");
    assert!(location_exists(&ctx.repos, message_id, archive.id).await, "location in Archive");

    handle.abort();
    let _ = handle.await;
}

/// Ingesting the same raw bytes into the same folder twice produces exactly
/// one Message row (idempotent by `rfc822_message_id` + `content_hash`).
#[tokio::test]
async fn idempotent_reingest() {
    let ctx = setup_fs().await;
    let user = make_user(&ctx).await;
    let account_id = make_account(&ctx, user.id).await;
    let folder = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;

    let handle = run_core(&ctx);

    // Ingest twice with same uid — should be idempotent.
    ctx.services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: folder.id,
            uid: 1,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(SIMPLE_ATTACHMENT),
        })
        .await
        .unwrap();

    ctx.services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: folder.id,
            uid: 1,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(SIMPLE_ATTACHMENT),
        })
        .await
        .unwrap();

    // Wait until both jobs have fully drained before asserting the count.
    wait_for_jobs_drained(&ctx.repos).await;

    assert_eq!(
        message_count(&ctx.repos, account_id).await,
        1,
        "idempotent reingest must not create duplicate message row"
    );

    handle.abort();
    let _ = handle.await;
}

/// A photo between the text of a message is stored like any attachment, and
/// only once if the message is processed again.
#[tokio::test]
async fn photo_of_the_body_is_recorded_once() {
    const RAW: &[u8] = b"From: a@example.com\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n\
        --b\r\nContent-Type: text/plain\r\n\r\nbefore\r\n\
        --b\r\nContent-Type: image/png; name=a.png\r\nContent-Transfer-Encoding: base64\r\n\r\nYWJj\r\n\
        --b\r\nContent-Type: text/plain\r\n\r\nafter\r\n--b--\r\n";
    let ctx = setup_fs().await;
    let user = make_user(&ctx).await;
    let account_id = make_account(&ctx, user.id).await;
    let folder = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;
    let handle = run_core(&ctx);

    for uid in [1, 2] {
        ctx.services
            .ingest_service
            .ingest_raw(IngestRequest {
                account_id,
                folder_id: folder.id,
                uid,
                uidvalidity: 1000,
                internal_date: Utc::now(),
                flags: MessageFlags::default(),
                raw_bytes: Bytes::from_static(RAW),
            })
            .await
            .unwrap();
        wait_for_jobs_drained(&ctx.repos).await;
    }

    let messages = list_messages(&ctx.repos, account_id).await;
    assert_eq!(messages.len(), 1);
    assert!(messages[0].has_attachments);
    assert_eq!(messages[0].attachment_count, 1);
    assert_eq!(messages[0].snippet, "before after");
    let attachments = list_attachments(&ctx.repos, messages[0].id).await;
    assert_eq!(attachments.len(), 1);
    assert_eq!((attachments[0].size_bytes, attachments[0].content_hash), (3, ContentHash::compute(b"abc")));
    let bytes = ctx
        .services
        .attachment_storage_service
        .get(account_id, &attachments[0].content_hash)
        .await
        .unwrap();
    assert_eq!(bytes, b"abc");

    handle.abort();
    let _ = handle.await;
}

/// A message with no `From:` header is recorded with the sentinel address.
#[tokio::test]
async fn missing_from_uses_sentinel() {
    let ctx = setup_fs().await;
    let user = make_user(&ctx).await;
    let account_id = make_account(&ctx, user.id).await;
    let folder = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;

    let handle = run_core(&ctx);

    ctx.services
        .ingest_service
        .ingest_raw(IngestRequest {
            account_id,
            folder_id: folder.id,
            uid: 1,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(NO_FROM),
        })
        .await
        .unwrap();

    let mut ok = false;
    for _ in 0..100 {
        if message_count(&ctx.repos, account_id).await == 1 {
            ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(ok, "parse job should produce a message row within ~5s");

    let msgs = list_messages(&ctx.repos, account_id).await;
    assert_eq!(msgs.len(), 1);
    assert_eq!(
        msgs[0].from_address.as_str(),
        "unknown@mailkeep.invalid",
        "missing From must use the sentinel address"
    );

    handle.abort();
    let _ = handle.await;
}

// ─── Test 6: an account that is gone ────────────────────────────────────────

/// A parse job would be taken as proof that the account was deleted.
#[tokio::test]
async fn mail_for_an_account_that_is_gone_gets_no_job() {
    let ctx = setup_fs().await;
    let user = make_user(&ctx).await;
    let account_id = make_account(&ctx, user.id).await;
    let folder = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;
    let request = |uid| IngestRequest {
        account_id,
        folder_id: folder.id,
        uid,
        uidvalidity: 1000,
        internal_date: Utc::now(),
        flags: MessageFlags::default(),
        raw_bytes: Bytes::from_static(SIMPLE_ATTACHMENT),
    };
    ctx.services.ingest_service.ingest_raw(request(1)).await.unwrap();
    ctx.services.account_service.delete_account(user.id, account_id).await.unwrap();

    let error = ctx.services.ingest_service.ingest_raw(request(2)).await.unwrap_err();

    assert!(matches!(error, Error::AccountRowNotFound), "{error:?}");
    let parse_jobs = ctx.services.job_service.count_pending_by_type("parse_message").await.unwrap();
    assert_eq!(parse_jobs, 1, "only the one from before");
}

// ─── Tests: jobs that fail ───────────────────────────────────────────────────

/// One account with an INBOX, whose files and jobs a test can reach.
struct Mailbox {
    ctx: TestContext,
    db: DatabaseConnection,
    dir: TempDir,
    account_id: AccountId,
    folder: Folder,
}

/// The only job, after the worker ran it.
#[derive(Debug)]
struct FinishedRun {
    status: String,
    attempt: i16,
    version: i32,
    error: String,
    /// Seconds from the failure to the next attempt.
    delay: i64,
}

impl Mailbox {
    async fn new() -> Self {
        Self::from_parts(setup_parts().await).await
    }

    async fn from_parts((ctx, db, dir): (TestContext, DatabaseConnection, TempDir)) -> Self {
        let user = make_user(&ctx).await;
        let account_id = make_account(&ctx, user.id).await;
        let folder = make_folder(&ctx, account_id, "INBOX", Some(SpecialUse::Inbox)).await;
        Self {
            ctx,
            db,
            dir,
            account_id,
            folder,
        }
    }

    /// Stores a message and queues its job. Returns the message's file.
    async fn ingest(&self, raw: &'static [u8]) -> PathBuf {
        let request = IngestRequest {
            account_id: self.account_id,
            folder_id: self.folder.id,
            uid: 1,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(raw),
        };
        let hash = self.ctx.services.ingest_service.ingest_raw(request).await.unwrap().content_hash.as_hex();
        let account = self.dir.path().join("raw").join(self.account_id.to_string());
        account.join(&hash[..2]).join(&hash[2..4]).join(format!("{hash}.bin"))
    }

    async fn execute(&self, sql: &str) {
        self.db.execute_unprepared(sql).await.unwrap();
    }

    async fn job(&self) -> FinishedRun {
        let sql = "SELECT status, attempt, version, COALESCE(error_message, '') AS error, CAST(strftime('%s', scheduled_at) AS INTEGER) - CAST(strftime('%s', \
                   updated_at) AS INTEGER) AS delay FROM jobs";
        let rows = self.db.query_all_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap();
        let [row] = &*rows else { panic!("{} jobs", rows.len()) };
        FinishedRun {
            status: row.try_get("", "status").unwrap(),
            attempt: row.try_get("", "attempt").unwrap(),
            version: row.try_get("", "version").unwrap(),
            error: row.try_get("", "error").unwrap(),
            delay: row.try_get("", "delay").unwrap(),
        }
    }

    /// Makes the job due, whatever its delay, and starts the job worker until
    /// it has run the job once more.
    async fn run_job(&self) -> FinishedRun {
        self.execute("UPDATE jobs SET scheduled_at = created_at, version = version + 1 WHERE status = 'Pending'")
            .await;
        self.run_due_job().await
    }

    /// Starts the job worker until it has run the job, which must be due.
    async fn run_due_job(&self) -> FinishedRun {
        // Claiming the job and saving its result each raise the version.
        self.start_until_version(self.job().await.version + 2).await
    }

    /// Starts the job worker until it has run the job, which must be waiting
    /// after a failure.
    async fn run_waiting_job(&self) -> FinishedRun {
        self.start_until_version(self.job().await.version + 3).await
    }

    async fn start_until_version(&self, version: i32) -> FinishedRun {
        let worker = run_core(&self.ctx);
        let finished = async {
            loop {
                let job = self.job().await;
                if job.version == version && job.status != "Running" {
                    return job;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let job = tokio::time::timeout(Duration::from_secs(10), finished)
            .await
            .expect("the worker must run the job");
        worker.abort();
        let _ = worker.await;
        job
    }

    /// Makes the job fail for good, as 0.1.15 did after one disk error, then
    /// starts this version on that database.
    async fn upgrade_with_failed_job(&self) {
        self.execute(
            "UPDATE jobs SET status = 'Failed', attempt = 1, completed_at = updated_at, error_message = 'Infrastructure error: Input/output error (os error \
             5)', version = version + 1",
        )
        .await;
        self.execute("DELETE FROM seaql_migrations WHERE version LIKE 'm20261227_000015_%'").await;
        create_repository_service(self.db.clone()).await.unwrap();
    }

    async fn fail_twelve_times(&self) {
        for attempt in 1..=12 {
            let job = self.run_job().await;
            let delay = if attempt == 12 { 86_400 } else { 30 << attempt };
            assert_eq!((job.status.as_str(), job.attempt, job.delay), ("Pending", attempt, delay), "{job:?}");
            assert_eq!(message_count(&self.ctx.repos, self.account_id).await, 0);
        }
    }

    /// Where the account's attachments are stored.
    fn attachments(&self) -> PathBuf {
        self.dir.path().join("attachments").join(self.account_id.to_string())
    }

    async fn assert_recorded(&self) {
        let messages = list_messages(&self.ctx.repos, self.account_id).await;
        assert_eq!(messages.len(), 1);
        assert_eq!(list_attachments(&self.ctx.repos, messages[0].id).await.len(), 1);
        assert!(location_exists(&self.ctx.repos, messages[0].id, self.folder.id).await);
    }
}

fn set_mode(path: impl AsRef<std::path::Path>, mode: u32) {
    std::fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
}

#[tokio::test]
async fn a_message_appears_once_its_file_can_be_read_again() {
    let mailbox = Mailbox::new().await;
    let file = mailbox.ingest(SIMPLE_ATTACHMENT).await;

    set_mode(&file, 0o000);
    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt, job.delay), ("Pending", 1, 60), "{job:?}");
    assert_eq!(message_count(&mailbox.ctx.repos, mailbox.account_id).await, 0);

    set_mode(&file, 0o600);
    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 2), "{job:?}");
    mailbox.assert_recorded().await;
}

#[tokio::test]
async fn a_message_appears_once_its_attachments_can_be_written() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;
    let attachments = mailbox.dir.path().join("attachments");

    set_mode(&attachments, 0o500);
    let job = mailbox.run_job().await;
    // Also lets the folder be deleted.
    set_mode(&attachments, 0o700);
    assert_eq!((job.status.as_str(), job.attempt, job.delay), ("Pending", 1, 60), "{job:?}");
    assert_eq!(message_count(&mailbox.ctx.repos, mailbox.account_id).await, 0);

    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 2), "{job:?}");
    mailbox.assert_recorded().await;
}

/// The job itself says 3, as every job does.
#[tokio::test]
async fn a_message_appears_after_a_long_outage() {
    let mailbox = Mailbox::new().await;
    let file = mailbox.ingest(SIMPLE_ATTACHMENT).await;
    let away = file.with_extension("away");
    std::fs::rename(&file, &away).unwrap();
    mailbox.fail_twelve_times().await;

    std::fs::rename(&away, &file).unwrap();
    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 13), "{job:?}");
    mailbox.assert_recorded().await;
}

#[tokio::test]
async fn a_message_appears_after_its_attachments_could_not_be_written_for_long() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;
    let attachments = mailbox.dir.path().join("attachments");

    set_mode(&attachments, 0o500);
    mailbox.fail_twelve_times().await;
    set_mode(&attachments, 0o700);

    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 13), "{job:?}");
    mailbox.assert_recorded().await;
}

#[tokio::test]
async fn a_message_appears_even_if_its_attempts_can_no_longer_be_counted() {
    let mailbox = Mailbox::new().await;
    let file = mailbox.ingest(SIMPLE_ATTACHMENT).await;
    mailbox.execute("UPDATE jobs SET attempt = 32766, version = version + 1").await;

    set_mode(&file, 0o000);
    for _ in 0..2 {
        let job = mailbox.run_job().await;
        assert_eq!((job.status.as_str(), job.attempt, job.delay), ("Pending", i16::MAX, 86_400), "{job:?}");
    }

    set_mode(&file, 0o600);
    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", i16::MAX), "{job:?}");
    mailbox.assert_recorded().await;
}

/// Each start is one more attempt, long before the next one is due.
#[tokio::test]
async fn a_waiting_message_is_tried_again_at_every_start() {
    let mailbox = Mailbox::new().await;
    let file = mailbox.ingest(SIMPLE_ATTACHMENT).await;
    mailbox.execute("UPDATE jobs SET attempt = 11, version = version + 1").await;

    set_mode(&file, 0o000);
    let job = mailbox.run_due_job().await;
    assert_eq!((job.status.as_str(), job.attempt, job.delay), ("Pending", 12, 86_400), "{job:?}");
    for attempt in [13, 14] {
        let job = mailbox.run_waiting_job().await;
        assert_eq!((job.status.as_str(), job.attempt, job.delay), ("Pending", attempt, 86_400), "{job:?}");
    }

    set_mode(&file, 0o600);
    let job = mailbox.run_waiting_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 15), "{job:?}");
    mailbox.assert_recorded().await;
}

#[tokio::test]
async fn only_stored_messages_and_account_cleanups_have_no_attempt_limit() {
    let ctx = setup_fs().await;
    mk_core::register_handlers(&ctx.services);
    let mut types = ctx.services.job_service.unlimited_job_types();
    types.sort();
    assert_eq!(types, ["cleanup_account", "parse_message"]);
}

#[tokio::test]
async fn unparseable_mail_fails_after_one_attempt() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(b" ").await;

    let job = mailbox.run_job().await;

    assert_eq!((job.status.as_str(), job.attempt), ("Failed", 1), "{job:?}");
    assert!(job.error.starts_with("Validation error: "), "{job:?}");
}

#[tokio::test]
async fn an_unreadable_payload_fails_after_one_attempt() {
    let mailbox = Mailbox::new().await;
    let jobs = &mailbox.ctx.services.job_service;
    jobs.enqueue_raw("parse_message", serde_json::json!({}), PRIORITY_INGEST).await.unwrap();

    let job = mailbox.run_job().await;

    assert_eq!((job.status.as_str(), job.attempt), ("Failed", 1), "{job:?}");
    assert!(job.error.starts_with("Validation error: "), "{job:?}");
}

#[tokio::test]
async fn a_message_whose_folder_is_gone_fails_after_one_attempt() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;
    mailbox.ctx.services.folder_service.delete_folder(mailbox.folder.id).await.unwrap();

    let job = mailbox.run_job().await;

    assert_eq!((job.status.as_str(), job.attempt), ("Failed", 1), "{job:?}");
    assert!(job.error.starts_with("Constraint Error - Foreign key violation: "), "{job:?}");
    assert_eq!(message_count(&mailbox.ctx.repos, mailbox.account_id).await, 0);
}

const ACCOUNT_GONE: &str = "Not found: the account is no longer in the database";

#[tokio::test]
async fn a_message_whose_account_is_gone_fails_after_one_attempt() {
    for has_file in [true, false] {
        let mailbox = Mailbox::new().await;
        let file = mailbox.ingest(SIMPLE_ATTACHMENT).await;
        if !has_file {
            std::fs::remove_file(file).unwrap();
        }
        mailbox.execute("DELETE FROM accounts").await;

        let job = mailbox.run_job().await;

        assert_eq!((job.status.as_str(), job.attempt, job.error.as_str()), ("Failed", 1, ACCOUNT_GONE), "{job:?}");
        assert!(!mailbox.attachments().exists());
        if has_file {
            let scan = mk_storage::open_filesystem_storage_scan(mailbox.dir.path()).await.unwrap();
            let leftovers = create_leftover_service(mailbox.ctx.repos.clone(), scan).list().await.unwrap();
            let deleted: Vec<_> = leftovers.deleted().iter().map(DeletedAccount::account_id).collect();
            assert_eq!(deleted, [mailbox.account_id], "the failed job still shows that the account was deleted");
        }
    }
}

/// Deletes all accounts once an attachment is stored.
struct DeletesAccounts {
    db: DatabaseConnection,
    storage: Arc<dyn AttachmentStorageService>,
}

#[async_trait::async_trait]
impl AttachmentStorageService for DeletesAccounts {
    async fn put_if_absent(&self, account_id: AccountId, plaintext: &[u8]) -> Result<ContentHash, Error> {
        let hash = self.storage.put_if_absent(account_id, plaintext).await?;
        self.db.execute_unprepared("DELETE FROM accounts").await.unwrap();
        Ok(hash)
    }

    async fn get(&self, account_id: AccountId, key: &ContentHash) -> Result<Vec<u8>, Error> {
        self.storage.get(account_id, key).await
    }

    async fn exists(&self, account_id: AccountId, key: &ContentHash) -> Result<bool, Error> {
        self.storage.exists(account_id, key).await
    }

    async fn delete_account(&self, account_id: AccountId) -> Result<(), Error> {
        self.storage.delete_account(account_id).await
    }
}

/// Recording takes a gone account for a lost race, which is worth a retry.
#[tokio::test]
async fn a_message_whose_account_is_deleted_meanwhile_fails_at_the_next_attempt() {
    let parts = setup_parts_with(|db, storage| Arc::new(DeletesAccounts { db, storage })).await;
    let mailbox = Mailbox::from_parts(parts).await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;

    let job = mailbox.run_job().await;
    assert_eq!(
        (job.status.as_str(), job.attempt, job.error.as_str()),
        ("Pending", 1, "Conflict Error"),
        "{job:?}"
    );
    assert!(mailbox.attachments().exists(), "stored before the account was deleted");

    // As the account's cleanup does.
    let storage = &mailbox.ctx.services.attachment_storage_service;
    storage.delete_account(mailbox.account_id).await.unwrap();
    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt, job.error.as_str()), ("Failed", 2, ACCOUNT_GONE), "{job:?}");
    assert!(!mailbox.attachments().exists(), "not stored again");
}

#[tokio::test]
async fn a_message_of_a_disabled_account_is_still_processed() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;
    mailbox.execute("UPDATE accounts SET enabled = FALSE, version = version + 1").await;

    let job = mailbox.run_job().await;

    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 1), "{job:?}");
    mailbox.assert_recorded().await;
}

#[tokio::test]
async fn a_message_appears_once_its_account_can_be_looked_up_again() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;

    mailbox.execute("ALTER TABLE accounts RENAME TO hidden").await;
    let job = mailbox.run_job().await;
    mailbox.execute("ALTER TABLE hidden RENAME TO accounts").await;
    assert_eq!((job.status.as_str(), job.attempt), ("Pending", 1), "{job:?}");
    assert!(job.error.contains("no such table: accounts"), "{job:?}");
    assert!(!mailbox.attachments().exists());

    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 2), "{job:?}");
    mailbox.assert_recorded().await;
}

#[tokio::test]
async fn a_message_that_an_older_version_gave_up_on_appears_after_the_upgrade() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;

    mailbox.upgrade_with_failed_job().await;
    let job = mailbox.job().await;
    assert_eq!((job.status.as_str(), job.attempt, job.error.as_str()), ("Pending", 0, ""), "{job:?}");

    let job = mailbox.run_due_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 1), "{job:?}");
    mailbox.assert_recorded().await;
}

/// As when the message was downloaded again after its first job failed.
#[tokio::test]
async fn an_old_job_for_a_message_recorded_since_adds_no_second_message() {
    let mailbox = Mailbox::new().await;
    mailbox.ingest(SIMPLE_ATTACHMENT).await;
    mailbox.run_job().await;
    mailbox.assert_recorded().await;
    let recorded = list_messages(&mailbox.ctx.repos, mailbox.account_id).await;

    mailbox.upgrade_with_failed_job().await;
    let job = mailbox.run_due_job().await;

    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 1), "{job:?}");
    mailbox.assert_recorded().await;
    let messages = list_messages(&mailbox.ctx.repos, mailbox.account_id).await;
    assert_eq!((messages[0].id, messages[0].version), (recorded[0].id, recorded[0].version));
}

/// Empty, or cut off later, as an older version left it on a full disk.
#[tokio::test]
async fn a_message_whose_file_was_cut_off_appears_once_it_is_stored_again() {
    for size in [0, 100] {
        let mailbox = Mailbox::new().await;
        let file = mailbox.ingest(SIMPLE_ATTACHMENT).await;
        std::fs::File::options().write(true).open(&file).unwrap().set_len(size).unwrap();
        let job = mailbox.run_job().await;
        assert_eq!((job.attempt, job.error.as_str()), (1, "Decryption failed"), "{job:?}");
        mailbox
            .execute("UPDATE jobs SET status = 'Failed', completed_at = updated_at, version = version + 1")
            .await;
        assert_eq!(message_count(&mailbox.ctx.repos, mailbox.account_id).await, 0);

        // As when its folder is checked again.
        mailbox.ingest(SIMPLE_ATTACHMENT).await;
        let worker = run_core(&mailbox.ctx);
        wait_for_jobs_drained(&mailbox.ctx.repos).await;
        worker.abort();
        let _ = worker.await;
        mailbox.assert_recorded().await;

        // The old job can read the file now too, and adds no second message.
        mailbox.execute("DELETE FROM jobs WHERE status = 'Completed'").await;
        mailbox
            .execute("UPDATE jobs SET status = 'Pending', completed_at = NULL, version = version + 1")
            .await;
        let job = mailbox.run_job().await;
        assert_eq!((job.status.as_str(), job.attempt), ("Completed", 2), "{job:?}");
        mailbox.assert_recorded().await;
    }
}

/// The job itself still says 3.
#[tokio::test]
async fn an_old_job_has_no_attempt_limit_after_the_upgrade() {
    let mailbox = Mailbox::new().await;
    let file = mailbox.ingest(SIMPLE_ATTACHMENT).await;
    mailbox.upgrade_with_failed_job().await;

    set_mode(&file, 0o000);
    mailbox.fail_twelve_times().await;

    set_mode(&file, 0o600);
    let job = mailbox.run_job().await;
    assert_eq!((job.status.as_str(), job.attempt), ("Completed", 13), "{job:?}");
    mailbox.assert_recorded().await;
}

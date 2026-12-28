//! Integration tests for removing stored mail after a user or an account is
//! deleted: a real SQLite database, encrypted files and search index in a temp
//! dir, and the real job worker. Only the IMAP port is a mock, so nothing is
//! syncing. Also mail left behind by accounts deleted without a cleanup, which
//! `mailkeep leftovers` finds and queues one for.

use std::{
    collections::{BTreeMap, HashSet},
    io,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::Utc;
use mailkeep::{
    commands::LeftoversArgs,
    config::{DataPaths, database_url},
    leftovers::{Console, Input, run_in},
};
use mk_core::{
    CoreServices, Error,
    account::{AccountId, AccountToken, CleanupAccountJob, CreateAccountParams},
    auth::NewSession,
    create_core_subsystem,
    folder::NewFolderRequest,
    imap::{ImapPort, ImapServerConfig, MockImapPort, TlsMode},
    ingest::{IngestRequest, ParseMessageJob},
    jobs::{Enqueueable, JobRepositoryExt},
    message::{Message, MessageFlags, ParsedMessage},
    repository::{RepositoryService, transaction},
    storage::ACCEPT_FILE,
    test_support::{default_external_services_builder, test_cipher_service},
    types::{Capabilities, Capability, EmailAddress},
    user::{NewUser, UserId},
};
use mk_database::{create_repository_service, open_database};
use mk_search::{SearchIndex, SearchSubsystem, create_search_service, create_search_subsystem, open_search_index, to_document};
use mk_storage::create_filesystem_storage;
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, QueryResult, Statement};
use secrecy::SecretString;
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle, Toplevel};

// ─── Harness ───────────────────────────────────────────────────────────────

struct Stack {
    services: Arc<CoreServices>,
    repos: Arc<RepositoryService>,
    db: DatabaseConnection,
    index: Arc<SearchIndex>,
    indexer: SearchSubsystem,
    /// Accounts whose sync was stopped, in order.
    stopped: Arc<Mutex<Vec<AccountId>>>,
    dir: TempDir,
    /// The Super Admin who deletes users.
    admin: UserId,
}

async fn setup() -> Stack {
    let dir = TempDir::new().unwrap();
    let db = open_database(&database_url(dir.path())).await.unwrap();
    let repos = create_repository_service(db.clone()).await.unwrap();
    let cipher = test_cipher_service();
    let storage = create_filesystem_storage(dir.path(), cipher.clone());
    storage.storage_setup_service.prepare().await.unwrap();
    let index = open_search_index(&dir.path().join("index")).unwrap();

    let stopped = Arc::new(Mutex::new(Vec::new()));
    let mut port = MockImapPort::new();
    let log = stopped.clone();
    port.expect_stop_account().returning(move |account_id| {
        log.lock().unwrap().push(account_id);
        Ok(true)
    });

    let services = mk_core::create_services(
        default_external_services_builder()
            .repository_service(repos.clone())
            .cipher_service(cipher)
            .raw_storage_service(storage.raw_storage_service)
            .attachment_storage_service(storage.attachment_storage_service)
            .search_service(create_search_service(index.clone(), repos.clone()))
            .imap_port_factory(Box::new(move |_, _, _, _| Arc::new(port) as Arc<dyn ImapPort>))
            .build()
            .unwrap(),
    )
    .unwrap();
    mk_core::register_handlers(&services);
    let indexer = create_search_subsystem(&services, index.clone());
    let admin = add_user(&services, "admin", HashSet::from([Capability::SuperAdmin])).await;

    Stack {
        services,
        repos,
        db,
        index,
        indexer,
        stopped,
        dir,
        admin,
    }
}

async fn add_user(services: &CoreServices, username: &str, capabilities: Capabilities) -> UserId {
    let email = format!("{username}@example.com");
    let new_user = NewUser::new(username, "password-hash", email, capabilities, "Test User", false).unwrap();
    services.user_service.add_user(new_user).await.unwrap().id
}

impl Stack {
    async fn add_user(&self, username: &str) -> UserId {
        add_user(&self.services, username, HashSet::new()).await
    }

    /// Adds an account holding one message, found by searching for `word`, with
    /// one attachment.
    async fn add_account(&self, user_id: UserId, word: &str) -> AccountId {
        let address = format!("{word}@example.com");
        let account = self
            .services
            .account_service
            .create_account(CreateAccountParams {
                user_id,
                display_name: word.to_owned(),
                email_address: EmailAddress::new(address.clone()).unwrap(),
                server: ImapServerConfig {
                    host: "imap.example.com".into(),
                    port: 993,
                    tls: TlsMode::Tls,
                },
                username: address,
                password: SecretString::from("hunter2".to_string()),
            })
            .await
            .unwrap();
        let folder = NewFolderRequest {
            path: "INBOX".into(),
            display_name: None,
            special_use: None,
            uidvalidity: Some(1000),
        };
        let folders = self.services.folder_service.create_folders_for_account(account.id, vec![folder]).await.unwrap();

        let eml = format!("Subject: {word}\r\nFrom: sender@example.com\r\n\r\nbody\r\n");
        let content_hash = self.services.raw_storage_service.put_if_absent(account.id, eml.as_bytes()).await.unwrap();
        self.services
            .attachment_storage_service
            .put_if_absent(account.id, word.as_bytes())
            .await
            .unwrap();
        let parsed = ParsedMessage {
            rfc822_message_id: format!("<{word}@example.com>"),
            content_hash,
            subject: Some(word.to_owned()),
            from_address: EmailAddress::new("sender@example.com").unwrap(),
            from_name: None,
            to_addresses: vec![],
            cc_addresses: vec![],
            bcc_addresses: vec![],
            reply_to_addresses: vec![],
            sent_date: Some(Utc::now()),
            in_reply_to: None,
            references: vec![],
            snippet: "body".into(),
            size_bytes: eml.len() as i64,
            attachments: vec![],
        };
        self.services
            .message_service
            .record_parsed_message(account.id, folders[0].id, 1, 1000, Utc::now(), MessageFlags::default(), parsed)
            .await
            .unwrap();
        self.indexer.reindex_to_idle().await.unwrap();
        account.id
    }

    /// The account's only message.
    async fn message(&self, account_id: AccountId) -> Message {
        transaction(&**self.repos.repository(), |tx| {
            let r = self.repos.message_repository().clone();
            Box::pin(async move { r.list_for_account(tx, account_id, 10, 0).await })
        })
        .await
        .unwrap()
        .remove(0)
    }

    /// Whether the account has a directory of raw mail and one of attachments.
    fn has_files(&self, account_id: AccountId) -> (bool, bool) {
        let exists = |kind: &str| self.dir.path().join(kind).join(account_id.to_string()).exists();
        (exists("raw"), exists("attachments"))
    }

    /// Search entries of all accounts, including ones no longer in the
    /// database, which a search would not return.
    fn indexed(&self) -> u64 {
        self.index.reader().unwrap().searcher().num_docs()
    }

    /// Writes a search entry the way an indexer that had already read the
    /// message would.
    fn add_to_index(&self, message: &Message) {
        self.index
            .write(|writer| writer.add_document(to_document(self.index.fields(), message, "late body")).map(|_| ()))
            .unwrap();
    }

    /// An account deleted by a version that didn't clean up after it. The job
    /// that parsed its message is still there.
    async fn add_leftover(&self, user_id: UserId, word: &str) -> AccountId {
        let account_id = self.add_account(user_id, word).await;
        let message = self.message(account_id).await;
        let job = ParseMessageJob {
            account_id,
            folder_id: 1,
            uid: 1,
            uidvalidity: 1000,
            content_hash: message.content_hash,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
        };
        transaction(&**self.repos.repository(), |tx| {
            let jobs = self.repos.job_repository().clone();
            Box::pin(async move { jobs.enqueue(tx, &job).await })
        })
        .await
        .unwrap();
        self.execute("UPDATE jobs SET status = 'Completed', completed_at = created_at, version = version + 1 WHERE job_type = 'parse_message'")
            .await;
        self.execute(&format!("DELETE FROM accounts WHERE id = {account_id}")).await;
        account_id
    }

    /// Every file, except the one SQLite uses for its locks. The database's own
    /// files are among them, so a changed row shows too.
    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        fn add(dir: &Path, files: &mut BTreeMap<PathBuf, Vec<u8>>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    add(&path, files);
                } else if !path.ends_with("mailkeep.db-shm") {
                    let content = std::fs::read(&path).unwrap();
                    files.insert(path, content);
                }
            }
        }
        let mut files = BTreeMap::new();
        add(self.dir.path(), &mut files);
        files
    }

    /// Runs `mailkeep leftovers`, typing `answer` at its question. Returns
    /// the exit code, the output and the errors.
    async fn leftovers(&self, delete: &[AccountId], answer: &str) -> (ExitCode, String, String) {
        self.leftovers_with(delete, &mut Typed { answer, asked: None }).await
    }

    async fn leftovers_with(&self, delete: &[AccountId], input: &mut Typed<'_>) -> (ExitCode, String, String) {
        let args = LeftoversArgs {
            delete: delete.to_vec(),
            yes: false,
        };
        let paths = DataPaths {
            metadata_path: self.dir.path().into(),
            storage_path: self.dir.path().into(),
        };
        let (mut output, mut errors) = (vec![], vec![]);
        let mut console = Console {
            input,
            output: &mut output,
            errors: &mut errors,
            is_terminal: true,
        };
        let code = run_in(&args, &paths, &mut console).await;
        (code, String::from_utf8(output).unwrap(), String::from_utf8(errors).unwrap())
    }

    async fn assert_mail_intact(&self, user_id: UserId, account_id: AccountId, word: &str) {
        let message = self.message(account_id).await;
        let raw = self.services.raw_storage_service.get(account_id, &message.content_hash).await.unwrap();
        assert!(String::from_utf8(raw).unwrap().contains(word));
        assert_eq!(self.has_files(account_id), (true, true));
        let results = self.services.search_service.search(user_id, word, 10, 0).await.unwrap();
        assert_eq!(results.hits.iter().map(|h| h.message_id).collect::<Vec<_>>(), [message.id]);
    }

    async fn execute(&self, sql: &str) {
        self.db.execute_unprepared(sql).await.unwrap();
    }

    async fn count_jobs(&self, condition: &str) -> i64 {
        let sql = format!("SELECT COUNT(*) AS n FROM jobs WHERE {condition}");
        let row = self.db.query_one_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap().unwrap();
        row.try_get("", "n").unwrap()
    }

    async fn queue_cleanup(&self, account_id: AccountId) {
        transaction(&**self.repos.repository(), |tx| {
            let jobs = self.repos.job_repository().clone();
            Box::pin(async move { jobs.enqueue(tx, &CleanupAccountJob { account_id }).await })
        })
        .await
        .unwrap();
    }

    /// The cleanup jobs in the order they were queued.
    async fn cleanup_jobs(&self) -> Vec<CleanupRow> {
        let sql = "SELECT status, attempt, version, CAST(scheduled_at AS TEXT) AS scheduled_at, CAST(strftime('%s', scheduled_at) AS INTEGER) - \
                   CAST(strftime('%s', updated_at) AS INTEGER) AS delay FROM jobs WHERE job_type = 'cleanup_account' ORDER BY id";
        let rows = self.db.query_all_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap();
        let read = |row: &QueryResult| CleanupRow {
            status: row.try_get("", "status").unwrap(),
            attempt: row.try_get("", "attempt").unwrap(),
            version: row.try_get("", "version").unwrap(),
            scheduled_at: row.try_get("", "scheduled_at").unwrap(),
            delay: row.try_get("", "delay").unwrap(),
        };
        rows.iter().map(read).collect()
    }

    /// Starts the job worker as the server does, and stops it once `count` jobs
    /// match `condition`.
    async fn run_worker_until(&self, condition: &str, count: i64) {
        let core = self.services.clone();
        let worker = tokio::spawn(async move {
            Toplevel::new(async move |s: &mut SubsystemHandle| {
                s.start(SubsystemBuilder::new("Core", create_core_subsystem(&core).into_subsystem()));
            })
            .handle_shutdown_requests(Duration::from_secs(5))
            .await
        });

        let wait = async {
            while self.count_jobs(condition).await != count {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        };
        let reached = tokio::time::timeout(Duration::from_secs(10), wait).await;

        worker.abort();
        let _ = worker.await;
        assert!(reached.is_ok(), "never {count} jobs with {condition}: {:#?}", self.cleanup_jobs().await);
    }

    /// Starts the job worker, and stops it once only `left` cleanup jobs are
    /// pending or running.
    async fn run_cleanups_until(&self, left: i64) {
        self.run_worker_until("job_type = 'cleanup_account' AND status IN ('Pending', 'Running')", left)
            .await;
        assert_eq!(self.count_jobs("status = 'Failed' OR error_message IS NOT NULL").await, 0);
    }

    /// Makes the second pass due without waiting 10 minutes.
    async fn make_second_pass_due(&self) {
        self.execute("UPDATE jobs SET scheduled_at = created_at, version = version + 1 WHERE status = 'Pending'")
            .await;
    }
}

#[derive(Debug, PartialEq)]
struct CleanupRow {
    status: String,
    attempt: i16,
    version: i32,
    scheduled_at: String,
    /// Seconds from the last change to the next attempt.
    delay: i64,
}

impl CleanupRow {
    /// Checks that the job waits after its failed attempt number `attempt`.
    fn assert_waits_after(&self, attempt: i16) {
        let delay = if attempt < 12 { 30 << attempt } else { 86_400 };
        assert_eq!((self.status.as_str(), self.attempt, self.delay), ("Pending", attempt, delay), "{self:?}");
    }
}

/// One line of input.
struct Typed<'a> {
    answer: &'a str,
    /// Told when the command has asked its question.
    asked: Option<oneshot::Sender<()>>,
}

impl Input for Typed<'_> {
    fn discard_waiting(&mut self) -> io::Result<()> {
        Ok(())
    }

    fn read_line(&mut self) -> io::Result<Vec<u8>> {
        if let Some(asked) = self.asked.take() {
            asked.send(()).unwrap();
        }
        Ok(self.answer.into())
    }
}

// ─── Tests ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn deleting_a_user_removes_all_their_mail_and_nobody_elses() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let bob = stack.add_user("bob").await;
    let work = stack.add_account(alice, "walrus").await;
    let old = stack.add_account(alice, "ostrich").await;
    let bobs = stack.add_account(bob, "badger").await;
    stack.services.account_service.disable(alice, old).await.unwrap();
    assert_eq!(stack.indexed(), 3);

    stack.services.user_service.delete_user(stack.admin, alice).await.unwrap();

    // The deletion itself only records the jobs: two per account.
    assert_eq!(stack.count_jobs("job_type = 'cleanup_account'").await, 4);
    assert_eq!(stack.has_files(work), (true, true));
    assert!(stack.stopped.lock().unwrap().is_empty());

    stack.run_cleanups_until(2).await;

    assert_eq!(stack.has_files(work), (false, false));
    assert_eq!(stack.has_files(old), (false, false));
    assert_eq!(stack.indexed(), 1, "only Bob's message is left in the index");
    let stopped: HashSet<_> = stack.stopped.lock().unwrap().iter().copied().collect();
    assert_eq!(stopped, HashSet::from([work, old]));
    stack.assert_mail_intact(bob, bobs, "badger").await;
}

#[tokio::test]
async fn deleting_one_account_leaves_the_users_others_alone() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let gone = stack.add_account(alice, "walrus").await;
    let kept = stack.add_account(alice, "ostrich").await;

    stack.services.account_service.delete_account(alice, gone).await.unwrap();

    assert_eq!(stack.count_jobs("job_type = 'cleanup_account'").await, 2);
    assert_eq!(stack.has_files(gone), (true, true));
    assert!(stack.stopped.lock().unwrap().is_empty());

    stack.run_cleanups_until(1).await;

    assert_eq!(stack.has_files(gone), (false, false));
    assert_eq!(stack.indexed(), 1);
    assert_eq!(*stack.stopped.lock().unwrap(), [gone]);
    stack.assert_mail_intact(alice, kept, "ostrich").await;
}

/// A sync, parse job or indexer that was busy during the first pass can still
/// write afterwards.
#[tokio::test]
async fn second_pass_removes_what_was_written_after_the_first() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let gone = stack.add_account(alice, "walrus").await;
    let kept = stack.add_account(alice, "ostrich").await;
    let message = stack.message(gone).await;
    stack.services.account_service.delete_account(alice, gone).await.unwrap();
    stack.run_cleanups_until(1).await;
    assert_eq!(stack.has_files(gone), (false, false));
    assert_eq!(stack.indexed(), 1);

    stack.services.raw_storage_service.put_if_absent(gone, b"late mail").await.unwrap();
    stack.services.attachment_storage_service.put_if_absent(gone, b"late attachment").await.unwrap();
    stack.add_to_index(&message);
    assert_eq!(stack.has_files(gone), (true, true));
    assert_eq!(stack.indexed(), 2);

    stack.make_second_pass_due().await;
    stack.run_cleanups_until(0).await;

    assert_eq!(stack.has_files(gone), (false, false));
    assert_eq!(stack.indexed(), 1);
    stack.assert_mail_intact(alice, kept, "ostrich").await;
}

#[tokio::test]
async fn cleanup_interrupted_by_a_restart_finishes_afterwards() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let gone = stack.add_account(alice, "walrus").await;
    stack.services.account_service.delete_account(alice, gone).await.unwrap();

    // The server stopped after the job had started and removed the raw mail.
    let claimed = transaction(&**stack.repos.repository(), |tx| {
        let r = stack.repos.job_repository().clone();
        Box::pin(async move { r.claim_next(tx).await })
    })
    .await
    .unwrap()
    .expect("the first pass is due at once");
    assert_eq!(claimed.job_type, CleanupAccountJob::JOB_TYPE);
    stack.services.raw_storage_service.delete_account(gone).await.unwrap();
    assert_eq!(stack.count_jobs("status = 'Running'").await, 1);
    assert_eq!(stack.has_files(gone), (false, true));
    assert_eq!(stack.indexed(), 1);

    // Starting the worker recovers jobs left running, as at server start.
    stack.run_cleanups_until(1).await;

    assert_eq!(stack.has_files(gone), (false, false));
    assert_eq!(stack.indexed(), 0);
}

/// Every start makes the next attempt, long before it is due.
#[tokio::test]
async fn files_are_removed_after_a_long_storage_outage() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let gone = stack.add_account(alice, "walrus").await;
    let kept = stack.add_account(alice, "ostrich").await;
    stack.services.account_service.delete_account(alice, gone).await.unwrap();
    let second_pass = stack.cleanup_jobs().await.remove(1);
    // The two times are read one after the other.
    assert!(second_pass.attempt == 0 && [599, 600].contains(&second_pass.delay), "{second_pass:?}");
    let move_storage = |from: &str, to: &str| {
        for kind in ["raw", "attachments"] {
            std::fs::rename(stack.dir.path().join(format!("{kind}{from}")), stack.dir.path().join(format!("{kind}{to}"))).unwrap();
        }
    };

    move_storage("", ".away");
    for attempt in 1..=12 {
        stack.run_worker_until(&format!("attempt = {attempt} AND status = 'Pending'"), 1).await;
        let jobs = stack.cleanup_jobs().await;
        jobs[0].assert_waits_after(attempt);
        assert_eq!(jobs[1], second_pass, "it hasn't run yet, so a start leaves it alone");
    }

    // The second pass gets no fewer attempts than the first.
    stack.make_second_pass_due().await;
    for attempt in 1..=12 {
        let both = format!("attempt IN ({attempt}, {}) AND status = 'Pending'", attempt + 12);
        stack.run_worker_until(&both, 2).await;
        let jobs = stack.cleanup_jobs().await;
        jobs[0].assert_waits_after(attempt + 12);
        jobs[1].assert_waits_after(attempt);
    }

    move_storage(".away", "");
    assert_eq!(stack.has_files(gone), (true, true));
    stack.run_worker_until("status = 'Completed'", 2).await;

    assert_eq!(stack.has_files(gone), (false, false));
    assert_eq!(stack.indexed(), 1);
    stack.assert_mail_intact(alice, kept, "ostrich").await;
}

/// New mail must not bring back the folders, or the cleanup would find nothing
/// to remove and count as finished.
#[tokio::test]
async fn new_mail_during_a_storage_outage_does_not_finish_a_cleanup() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let gone = stack.add_account(alice, "walrus").await;
    let kept = stack.add_account(alice, "ostrich").await;
    stack.services.account_service.delete_account(alice, gone).await.unwrap();
    let (storage, away) = (["raw", "attachments"], stack.dir.path().join("away"));
    std::fs::create_dir(&away).unwrap();
    for name in storage {
        std::fs::rename(stack.dir.path().join(name), away.join(name)).unwrap();
    }

    let message = IngestRequest {
        account_id: kept,
        folder_id: 1,
        uid: 2,
        uidvalidity: 1000,
        internal_date: Utc::now(),
        flags: MessageFlags::default(),
        raw_bytes: "Subject: new\r\n\r\nbody\r\n".into(),
    };
    for attempt in 1..=2 {
        let error = stack.services.ingest_service.ingest_raw(message.clone()).await.unwrap_err();
        assert!(matches!(error, Error::StorageUnavailable(_)), "{error}");
        let error = stack.services.attachment_storage_service.put_if_absent(kept, b"new").await.unwrap_err();
        assert!(matches!(error, Error::StorageUnavailable(_)), "{error}");
        assert!(storage.iter().all(|name| !stack.dir.path().join(name).exists()));

        stack.run_worker_until(&format!("attempt = {attempt} AND status = 'Pending'"), 1).await;
        stack.cleanup_jobs().await[0].assert_waits_after(attempt);
    }
    assert_eq!(stack.count_jobs("job_type = 'parse_message'").await, 0);

    for name in storage {
        std::fs::rename(away.join(name), stack.dir.path().join(name)).unwrap();
    }
    stack.services.ingest_service.ingest_raw(message).await.unwrap();
    stack.run_worker_until("job_type = 'cleanup_account' AND status = 'Completed'", 1).await;
    assert_eq!((stack.has_files(gone), stack.has_files(kept)), ((false, false), (true, true)));
}

/// Without the accounts table, the check that the account is gone fails.
#[tokio::test]
async fn no_attempt_removes_anything_unless_the_account_is_known_to_be_gone() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let gone = stack.add_account(alice, "walrus").await;
    let kept = stack.add_account(alice, "ostrich").await;
    stack.services.account_service.delete_account(alice, gone).await.unwrap();
    stack.execute("DELETE FROM jobs WHERE id = (SELECT MAX(id) FROM jobs)").await;
    stack.queue_cleanup(kept).await;

    stack.execute("ALTER TABLE accounts RENAME TO accounts_away").await;
    for attempt in 1..=12 {
        stack.run_worker_until(&format!("attempt = {attempt} AND status = 'Pending'"), 2).await;
        assert_eq!((stack.has_files(gone), stack.has_files(kept)), ((true, true), (true, true)));
        assert_eq!(stack.indexed(), 2);
    }
    assert_eq!(stack.count_jobs("error_message LIKE '%check that the account is gone%'").await, 2);
    assert!(stack.stopped.lock().unwrap().is_empty());

    stack.execute("ALTER TABLE accounts_away RENAME TO accounts").await;
    stack.run_worker_until("status = 'Completed'", 2).await;
    assert_eq!(stack.has_files(gone), (false, false));
    stack.assert_mail_intact(alice, kept, "ostrich").await;

    for attempt in [2, 11, 1000, i16::MAX] {
        stack
            .execute(&format!(
                "UPDATE jobs SET status = 'Pending', completed_at = NULL, attempt = {attempt} - 1, version = version + 1 WHERE json_extract(payload, \
                 '$.account_id') = {kept}"
            ))
            .await;
        stack.run_worker_until(&format!("attempt = {attempt} AND status = 'Completed'"), 1).await;
        stack.assert_mail_intact(alice, kept, "ostrich").await;
    }
    assert_eq!(*stack.stopped.lock().unwrap(), [gone]);
}

/// Unreleased builds gave up after ten attempts.
#[tokio::test]
async fn a_cleanup_that_was_given_up_stays_failed_until_it_is_queued_by_hand() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    stack.add_account(alice, "badger").await;
    let gone = stack.add_leftover(alice, "walrus").await;
    stack.queue_cleanup(gone).await;
    stack
        .execute(
            "UPDATE jobs SET status = 'Failed', attempt = 10, completed_at = created_at, error_message = 'disk broke', version = version + 1 WHERE job_type = \
             'cleanup_account'",
        )
        .await;
    let given_up = stack.cleanup_jobs().await;

    // Another cleanup shows when the start is over. Its account has no files.
    stack.queue_cleanup(1).await;
    let completed = "job_type = 'cleanup_account' AND status = 'Completed'";
    stack.run_worker_until(completed, 1).await;
    assert_eq!(stack.cleanup_jobs().await[..1], given_up);
    assert_eq!(stack.has_files(gone), (true, true));

    let (code, _, errors) = stack.leftovers(&[gone], "y\n").await;
    assert_eq!((code, errors.as_str()), (ExitCode::SUCCESS, ""));
    stack.run_worker_until(completed, 2).await;
    assert_eq!(stack.cleanup_jobs().await[..1], given_up);
    assert_eq!(stack.has_files(gone), (false, false));
}

/// Users deleted before mail was cleaned up left their search entries behind.
#[tokio::test]
async fn upgrading_rebuilds_the_index_without_deleted_users_mail() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let bob = stack.add_user("bob").await;
    stack.add_account(alice, "walrus").await;
    let work = stack.add_account(bob, "badger").await;
    let home = stack.add_account(bob, "ostrich").await;

    // No worker runs here, so like an earlier release this removes the rows and
    // leaves the search entry.
    stack.services.user_service.delete_user(stack.admin, alice).await.unwrap();
    assert_eq!(stack.indexed(), 3);

    // Version 2 is what earlier releases wrote.
    std::fs::write(stack.dir.path().join("index").join("schema_version"), "2").unwrap();
    stack.indexer.reindex_to_idle().await.unwrap();

    assert_eq!(stack.indexed(), 2, "only Bob's messages are left in the index");
    stack.assert_mail_intact(bob, work, "badger").await;
    stack.assert_mail_intact(bob, home, "ostrich").await;
}

/// Fails the deletion at different points, each after something was already
/// written in its transaction.
#[tokio::test]
async fn failed_deletion_keeps_everything_and_records_no_jobs() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let account = stack.add_account(alice, "walrus").await;
    let session = NewSession::new("alice-phone", "{}", Utc::now() + chrono::Duration::hours(1)).unwrap();
    stack.services.auth_service.store(session.with_user_id(Some(alice))).await.unwrap();

    let second_job = "BEFORE INSERT ON jobs WHEN (SELECT COUNT(*) FROM jobs) = 1";
    let cases = [
        ("user", second_job),
        ("user", "BEFORE DELETE ON users"),
        ("user", "BEFORE DELETE ON sessions"),
        ("account", second_job),
        ("account", "BEFORE DELETE ON accounts"),
    ];
    for (deleted, failure) in cases {
        stack
            .execute(&format!("CREATE TRIGGER fail_deletion {failure} BEGIN SELECT RAISE(ABORT, 'simulated'); END"))
            .await;

        let error = if deleted == "user" {
            stack.services.user_service.delete_user(stack.admin, alice).await.map(|_| ()).unwrap_err()
        } else {
            stack.services.account_service.delete_account(alice, account).await.unwrap_err()
        };

        assert!(error.to_string().contains("simulated"), "{deleted}, {failure}: {error}");
        stack.execute("DROP TRIGGER fail_deletion").await;
        assert_eq!(stack.count_jobs("1 = 1").await, 0, "{deleted}, {failure}");
        assert!(stack.services.user_service.find_by_id(alice).await.unwrap().is_some());
        assert_eq!(stack.services.auth_service.get_ids().await.unwrap(), ["alice-phone"]);
        stack.assert_mail_intact(alice, account, "walrus").await;
    }

    // Without the failure, the same deletion goes through.
    stack.services.user_service.delete_user(stack.admin, alice).await.unwrap();
    assert_eq!(stack.count_jobs("1 = 1").await, 2);
}

#[tokio::test]
async fn leftovers_are_deleted_only_for_the_account_named() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let kept = stack.add_account(alice, "badger").await;
    let named = stack.add_leftover(alice, "walrus").await;
    let other = stack.add_leftover(alice, "ostrich").await;
    let unrecognized = AccountToken::generate().id();
    stack.services.raw_storage_service.put_if_absent(unrecognized, b"mail").await.unwrap();
    // Not mail, so it is neither listed nor deleted.
    std::fs::write(stack.dir.path().join(ACCEPT_FILE), "").unwrap();
    let before = stack.files();

    let (code, output, errors) = stack.leftovers(&[], "y\n").await;

    assert_eq!((code, errors.as_str()), (ExitCode::SUCCESS, ""));
    assert!(output.starts_with("2 deleted accounts still have mail in storage:\n"), "{output}");
    for id in [named, other, unrecognized] {
        assert!(output.contains(&format!("\n  {}  (folder {id})\n", AccountToken::new(id))), "{output}");
    }
    assert!(!output.contains(&kept.to_string()) && !output.contains(ACCEPT_FILE), "{output}");
    assert!(stack.files() == before, "listing changes no file and no row");

    let (code, output, errors) = stack.leftovers(&[named, unrecognized], "y\n").await;

    let refusal = format!(
        "Error: {} is unrecognized and can't be deleted here. Nothing was changed.\n",
        AccountToken::new(unrecognized)
    );
    assert_eq!((code, output.as_str(), errors), (ExitCode::FAILURE, "", refusal));
    assert!(stack.files() == before, "a refusal changes no file and no row");

    let (code, output, errors) = stack.leftovers(&[named], "y\n").await;

    assert_eq!((code, errors.as_str()), (ExitCode::SUCCESS, ""));
    assert!(output.contains("\nQueued. "), "{output}");
    assert_eq!(stack.has_files(named), (true, true), "the command itself deletes nothing");
    assert_eq!(stack.count_jobs("job_type = 'cleanup_account'").await, 1);

    stack.run_cleanups_until(0).await;

    assert_eq!(stack.has_files(named), (false, false));
    let mut left = before;
    left.retain(|path, _| {
        ["raw", "attachments", ACCEPT_FILE]
            .iter()
            .any(|kind| path.starts_with(stack.dir.path().join(kind)))
    });
    left.retain(|path, _| !path.iter().any(|part| part == named.to_string().as_str()));
    let files = stack.files();
    for (path, content) in &left {
        assert_eq!(files.get(path), Some(content), "{}", path.display());
    }
    assert_eq!((stack.has_files(other), stack.has_files(unrecognized)), ((true, true), (true, false)));
    stack.assert_mail_intact(alice, kept, "badger").await;

    let (_, output, _) = stack.leftovers(&[], "y\n").await;
    assert!(output.starts_with("1 deleted account still has mail in storage:\n"), "{output}");
    assert!(!output.contains(&named.to_string()), "{output}");
}

/// The server holds the lock from before the command lists until the command
/// has its answer and wants to queue.
#[tokio::test]
async fn leftovers_can_be_queued_while_the_server_writes() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    stack.add_account(alice, "badger").await;
    let leftover = stack.add_leftover(alice, "walrus").await;
    let (writing, is_writing) = oneshot::channel();
    let (asked, was_asked) = oneshot::channel();
    let committed = Mutex::new(false);

    let server = transaction(&**stack.repos.repository(), |tx| {
        let jobs = stack.repos.job_repository().clone();
        Box::pin(async move {
            jobs.enqueue(tx, &CleanupAccountJob { account_id: 1 }).await?;
            writing.send(()).unwrap();
            was_asked.await.unwrap();
            // Until the command's own transaction waits for the lock.
            tokio::time::sleep(Duration::from_millis(200)).await;
            Ok(())
        })
    });
    let server = async {
        server.await.unwrap();
        *committed.lock().unwrap() = true;
    };
    let command = async {
        is_writing.await.unwrap();
        let result = stack
            .leftovers_with(
                &[leftover],
                &mut Typed {
                    answer: "y\n",
                    asked: Some(asked),
                },
            )
            .await;
        assert!(*committed.lock().unwrap(), "the command waited for the server");
        result
    };
    let ((), (code, _, errors)) = tokio::join!(server, command);

    assert_eq!((code, errors.as_str()), (ExitCode::SUCCESS, ""));
    assert_eq!(stack.count_jobs("job_type = 'cleanup_account' AND status = 'Pending'").await, 2);
}

/// Without a server, SQLite's extra files would stay if it weren't.
#[tokio::test]
async fn leftovers_closes_the_database_however_it_ends() {
    let stack = setup().await;
    let alice = stack.add_user("alice").await;
    let kept = stack.add_account(alice, "badger").await;
    let leftover = stack.add_leftover(alice, "walrus").await;
    stack.repos.repository().close().await.unwrap();
    let database_files = || {
        let entries = std::fs::read_dir(stack.dir.path()).unwrap();
        let names = entries.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names.filter(|name| name.starts_with("mailkeep.db")).collect::<Vec<_>>()
    };
    assert_eq!(database_files(), ["mailkeep.db"]);

    for (delete, answer, code) in [
        (vec![], "", ExitCode::SUCCESS),
        (vec![kept], "", ExitCode::FAILURE),
        (vec![leftover], "n\n", ExitCode::FAILURE),
        (vec![leftover], "y\n", ExitCode::SUCCESS),
    ] {
        assert_eq!(stack.leftovers(&delete, answer).await.0, code, "{delete:?} {answer:?}");
        assert_eq!(database_files(), ["mailkeep.db"], "{delete:?} {answer:?}");
    }
}

//! Comparing real files with a real SQLite database, while a server has both
//! open and changes them.

use std::{
    collections::{BTreeSet, HashSet},
    fs,
    io::{self, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    pin::Pin,
    process::ExitCode,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use mailkeep::{
    check::{Console, run_in},
    config::{ArchiveSettings, DataPaths, database_url},
};
use mk_core::{
    CoreServices, Error,
    account::{AccountId, AccountToken, CreateAccountParams, PartialAccountInput},
    archive_check::{
        ArchiveCheckService, CheckControl, CheckReport, Failure, FileProblem, Lookup, MassFailure, MassFailureCause, ProblemFile, create_archive_check_service,
    },
    create_core_subsystem,
    crypto::create_cipher_service,
    folder::NewFolderRequest,
    imap::{ImapServerConfig, TlsMode},
    ingest::IngestRequest,
    message::MessageFlags,
    storage::{FileCheck, StorageCheckService, StoredFileKind, StoredFiles},
    test_support::default_external_services_builder,
    types::{ContentHash, EmailAddress},
    user::{NewUser, UserId},
};
use mk_database::{create_repository_service, open_database, open_existing_database};
use mk_storage::{create_filesystem_storage, open_filesystem_storage_check};
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement};
use secrecy::SecretString;
use tempfile::TempDir;
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle, Toplevel};

const SECRET: &str = "the right secret";

const SIMPLE_ATTACHMENT: &[u8] = include_bytes!("../fixtures/simple_attachment.eml");
const NO_FROM: &[u8] = include_bytes!("../fixtures/no_from.eml");
const DEDUP_A: &[u8] = include_bytes!("../fixtures/dedup_a.eml");
const DEDUP_B: &[u8] = include_bytes!("../fixtures/dedup_b.eml");
/// The content of the attachment that all the fixtures have.
const ATTACHMENT: &[u8] = b"Hello, attachment!";

struct Server {
    services: Arc<CoreServices>,
    db: DatabaseConnection,
    user: UserId,
}

fn url(dir: &Path) -> String {
    database_url(dir)
}

fn storage_dir(dir: &Path) -> PathBuf {
    dir.join("storage")
}

fn received() -> DateTime<Utc> {
    "2026-11-03T14:22:00Z".parse().unwrap()
}

impl Server {
    /// Starts with the database and storage in `dir`. No job worker runs.
    async fn start(dir: &Path, secret: &str) -> Self {
        let db = open_database(&url(dir)).await.unwrap();
        let repos = create_repository_service(db.clone()).await.unwrap();
        let cipher = create_cipher_service(secret);
        fs::create_dir_all(storage_dir(dir)).unwrap();
        let storage = create_filesystem_storage(&storage_dir(dir), cipher.clone());
        storage.storage_setup_service.prepare().await.unwrap();
        let services = mk_core::create_services(
            default_external_services_builder()
                .repository_service(repos)
                .cipher_service(cipher)
                .raw_storage_service(storage.raw_storage_service)
                .attachment_storage_service(storage.attachment_storage_service)
                .build()
                .unwrap(),
        )
        .unwrap();
        mk_parser::register_handlers(&services);
        let name = format!("user{}", AccountToken::generate().id());
        let new_user = NewUser::new(&name, "password-hash", format!("{name}@example.com"), HashSet::new(), "Test User", false).unwrap();
        let user = services.user_service.add_user(new_user).await.unwrap().id;
        Self { services, db, user }
    }

    /// Adds an account with the folder `INBOX`.
    async fn add_account(&self) -> Mailbox {
        let params = CreateAccountParams {
            user_id: self.user,
            display_name: "Work".into(),
            email_address: EmailAddress::new("anna@example.com").unwrap(),
            server: ImapServerConfig {
                host: "imap.example.com".into(),
                port: 993,
                tls: TlsMode::Tls,
            },
            username: "anna".into(),
            password: SecretString::from("hunter2".to_string()),
        };
        let account_id = self.services.account_service.create_account(params).await.unwrap().id;
        let inbox = NewFolderRequest {
            path: "INBOX".into(),
            display_name: None,
            special_use: None,
            uidvalidity: Some(1),
        };
        let folders = self.services.folder_service.create_folders_for_account(account_id, vec![inbox]).await.unwrap();
        Mailbox {
            services: self.services.clone(),
            account_id,
            folder_id: folders[0].id,
        }
    }

    /// Saves the password of another server's account with this one's secret.
    async fn enter_password(&self, user: UserId, account_id: AccountId) {
        let accounts = &self.services.account_service;
        let version = accounts.get_account(user, account_id).await.unwrap().version;
        let new_password = PartialAccountInput {
            password: Some(SecretString::from("hunter2".to_string())),
            ..PartialAccountInput::default()
        };
        accounts.update_account(user, account_id, version, new_password).await.unwrap();
    }

    /// Runs the job worker until every message is processed.
    async fn process_mail(&self) {
        let core = self.services.clone();
        let worker = tokio::spawn(async move {
            Toplevel::new(async move |s: &mut SubsystemHandle| {
                s.start(SubsystemBuilder::new("Core", create_core_subsystem(&core).into_subsystem()));
            })
            .handle_shutdown_requests(Duration::from_secs(5))
            .await
            .unwrap();
        });
        for _ in 0..200 {
            if self.text("SELECT CAST(COUNT(*) AS TEXT) AS text FROM jobs WHERE status <> 'Completed'").await == "0" {
                worker.abort();
                let _ = worker.await;
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("the jobs weren't done in time");
    }

    /// The result of a query that returns one text.
    async fn text(&self, sql: &str) -> String {
        let row = self.db.query_one_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap().unwrap();
        row.try_get::<Option<String>>("", "text").unwrap().unwrap_or_default()
    }

    /// Every value in the database.
    async fn all_rows(&self) -> Vec<String> {
        let tables = self.text("SELECT GROUP_CONCAT(name) AS text FROM sqlite_master WHERE type = 'table'").await;
        let mut rows = vec![];
        for table in tables.split(',') {
            let columns = self
                .text(&format!(
                    "SELECT GROUP_CONCAT('quote(\"' || name || '\")', ' || '','' || ') AS text FROM pragma_table_info('{table}')"
                ))
                .await;
            rows.push(
                self.text(&format!("SELECT '{table}: ' || GROUP_CONCAT({columns}, '; ') AS text FROM \"{table}\""))
                    .await,
            );
        }
        rows
    }
}

struct Mailbox {
    services: Arc<CoreServices>,
    account_id: AccountId,
    folder_id: u64,
}

impl Mailbox {
    /// Stores a message as a sync does, with its parse job.
    async fn receive(&self, content: &[u8]) {
        let request = IngestRequest {
            account_id: self.account_id,
            folder_id: self.folder_id,
            uid: u32::from_be_bytes(ContentHash::compute(content).as_bytes()[..4].try_into().unwrap()),
            uidvalidity: 1,
            internal_date: received(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::copy_from_slice(content),
        };
        self.services.ingest_service.ingest_raw(request).await.unwrap();
    }
}

fn relative_path(account_id: AccountId, kind: StoredFileKind, content: &[u8]) -> String {
    let root = match kind {
        StoredFileKind::Message => "raw",
        StoredFileKind::Attachment => "attachments",
    };
    let hash = ContentHash::compute(content).as_hex();
    format!("{root}/{account_id}/{}/{}/{hash}.bin", &hash[..2], &hash[2..4])
}

fn message_file(dir: &Path, account_id: AccountId, content: &[u8]) -> PathBuf {
    storage_dir(dir).join(relative_path(account_id, StoredFileKind::Message, content))
}

fn cut_off(path: &Path) {
    let bytes = fs::read(path).unwrap();
    fs::write(path, &bytes[..bytes.len() / 2]).unwrap();
}

/// Every item below `dir`, with its date and the content of files.
fn all_files(dir: &Path) -> Vec<(PathBuf, SystemTime, Vec<u8>)> {
    let mut items = vec![];
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let metadata = path.metadata().unwrap();
        if metadata.is_dir() {
            items.extend(all_files(&path));
        }
        // One of them can't be read.
        let content = if metadata.is_file() { fs::read(&path).unwrap_or_default() } else { vec![] };
        items.push((path, metadata.modified().unwrap(), content));
    }
    items.sort();
    items
}

type Change = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Makes a change just before the file with the given number is checked,
/// counted from 1. With 0, before storage is listed, which is after the
/// database was read.
struct ChangedMeanwhile {
    storage: Arc<dyn StorageCheckService>,
    before: usize,
    change: tokio::sync::Mutex<Option<Change>>,
    checked: Mutex<usize>,
}

#[async_trait]
impl StorageCheckService for ChangedMeanwhile {
    async fn accounts(&self) -> Result<BTreeSet<AccountId>, Error> {
        if self.before == 0 {
            self.change.lock().await.take().unwrap().await;
        }
        self.storage.accounts().await
    }

    async fn files(&self, account_id: AccountId) -> Result<StoredFiles, Error> {
        self.storage.files(account_id).await
    }

    async fn check(&self, account_id: AccountId, kind: StoredFileKind, hash: &ContentHash) -> Result<FileCheck, Error> {
        let number = {
            let mut checked = self.checked.lock().unwrap();
            *checked += 1;
            *checked
        };
        if number == self.before {
            self.change.lock().await.take().unwrap().await;
        }
        self.storage.check(account_id, kind, hash).await
    }

    fn relative_path(&self, account_id: AccountId, kind: StoredFileKind, hash: &ContentHash) -> String {
        self.storage.relative_path(account_id, kind, hash)
    }
}

async fn open_storage(dir: &Path, secret: &str) -> Arc<dyn StorageCheckService> {
    open_filesystem_storage_check(&storage_dir(dir), create_cipher_service(secret)).await.unwrap()
}

/// The service as the command builds it, with its own database connection.
async fn command(dir: &Path, secret: &str, storage: Arc<dyn StorageCheckService>) -> Arc<dyn ArchiveCheckService> {
    let repos = open_existing_database(&url(dir)).await.unwrap();
    create_archive_check_service(repos, storage, create_cipher_service(secret))
}

async fn try_check(dir: &Path, secret: &str) -> Result<CheckReport, Error> {
    let storage = open_storage(dir, secret).await;
    command(dir, secret, storage).await.check(&CheckControl::default()).await
}

/// Check while `change` is made, at the time that `before` stands for in
/// [`ChangedMeanwhile`].
async fn check_during(dir: &Path, before: usize, change: impl Future<Output = ()> + Send + 'static) -> Result<CheckReport, Error> {
    let storage = Arc::new(ChangedMeanwhile {
        storage: open_storage(dir, SECRET).await,
        before,
        change: tokio::sync::Mutex::new(Some(Box::pin(change))),
        checked: Mutex::new(0),
    });
    let result = command(dir, SECRET, storage.clone()).await.check(&CheckControl::default()).await;
    assert!(storage.change.lock().await.is_none(), "the change was never made");
    result
}

fn find<'a>(report: &'a CheckReport, kind: StoredFileKind, content: &[u8]) -> &'a FileProblem {
    let hash = ContentHash::compute(content).as_hex();
    let root = if kind == StoredFileKind::Message { "raw/" } else { "attachments/" };
    let mut files = report.accounts.iter().flat_map(|account| &account.files);
    files.find(|file| file.path.starts_with(root) && file.path.contains(&hash)).unwrap()
}

#[tokio::test]
async fn every_kind_of_damage_is_found_and_nothing_is_changed() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let mailbox = server.add_account().await;
    let account_id = mailbox.account_id;
    for content in [SIMPLE_ATTACHMENT, NO_FROM, DEDUP_A, DEDUP_B] {
        mailbox.receive(content).await;
    }
    server.process_mail().await;
    // Never processed.
    for content in [b"good", b"gone", b"lock"] {
        mailbox.receive(content).await;
    }
    let file = |content: &[u8]| message_file(dir.path(), account_id, content);
    fs::write(file(SIMPLE_ATTACHMENT), b"").unwrap();
    cut_off(&file(NO_FROM));
    fs::copy(file(b"good"), file(DEDUP_A)).unwrap();
    let mut mixed = fs::read(file(DEDUP_B)).unwrap();
    mixed[100..].reverse();
    fs::write(file(DEDUP_B), mixed).unwrap();
    fs::remove_file(file(b"gone")).unwrap();
    fs::set_permissions(file(b"lock"), fs::Permissions::from_mode(0o000)).unwrap();
    // Root can read it nevertheless.
    let is_root = fs::read(file(b"lock")).is_ok();
    let attachment = relative_path(account_id, StoredFileKind::Attachment, ATTACHMENT);
    cut_off(&storage_dir(dir.path()).join(&attachment));
    let before = (all_files(&storage_dir(dir.path())), server.all_rows().await);

    let report = try_check(dir.path(), SECRET).await.unwrap();

    assert_eq!((all_files(&storage_dir(dir.path())), server.all_rows().await), before);
    assert!(
        before
            .1
            .iter()
            .any(|rows| rows.starts_with("messages: ") && rows.contains("No from header test"))
    );
    assert_eq!((report.progress.checked.messages, report.progress.checked.attachments), (7, 1));
    assert_eq!(report.progress.checked, report.progress.total);
    assert_eq!(report.problem_count(), if is_root { 6 } else { 7 });
    assert_eq!(report.accounts[0].display_name.as_deref(), Some("Work"));
    assert_eq!(report.accounts[0].email_address.as_deref(), Some("anna@example.com"));
    for (content, subject, sender) in [
        (SIMPLE_ATTACHMENT, "Simple attachment test", Some("alice@example.com")),
        (NO_FROM, "No from header test", None),
        (DEDUP_A, "Dedup test message A", Some("alice@example.com")),
        (DEDUP_B, "Dedup test message B", Some("carol@example.com")),
    ] {
        let problem = find(&report, StoredFileKind::Message, content);
        assert_eq!(problem.failure, Failure::Damaged, "{subject}");
        assert_eq!(problem.path, relative_path(account_id, StoredFileKind::Message, content));
        let ProblemFile::Message(Lookup::Found(message)) = &problem.file else {
            panic!("{problem:?}");
        };
        assert_eq!((message.subject.as_deref(), message.sender.as_deref()), (Some(subject), sender));
        assert_eq!(
            (message.received, message.folders.as_slice()),
            (Some(received()), ["INBOX".to_owned()].as_slice())
        );
    }

    let gone = find(&report, StoredFileKind::Message, b"gone");
    assert_eq!(gone.failure, Failure::Missing);
    let ProblemFile::Message(Lookup::Found(message)) = &gone.file else {
        panic!("{gone:?}");
    };
    assert_eq!(
        (message.received, message.folders.as_slice()),
        (Some(received()), ["INBOX".to_owned()].as_slice())
    );
    if !is_root {
        assert_eq!(
            find(&report, StoredFileKind::Message, b"lock").failure,
            Failure::Unreadable("Permission denied".into())
        );
    }

    let problem = find(&report, StoredFileKind::Attachment, ATTACHMENT);
    assert_eq!((&problem.failure, &problem.path), (&Failure::Damaged, &attachment));
    let ProblemFile::Attachment(Lookup::Found(found)) = &problem.file else {
        panic!("{problem:?}");
    };
    assert_eq!(found.details.other_messages, 2);
    assert_eq!(found.message_file, Some(FileCheck::Damaged));
}

#[tokio::test]
async fn an_unreadable_folder_is_reported_once() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let mailbox = server.add_account().await;
    mailbox.receive(b"one").await;
    mailbox.receive(b"two").await;
    let folder = storage_dir(dir.path()).join(format!("raw/{}", mailbox.account_id));
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o000)).unwrap();
    let is_root = fs::read_dir(&folder).is_ok();

    let report = try_check(dir.path(), SECRET).await;
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o755)).unwrap();

    if is_root {
        return;
    }
    let account = &report.unwrap().accounts[0];
    assert_eq!(account.files, []);
    assert_eq!(account.folders.len(), 1);
    assert_eq!(account.folders[0].path, format!("raw/{}", mailbox.account_id));
    assert_eq!(
        (account.folders[0].reason.as_str(), account.folders[0].expected_files),
        ("Permission denied", 2)
    );
}

#[tokio::test]
async fn what_the_server_does_during_the_check_is_not_reported() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let (kept, deleted) = (server.add_account().await, server.add_account().await);
    for content in [b"one", b"two"] {
        kept.receive(content).await;
        deleted.receive(content).await;
    }
    let replaced = message_file(dir.path(), kept.account_id, b"one");
    cut_off(&replaced);
    cut_off(&message_file(dir.path(), deleted.account_id, b"one"));
    fs::remove_file(message_file(dir.path(), deleted.account_id, b"two")).unwrap();
    // It does find them without the changes.
    assert_eq!(try_check(dir.path(), SECRET).await.unwrap().problem_count(), 3);

    let (services, user) = (server.services.clone(), server.user);
    // Four files, and then the failures again.
    let report = check_during(dir.path(), 5, async move {
        kept.receive(b"new").await;
        kept.receive(b"one").await;
        services.account_service.delete_account(user, deleted.account_id).await.unwrap();
        services.raw_storage_service.delete_account(deleted.account_id).await.unwrap();
    })
    .await
    .unwrap();

    assert_eq!(report.accounts, []);
    assert_eq!((report.problem_count(), report.unknown_folders), (0, 0));
    assert_eq!(report.progress.checked.messages, 4);
    // The change was real.
    let report = try_check(dir.path(), SECRET).await.unwrap();
    assert_eq!((report.problem_count(), report.progress.checked.messages), (0, 3));
}

#[tokio::test]
async fn mail_stored_after_the_database_was_read_is_checked_but_not_missing() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let mailbox = server.add_account().await;
    mailbox.receive(b"old").await;

    let report = check_during(dir.path(), 0, async move { mailbox.receive(b"new").await }).await.unwrap();

    assert_eq!((report.problem_count(), report.unknown_folders), (0, 0));
    assert_eq!(report.progress.checked.messages, 2);
}

#[tokio::test]
async fn storage_removed_halfway_is_an_error() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let mailbox = server.add_account().await;
    for content in [b"one", b"two"] {
        mailbox.receive(content).await;
    }
    let raw = storage_dir(dir.path()).join("raw");
    let away = dir.path().join("away");

    let moved = raw.clone();
    let result = check_during(dir.path(), 2, async move { fs::rename(moved, away).unwrap() }).await;

    match result {
        Err(Error::StorageLost(path)) => assert_eq!(path, raw.display().to_string()),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_wrong_secret_is_recognized() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    server.add_account().await.receive(b"one").await;

    let error = try_check(dir.path(), "another secret").await.unwrap_err();

    assert!(matches!(error, Error::WrongEncryptionSecret), "{error:?}");
}

#[tokio::test]
async fn mail_saved_with_an_earlier_secret_is_one_line() {
    let dir = TempDir::new().unwrap();
    let old_server = Server::start(dir.path(), "an earlier secret").await;
    let mailbox = old_server.add_account().await;
    for n in 0..25 {
        mailbox.receive(format!("old {n}").as_bytes()).await;
    }
    let server = Server::start(dir.path(), SECRET).await;
    server.enter_password(old_server.user, mailbox.account_id).await;
    let mailbox = Mailbox {
        services: server.services.clone(),
        ..mailbox
    };
    mailbox.receive(b"new").await;

    let report = try_check(dir.path(), SECRET).await.unwrap();

    let line = MassFailure {
        cause: MassFailureCause::Undecryptable,
        kind: StoredFileKind::Message,
        failed: 25,
        total: 26,
    };
    assert_eq!(report.accounts[0].mass_failures, [line]);
    assert_eq!(report.problem_count(), 1);
}

#[tokio::test]
async fn mail_of_deleted_accounts_is_only_counted() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let (kept, deleted) = (server.add_account().await, server.add_account().await);
    kept.receive(b"one").await;
    deleted.receive(b"two").await;
    cut_off(&message_file(dir.path(), deleted.account_id, b"two"));
    server.services.account_service.delete_account(server.user, deleted.account_id).await.unwrap();

    let report = try_check(dir.path(), SECRET).await.unwrap();

    assert_eq!((report.problem_count(), report.unknown_folders), (0, 1));
    assert_eq!(report.progress.checked.messages, 1);
}

fn settings(dir: &Path, secret: &str) -> ArchiveSettings {
    ArchiveSettings {
        paths: DataPaths {
            metadata_path: dir.into(),
            storage_path: storage_dir(dir),
        },
        encryption_secret: SecretString::from(secret.to_string()),
    }
}

/// Runs `mailkeep check`, with Ctrl+C pressed this many times at its start.
/// Returns the exit code, the output and the errors.
async fn run_command(dir: &Path, secret: &str, mut interrupts: usize) -> (ExitCode, String, String) {
    let settings = settings(dir, secret);
    let (mut output, mut errors) = (vec![], vec![]);
    let mut console = Console {
        output: &mut output,
        errors: &mut errors,
        columns: &|| Some(80),
    };
    let interrupted = async || {
        if interrupts == 0 {
            std::future::pending::<()>().await;
        }
        interrupts -= 1;
    };
    let code = run_in(&settings, &mut console, interrupted).await;
    (code, String::from_utf8(output).unwrap(), String::from_utf8(errors).unwrap())
}

#[tokio::test]
async fn the_command_reports_changes_nothing_and_never_shows_a_secret() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let mailbox = server.add_account().await;
    for content in [SIMPLE_ATTACHMENT, NO_FROM] {
        mailbox.receive(content).await;
    }
    server.process_mail().await;
    cut_off(&message_file(dir.path(), mailbox.account_id, SIMPLE_ATTACHMENT));
    fs::remove_file(message_file(dir.path(), mailbox.account_id, NO_FROM)).unwrap();
    let state = async || (all_files(&storage_dir(dir.path())), server.all_rows().await);
    let before = state().await;

    let found = run_command(dir.path(), SECRET, 0).await;
    let wrong_secret = run_command(dir.path(), "another secret", 0).await;
    let stopped = run_command(dir.path(), SECRET, 1).await;
    let quit = run_command(dir.path(), SECRET, 2).await;

    assert_eq!(state().await, before);
    let (damaged, missing) = (
        relative_path(mailbox.account_id, StoredFileKind::Message, SIMPLE_ATTACHMENT),
        relative_path(mailbox.account_id, StoredFileKind::Message, NO_FROM),
    );
    assert_eq!(found.0, ExitCode::from(3));
    let (first_line, problems) = found.1.split_once("\n\n").unwrap();
    assert!(
        first_line.starts_with("Checked 2 messages and 1 attachment (") && first_line.ends_with("). 2 problems found."),
        "{first_line}"
    );
    assert_eq!(
        problems,
        format!(
            "Work, anna@example.com  ({})

  Damaged message
    Received 2026-11-03 14:22 in \"INBOX\"
    From alice@example.com: \"Simple attachment test\"
    {damaged}

  Missing message
    Received 2026-11-03 14:22 in \"INBOX\"
    Subject: \"No from header test\"
    {missing}

Don't delete the messages listed as damaged or missing from your mail server.
It may have the only good copy.

If you have a backup of the storage folder, you can restore a file to the same
place, and then run this again.

Nothing was changed. Dates are in UTC.
",
            AccountToken::new(mailbox.account_id)
        )
    );

    assert_eq!((wrong_secret.0, wrong_secret.1.as_str()), (ExitCode::FAILURE, ""));
    let error = wrong_secret.2.rsplit('\r').next().unwrap();
    assert!(
        error.contains("Error: MAILKEEP__ENCRYPTION_SECRET is not the secret that this archive was saved with."),
        "{error}"
    );
    assert_eq!(stopped.0, ExitCode::FAILURE);
    assert_eq!(stopped.1, "Stopped before any file was checked. No problems found so far.\n");
    assert_eq!((quit.0, quit.1.as_str()), (ExitCode::FAILURE, ""));
    for (_, output, errors) in [found, wrong_secret, stopped, quit] {
        for secret in [SECRET, "another secret", "hunter2"] {
            assert!(!output.contains(secret) && !errors.contains(secret), "{output}{errors}");
        }
    }
}

#[tokio::test]
async fn the_command_says_why_it_cannot_start() {
    let dir = TempDir::new().unwrap();
    let storage = storage_dir(dir.path()).display().to_string();
    let database = dir.path().join("mailkeep.db").display().to_string();
    let run = async || {
        let (code, output, errors) = run_command(dir.path(), SECRET, 0).await;
        assert_eq!((code, output.as_str()), (ExitCode::FAILURE, ""));
        errors
    };

    let no_storage = run().await;
    for folder in ["raw", "attachments"] {
        fs::create_dir_all(storage_dir(dir.path()).join(folder)).unwrap();
    }
    let no_database = run().await;
    assert!(!Path::new(&database).exists());
    let _server = Server::start(dir.path(), SECRET).await;
    let no_accounts = run().await;

    assert_eq!(
        no_storage,
        format!("Error: Storage not found at {storage}. Check MAILKEEP__STORAGE_PATH and that it's mounted.\n")
    );
    assert_eq!(no_database, format!("Error: No database found at {database}. Check MAILKEEP__METADATA_PATH.\n"));
    assert_eq!(
        no_accounts,
        "Error: The database has no accounts, so it may be new or incomplete. Nothing was checked.\n"
    );
}

/// Its password was entered again for only one of the accounts.
#[tokio::test]
async fn the_command_says_for_which_account_the_secret_is_right() {
    let dir = TempDir::new().unwrap();
    let old_server = Server::start(dir.path(), "an earlier secret").await;
    let (entered_again, left_alone) = (old_server.add_account().await, old_server.add_account().await);
    for mailbox in [&entered_again, &left_alone] {
        for n in 0..25 {
            mailbox.receive(format!("old {n}").as_bytes()).await;
        }
    }
    let server = Server::start(dir.path(), SECRET).await;
    server.enter_password(old_server.user, entered_again.account_id).await;

    let (code, output, _) = run_command(dir.path(), SECRET, 0).await;

    assert_eq!(code, ExitCode::from(3));
    let about = |mailbox: &Mailbox| {
        let (_, text) = output.split_once(&format!("({})\n\n", AccountToken::new(mailbox.account_id))).unwrap();
        text.split("\n\n").next().unwrap().replace("\n  ", " ")
    };
    let both = "25 of 25 messages can't be decrypted,";
    let (right, wrong) = (about(&entered_again), about(&left_alone));
    assert!(
        right.contains(&format!("{both} although the encryption secret is right for this account's password.")),
        "{right}"
    );
    assert!(wrong.contains(&format!("{both} and neither can this account's password.")), "{wrong}");
}

/// Tells when progress is shown.
struct Watched<'a>(&'a AtomicBool);

impl Write for Watched<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.fetch_or(buf.windows(7).any(|text| text == b"Checked"), Ordering::Relaxed);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A `-wal` file could be left out of a copy of the database.
#[tokio::test]
async fn quitting_at_once_closes_the_database() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path(), SECRET).await;
    let account_id = server.add_account().await.account_id;
    server.db.close().await.unwrap();
    // Takes longer than until progress is shown. They need no space on disk.
    for n in 0..30 {
        let file = message_file(dir.path(), account_id, format!("large {n}").as_bytes());
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::File::create(file).unwrap().set_len(100_000_000).unwrap();
    }
    let is_reading = AtomicBool::new(false);
    let (mut output, mut errors) = (vec![], Watched(&is_reading));
    let mut console = Console {
        output: &mut output,
        errors: &mut errors,
        columns: &|| Some(80),
    };
    let interrupted = async || {
        while !is_reading.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };

    let code = run_in(&settings(dir.path(), SECRET), &mut console, interrupted).await;

    let names = fs::read_dir(dir.path()).unwrap().map(|entry| entry.unwrap().file_name().into_string().unwrap());
    let database_files: Vec<_> = names.filter(|name| name.starts_with("mailkeep.db")).collect();
    assert_eq!(database_files, ["mailkeep.db"]);
    assert_eq!((code, output), (ExitCode::FAILURE, vec![]), "it was to quit before the end");
}

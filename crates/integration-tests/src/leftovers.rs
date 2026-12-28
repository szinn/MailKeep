//! The rules for deleting mail left behind by deleted accounts, against real
//! files and a real SQLite database that a server also has open.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use chrono::Utc;
use mk_core::{
    CoreServices, Error, LeftoverRefusal,
    account::{AccountId, AccountToken, CleanupStatus, CreateAccountParams, DeletedAccount, LeftoverService, create_leftover_service},
    imap::{ImapServerConfig, TlsMode},
    ingest::IngestRequest,
    message::MessageFlags,
    repository::{RepositoryService, transaction},
    test_support::{default_external_services_builder, test_cipher_service},
    types::EmailAddress,
    user::{NewUser, UserId},
};
use mk_database::{create_repository_service, open_database, open_existing_database};
use mk_storage::{create_filesystem_storage, open_filesystem_storage_scan};
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement};
use secrecy::SecretString;
use tempfile::TempDir;

/// The server's side. No job worker runs, so jobs stay as they were queued.
struct Server {
    services: Arc<CoreServices>,
    repos: Arc<RepositoryService>,
    db: DatabaseConnection,
    user: UserId,
}

fn database_file(dir: &Path) -> PathBuf {
    dir.join("test.sqlite")
}

fn url(dir: &Path) -> String {
    format!("sqlite://{}?mode=rwc", database_file(dir).display())
}

impl Server {
    /// Starts on the database in `dir`, and creates it the first time.
    async fn start(dir: &Path) -> Self {
        let db = open_database(&url(dir)).await.unwrap();
        let repos = create_repository_service(db.clone()).await.unwrap();
        let cipher = test_cipher_service();
        let storage = create_filesystem_storage(dir, cipher.clone());
        storage.storage_setup_service.prepare().await.unwrap();
        let services = mk_core::create_services(
            default_external_services_builder()
                .repository_service(repos.clone())
                .cipher_service(cipher)
                .raw_storage_service(storage.raw_storage_service)
                .attachment_storage_service(storage.attachment_storage_service)
                .build()
                .unwrap(),
        )
        .unwrap();
        let name = format!("user{}", AccountToken::generate().id());
        let new_user = NewUser::new(&name, "password-hash", format!("{name}@example.com"), HashSet::new(), "Test User", false).unwrap();
        let user = services.user_service.add_user(new_user).await.unwrap().id;
        Self { services, repos, db, user }
    }

    async fn stop(self) {
        self.repos.repository().close().await.unwrap();
    }

    async fn add_account(&self) -> AccountId {
        let params = CreateAccountParams {
            user_id: self.user,
            display_name: "Mail".into(),
            email_address: EmailAddress::new("mail@example.com").unwrap(),
            server: ImapServerConfig {
                host: "imap.example.com".into(),
                port: 993,
                tls: TlsMode::Tls,
            },
            username: "mail".into(),
            password: SecretString::from("hunter2".to_string()),
        };
        self.services.account_service.create_account(params).await.unwrap().id
    }

    /// Stores a message as a sync does, with its parse job.
    async fn try_receive_mail(&self, account_id: AccountId) -> Result<(), Error> {
        let request = IngestRequest {
            account_id,
            folder_id: 1,
            uid: 1,
            uidvalidity: 1,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(b"Subject: hi\r\n\r\nbody\r\n"),
        };
        self.services.ingest_service.ingest_raw(request).await.map(|_| ())
    }

    async fn add_account_with_mail(&self) -> AccountId {
        let account_id = self.add_account().await;
        self.try_receive_mail(account_id).await.unwrap();
        account_id
    }

    /// An account deleted by a version that didn't clean up after it.
    async fn add_leftover(&self) -> AccountId {
        let account_id = self.add_account_with_mail().await;
        self.execute(&format!("DELETE FROM accounts WHERE id = {account_id}")).await;
        account_id
    }

    async fn execute(&self, sql: &str) {
        self.db.execute_unprepared(sql).await.unwrap();
    }

    /// The result of a query that returns one text.
    async fn text(&self, sql: &str) -> String {
        let row = self.db.query_one_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap().unwrap();
        row.try_get("", "text").unwrap()
    }

    /// Every cleanup job as `payload status priority`.
    async fn cleanups(&self) -> String {
        self.text(
            "SELECT COALESCE(GROUP_CONCAT(json(payload) || ' ' || status || ' ' || priority, '; '), '') AS text FROM jobs WHERE job_type = 'cleanup_account'",
        )
        .await
    }

    /// Claims the only cleanup and has it fail for good.
    async fn fail_the_cleanup(&self, error: &str) {
        transaction(&**self.repos.repository(), |tx| {
            let jobs = self.repos.job_repository().clone();
            let error = error.to_owned();
            Box::pin(async move {
                let job = jobs.claim_next(tx).await?.expect("a cleanup is waiting");
                assert_eq!(job.job_type, "cleanup_account");
                jobs.fail_terminal(tx, job, error).await
            })
        })
        .await
        .unwrap();
    }
}

/// The service as the command builds it, with its own database connection.
async fn command(dir: &Path) -> Arc<dyn LeftoverService> {
    create_leftover_service(
        open_existing_database(&url(dir)).await.unwrap(),
        open_filesystem_storage_scan(dir).await.unwrap(),
    )
}

fn ids(accounts: &[DeletedAccount]) -> Vec<AccountId> {
    accounts.iter().map(DeletedAccount::account_id).collect()
}

fn queued(account_id: AccountId) -> String {
    format!(r#"{{"account_id":{account_id}}} Pending 20"#)
}

fn assert_refused(result: Result<(), Error>, expected: &LeftoverRefusal) {
    match result {
        Err(Error::LeftoverRefusal(refusal)) => assert_eq!(refusal, *expected),
        other => panic!("expected {expected:?}, got {other:?}"),
    }
}

#[tokio::test]
async fn only_deleted_accounts_are_queued_and_a_failed_cleanup_can_be_repeated() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path()).await;
    let enabled = server.add_account_with_mail().await;
    let disabled = server.add_account_with_mail().await;
    server.services.account_service.disable(server.user, disabled).await.unwrap();
    let deleted = server.add_leftover().await;
    let unrecognized = AccountToken::generate().id();
    server.services.raw_storage_service.put_if_absent(unrecognized, b"mail").await.unwrap();
    let command = command(dir.path()).await;

    let leftovers = command.list().await.unwrap();

    assert_eq!(ids(leftovers.deleted()), [deleted]);
    assert_eq!(leftovers.deleted()[0].files().messages, 1);
    assert_eq!(*leftovers.deleted()[0].last_cleanup(), CleanupStatus::Never);
    assert_eq!(leftovers.unrecognized().keys().copied().collect::<Vec<_>>(), [unrecognized]);
    assert_eq!(server.cleanups().await, "", "listing queues nothing");
    for id in [enabled, disabled, unrecognized] {
        leftovers.select(&[deleted, id]).unwrap_err();
    }

    command.queue_cleanup(leftovers.select(&[deleted, deleted]).unwrap()).await.unwrap();

    assert_eq!(server.cleanups().await, queued(deleted));
    let waiting = command.list().await.unwrap();
    assert_eq!(*waiting.deleted()[0].last_cleanup(), CleanupStatus::Waiting { last_error: None });
    let refusal = LeftoverRefusal::CleanupWaiting(AccountToken::new(deleted));
    assert_eq!(waiting.select(&[deleted]), Err(refusal.clone()));
    // Another command that listed before the first one queued.
    assert_refused(command.queue_cleanup(leftovers.select(&[deleted]).unwrap()).await, &refusal);

    server.fail_the_cleanup("disk broke").await;

    let failed = command.list().await.unwrap();
    match failed.deleted()[0].last_cleanup() {
        CleanupStatus::Failed { error, .. } => assert_eq!(error.as_deref(), Some("disk broke")),
        other => panic!("{other:?}"),
    }
    command.queue_cleanup(failed.select(&[deleted]).unwrap()).await.unwrap();
    assert!(server.cleanups().await.ends_with(&queued(deleted)));
}

#[tokio::test]
async fn an_older_copy_of_the_database_does_not_endanger_newer_accounts() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path()).await;
    let kept = server.add_account_with_mail().await;
    let deleted = server.add_leftover().await;
    let deleted_later = server.add_account_with_mail().await;
    server.stop().await;
    let copy = dir.path().join("copy.sqlite");
    std::fs::copy(database_file(dir.path()), &copy).unwrap();

    let server = Server::start(dir.path()).await;
    let newer = server.add_account_with_mail().await;
    server.execute(&format!("DELETE FROM accounts WHERE id = {deleted_later}")).await;
    server.stop().await;
    std::fs::rename(&copy, database_file(dir.path())).unwrap();
    let server = Server::start(dir.path()).await;
    let command = command(dir.path()).await;

    let leftovers = command.list().await.unwrap();

    assert_eq!(ids(leftovers.deleted()), [deleted]);
    assert_eq!(leftovers.unrecognized().keys().copied().collect::<Vec<_>>(), [newer]);
    let refusal = LeftoverRefusal::Unrecognized(AccountToken::new(newer));
    assert_eq!(leftovers.select(&[newer]), Err(refusal.clone()));
    assert_eq!(leftovers.select(&[deleted, newer]), Err(refusal));
    for id in [kept, deleted_later] {
        assert_eq!(leftovers.select(&[id]), Err(LeftoverRefusal::NoLeftoverMail(AccountToken::new(id))));
    }
    assert_eq!(server.cleanups().await, "");
}

/// The account's sync doesn't know yet that the account is gone. A job for its
/// next message would make the account look deleted.
#[tokio::test]
async fn an_older_copy_restored_during_a_sync_does_not_endanger_the_account() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path()).await;
    server.add_account_with_mail().await;
    server.stop().await;
    let copy = dir.path().join("copy.sqlite");
    std::fs::copy(database_file(dir.path()), &copy).unwrap();
    let server = Server::start(dir.path()).await;
    let newer = server.add_account_with_mail().await;
    server.stop().await;
    std::fs::rename(&copy, database_file(dir.path())).unwrap();
    let server = Server::start(dir.path()).await;

    let error = server.try_receive_mail(newer).await.unwrap_err();

    assert!(matches!(error, Error::AccountRowNotFound), "{error:?}");
    let leftovers = command(dir.path()).await.list().await.unwrap();
    assert_eq!(ids(leftovers.deleted()), [] as [AccountId; 0]);
    assert_eq!(leftovers.unrecognized().keys().copied().collect::<Vec<_>>(), [newer]);
    assert_eq!(leftovers.select(&[newer]), Err(LeftoverRefusal::Unrecognized(AccountToken::new(newer))));
}

#[tokio::test]
async fn nothing_can_be_deleted_with_a_new_database() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path()).await;
    let account = AccountToken::generate();
    server.services.raw_storage_service.put_if_absent(account.id(), b"mail").await.unwrap();

    let leftovers = command(dir.path()).await.list().await.unwrap();

    assert_eq!(leftovers.unrecognized().len(), 1);
    assert_eq!(leftovers.select(&[account.id()]), Err(LeftoverRefusal::NoAccounts));
}

/// What the server does between the list and the answer to the prompt decides.
#[tokio::test]
async fn one_account_that_changed_since_the_list_stops_the_others_too() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path()).await;
    let kept = server.add_account_with_mail().await;
    let good = server.add_leftover().await;
    let bad = server.add_leftover().await;
    let bad_token = AccountToken::new(bad);
    let command = command(dir.path()).await;
    let leftovers = command.list().await.unwrap();

    server.execute(&format!("UPDATE accounts SET id = {bad} WHERE id = {kept}")).await;
    let result = command.queue_cleanup(leftovers.select(&[good, bad]).unwrap()).await;
    assert_refused(result, &LeftoverRefusal::NoLeftoverMail(bad_token));
    assert_eq!(server.cleanups().await, "");
    server.execute(&format!("UPDATE accounts SET id = {kept} WHERE id = {bad}")).await;

    let proof = format!("job_type = 'parse_message' AND json_extract(payload, '$.account_id') = {bad}");
    server.execute(&format!("DELETE FROM jobs WHERE {proof}")).await;
    let result = command.queue_cleanup(leftovers.select(&[good, bad]).unwrap()).await;
    assert_refused(result, &LeftoverRefusal::Unrecognized(bad_token));
    assert_eq!(server.cleanups().await, "");

    command.queue_cleanup(leftovers.select(&[good]).unwrap()).await.unwrap();
    assert_eq!(server.cleanups().await, queued(good));
}

/// The rows are inserted one by one, so an error halfway must undo the first.
#[tokio::test]
async fn a_job_that_cannot_be_added_undoes_the_others() {
    let dir = TempDir::new().unwrap();
    let server = Server::start(dir.path()).await;
    server.add_account().await;
    let accounts = [server.add_leftover().await, server.add_leftover().await];
    server
        .execute(
            "CREATE TRIGGER second_cleanup BEFORE INSERT ON jobs WHEN (SELECT COUNT(*) FROM jobs WHERE job_type = 'cleanup_account') = 1 BEGIN SELECT \
             RAISE(ABORT, 'no more jobs'); END",
        )
        .await;
    let command = command(dir.path()).await;
    let selection = command.list().await.unwrap().select(&accounts).unwrap();

    let error = command.queue_cleanup(selection).await.unwrap_err();

    assert!(error.to_string().contains("no more jobs"), "{error}");
    assert_eq!(server.cleanups().await, "");
}

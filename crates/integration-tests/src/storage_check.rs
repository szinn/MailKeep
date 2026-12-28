//! Whether the server starts with a given storage folder: a real SQLite
//! database, real files, and the function that the server opens its storage
//! with.

use std::{
    collections::HashSet,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

use chrono::{TimeDelta, Utc};
use mailkeep::{config::database_url, storage::open_storage};
use mk_core::{
    account::{Account, AccountId, AccountToken, NewAccount},
    crypto::Ciphertext,
    imap::{ImapServerConfig, TlsMode},
    ingest::ParseMessageJob,
    jobs::JobRepositoryExt,
    message::{MessageFlags, MessageToken, NewMessageRow},
    repository::RepositoryService,
    storage::RawStorageService,
    test_support::test_cipher_service,
    types::{ContentHash, EmailAddress},
    user::NewUser,
    with_transaction,
};
use mk_database::{create_repository_service, open_database};
use tempfile::TempDir;

struct Server {
    repository_service: Arc<RepositoryService>,
    user_id: u64,
    dir: TempDir,
}

impl Server {
    /// A new database and no storage folder.
    async fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let database = open_database(&database_url(dir.path())).await.unwrap();
        let mut server = Self {
            repository_service: create_repository_service(database).await.unwrap(),
            user_id: 0,
            dir,
        };
        let new_user = NewUser::new("alice", "hash", "alice@example.com", HashSet::new(), "Alice", false).unwrap();
        server.user_id = with_transaction!(server, user_repository, |tx| user_repository.add_user(tx, new_user).await)
            .unwrap()
            .id;
        server
    }

    /// One that has stored messages 1 to 30 of an account.
    async fn with_mail() -> (Self, AccountId) {
        let server = Self::new().await;
        let raw = server.start().await.unwrap();
        let account_id = server.add_account().await.id;
        for n in 1..=30 {
            raw.put_if_absent(account_id, &content(n)).await.unwrap();
            server.record(account_id, n).await;
        }
        (server, account_id)
    }

    fn storage(&self) -> PathBuf {
        self.dir.path().join("storage")
    }

    /// Opens the storage as the server does when it starts.
    async fn start(&self) -> Result<Arc<dyn RawStorageService>, String> {
        self.start_with(&self.storage()).await
    }

    async fn start_with(&self, storage: &Path) -> Result<Arc<dyn RawStorageService>, String> {
        let opened = open_storage(storage, test_cipher_service(), self.repository_service.clone()).await;
        opened.map(|storage| storage.raw_storage_service).map_err(|e| format!("{e:#}"))
    }

    async fn assert_starts(&self) {
        self.start().await.map(|_| ()).unwrap();
        for name in ["raw", "attachments"] {
            assert!(self.storage().join(name).is_dir());
        }
    }

    /// Checks that the server refuses to start, with the approved text, and
    /// changes nothing.
    async fn assert_refused(&self, looked_for: &str) {
        let before = tree(&self.storage());

        let error = self.start().await.map(|_| ()).unwrap_err();

        let storage = self.storage();
        assert_eq!(
            error,
            format!(
                "None of the mail in the database was found in the storage at {} (looked for {looked_for}). MailKeep didn't start and wrote nothing there. \
                 Check that the storage is mounted and that MAILKEEP__STORAGE_PATH is right. See \"If MailKeep doesn't find its mail\" in the README.",
                storage.display()
            )
        );
        assert_eq!(tree(&storage), before);
    }

    async fn add_account(&self) -> Account {
        let token = AccountToken::generate();
        let new_account = NewAccount {
            user_id: self.user_id,
            display_name: "Alice".into(),
            email_address: EmailAddress::new("alice@example.com").unwrap(),
            server: ImapServerConfig {
                host: "imap.example.com".into(),
                port: 993,
                tls: TlsMode::Tls,
            },
            username: "alice".into(),
            credentials: Ciphertext::from_raw(vec![0; 28]),
            token,
        };
        with_transaction!(self, account_repository, |tx| account_repository.insert(tx, new_account).await).unwrap()
    }

    async fn delete_account(&self, account: Account) {
        with_transaction!(self, account_repository, |tx| account_repository.delete(tx, account).await).unwrap();
    }

    /// Records message `n`, sent on day `n`, without storing it.
    async fn record(&self, account_id: AccountId, n: i64) {
        let row = NewMessageRow {
            token: MessageToken::generate(),
            account_id,
            rfc822_message_id: format!("<{n}@example.com>"),
            content_hash: ContentHash::compute(&content(n)),
            subject: None,
            from_address: EmailAddress::new("bob@example.com").unwrap(),
            from_name: None,
            to_addresses: vec![],
            cc_addresses: vec![],
            bcc_addresses: vec![],
            reply_to_addresses: vec![],
            sent_date: Some(Utc::now() - TimeDelta::days(1000 - n)),
            in_reply_to: None,
            references: vec![],
            snippet: String::new(),
            size_bytes: 1,
            has_attachments: false,
            attachment_count: 0,
        };
        with_transaction!(self, message_repository, |tx| message_repository.create(tx, row).await).unwrap();
    }

    /// Queues the processing of message `n`.
    async fn queue(&self, account_id: AccountId, n: i64) {
        let job = ParseMessageJob {
            account_id,
            folder_id: 1,
            uid: 1,
            uidvalidity: 1,
            content_hash: ContentHash::compute(&content(n)),
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
        };
        with_transaction!(self, job_repository, |tx| job_repository.enqueue(tx, &job).await).unwrap();
    }
}

fn content(n: i64) -> Vec<u8> {
    format!("message {n}").into_bytes()
}

/// Every path below `dir`, or `None` if it doesn't exist.
fn tree(dir: &Path) -> Option<Vec<PathBuf>> {
    let mut paths = vec![];
    for entry in fs::read_dir(dir).ok()? {
        let path = entry.unwrap().path();
        paths.extend(tree(&path).unwrap_or_default());
        paths.push(path);
    }
    paths.sort();
    Some(paths)
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

#[tokio::test]
async fn new_installation_starts() {
    let server = Server::new().await;
    server.assert_starts().await;
    server.assert_starts().await;

    let account = server.add_account().await;
    server.assert_starts().await;
    fs::remove_dir_all(server.storage()).unwrap();
    server.assert_starts().await;

    server.delete_account(account).await;
    server.assert_starts().await;
}

#[tokio::test]
async fn archive_starts_only_with_its_mail() {
    let (server, account_id) = Server::with_mail().await;
    server.assert_starts().await;
    let (storage, away) = (server.storage(), server.dir.path().join("away"));

    // Not mounted: no folder, an empty one, and one from an earlier version's
    // start with new mail in it.
    fs::rename(&storage, &away).unwrap();
    server.assert_refused("20 messages").await;
    fs::create_dir(&storage).unwrap();
    server.assert_refused("20 messages").await;
    let other = Server::new().await;
    let raw = other.start_with(&storage).await.unwrap();
    server.assert_refused("20 messages").await;
    raw.put_if_absent(account_id, &content(31)).await.unwrap();
    server.record(account_id, 31).await;
    server.assert_refused("20 messages").await;

    // Mounted again, or moved.
    fs::remove_dir_all(&storage).unwrap();
    fs::rename(&away, &storage).unwrap();
    server.assert_starts().await;
    server.start_with(&storage).await.map(|_| ()).unwrap();
}

#[tokio::test]
async fn storage_of_another_installation_is_refused() {
    let (server, _) = Server::with_mail().await;
    let (other, _) = Server::with_mail().await;
    fs::rename(server.storage(), server.dir.path().join("away")).unwrap();
    fs::rename(other.storage(), server.storage()).unwrap();

    server.assert_refused("20 messages").await;
}

/// Copied only in part, or some files were lost.
#[tokio::test]
async fn one_of_the_twenty_oldest_is_enough() {
    let (server, account_id) = Server::with_mail().await;
    let raw = server.start().await.unwrap();
    raw.delete_account(account_id).await.unwrap();
    raw.put_if_absent(account_id, &content(21)).await.unwrap();
    server.assert_refused("20 messages").await;

    raw.put_if_absent(account_id, &content(20)).await.unwrap();

    server.assert_starts().await;
}

/// The other one knows less or more than the one that was restored.
#[tokio::test]
async fn restoring_only_the_database_or_only_the_storage_starts() {
    let (server, account_id) = Server::with_mail().await;
    let raw = server.start().await.unwrap();

    for n in 31..=60 {
        raw.put_if_absent(account_id, &content(n)).await.unwrap();
    }
    server.assert_starts().await;

    for n in 61..=90 {
        server.record(account_id, n).await;
    }
    server.assert_starts().await;
}

/// A restored database can know an account whose files were deleted since.
#[tokio::test]
async fn one_healthy_account_is_enough() {
    let (server, gone) = Server::with_mail().await;
    let raw = server.start().await.unwrap();
    raw.delete_account(gone).await.unwrap();
    server.assert_refused("20 messages").await;

    let healthy = server.add_account().await.id;
    server.assert_refused("20 messages").await;
    server.record(healthy, 1).await;
    server.assert_refused("21 messages").await;
    raw.put_if_absent(healthy, &content(1)).await.unwrap();

    server.assert_starts().await;
}

#[tokio::test]
async fn storage_and_database_can_share_a_folder() {
    let server = Server::new().await;
    let shared = server.dir.path();
    let raw = server.start_with(shared).await.unwrap();
    let account_id = server.add_account().await.id;
    raw.put_if_absent(account_id, &content(1)).await.unwrap();
    server.record(account_id, 1).await;

    server.start_with(shared).await.map(|_| ()).unwrap();
}

#[tokio::test]
async fn first_import_with_only_waiting_messages() {
    let server = Server::new().await;
    let raw = server.start().await.unwrap();
    let account = server.add_account().await;
    for n in 1..=3 {
        raw.put_if_absent(account.id, &content(n)).await.unwrap();
        server.queue(account.id, n).await;
    }
    server.assert_starts().await;

    raw.delete_account(account.id).await.unwrap();
    server.assert_refused("3 messages").await;

    // Its jobs stay.
    server.delete_account(account).await;
    server.assert_starts().await;
}

#[tokio::test]
async fn accept_file_lets_it_start_and_stays() {
    let (server, account_id) = Server::with_mail().await;
    let raw = server.start().await.unwrap();
    raw.delete_account(account_id).await.unwrap();
    server.assert_refused("20 messages").await;
    let accept = server.storage().join("mailkeep-accept-storage");
    fs::write(&accept, "").unwrap();

    // Without known mail, and then with some.
    server.assert_starts().await;
    raw.put_if_absent(account_id, &content(1)).await.unwrap();
    server.assert_starts().await;
    raw.delete_account(account_id).await.unwrap();
    server.assert_starts().await;

    assert!(accept.is_file());
    fs::remove_file(accept).unwrap();
    server.assert_refused("20 messages").await;
}

#[tokio::test]
async fn unreadable_storage_is_not_taken_for_missing() {
    let (server, account_id) = Server::with_mail().await;
    let folder = server.storage().join("raw").join(account_id.to_string());
    fs::remove_dir_all(server.storage().join("attachments")).unwrap();

    set_mode(&folder, 0o000);
    // Root can read it nevertheless.
    let is_root = fs::read_dir(&folder).is_ok();
    let result = server.start().await.map(|_| ());
    set_mode(&folder, 0o755);

    if is_root {
        return result.unwrap();
    }
    let hash = ContentHash::compute(&content(1)).as_hex();
    let path = folder.join(&hash[..2]).join(&hash[2..4]).join(format!("{hash}.bin"));
    assert_eq!(
        result.unwrap_err(),
        format!("Couldn't look for known mail at {}: Permission denied (os error 13)", path.display())
    );
    assert!(!server.storage().join("attachments").exists());
}

#[tokio::test]
async fn one_unreadable_folder_does_not_keep_the_server_from_starting() {
    let (server, account_id) = Server::with_mail().await;
    let hash = ContentHash::compute(&content(1)).as_hex();
    let folder = server.storage().join("raw").join(account_id.to_string()).join(&hash[..2]);

    set_mode(&folder, 0o000);
    let result = server.start().await.map(|_| ());
    set_mode(&folder, 0o755);

    result.unwrap();
}

#[tokio::test]
async fn read_only_storage_is_refused_as_before() {
    let (server, _) = Server::with_mail().await;
    let raw = server.storage().join("raw");

    set_mode(&raw, 0o555);
    let error = server.start().await.map(|_| ()).unwrap_err();
    set_mode(&raw, 0o755);

    assert_eq!(
        error,
        format!(
            "Couldn't initialize storage: Storage unavailable: data directory {} is not writable: Permission denied (os error 13)",
            raw.display()
        )
    );
}

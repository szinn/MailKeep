//! A database and storage held in memory, which can change during a check.

use std::{
    any::Any,
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use StoredFileKind::{Attachment, Message};
use chrono::{DateTime, Utc};

use crate::{
    Error, RepositoryError,
    account::{AccountId, AccountToken, repository::MockAccountRepository},
    archive_check::{ArchiveCheckService, CheckControl, CheckReport, Failure, FileCounts, FileProblem, Lookup, ProblemFile, create_archive_check_service},
    crypto::{CipherService, create_cipher_service},
    jobs::JobId,
    repository::{MockRepository, Transaction, testing::default_repository_service_builder},
    storage::{
        AttachmentDetails, ExpectedAccount, ExpectedAccounts, ExpectedFileRepository, FileCheck, HashPage, HashPosition, MessageDetails, QueuedMessage,
        QueuedPage, StorageCheckService, StoredFile, StoredFileKind, StoredFiles, UnreadableFolder,
    },
    types::ContentHash,
};

const SECRET: &str = "correct horse battery staple";
/// Each file's size in storage.
pub(super) const BYTES: u64 = 100;
/// Smaller than the service asks for, so that every list has several pages.
const PAGE: usize = 2;

type FileKey = (AccountId, StoredFileKind, ContentHash);
type Change = Box<dyn FnOnce(&mut World) + Send>;

#[derive(Default)]
pub(super) struct World {
    pub(super) accounts: Vec<ExpectedAccount>,
    pub(super) unreadable_accounts: u64,
    pub(super) messages: Vec<(AccountId, ContentHash, MessageDetails)>,
    pub(super) attachments: Vec<(AccountId, ContentHash, AttachmentDetails)>,
    /// Recorded rows with a hash that can't be read.
    pub(super) unreadable_rows: Vec<(AccountId, StoredFileKind)>,
    /// Account and message of each `parse_message` job, if they can be read.
    pub(super) jobs: Vec<(Option<AccountId>, Option<ContentHash>)>,
    /// What checking each stored file gives.
    pub(super) files: Vec<(FileKey, FileCheck)>,
    pub(super) unreadable_folders: Vec<(AccountId, UnreadableFolder)>,
    /// Whether files in those can be found, although not read.
    pub(super) folders_partly_readable: bool,
    /// Account folders without a file.
    pub(super) empty_folders: Vec<AccountId>,
    pub(super) storage_lost: bool,
    /// Database calls that fail, and how many more times.
    pub(super) failing: Vec<(&'static str, usize)>,
    /// Each is made once, just before the first call that it names.
    pub(super) changes: Vec<(String, Change)>,
    open_transactions: usize,
    pub(super) calls: Vec<String>,
    pub(super) control: Arc<CheckControl>,
}

impl World {
    /// Account 1, without mail.
    pub(super) fn new() -> Self {
        let mut world = Self::default();
        world.add_account(1);
        world
    }

    pub(super) fn add_account(&mut self, id: AccountId) {
        self.accounts.push(ExpectedAccount {
            id,
            token: AccountToken::new(id),
            display_name: Some(format!("Account {id}")),
            email_address: Some(format!("{id}@example.com")),
            credentials: Some(cipher(SECRET).encrypt(id, br#"{"Password":"hunter2"}"#)),
        });
    }

    pub(super) fn store(&mut self, account_id: AccountId, kind: StoredFileKind, name: &str, check: FileCheck) {
        let key = (account_id, kind, hash(name));
        self.files.retain(|(other, _)| *other != key);
        self.files.push((key, check));
    }

    /// Records a message of account 1 without storing it.
    pub(super) fn record(&mut self, name: &str) {
        self.messages.push((1, hash(name), details(name)));
    }

    /// Queues a message of account 1 without storing it.
    pub(super) fn queue(&mut self, name: &str) {
        self.jobs.push((Some(1), Some(hash(name))));
    }

    pub(super) fn add_message(&mut self, name: &str, check: FileCheck) {
        self.record(name);
        self.store(1, Message, name, check);
    }

    /// Records an attachment of account 1 to the message without storing it.
    pub(super) fn attach(&mut self, name: &str, message: &str) {
        let attachment = AttachmentDetails {
            file_name: Some(format!("{name}.pdf")),
            message: details(message),
            message_hash: Some(hash(message)),
            other_messages: 0,
        };
        self.attachments.push((1, hash(name), attachment));
    }

    pub(super) fn add_attachment(&mut self, name: &str, message: &str, check: FileCheck) {
        self.attach(name, message);
        self.store(1, Attachment, name, check);
    }

    pub(super) fn hide_folder(&mut self, path: &str) {
        let folder = UnreadableFolder {
            path: path.into(),
            reason: "Permission denied".into(),
        };
        self.unreadable_folders.push((1, folder));
    }

    pub(super) fn before(&mut self, call: impl Into<String>, change: impl FnOnce(&mut Self) + Send + 'static) {
        self.changes.push((call.into(), Box::new(change)));
    }

    pub(super) fn delete_account(&mut self, id: AccountId) {
        self.accounts.retain(|account| account.id != id);
        self.messages.retain(|(account_id, ..)| *account_id != id);
        self.attachments.retain(|(account_id, ..)| *account_id != id);
        self.files.retain(|((account_id, ..), _)| *account_id != id);
    }

    fn is_hidden(&self, (account_id, kind, hash): FileKey) -> bool {
        let path = path_of(account_id, kind, &hash);
        self.unreadable_folders.iter().any(|(_, folder)| path.starts_with(&format!("{}/", folder.path)))
    }

    pub(super) async fn check(self) -> CheckReport {
        self.try_check().await.0.unwrap()
    }

    pub(super) async fn try_check(self) -> (Result<CheckReport, Error>, Shared) {
        self.check_with_secret(SECRET).await
    }

    pub(super) async fn check_with_secret(self, secret: &str) -> (Result<CheckReport, Error>, Shared) {
        let control = self.control.clone();
        let world = Shared(Arc::new(Mutex::new(self)));
        let result = service(&world, secret).check(&control).await;
        if let Ok(report) = &result {
            assert_eq!(report.progress, control.progress());
        }
        (result, world)
    }
}

pub(super) fn cipher(secret: &str) -> Arc<dyn CipherService> {
    create_cipher_service(secret)
}

pub(super) fn hash(name: &str) -> ContentHash {
    ContentHash::compute(name.as_bytes())
}

/// The first two characters of each are the name of a folder.
pub(super) fn path_of(account_id: AccountId, kind: StoredFileKind, hash: &ContentHash) -> String {
    let root = if kind == Message { "raw" } else { "attachments" };
    format!("{root}/{account_id}/{}/{hash}.bin", hash.shard_dirs().0)
}

pub(super) fn path(kind: StoredFileKind, name: &str) -> String {
    path_of(1, kind, &hash(name))
}

pub(super) fn folder(kind: StoredFileKind, name: &str) -> String {
    path(kind, name).rsplit_once('/').unwrap().0.to_owned()
}

pub(super) fn check_call(kind: StoredFileKind, name: &str) -> String {
    format!("check {}", path(kind, name))
}

pub(super) fn day(day: u32) -> DateTime<Utc> {
    format!("2026-11-{day:02}T10:00:00Z").parse().unwrap()
}

pub(super) fn details(name: &str) -> MessageDetails {
    MessageDetails {
        received: Some(day(1)),
        folders: vec!["INBOX".into()],
        in_no_folder: false,
        sender: Some("bob@example.com".into()),
        subject: Some(format!("About {name}")),
    }
}

pub(super) fn message_problem(name: &str, failure: Failure) -> FileProblem {
    FileProblem {
        failure,
        path: path(Message, name),
        file: ProblemFile::Message(Lookup::Found(details(name))),
    }
}

pub(super) fn no_access() -> FileCheck {
    FileCheck::Unreadable("Permission denied".into())
}

pub(super) fn counts(messages: u64, attachments: u64) -> FileCounts {
    FileCounts {
        messages,
        attachments,
        bytes: (messages + attachments) * BYTES,
    }
}

/// The failure and path of each file listed for the only account with problems.
pub(super) fn listed(report: &CheckReport) -> Vec<(Failure, String)> {
    assert_eq!(report.accounts.len(), 1, "{report:?}");
    report.accounts[0].files.iter().map(|file| (file.failure.clone(), file.path.clone())).collect()
}

#[derive(Clone)]
pub(super) struct Shared(Arc<Mutex<World>>);

impl Shared {
    fn call<T>(&self, name: String, answer: impl FnOnce(&mut World) -> T) -> T {
        let mut world = self.0.lock().unwrap();
        if let Some(index) = world.changes.iter().position(|(call, _)| *call == name) {
            let (_, change) = world.changes.remove(index);
            change(&mut world);
        }
        world.calls.push(name);
        answer(&mut world)
    }

    fn read_database<T>(&self, name: &str, answer: impl FnOnce(&mut World) -> T) -> Result<T, Error> {
        self.call(name.into(), |world| {
            assert_eq!(world.open_transactions, 1, "{name}");
            match world.failing.iter_mut().find(|(call, times)| *call == name && *times > 0) {
                Some((_, times)) => {
                    *times -= 1;
                    Err(RepositoryError::Busy("database is locked".into()).into())
                }
                None => Ok(answer(world)),
            }
        })
    }

    fn read_storage<T>(&self, name: String, answer: impl FnOnce(&mut World) -> T) -> Result<T, Error> {
        self.call(name, |world| {
            assert_eq!(world.open_transactions, 0, "the database must not be held open while storage is read");
            if world.storage_lost {
                return Err(Error::StorageLost("/library/raw".into()));
            }
            Ok(answer(world))
        })
    }

    pub(super) fn calls(&self) -> Vec<String> {
        self.0.lock().unwrap().calls.clone()
    }

    /// How often the database was asked this.
    pub(super) fn asked(&self, call: &str) -> usize {
        self.calls().iter().filter(|other| *other == call).count()
    }

    /// How often the file was read.
    pub(super) fn reads(&self, kind: StoredFileKind, name: &str) -> usize {
        self.calls().iter().filter(|call| **call == check_call(kind, name)).count()
    }
}

struct OpenTransaction(Shared);

#[async_trait::async_trait]
impl Transaction for OpenTransaction {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        unreachable!("only reads")
    }

    async fn rollback(self: Box<Self>) -> Result<(), Error> {
        unreachable!("only reads")
    }
}

impl Drop for OpenTransaction {
    fn drop(&mut self) {
        self.0.0.lock().unwrap().open_transactions -= 1;
    }
}

#[async_trait::async_trait]
impl ExpectedFileRepository for Shared {
    async fn list_accounts(&self, _: &dyn Transaction) -> Result<ExpectedAccounts, Error> {
        self.read_database("accounts", |world| ExpectedAccounts {
            accounts: world.accounts.clone(),
            unreadable: world.unreadable_accounts,
        })
    }

    async fn list_hashes(&self, _: &dyn Transaction, account_id: AccountId, kind: StoredFileKind, from: HashPosition, _: u32) -> Result<HashPage, Error> {
        self.read_database("hashes", |world| {
            let of_account = |id: AccountId| id == account_id;
            let hashes: BTreeSet<String> = match kind {
                Message => world.messages.iter().filter(|row| of_account(row.0)).map(|row| row.1.as_hex()).collect(),
                Attachment => world.attachments.iter().filter(|row| of_account(row.0)).map(|row| row.1.as_hex()).collect(),
            };
            let mut rest = hashes.into_iter().filter(|hash| from.after.as_ref().is_none_or(|after| hash > after));
            let page: Vec<String> = rest.by_ref().take(PAGE).collect();
            let is_last = rest.next().is_none();
            let unreadable = world.unreadable_rows.iter().filter(|row| **row == (account_id, kind)).count() as u64;
            HashPage {
                hashes: page.iter().map(|hash| ContentHash::from_hex(hash).unwrap()).collect(),
                unreadable: if is_last { unreadable } else { 0 },
                next: (!is_last).then(|| HashPosition {
                    after: page.last().cloned(),
                    skip: 0,
                }),
            }
        })
    }

    async fn list_queued(&self, _: &dyn Transaction, after: Option<JobId>, _: u32) -> Result<QueuedPage, Error> {
        self.read_database("queued", |world| {
            let start = usize::try_from(after.unwrap_or(0)).unwrap();
            let mut page = QueuedPage::default();
            for (index, job) in world.jobs.iter().enumerate().skip(start).take(PAGE) {
                match *job {
                    (Some(account_id), Some(hash)) => page.messages.push(QueuedMessage {
                        job_id: index as JobId + 1,
                        account_id,
                        hash,
                    }),
                    (account_id, _) => page.unreadable.push(account_id),
                }
            }
            page.next = (start + PAGE < world.jobs.len()).then_some((start + PAGE) as JobId);
            page
        })
    }

    async fn find_message(&self, _: &dyn Transaction, account_id: AccountId, hash: &ContentHash, job_ids: &[JobId]) -> Result<Option<MessageDetails>, Error> {
        self.read_database("find message", |world| {
            if let Some((.., details)) = world.messages.iter().find(|row| (row.0, row.1) == (account_id, *hash)) {
                return Some(details.clone());
            }
            let named: Vec<_> = job_ids.iter().map(|id| world.jobs[usize::try_from(*id).unwrap() - 1]).collect();
            named.contains(&(Some(account_id), Some(*hash))).then(|| MessageDetails {
                received: Some(day(named.len() as u32)),
                ..MessageDetails::default()
            })
        })
    }

    async fn find_attachment(&self, _: &dyn Transaction, account_id: AccountId, hash: &ContentHash) -> Result<Option<AttachmentDetails>, Error> {
        self.read_database("find attachment", |world| {
            let found = world.attachments.iter().find(|row| (row.0, row.1) == (account_id, *hash));
            found.map(|(.., details)| details.clone())
        })
    }
}

#[async_trait::async_trait]
impl StorageCheckService for Shared {
    async fn accounts(&self) -> Result<BTreeSet<AccountId>, Error> {
        self.read_storage("folders".into(), |world| {
            let with_files = world.files.iter().map(|((account_id, ..), _)| *account_id);
            with_files.chain(world.empty_folders.iter().copied()).collect()
        })
    }

    async fn files(&self, account_id: AccountId) -> Result<StoredFiles, Error> {
        self.read_storage(format!("files {account_id}"), |world| {
            let mut found = StoredFiles::default();
            for &(key, _) in &world.files {
                if key.0 == account_id && (world.folders_partly_readable || !world.is_hidden(key)) {
                    found.files.push(StoredFile {
                        kind: key.1,
                        hash: key.2,
                        bytes: Some(BYTES),
                    });
                }
            }
            found.files.sort_by_key(|file| (file.kind != Message, file.hash.as_hex()));
            let folders = world.unreadable_folders.iter().filter(|(id, _)| *id == account_id);
            found.unreadable = folders.map(|(_, folder)| folder.clone()).collect();
            found
        })
    }

    async fn check(&self, account_id: AccountId, kind: StoredFileKind, hash: &ContentHash) -> Result<FileCheck, Error> {
        let key = (account_id, kind, *hash);
        self.read_storage(format!("check {}", path_of(account_id, kind, hash)), |world| {
            if world.is_hidden(key) {
                return no_access();
            }
            let found = world.files.iter().find(|(other, _)| *other == key);
            found.map_or(FileCheck::Missing, |(_, check)| check.clone())
        })
    }

    fn relative_path(&self, account_id: AccountId, kind: StoredFileKind, hash: &ContentHash) -> String {
        path_of(account_id, kind, hash)
    }
}

fn service(world: &Shared, secret: &str) -> Arc<dyn ArchiveCheckService> {
    let mut repository = MockRepository::new();
    let w = world.clone();
    repository.expect_begin_read_only().returning(move || {
        w.0.lock().unwrap().open_transactions += 1;
        let tx: Box<dyn Transaction> = Box::new(OpenTransaction(w.clone()));
        Box::pin(async move { Ok(tx) })
    });
    let mut accounts = MockAccountRepository::new();
    let w = world.clone();
    accounts.expect_exists().returning(move |_, id| {
        let exists = w.read_database("exists", |world| world.accounts.iter().any(|account| account.id == id));
        Box::pin(async move { exists })
    });
    let repositories = default_repository_service_builder()
        .repository(Arc::new(repository))
        .account_repository(Arc::new(accounts))
        .expected_file_repository(Arc::new(world.clone()))
        .build()
        .unwrap();
    create_archive_check_service(Arc::new(repositories), Arc::new(world.clone()), cipher(secret))
}

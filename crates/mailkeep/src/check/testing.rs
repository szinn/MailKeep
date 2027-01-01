//! An account with messages, held in memory, below the real rules.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use mk_core::{
    Error,
    account::{AccountId, AccountToken, repository::MockAccountRepository},
    archive_check::{ArchiveCheckService, create_archive_check_service},
    crypto::create_cipher_service,
    repository::testing::default_repository_service_builder,
    storage::{
        ExpectedAccount, ExpectedAccounts, FileCheck, HashPage, MessageDetails, MockExpectedFileRepository, QueuedPage, StorageCheckService, StoredFile,
        StoredFileKind, StoredFiles,
    },
    types::ContentHash,
};
use tokio::sync::mpsc;

const ACCOUNT: AccountId = 7;

/// Numbers its messages from 1, in the order in which they are checked. Each
/// has 1 MB.
pub(super) struct World {
    messages: Vec<ContentHash>,
    failing: HashMap<ContentHash, FileCheck>,
    pub(super) seconds_per_file: u64,
    /// While which message Ctrl+C is pressed, and how often.
    interrupted_at: Option<(ContentHash, usize)>,
    interrupts: Option<mpsc::UnboundedSender<()>>,
}

impl World {
    pub(super) fn new(messages: u32) -> Self {
        Self {
            messages: (0..messages).map(|n| ContentHash::compute(&n.to_be_bytes())).collect(),
            failing: HashMap::new(),
            seconds_per_file: 0,
            interrupted_at: None,
            interrupts: None,
        }
    }

    pub(super) fn failing(mut self, number: usize, check: FileCheck) -> Self {
        self.failing.insert(self.messages[number - 1], check);
        self
    }

    pub(super) fn interrupted_at(mut self, number: usize, times: usize) -> Self {
        self.interrupted_at = Some((self.messages[number - 1], times));
        self
    }

    /// Gets something each time that Ctrl+C is pressed.
    pub(super) fn interrupts(&mut self) -> mpsc::UnboundedReceiver<()> {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.interrupts = Some(sender);
        receiver
    }

    pub(super) fn service(self) -> Arc<dyn ArchiveCheckService> {
        let cipher = create_cipher_service("secret");
        let account = ExpectedAccount {
            id: ACCOUNT,
            token: AccountToken::new(ACCOUNT),
            display_name: Some("Work".into()),
            email_address: Some("anna@example.com".into()),
            credentials: Some(cipher.encrypt(ACCOUNT, b"{}")),
        };
        let mut expected = MockExpectedFileRepository::new();
        expected.expect_list_accounts().returning(move |_| {
            let accounts = vec![account.clone()];
            Box::pin(async move { Ok(ExpectedAccounts { accounts, unreadable: 0 }) })
        });
        let messages = self.messages.clone();
        expected.expect_list_hashes().returning(move |_, _, kind, _, _| {
            let hashes = if kind == StoredFileKind::Message { messages.clone() } else { vec![] };
            Box::pin(async move { Ok(HashPage { hashes, ..HashPage::default() }) })
        });
        expected.expect_list_queued().returning(|_, _, _| Box::pin(async { Ok(QueuedPage::default()) }));
        expected
            .expect_find_message()
            .returning(|_, _, _, _| Box::pin(async { Ok(Some(MessageDetails::default())) }));
        let mut accounts = MockAccountRepository::new();
        accounts.expect_exists().returning(|_, _| Box::pin(async { Ok(true) }));
        let repositories = default_repository_service_builder()
            .account_repository(Arc::new(accounts))
            .expected_file_repository(Arc::new(expected))
            .build()
            .unwrap();
        create_archive_check_service(Arc::new(repositories), Arc::new(Storage(Mutex::new(self))), cipher)
    }
}

struct Storage(Mutex<World>);

#[async_trait::async_trait]
impl StorageCheckService for Storage {
    async fn accounts(&self) -> Result<BTreeSet<AccountId>, Error> {
        Ok([ACCOUNT].into())
    }

    async fn files(&self, _: AccountId) -> Result<StoredFiles, Error> {
        let messages = self.0.lock().unwrap().messages.clone();
        let file = |hash| StoredFile {
            kind: StoredFileKind::Message,
            hash,
            bytes: Some(1_000_000),
        };
        Ok(StoredFiles {
            files: messages.into_iter().map(file).collect(),
            unreadable: vec![],
        })
    }

    async fn check(&self, _: AccountId, _: StoredFileKind, hash: &ContentHash) -> Result<FileCheck, Error> {
        let (check, seconds) = {
            let mut world = self.0.lock().unwrap();
            if let Some((_, times)) = world.interrupted_at.take_if(|(at, _)| at == hash) {
                let interrupts = world.interrupts.as_ref().unwrap();
                (0..times).for_each(|_| interrupts.send(()).unwrap());
            }
            (world.failing.get(hash).cloned().unwrap_or(FileCheck::Good), world.seconds_per_file)
        };
        if seconds > 0 {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
        }
        // The command looks for Ctrl+C whenever the check waits for the disk.
        tokio::task::yield_now().await;
        Ok(check)
    }

    fn relative_path(&self, account_id: AccountId, _: StoredFileKind, hash: &ContentHash) -> String {
        format!("raw/{account_id}/{hash}.bin")
    }
}

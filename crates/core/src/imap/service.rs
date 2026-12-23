use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use futures::stream::{self, StreamExt};
use secrecy::SecretString;

use crate::{
    Error,
    account::{Account, AccountId, AccountService, AccountStatus, Credentials},
    crypto::CipherService,
    folder::{Folder, FolderService},
    imap::{
        model::{FolderConfig, ImapConnectionParams, ImapCredentials, ImapServerConfig, RemoteFolder, SyncState, SyncStatus},
        port::ImapPort,
    },
};

/// Application-facing IMAP service. `test_connection` and `list_remote_folders`
/// forward to the port; the lifecycle methods (`start_account`, `stop_account`,
/// `status`, `start_all_enabled`, `stop_all`) orchestrate account loading,
/// credential decryption, status persistence, and the port.
/// `reconcile_statuses` maps each enabled account's live `SyncState` to a
/// persisted `AccountStatus`, stops any account that is still tracked but
/// disabled or deleted (the teardown backstop), and starts any that is enabled
/// and has enabled folders, but isn't tracked. Call it only once
/// `start_all_enabled` has returned.
///
/// After `stop_all` has begun, every start fails with [`Error::Cancelled`].
///
/// Note: `start_all_enabled`/`stop_all`/`reconcile_statuses` are
/// service-orchestration methods (they iterate over accounts) and have no 1:1
/// `ImapPort` counterpart — do not add them to the port.
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
#[async_trait]
pub trait ImapAccountService: Send + Sync {
    async fn test_connection(&self, server: ImapServerConfig, creds: ImapCredentials) -> Result<(), Error>;
    async fn list_remote_folders(&self, server: ImapServerConfig, creds: ImapCredentials) -> Result<Vec<RemoteFolder>, Error>;
    async fn start_account(&self, account_id: AccountId) -> Result<(), Error>;
    async fn stop_account(&self, account_id: AccountId) -> Result<(), Error>;
    async fn status(&self, account_id: AccountId) -> Result<SyncStatus, Error>;
    async fn start_all_enabled(&self) -> Result<(), Error>;
    async fn stop_all(&self) -> Result<(), Error>;
    async fn reconcile_statuses(&self) -> Result<(), Error>;
}

/// How long starting one account may take at startup or in the 30-second check,
/// so that it can't hold up the others or a shutdown. The next check tries
/// again.
const START_LIMIT: Duration = Duration::from_secs(5);

/// [`ImapAccountService`] over an [`ImapPort`] plus the core services it needs
/// to load accounts, decrypt credentials, and persist status.
pub struct ImapAccountServiceImpl {
    port: Arc<dyn ImapPort>,
    account_service: Arc<dyn AccountService>,
    folder_service: Arc<dyn FolderService>,
    cipher_service: Arc<dyn CipherService>,
    start_limit: Duration,
    /// Held while an account's settings are read and its sync is started, so
    /// that a later start also has later settings, and until a start that finds
    /// the account disabled has stopped only its own sync.
    starts: Mutex<HashMap<AccountId, Arc<tokio::sync::Mutex<Warned>>>>,
}

/// Why an account couldn't be started, as far as that was logged as a warning
/// since the last time it worked.
type Warned = HashSet<String>;

/// Construct an [`ImapAccountService`] from the port and its dependent core
/// services.
#[must_use]
pub fn create_imap_account_service(
    port: Arc<dyn ImapPort>,
    account_service: Arc<dyn AccountService>,
    folder_service: Arc<dyn FolderService>,
    cipher_service: Arc<dyn CipherService>,
) -> Arc<dyn ImapAccountService> {
    Arc::new(ImapAccountServiceImpl::new(port, account_service, folder_service, cipher_service))
}

impl ImapAccountServiceImpl {
    fn new(
        port: Arc<dyn ImapPort>,
        account_service: Arc<dyn AccountService>,
        folder_service: Arc<dyn FolderService>,
        cipher_service: Arc<dyn CipherService>,
    ) -> Self {
        Self {
            port,
            account_service,
            folder_service,
            cipher_service,
            start_limit: START_LIMIT,
            starts: Mutex::default(),
        }
    }

    fn starts_of(&self, account_id: AccountId) -> Arc<tokio::sync::Mutex<Warned>> {
        self.starts.lock().expect("starts lock poisoned").entry(account_id).or_default().clone()
    }

    /// Starts an account that was listed as enabled, unless it is running or
    /// being started by now, or has no enabled folders. Used at startup and by
    /// every 30-second check, so a failure that repeats is only one warning.
    async fn start_if_not_running(&self, listed: &Account) {
        let starts = self.starts_of(listed.id);
        let Ok(mut warned) = starts.try_lock() else {
            return;
        };
        let start = async {
            if self.port.tracked_accounts().await.contains(&listed.id) {
                return Ok(true);
            }
            let account = self.load_enabled_account(listed.id).await?;
            let folders = self.folders_to_sync(&account).await?;
            // An account that was just created gets its folders a moment later.
            // Started now, it would be running with nothing to sync, and no
            // check would start it again.
            if folders.is_empty() {
                return Ok(false);
            }
            self.start_one(&account, folders).await?;
            Ok(true)
        };
        let started = tokio::time::timeout(self.start_limit, start)
            .await
            .unwrap_or_else(|_| Err(Error::Infrastructure("starting the sync took too long".into())));
        let account = listed.log_label();
        match started {
            Ok(true) => warned.clear(),
            Ok(false) => tracing::debug!(%account, "did not start account sync: no folder is enabled"),
            // Disabled or deleted since it was listed, or shutting down.
            Err(e @ (Error::Validation(_) | Error::Cancelled)) => tracing::debug!(%account, reason = %e, "did not start account sync"),
            Err(e) if warned.insert(e.to_string()) => tracing::warn!(%account, error = %e, "failed to start account sync"),
            Err(e) => tracing::debug!(%account, error = %e, "failed to start account sync"),
        }
    }

    async fn start_missing(&self, accounts: Vec<Account>, at_once: usize) {
        stream::iter(accounts)
            .for_each_concurrent(at_once, |account| async move { self.start_if_not_running(&account).await })
            .await;
    }

    /// Stops accounts that are tracked but not enabled, all at once.
    async fn stop_leftover(&self, account_ids: Vec<AccountId>) {
        stream::iter(account_ids)
            .for_each_concurrent(None, |id| async move {
                // Another call is already stopping it.
                if matches!(self.port.status(id).await, Ok(live) if live.state == SyncState::NotRunning) {
                    return;
                }
                match self.port.stop_account(id).await {
                    Ok(true) => tracing::info!(account_id = id, "stopped the sync of a disabled or deleted account"),
                    Ok(false) => {}
                    Err(e) => tracing::warn!(account_id = id, error = %e, "failed to stop the sync of a disabled or deleted account"),
                }
            })
            .await;
    }

    /// Load an account by id, but only if it is currently enabled. A
    /// disabled/unknown id yields `Err` — this is what makes `start_account`
    /// reject non-enabled accounts without ever touching the port.
    async fn load_enabled_account(&self, account_id: AccountId) -> Result<Account, Error> {
        self.account_service
            .list_enabled()
            .await?
            .into_iter()
            .find(|a| a.id == account_id)
            .ok_or_else(|| Self::not_enabled(account_id))
    }

    fn not_enabled(account_id: AccountId) -> Error {
        Error::Validation(format!("account {account_id} is not enabled or does not exist"))
    }

    fn folder_config(f: &Folder) -> FolderConfig {
        FolderConfig {
            id: f.id,
            path: f.path.clone(),
            idle_enabled: f.idle_enabled,
        }
    }

    /// The account's enabled folders. If they can't be read, the account is
    /// marked `Error`.
    async fn folders_to_sync(&self, account: &Account) -> Result<Vec<FolderConfig>, Error> {
        const UNREADABLE: &str = "MailKeep couldn't read this account's folders from its database and will try again";

        match self.folder_service.list_enabled_folders(account.id).await {
            Ok(folders) => Ok(folders.iter().map(Self::folder_config).collect()),
            Err(e) => {
                self.save_failed_start(account, UNREADABLE.into()).await;
                Err(e)
            }
        }
    }

    /// Decrypts the account's password. If that fails, the account is marked
    /// `Error`.
    async fn password_of(&self, account: &Account) -> Result<SecretString, Error> {
        const UNDECRYPTABLE: &str = "MailKeep can't decrypt this account's password; its encryption secret may have changed";
        const UNREADABLE: &str = "MailKeep can't read this account's saved password";

        let plaintext = match self.cipher_service.decrypt(account.id, &account.credentials) {
            Ok(plaintext) => plaintext,
            Err(e) => {
                self.save_failed_start(account, UNDECRYPTABLE.into()).await;
                return Err(e);
            }
        };
        // Credentials are stored JSON-serialized (see
        // `AccountServiceImpl::encrypt_password`), so deserialize the
        // `Credentials` enum rather than treating the plaintext as a raw
        // password.
        match serde_json::from_slice(&plaintext) {
            Ok(Credentials::Password(password)) => Ok(SecretString::from(password)),
            // Its description may quote what it found, and so the password.
            Err(_) => {
                self.save_failed_start(account, UNREADABLE.into()).await;
                Err(Error::CredentialsDeserialize("not in the expected format".into()))
            }
        }
    }

    /// Marks an account that couldn't be started as `Error`, unless it already
    /// says the same, since every 30-second check tries again. Best-effort: the
    /// caller reports the failure itself. Does nothing if the account was
    /// disabled or deleted meanwhile.
    async fn save_failed_start(&self, account: &Account, text: String) {
        if account.status == AccountStatus::Error && account.last_error.as_ref() == Some(&text) {
            return;
        }
        let saved = self.account_service.set_status(account.id, AccountStatus::Error, Some(text.clone())).await;
        if matches!(saved, Ok(true)) {
            tracing::info!(account = %account.log_label(), status = ?AccountStatus::Error, last_error = %text, "account status changed");
        }
    }

    /// Decrypt the account's credentials, build connection params, and drive
    /// the port. On success the account is marked `Syncing`; on failure it is
    /// marked `Error` and the original error propagates. If the account was
    /// disabled or deleted meanwhile, its sync is stopped again, since its own
    /// stop may have come too early to find it. The caller holds the account's
    /// lock in `starts`.
    async fn start_one(&self, account: &Account, folders: Vec<FolderConfig>) -> Result<(), Error> {
        let creds = ImapCredentials {
            username: account.username.clone(),
            password: self.password_of(account).await?,
        };
        let params = ImapConnectionParams {
            server: account.server.clone(),
            credentials: creds,
            folders,
            account_label: account.log_label(),
        };
        match self.port.start_account(account.id, params).await {
            Ok(()) => {
                if !self.account_service.set_status(account.id, AccountStatus::Syncing, None).await? {
                    self.stop_account(account.id).await?;
                    return Err(Self::not_enabled(account.id));
                }
                tracing::info!(account = %account.log_label(), status = ?AccountStatus::Syncing, "account status changed");
                Ok(())
            }
            // Shutting down, which says nothing about the account.
            Err(Error::Cancelled) => Err(Error::Cancelled),
            Err(e) => {
                self.save_failed_start(account, e.to_string()).await;
                Err(e)
            }
        }
    }
}

#[async_trait]
impl ImapAccountService for ImapAccountServiceImpl {
    async fn test_connection(&self, server: ImapServerConfig, creds: ImapCredentials) -> Result<(), Error> {
        self.port.test_connection(&server, &creds).await
    }

    async fn list_remote_folders(&self, server: ImapServerConfig, creds: ImapCredentials) -> Result<Vec<RemoteFolder>, Error> {
        self.port.list_folders(&server, &creds).await
    }

    async fn start_account(&self, account_id: AccountId) -> Result<(), Error> {
        let starts = self.starts_of(account_id);
        let mut warned = starts.lock().await;
        let account = self.load_enabled_account(account_id).await?;
        let folders = self.folders_to_sync(&account).await?;
        self.start_one(&account, folders).await?;
        warned.clear();
        Ok(())
    }

    async fn stop_account(&self, account_id: AccountId) -> Result<(), Error> {
        if self.port.stop_account(account_id).await? {
            tracing::info!(account_id, "stopped account sync");
        }
        Ok(())
    }

    async fn status(&self, account_id: AccountId) -> Result<SyncStatus, Error> {
        self.port.status(account_id).await
    }

    async fn start_all_enabled(&self) -> Result<(), Error> {
        let accounts = self.account_service.list_enabled().await?;
        self.start_missing(accounts, 4).await;
        Ok(())
    }

    async fn stop_all(&self) -> Result<(), Error> {
        // First, so that nothing starts behind the listing below.
        self.port.refuse_starts().await;

        // Stop every account that is actually running. An account disabled
        // while its sync tasks are live drops out of `list_enabled()`
        // but remains in the adapter's tracked set, so stop the *union*
        // of the two — not enabled-only — to guarantee no IDLE/poll
        // task leaks past shutdown.
        //
        // The tracked set is authoritative and reachable without the DB.
        // stop_all runs exactly once at shutdown with no retry, so a DB
        // failure here must NOT prevent stopping the tracked accounts:
        // degrade to empty-enabled and still tear down the tracked set.
        let enabled_ids = match self.account_service.list_enabled().await {
            Ok(accounts) => accounts.into_iter().map(|a| a.id).collect::<Vec<_>>(),
            Err(e) => {
                tracing::warn!(error = %e, "list_enabled failed during stop_all; stopping tracked accounts only");
                Vec::new()
            }
        };
        let ids: HashSet<AccountId> = enabled_ids.into_iter().chain(self.port.tracked_accounts().await).collect();
        // All at once: on a stalled server each may take seconds, and the time
        // for a shutdown is limited.
        stream::iter(ids)
            .for_each_concurrent(None, |id| async move {
                if let Err(e) = self.port.stop_account(id).await {
                    tracing::warn!(account_id = id, error = %e, "failed to stop account sync");
                }
            })
            .await;
        Ok(())
    }

    async fn reconcile_statuses(&self) -> Result<(), Error> {
        // Before the enabled ones, so that an account that is enabled and
        // started in between isn't taken for a disabled one.
        let tracked: HashSet<AccountId> = self.port.tracked_accounts().await.into_iter().collect();
        let enabled = self.account_service.list_enabled().await?;
        let enabled_ids: HashSet<AccountId> = enabled.iter().map(|a| a.id).collect();

        // Enabled accounts: drive the persisted `AccountStatus` toward the live
        // `SyncState`, writing only when it actually differs. That includes the
        // text of an `Error`, but not of one that is over or not yet reported.
        // Each account is written at most once per call, so a text that varies
        // on every attempt can't cause more writes than there are checks.
        for account in &enabled {
            let Ok(live) = self.port.status(account.id).await else {
                continue;
            };
            let desired = match live.state {
                SyncState::Error => AccountStatus::Error,
                SyncState::Idle => AccountStatus::Idle,
                SyncState::Syncing | SyncState::Connecting => AccountStatus::Syncing,
                // Untracked, or being stopped.
                SyncState::NotRunning => continue,
            };
            let new_status = account.status != desired;
            let new_text = desired == AccountStatus::Error && account.last_error != live.last_error;
            if (new_status || new_text) && matches!(self.account_service.set_status(account.id, desired, live.last_error.clone()).await, Ok(true)) {
                tracing::info!(account = %account.log_label(), status = ?desired, last_error = live.last_error.as_deref(), "account status changed");
            }
        }

        // Teardown backstop: an account that is still tracked (running) but no
        // longer enabled was disabled without a successful `stop_account` (the
        // frontend stop failed, or a non-frontend path disabled it), or deleted
        // before its cleanup job has run. Reclaim it here so its leaked
        // IDLE/poll tasks cannot outlive that. All at once, as in `stop_all`,
        // since a shutdown isn't noticed until this returns.
        let leftover: Vec<AccountId> = tracked.difference(&enabled_ids).copied().collect();

        // An enabled account can lose its sync: a request that restarts it was
        // dropped halfway, or it was disabled and enabled again while a stop
        // was on its way. One that is being stopped is still tracked, and left
        // to the next check. If a caller has stopped it to change its settings,
        // that caller's own start replaces this one.
        let missing: Vec<Account> = enabled.into_iter().filter(|account| !tracked.contains(&account.id)).collect();

        tokio::join!(self.stop_leftover(leftover), self.start_missing(missing, usize::MAX));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::{
        account::{AccountBuilder, AccountToken, MockAccountService},
        crypto::Ciphertext,
        folder::{FolderBuilder, FolderId, FolderToken, MockFolderService},
        imap::{model::TlsMode, port::MockImapPort},
        types::EmailAddress,
    };

    fn server() -> ImapServerConfig {
        ImapServerConfig {
            host: "imap.example.com".into(),
            port: 993,
            tls: TlsMode::Tls,
        }
    }
    fn creds() -> ImapCredentials {
        ImapCredentials {
            username: "alice".into(),
            password: SecretString::from("pw"),
        }
    }

    /// A real test cipher; lets us encrypt a known password for a fixture
    /// account so `start_one` can decrypt it without mocking the cipher.
    fn cipher() -> Arc<dyn CipherService> {
        crate::crypto::create_cipher_service("imap-service-test-secret")
    }

    fn account(id: AccountId, cipher: &Arc<dyn CipherService>, password: &str) -> Account {
        // Encrypt exactly as `AccountServiceImpl::encrypt_password` does:
        // JSON-serialize the `Credentials` enum, then encrypt. `start_one`
        // deserializes the same way.
        let plaintext = serde_json::to_vec(&Credentials::Password(password.to_string())).unwrap();
        let ciphertext = cipher.encrypt(id, &plaintext);
        AccountBuilder::default()
            .id(id)
            .version(0)
            .token(AccountToken::new(id))
            .user_id(1)
            .display_name("Test".into())
            .email_address(EmailAddress::new("a@b.com").unwrap())
            .server(server())
            .username("alice".into())
            .credentials(ciphertext)
            .status(AccountStatus::PendingFirstSync)
            .build()
            .unwrap()
    }

    fn folder(id: FolderId, account_id: AccountId, path: &str, idle: bool) -> Folder {
        FolderBuilder::default()
            .id(id)
            .version(0)
            .token(FolderToken::new(id))
            .account_id(account_id)
            .path(path.into())
            .enabled(true)
            .idle_enabled(idle)
            .last_uid(0)
            .build()
            .unwrap()
    }

    fn sync_status(state: SyncState, last_error: Option<String>) -> SyncStatus {
        SyncStatus {
            state,
            last_sync_started_at: None,
            last_sync_finished_at: None,
            last_error,
            messages_ingested_session: 0,
        }
    }

    #[tokio::test]
    async fn test_connection_forwards_to_port() {
        let mut port = MockImapPort::new();
        port.expect_test_connection().times(1).returning(|_, _| Ok(()));
        let svc = create_imap_account_service(
            Arc::new(port),
            Arc::new(MockAccountService::new()),
            Arc::new(MockFolderService::new()),
            cipher(),
        );
        svc.test_connection(server(), creds()).await.unwrap();
    }

    #[tokio::test]
    async fn list_remote_folders_forwards_result() {
        let mut port = MockImapPort::new();
        port.expect_list_folders().times(1).returning(|_, _| {
            Ok(vec![RemoteFolder {
                path: "INBOX".into(),
                special_use: Some(crate::folder::SpecialUse::Inbox),
                has_children: false,
                no_select: false,
                delimiter: None,
            }])
        });
        let svc = create_imap_account_service(
            Arc::new(port),
            Arc::new(MockAccountService::new()),
            Arc::new(MockFolderService::new()),
            cipher(),
        );
        let folders = svc.list_remote_folders(server(), creds()).await.unwrap();
        assert_eq!(folders.len(), 1);
        assert_eq!(folders[0].path, "INBOX");
    }

    #[tokio::test]
    async fn test_connection_propagates_error() {
        let mut port = MockImapPort::new();
        port.expect_test_connection().returning(|_, _| Err(Error::Infrastructure("auth failed".into())));
        let svc = create_imap_account_service(
            Arc::new(port),
            Arc::new(MockAccountService::new()),
            Arc::new(MockFolderService::new()),
            cipher(),
        );
        let err = svc.test_connection(server(), creds()).await.unwrap_err();
        assert!(matches!(err, Error::Infrastructure(_)));
    }

    #[tokio::test]
    async fn start_account_decrypts_builds_params_and_sets_syncing() {
        let cipher = cipher();
        let acct = account(7, &cipher, "s3cret");

        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().times(1).return_once({
            let acct = acct.clone();
            move || Ok(vec![acct])
        });
        accounts
            .expect_set_status()
            .withf(|id, status, last_error| *id == 7 && *status == AccountStatus::Syncing && last_error.is_none())
            .times(1)
            .returning(|_, _, _| Ok(true));

        let mut folders = MockFolderService::new();
        folders
            .expect_list_enabled_folders()
            .withf(|id| *id == 7)
            .times(1)
            .returning(|aid| Ok(vec![folder(1, aid, "INBOX", true), folder(2, aid, "Sent", false)]));

        let mut port = MockImapPort::new();
        port.expect_start_account()
            .withf(|id, params| {
                *id == 7
                    && params.credentials.username == "alice"
                    && secrecy::ExposeSecret::expose_secret(&params.credentials.password) == "s3cret"
                    && params.folders.len() == 2
                    && params.folders.iter().any(|f| f.path == "INBOX" && f.idle_enabled)
                    && params.folders.iter().any(|f| f.path == "Sent" && !f.idle_enabled)
            })
            .times(1)
            .returning(|_, _| Ok(()));

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(folders), cipher);
        svc.start_account(7).await.unwrap();
    }

    #[tokio::test]
    async fn start_account_unknown_or_disabled_errors_without_calling_port() {
        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().times(1).returning(|| Ok(vec![]));
        accounts.expect_set_status().times(0);

        let mut port = MockImapPort::new();
        port.expect_start_account().times(0);

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(MockFolderService::new()), cipher());
        let err = svc.start_account(99).await.unwrap_err();
        assert!(matches!(err, Error::Validation(_)));
    }

    #[tokio::test]
    async fn start_account_port_failure_sets_error_status_and_propagates() {
        let cipher = cipher();
        let acct = account(3, &cipher, "pw");

        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().times(1).return_once({
            let acct = acct.clone();
            move || Ok(vec![acct])
        });
        accounts
            .expect_set_status()
            .withf(|id, status, last_error| *id == 3 && *status == AccountStatus::Error && last_error.is_some())
            .times(1)
            .returning(|_, _, _| Ok(true));

        let mut folders = MockFolderService::new();
        folders.expect_list_enabled_folders().returning(|aid| Ok(vec![folder(1, aid, "INBOX", true)]));

        let mut port = MockImapPort::new();
        port.expect_start_account()
            .times(1)
            .returning(|_, _| Err(Error::Infrastructure("connect refused".into())));

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(folders), cipher);
        let err = svc.start_account(3).await.unwrap_err();
        assert!(matches!(err, Error::Infrastructure(_)));
    }

    #[tokio::test]
    async fn start_all_enabled_tolerates_one_failure() {
        let cipher = cipher();
        let a = account(1, &cipher, "pw");
        let b = account(2, &cipher, "pw");

        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().returning(move || Ok(vec![a.clone(), b.clone()]));
        // a -> Syncing, b -> Error; order is non-deterministic under
        // concurrency, so match on either valid (id, status) pairing.
        accounts
            .expect_set_status()
            .withf(|id, status, _| (*id == 1 && *status == AccountStatus::Syncing) || (*id == 2 && *status == AccountStatus::Error))
            .times(2)
            .returning(|_, _, _| Ok(true));

        let mut folders = MockFolderService::new();
        folders.expect_list_enabled_folders().returning(|aid| Ok(vec![folder(aid, aid, "INBOX", true)]));

        let mut port = MockImapPort::new();
        port.expect_start_account()
            .returning(|id, _| if id == 1 { Ok(()) } else { Err(Error::Infrastructure("boom".into())) });
        port.expect_tracked_accounts().returning(Vec::new);

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(folders), cipher);
        svc.start_all_enabled().await.unwrap();
    }

    #[tokio::test]
    async fn reconcile_statuses_persists_only_changes() {
        let cipher = cipher();
        // a: live Error, db Syncing -> persist Error. b: live Idle, db Idle ->
        // no write.
        let mut a = account(1, &cipher, "pw");
        a.status = AccountStatus::Syncing;
        let mut b = account(2, &cipher, "pw");
        b.status = AccountStatus::Idle;

        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().times(1).return_once(move || Ok(vec![a, b]));
        accounts
            .expect_set_status()
            .withf(|id, status, last_error| *id == 1 && *status == AccountStatus::Error && last_error.as_deref() == Some("down"))
            .times(1)
            .returning(|_, _, _| Ok(true));

        let mut port = MockImapPort::new();
        port.expect_status().returning(|id| {
            if id == 1 {
                Ok(sync_status(SyncState::Error, Some("down".into())))
            } else {
                Ok(sync_status(SyncState::Idle, None))
            }
        });
        port.expect_tracked_accounts().returning(|| vec![1, 2]);

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(MockFolderService::new()), cipher);
        svc.reconcile_statuses().await.unwrap();
    }

    /// Runs one check per live status, for an account saved as `status` with
    /// `text`. Returns what each check saved. `set_status` is also what tells
    /// the pages about a change.
    async fn saved_by_checks(status: AccountStatus, text: Option<&str>, live: &[(SyncState, Option<&str>)]) -> Vec<Vec<(AccountStatus, Option<String>)>> {
        let cipher = cipher();
        let mut row = account(1, &cipher, "pw");
        row.status = status;
        row.last_error = text.map(Into::into);
        let row = Arc::new(Mutex::new(row));
        let saved = Arc::new(Mutex::new(vec![]));

        let mut accounts = MockAccountService::new();
        let listed = row.clone();
        accounts.expect_list_enabled().returning(move || Ok(vec![listed.lock().unwrap().clone()]));
        let log = saved.clone();
        accounts.expect_set_status().returning(move |_, status, text| {
            let mut row = row.lock().unwrap();
            row.status = status;
            row.last_error.clone_from(&text);
            log.lock().unwrap().push((status, text));
            Ok(true)
        });

        let mut port = MockImapPort::new();
        let mut answers = live
            .iter()
            .map(|(state, text)| sync_status(*state, text.map(Into::into)))
            .collect::<Vec<_>>()
            .into_iter();
        port.expect_status().returning(move |_| Ok(answers.next().unwrap()));
        port.expect_tracked_accounts().returning(|| vec![1]);
        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(MockFolderService::new()), cipher);

        let mut checks = vec![];
        for _ in live {
            svc.reconcile_statuses().await.unwrap();
            checks.push(std::mem::take(&mut *saved.lock().unwrap()));
        }
        checks
    }

    /// With two failing syncs, the one shown may recover before the other.
    #[tokio::test]
    async fn reconcile_saves_a_new_error_text_once() {
        let live = [(SyncState::Error, Some("poll")), (SyncState::Error, Some("poll"))];

        let checks = saved_by_checks(AccountStatus::Error, Some("idle"), &live).await;

        assert_eq!(checks, [vec![(AccountStatus::Error, Some("poll".to_string()))], vec![]]);
    }

    /// A text with a time or a connection ID in it differs on every attempt.
    #[tokio::test]
    async fn reconcile_saves_a_varying_error_text_once_per_check() {
        let texts = ["refused, id 1", "refused, id 2", "refused, id 3"];

        let checks = saved_by_checks(AccountStatus::Error, Some("refused"), &texts.map(|text| (SyncState::Error, Some(text)))).await;

        assert_eq!(checks, texts.map(|text| vec![(AccountStatus::Error, Some(text.to_string()))]));
    }

    /// The live status keeps the text of an error that is over, and shows that
    /// of the first few failures, but only an `Error` is about it.
    #[tokio::test]
    async fn reconcile_ignores_the_error_text_without_an_error() {
        for (status, state) in [(AccountStatus::Idle, SyncState::Idle), (AccountStatus::Syncing, SyncState::Connecting)] {
            let live = [(state, Some("lost")), (state, Some("closed"))];
            assert_eq!(saved_by_checks(status, None, &live).await, [vec![], vec![]]);
        }
    }

    #[tokio::test]
    async fn stop_all_stops_union_of_enabled_and_tracked() {
        let cipher = cipher();
        let a = account(1, &cipher, "pw");

        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().times(1).return_once(move || Ok(vec![a]));

        let mut port = MockImapPort::new();
        // Account 1 is enabled; account 2 was disabled while still tracked.
        // stop_all must cover the union {1, 2}.
        port.expect_refuse_starts().times(1).return_const(());
        port.expect_tracked_accounts().times(1).returning(|| vec![1, 2]);
        port.expect_stop_account().withf(|id| *id == 1 || *id == 2).times(2).returning(|_| Ok(true));

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(MockFolderService::new()), cipher);
        svc.stop_all().await.unwrap();
    }

    #[tokio::test]
    async fn stop_all_stops_tracked_when_list_enabled_fails() {
        let cipher = cipher();

        let mut accounts = MockAccountService::new();
        accounts
            .expect_list_enabled()
            .times(1)
            .returning(|| Err(Error::Infrastructure("db down".into())));

        let mut port = MockImapPort::new();
        // DB is unreachable, but the tracked set is still authoritative.
        port.expect_refuse_starts().times(1).return_const(());
        port.expect_tracked_accounts().times(1).returning(|| vec![5]);
        port.expect_stop_account().withf(|id| *id == 5).times(1).returning(|_| Ok(true));

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(MockFolderService::new()), cipher);
        svc.stop_all().await.unwrap();
    }

    #[tokio::test]
    async fn reconcile_tears_down_tracked_but_disabled_account() {
        let cipher = cipher();
        // Enabled account 1: live Idle == db Idle, so no status write.
        let mut a = account(1, &cipher, "pw");
        a.status = AccountStatus::Idle;

        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().times(1).return_once(move || Ok(vec![a]));
        accounts.expect_set_status().never();

        let mut port = MockImapPort::new();
        port.expect_status().returning(|_| Ok(sync_status(SyncState::Idle, None)));
        // Account 2 is still tracked but no longer enabled — the leak case.
        port.expect_tracked_accounts().times(1).returning(|| vec![1, 2]);
        port.expect_stop_account().withf(|id| *id == 2).times(1).returning(|_| Ok(true));

        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(MockFolderService::new()), cipher);
        svc.reconcile_statuses().await.unwrap();
    }

    // --- Stopping ---

    /// The log lines written while the guard exists, with their level.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<String>>>);

    impl Logs {
        fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
            let logs = Self::default();
            let guard = tracing::subscriber::set_default(logs.clone());
            (logs, guard)
        }

        fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.0.lock().unwrap())
        }

        /// The same, but only the lines about accounts that didn't start.
        fn failed_starts(&self) -> Vec<String> {
            self.take().into_iter().filter(|line| line.contains("failed to start")).collect()
        }
    }

    struct Message(String);

    impl tracing::field::Visit for Message {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = format!("{} {value:?}", self.0);
            }
        }
    }

    impl tracing::Subscriber for Logs {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target().starts_with("mk_core::imap")
        }

        fn event(&self, event: &tracing::Event<'_>) {
            let mut message = Message(event.metadata().level().to_string());
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// A port with these accounts running. Hand-rolled because a mockall mock
    /// can't return a future that waits.
    struct FakePort {
        running: Mutex<Vec<AccountId>>,
        /// The accounts that another call is already stopping.
        stopping: Vec<AccountId>,
        /// Every stop waits here for the others.
        stops: tokio::sync::Barrier,
        stopped: Mutex<Vec<AccountId>>,
        started: Mutex<Vec<AccountId>>,
        /// Its start never ends.
        stuck: Option<AccountId>,
        refuses_starts: AtomicBool,
    }

    impl FakePort {
        /// Its stops end once there are `at_once` of them.
        fn new(running: impl IntoIterator<Item = AccountId>, stopping: &[AccountId], at_once: usize) -> Arc<Self> {
            Self::with_stuck(None, running, stopping, at_once)
        }

        fn with_stuck(stuck: Option<AccountId>, running: impl IntoIterator<Item = AccountId>, stopping: &[AccountId], at_once: usize) -> Arc<Self> {
            Arc::new(Self {
                running: Mutex::new(running.into_iter().collect()),
                stopping: stopping.to_vec(),
                stops: tokio::sync::Barrier::new(at_once),
                stopped: Mutex::default(),
                started: Mutex::default(),
                stuck,
                refuses_starts: AtomicBool::new(false),
            })
        }

        fn is_running(&self, id: AccountId) -> bool {
            self.running.lock().unwrap().contains(&id) && !self.stopping.contains(&id)
        }

        fn stopped(&self) -> Vec<AccountId> {
            let mut stopped = self.stopped.lock().unwrap().clone();
            stopped.sort_unstable();
            stopped
        }

        fn started(&self) -> Vec<AccountId> {
            let mut started = self.started.lock().unwrap().clone();
            started.sort_unstable();
            started
        }
    }

    #[async_trait]
    impl ImapPort for FakePort {
        async fn test_connection(&self, _: &ImapServerConfig, _: &ImapCredentials) -> Result<(), Error> {
            unimplemented!("not needed in this test")
        }

        async fn list_folders(&self, _: &ImapServerConfig, _: &ImapCredentials) -> Result<Vec<RemoteFolder>, Error> {
            unimplemented!("not needed in this test")
        }

        async fn start_account(&self, account_id: AccountId, _: ImapConnectionParams) -> Result<(), Error> {
            if self.refuses_starts.load(Ordering::Relaxed) {
                return Err(Error::Cancelled);
            }
            if self.stuck == Some(account_id) {
                std::future::pending::<()>().await;
            }
            self.started.lock().unwrap().push(account_id);
            self.running.lock().unwrap().push(account_id);
            tokio::task::yield_now().await;
            Ok(())
        }

        async fn refuse_starts(&self) {
            self.refuses_starts.store(true, Ordering::Relaxed);
        }

        async fn stop_account(&self, account_id: AccountId) -> Result<bool, Error> {
            self.stops.wait().await;
            tokio::task::yield_now().await;
            self.stopped.lock().unwrap().push(account_id);
            let stopped = self.is_running(account_id);
            if stopped {
                self.running.lock().unwrap().retain(|id| *id != account_id);
            }
            Ok(stopped)
        }

        async fn status(&self, account_id: AccountId) -> Result<SyncStatus, Error> {
            let running = self.is_running(account_id);
            Ok(sync_status(if running { SyncState::Syncing } else { SyncState::NotRunning }, None))
        }

        async fn tracked_accounts(&self) -> Vec<AccountId> {
            self.running.lock().unwrap().clone()
        }
    }

    /// A service whose enabled accounts are `enabled`. Panics if a status is
    /// saved.
    fn service_on(port: Arc<FakePort>, enabled: &[AccountId]) -> Arc<dyn ImapAccountService> {
        let cipher = cipher();
        let enabled: Vec<Account> = enabled.iter().map(|id| account(*id, &cipher, "pw")).collect();
        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().returning(move || Ok(enabled.clone()));
        create_imap_account_service(port, Arc::new(accounts), Arc::new(MockFolderService::new()), cipher)
    }

    type Hook = Box<dyn FnOnce(&Enabled) + Send>;

    type Save = (AccountId, AccountStatus, Option<String>);

    /// The enabled accounts, which can change during a test.
    #[derive(Default)]
    struct Enabled {
        rows: Mutex<Vec<Account>>,
        /// The statuses that were saved, in order.
        saves: Mutex<Vec<Save>>,
        /// Each account's enabled folders. They can't be read if this is
        /// `None`.
        folders: Mutex<Option<Vec<&'static str>>>,
        /// Run once, just before or after the accounts are next listed.
        before_list: Mutex<Option<Hook>>,
        after_list: Mutex<Option<Hook>>,
    }

    impl Enabled {
        fn new(ids: &[AccountId]) -> Arc<Self> {
            let enabled = Self::default();
            enabled.set_folders(Some(&["INBOX"]));
            for id in ids {
                enabled.enable(*id);
            }
            Arc::new(enabled)
        }

        fn enable(&self, id: AccountId) {
            self.set(account(id, &cipher(), "pw"));
        }

        fn set(&self, row: Account) {
            self.disable(row.id);
            self.rows.lock().unwrap().push(Account {
                status: AccountStatus::Syncing,
                ..row
            });
        }

        fn set_folders(&self, folders: Option<&[&'static str]>) {
            *self.folders.lock().unwrap() = folders.map(<[_]>::to_vec);
        }

        /// Changes an account's password as it is stored, and nothing else.
        fn set_credentials(&self, id: AccountId, credentials: Ciphertext) {
            self.rows.lock().unwrap().iter_mut().find(|row| row.id == id).unwrap().credentials = credentials;
        }

        fn save(&self, id: AccountId, status: AccountStatus, text: Option<String>) -> bool {
            let mut rows = self.rows.lock().unwrap();
            let Some(row) = rows.iter_mut().find(|row| row.id == id) else {
                return false;
            };
            (row.status, row.last_error) = (status, text.clone());
            self.saves.lock().unwrap().push((id, status, text));
            true
        }

        /// The statuses saved since the last call.
        fn take_saves(&self) -> Vec<Save> {
            std::mem::take(&mut *self.saves.lock().unwrap())
        }

        fn disable(&self, id: AccountId) {
            self.rows.lock().unwrap().retain(|row| row.id != id);
        }

        fn list(&self) -> Vec<Account> {
            let hook = self.before_list.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self);
            }
            let rows = self.rows.lock().unwrap().clone();
            let hook = self.after_list.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self);
            }
            rows
        }
    }

    /// A service on `port` for these accounts.
    fn restarting_service(port: &Arc<FakePort>, enabled: &Arc<Enabled>) -> ImapAccountServiceImpl {
        let mut accounts = MockAccountService::new();
        let listed = enabled.clone();
        accounts.expect_list_enabled().returning(move || Ok(listed.list()));
        let saved = enabled.clone();
        accounts.expect_set_status().returning(move |id, status, text| Ok(saved.save(id, status, text)));
        let mut folders = MockFolderService::new();
        let listed = enabled.clone();
        folders
            .expect_list_enabled_folders()
            .returning(move |aid| match &*listed.folders.lock().unwrap() {
                Some(paths) => Ok((1..).zip(paths).map(|(id, path)| folder(id, aid, path, true)).collect()),
                None => Err(Error::Infrastructure("database is locked".into())),
            });
        ImapAccountServiceImpl::new(port.clone(), Arc::new(accounts), Arc::new(folders), cipher())
    }

    const LIMIT: Duration = Duration::from_secs(5);

    /// Each may take seconds on a stalled server, and the shutdown has 10.
    #[tokio::test]
    async fn stop_all_stops_every_account_at_once() {
        let port = FakePort::new(1..=50, &[], 50);
        let svc = service_on(port.clone(), &[]);

        tokio::time::timeout(LIMIT, svc.stop_all())
            .await
            .expect("every stop must begin at once")
            .unwrap();

        assert_eq!(port.stopped(), (1..=50).collect::<Vec<_>>());
    }

    /// The same before a shutdown can be noticed.
    #[tokio::test]
    async fn reconcile_stops_accounts_at_once() {
        let port = FakePort::new(1..=50, &[], 50);
        let svc = service_on(port.clone(), &[]);

        tokio::time::timeout(LIMIT, svc.reconcile_statuses())
            .await
            .expect("every stop must begin at once")
            .unwrap();

        assert_eq!(port.stopped().len(), 50);
    }

    /// Account 1 is enabled but being restarted, and 2 is disabled but being
    /// stopped. Neither needs anything.
    #[tokio::test]
    async fn reconcile_leaves_accounts_that_are_being_stopped_alone() {
        let port = FakePort::new([1, 2], &[1, 2], 1);
        let svc = service_on(port.clone(), &[1]);
        let (logs, _guard) = Logs::capture();

        svc.reconcile_statuses().await.unwrap();

        assert_eq!(port.stopped(), [] as [AccountId; 0]);
        assert_eq!(logs.take(), [] as [String; 0]);
    }

    #[tokio::test]
    async fn a_stop_is_logged_only_if_it_stopped_something() {
        let svc = service_on(FakePort::new([1, 2, 4], &[2], 1), &[]);
        let (logs, _guard) = Logs::capture();

        svc.stop_account(1).await.unwrap();
        assert_eq!(logs.take(), ["INFO stopped account sync"]);

        // Already being stopped, and not running.
        svc.stop_account(2).await.unwrap();
        svc.stop_account(3).await.unwrap();
        assert_eq!(logs.take(), [] as [String; 0]);

        svc.reconcile_statuses().await.unwrap();
        assert_eq!(logs.take(), ["INFO stopped the sync of a disabled or deleted account"]);
    }

    /// The account was disabled after the check had listed it as enabled.
    #[tokio::test]
    async fn a_status_that_is_not_saved_is_not_logged() {
        let cipher = cipher();
        let row = account(1, &cipher, "pw");
        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().returning(move || Ok(vec![row.clone()]));
        accounts.expect_set_status().times(1).returning(|_, _, _| Ok(false));
        let port = FakePort::new([1], &[], 1);
        let svc = create_imap_account_service(port, Arc::new(accounts), Arc::new(MockFolderService::new()), cipher);
        let (logs, _guard) = Logs::capture();

        svc.reconcile_statuses().await.unwrap();

        assert_eq!(logs.take(), [] as [String; 0]);
    }

    /// Its own stop came before there was anything to stop.
    #[tokio::test]
    async fn an_account_disabled_while_it_starts_is_stopped() {
        let cipher = cipher();
        let acct = account(7, &cipher, "pw");
        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().return_once(move || Ok(vec![acct]));
        accounts.expect_set_status().times(1).returning(|_, _, _| Ok(false));
        let mut folders = MockFolderService::new();
        folders.expect_list_enabled_folders().returning(|aid| Ok(vec![folder(1, aid, "INBOX", true)]));
        let mut port = MockImapPort::new();
        port.expect_start_account().times(1).returning(|_, _| Ok(()));
        port.expect_stop_account().withf(|id| *id == 7).times(1).returning(|_| Ok(true));
        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(folders), cipher);

        let err = svc.start_account(7).await.unwrap_err();

        assert_eq!(err.to_string(), "Validation error: account 7 is not enabled or does not exist");
    }

    // --- Starting what isn't running ---

    /// Account 1 is running, 2 is being stopped, 3 and 4 aren't running (for
    /// example because the request that restarted them was dropped), and 5 is
    /// disabled.
    #[tokio::test]
    async fn a_check_starts_enabled_accounts_that_are_not_running() {
        let port = FakePort::new([1, 2], &[2], 1);
        let svc = restarting_service(&port, &Enabled::new(&[1, 2, 3, 4]));

        for _ in 0..2 {
            svc.reconcile_statuses().await.unwrap();
            assert_eq!(port.started(), [3, 4]);
        }

        // The caller that stopped it starts it too. That one has the newest
        // settings, so it isn't skipped.
        svc.start_account(3).await.unwrap();
        assert_eq!(port.started(), [3, 3, 4]);
        assert_eq!(port.stopped(), [] as [AccountId; 0]);
    }

    /// The check has listed the running accounts, but not the enabled ones, or
    /// both.
    #[tokio::test]
    async fn an_account_enabled_and_started_during_a_check_is_left_alone() {
        for listed_as_enabled in [true, false] {
            let port = FakePort::new([], &[], 1);
            let enabled = Enabled::new(&[]);
            let running = port.clone();
            let hook: Hook = Box::new(move |enabled| {
                enabled.enable(1);
                running.running.lock().unwrap().push(1);
            });
            let when = if listed_as_enabled { &enabled.before_list } else { &enabled.after_list };
            *when.lock().unwrap() = Some(hook);
            let svc = restarting_service(&port, &enabled);

            svc.reconcile_statuses().await.unwrap();

            assert!(port.is_running(1));
            assert_eq!((port.started(), port.stopped()), (vec![], vec![]));
        }
    }

    /// It was running, was disabled while the check listed the enabled
    /// accounts, and was enabled and started again before the check stopped it.
    #[tokio::test]
    async fn an_account_that_a_check_stopped_wrongly_is_started_by_the_next() {
        let port = FakePort::new([1], &[], 1);
        let enabled = Enabled::new(&[]);
        *enabled.after_list.lock().unwrap() = Some(Box::new(|enabled| enabled.enable(1)));
        let svc = restarting_service(&port, &enabled);

        svc.reconcile_statuses().await.unwrap();
        assert_eq!(port.stopped(), [1]);

        svc.reconcile_statuses().await.unwrap();
        assert!(port.is_running(1));
    }

    /// The first start finds the account disabled and stops it again. By then
    /// it is enabled, and the second start has begun.
    #[tokio::test]
    async fn a_start_that_was_disabled_does_not_stop_the_next_start() {
        let port = FakePort::new([], &[], 1);
        let row = account(1, &cipher(), "pw");
        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().returning(move || Ok(vec![row.clone()]));
        let mut saves = [false, true].into_iter();
        accounts.expect_set_status().times(2).returning(move |_, _, _| Ok(saves.next().unwrap()));
        let mut folders = MockFolderService::new();
        folders.expect_list_enabled_folders().returning(|aid| Ok(vec![folder(1, aid, "INBOX", true)]));
        let svc = create_imap_account_service(port.clone(), Arc::new(accounts), Arc::new(folders), cipher());

        let (first, second) = tokio::join!(svc.start_account(1), svc.start_account(1));

        first.unwrap_err();
        second.unwrap();
        assert!(port.is_running(1));
    }

    #[tokio::test]
    async fn an_account_disabled_during_a_check_is_not_started() {
        let port = FakePort::new([], &[], 1);
        let enabled = Enabled::new(&[1]);
        *enabled.after_list.lock().unwrap() = Some(Box::new(|enabled| enabled.disable(1)));
        let svc = restarting_service(&port, &enabled);
        let (logs, _guard) = Logs::capture();

        svc.reconcile_statuses().await.unwrap();

        assert_eq!(port.started(), [] as [AccountId; 0]);
        assert_eq!(logs.failed_starts(), [] as [String; 0]);
    }

    #[tokio::test]
    async fn a_start_that_keeps_failing_is_one_warning_for_each_text() {
        const WARN: &str = "WARN failed to start account sync";
        const DEBUG: &str = "DEBUG failed to start account sync";
        let port = FakePort::new([], &[], 1);
        let enabled = Enabled::new(&[]);
        let svc = restarting_service(&port, &enabled);
        // Encrypted for another account, and not credentials at all.
        let undecryptable = Account {
            credentials: account(9, &cipher(), "pw").credentials,
            ..account(1, &cipher(), "pw")
        };
        let unparsable = Account {
            credentials: cipher().encrypt(1, b"pw"),
            ..undecryptable.clone()
        };
        let (logs, _guard) = Logs::capture();

        enabled.set(undecryptable.clone());
        svc.start_all_enabled().await.unwrap();
        assert_eq!(logs.failed_starts(), [WARN]);
        for (row, line) in [(&undecryptable, DEBUG), (&unparsable, WARN), (&undecryptable, DEBUG), (&unparsable, DEBUG)] {
            enabled.set(row.clone());
            svc.reconcile_statuses().await.unwrap();
            assert_eq!(logs.failed_starts(), [line]);
        }

        // It worked in between, so this is a new failure.
        enabled.enable(1);
        svc.reconcile_statuses().await.unwrap();
        svc.stop_account(1).await.unwrap();
        enabled.set(undecryptable.clone());
        svc.reconcile_statuses().await.unwrap();
        assert_eq!(logs.failed_starts(), [WARN]);

        // The same if the user started it.
        enabled.enable(1);
        svc.start_account(1).await.unwrap();
        svc.stop_account(1).await.unwrap();
        enabled.set(undecryptable);
        svc.reconcile_statuses().await.unwrap();
        assert_eq!(logs.failed_starts(), [WARN]);
    }

    /// Otherwise it goes on showing what it last did, such as "Idle". Saving it
    /// in every check would write the row every 30 seconds.
    #[tokio::test]
    async fn an_account_that_cannot_start_says_why_until_it_can() {
        const PASSWORD: &str = "hunter2";
        let enabled = Enabled::new(&[1]);
        let svc = restarting_service(&FakePort::new([], &[], 1), &enabled);
        let good = account(1, &cipher(), PASSWORD).credentials;
        // Encrypted for another account, and not quite what is expected.
        let undecryptable = account(9, &cipher(), PASSWORD).credentials;
        let unparsable = cipher().encrypt(1, format!("\"{PASSWORD}\"").as_bytes());

        let shows = async |text: &str| {
            svc.start_all_enabled().await.unwrap();
            assert_eq!(enabled.take_saves(), [(1, AccountStatus::Error, Some(text.to_string()))]);
            for _ in 0..2 {
                svc.reconcile_statuses().await.unwrap();
            }
            let error = svc.start_account(1).await.unwrap_err();
            assert!(!error.to_string().contains(PASSWORD), "{error}");
            assert_eq!(enabled.take_saves(), [], "nothing has changed");
        };

        enabled.set_folders(None);
        enabled.set_credentials(1, undecryptable);
        shows("MailKeep couldn't read this account's folders from its database and will try again").await;
        enabled.set_folders(Some(&["INBOX"]));
        shows("MailKeep can't decrypt this account's password; its encryption secret may have changed").await;
        enabled.set_credentials(1, unparsable);
        shows("MailKeep can't read this account's saved password").await;

        enabled.set_credentials(1, good);
        svc.reconcile_statuses().await.unwrap();
        assert_eq!(enabled.take_saves(), [(1, AccountStatus::Syncing, None)]);
    }

    /// Its start had already read that it was enabled.
    #[tokio::test]
    async fn an_account_disabled_before_its_start_fails_gets_no_error() {
        let enabled = Enabled::new(&[1]);
        enabled.set_folders(None);
        *enabled.after_list.lock().unwrap() = Some(Box::new(|enabled| enabled.disable(1)));
        let svc = restarting_service(&FakePort::new([], &[], 1), &enabled);
        let (logs, _guard) = Logs::capture();

        svc.start_account(1).await.unwrap_err();

        assert_eq!(enabled.take_saves(), []);
        assert_eq!(logs.take(), [] as [String; 0]);
    }

    #[tokio::test]
    async fn a_failure_of_the_port_is_saved_only_once() {
        let cipher = cipher();
        let mut row = account(1, &cipher, "pw");
        (row.status, row.last_error) = (AccountStatus::Error, Some("Infrastructure error: refused".into()));
        let mut accounts = MockAccountService::new();
        accounts.expect_list_enabled().returning(move || Ok(vec![row.clone()]));
        accounts.expect_set_status().never();
        let mut folders = MockFolderService::new();
        folders.expect_list_enabled_folders().returning(|aid| Ok(vec![folder(1, aid, "INBOX", true)]));
        let mut port = MockImapPort::new();
        port.expect_start_account()
            .times(1)
            .returning(|_, _| Err(Error::Infrastructure("refused".into())));
        let svc = create_imap_account_service(Arc::new(port), Arc::new(accounts), Arc::new(folders), cipher);

        svc.start_account(1).await.unwrap_err();
    }

    /// It was just created and its folders come next, or all are disabled. A
    /// start now would leave it running with nothing to sync, and no check
    /// would start it again.
    #[tokio::test]
    async fn a_check_leaves_an_account_without_folders_until_it_has_some() {
        for by_user in [false, true] {
            let port = FakePort::new([], &[], 1);
            let enabled = Enabled::new(&[1]);
            enabled.set_folders(Some(&[]));
            let svc = restarting_service(&port, &enabled);
            let (logs, _guard) = Logs::capture();

            svc.start_all_enabled().await.unwrap();
            svc.reconcile_statuses().await.unwrap();

            assert_eq!(port.started(), [] as [AccountId; 0]);
            assert_eq!(enabled.take_saves(), []);
            assert_eq!(logs.failed_starts(), [] as [String; 0]);

            enabled.set_folders(Some(&["INBOX"]));
            if by_user {
                svc.start_account(1).await.unwrap();
            }
            svc.reconcile_statuses().await.unwrap();

            assert_eq!(port.started(), [1]);
            assert_eq!(enabled.take_saves(), [(1, AccountStatus::Syncing, None)]);
        }
    }

    /// Account 1 can't be started, 2 can, and 3 is to be stopped.
    #[tokio::test]
    async fn a_start_that_hangs_does_not_hold_up_the_check() {
        let port = FakePort::with_stuck(Some(1), [3], &[], 1);
        let mut svc = restarting_service(&port, &Enabled::new(&[1, 2]));
        svc.start_limit = Duration::from_millis(20);
        let (logs, _guard) = Logs::capture();

        tokio::time::timeout(LIMIT, svc.reconcile_statuses())
            .await
            .expect("the check must end")
            .unwrap();

        assert_eq!((port.started(), port.stopped()), (vec![2], vec![3]));
        assert_eq!(logs.failed_starts(), ["WARN failed to start account sync"]);
    }

    /// Nothing is saved for it either: the account has no error.
    #[tokio::test]
    async fn nothing_starts_once_everything_is_being_stopped() {
        let port = FakePort::new([1], &[], 1);
        let svc = restarting_service(&port, &Enabled::new(&[1]));
        let (logs, _guard) = Logs::capture();

        svc.stop_all().await.unwrap();

        assert!(matches!(svc.start_account(1).await, Err(Error::Cancelled)));
        svc.reconcile_statuses().await.unwrap();
        svc.start_all_enabled().await.unwrap();
        assert_eq!(port.started(), [] as [AccountId; 0]);
        assert!(!logs.take().iter().any(|line| line.starts_with("WARN")));
    }
}

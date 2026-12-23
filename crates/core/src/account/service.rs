use std::sync::Arc;

use secrecy::{ExposeSecret, SecretString};

use crate::{
    Error, RepositoryError,
    account::{Account, AccountId, AccountStatus, AccountToken, Credentials, NewAccount, PartialAccountUpdate, record_account_cleanup},
    crypto::{CipherService, Ciphertext},
    event::EventService,
    imap::ImapServerConfig,
    repository::RepositoryService,
    types::EmailAddress,
    user::UserId,
    with_read_only_transaction, with_transaction,
};

#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
#[async_trait::async_trait]
pub trait AccountService: Send + Sync {
    async fn create_account(&self, params: CreateAccountParams) -> Result<Account, Error>;
    async fn get_account(&self, user_id: UserId, account_id: AccountId) -> Result<Account, Error>;
    async fn list_accounts(&self, user_id: UserId) -> Result<Vec<Account>, Error>;
    async fn list_enabled(&self) -> Result<Vec<Account>, Error>;

    async fn update_account(&self, user_id: UserId, account_id: AccountId, expected_version: u64, input: PartialAccountInput) -> Result<Account, Error>;

    async fn enable(&self, user_id: UserId, account_id: AccountId) -> Result<(), Error>;
    async fn disable(&self, user_id: UserId, account_id: AccountId) -> Result<(), Error>;

    /// Saves what a sync reports, but only if the account is still enabled, so
    /// that a sync that is ending can't replace "Disabled". Returns whether it
    /// was saved.
    async fn set_status(&self, account_id: AccountId, status: AccountStatus, last_error: Option<String>) -> Result<bool, Error>;

    /// Deletes the account and records the jobs that stop its sync and remove
    /// its stored mail, atomically. The mail is still there when this returns.
    async fn delete_account(&self, user_id: UserId, account_id: AccountId) -> Result<(), Error>;

    async fn decrypt_credentials(&self, user_id: UserId, account_id: AccountId) -> Result<Credentials, Error>;
}

pub struct CreateAccountParams {
    pub user_id: UserId,
    pub display_name: String,
    pub email_address: EmailAddress,
    pub server: ImapServerConfig,
    pub username: String,
    pub password: SecretString,
}

/// Form-facing partial update — holds plaintext password. Service re-encrypts
/// before constructing `PartialAccountUpdate` for the repository.
#[derive(Default)]
pub struct PartialAccountInput {
    pub display_name: Option<String>,
    pub password: Option<SecretString>,
    pub server: Option<ImapServerConfig>,
    pub username: Option<String>,
}

pub(crate) struct AccountServiceImpl {
    repository_service: Arc<RepositoryService>,
    cipher_service: Arc<dyn CipherService>,
    event_service: Arc<dyn EventService>,
}

impl AccountServiceImpl {
    pub(crate) fn new(repository_service: Arc<RepositoryService>, cipher_service: Arc<dyn CipherService>, event_service: Arc<dyn EventService>) -> Self {
        Self {
            repository_service,
            cipher_service,
            event_service,
        }
    }

    fn validate_create(p: &CreateAccountParams) -> Result<(), Error> {
        if p.display_name.trim().is_empty() {
            return Err(Error::Validation("display_name is required".into()));
        }
        if p.server.host.trim().is_empty() {
            return Err(Error::Validation("server.host is required".into()));
        }
        if p.server.port == 0 {
            return Err(Error::Validation("server.port must be > 0".into()));
        }
        if p.username.trim().is_empty() {
            return Err(Error::Validation("username is required".into()));
        }
        if p.password.expose_secret().is_empty() {
            return Err(Error::Validation("password is required".into()));
        }
        Ok(())
    }

    fn validate_update(input: &PartialAccountInput) -> Result<(), Error> {
        if let Some(d) = &input.display_name
            && d.trim().is_empty()
        {
            return Err(Error::Validation("display_name must be non-empty".into()));
        }
        if let Some(s) = &input.server {
            if s.host.trim().is_empty() {
                return Err(Error::Validation("server.host must be non-empty".into()));
            }
            if s.port == 0 {
                return Err(Error::Validation("server.port must be > 0".into()));
            }
        }
        if let Some(u) = &input.username
            && u.trim().is_empty()
        {
            return Err(Error::Validation("username must be non-empty".into()));
        }
        if let Some(p) = &input.password
            && p.expose_secret().is_empty()
        {
            return Err(Error::Validation("password must be non-empty".into()));
        }
        Ok(())
    }

    fn encrypt_password(&self, account_id: AccountId, password: &SecretString) -> Result<Ciphertext, Error> {
        let creds = Credentials::Password(password.expose_secret().to_owned());
        let plaintext = serde_json::to_vec(&creds).map_err(|e| Error::CryptoError(format!("serialize credentials: {e}")))?;
        Ok(self.cipher_service.encrypt(account_id, &plaintext))
    }
}

#[async_trait::async_trait]
impl AccountService for AccountServiceImpl {
    async fn create_account(&self, params: CreateAccountParams) -> Result<Account, Error> {
        Self::validate_create(&params)?;
        let token = AccountToken::generate();
        let account_id = token.id();
        let credentials = self.encrypt_password(account_id, &params.password)?;

        let new_account = NewAccount {
            user_id: params.user_id,
            display_name: params.display_name,
            email_address: params.email_address,
            server: params.server,
            username: params.username,
            credentials,
            token,
        };
        let account = with_transaction!(self, account_repository, |tx| account_repository.insert(tx, new_account).await)?;
        self.event_service.notify_accounts_changed();
        tracing::info!(account = %account.log_label(), "account created");
        Ok(account)
    }

    async fn get_account(&self, user_id: UserId, account_id: AccountId) -> Result<Account, Error> {
        with_read_only_transaction!(self, account_repository, |tx| {
            account_repository
                .find_by_id_for_user(tx, user_id, account_id)
                .await?
                .ok_or(Error::RepositoryError(RepositoryError::NotFound))
        })
    }

    async fn list_accounts(&self, user_id: UserId) -> Result<Vec<Account>, Error> {
        with_read_only_transaction!(self, account_repository, |tx| account_repository.list_for_user(tx, user_id).await)
    }

    async fn list_enabled(&self) -> Result<Vec<Account>, Error> {
        with_read_only_transaction!(self, account_repository, |tx| account_repository.list_enabled(tx).await)
    }

    async fn update_account(&self, user_id: UserId, account_id: AccountId, expected_version: u64, input: PartialAccountInput) -> Result<Account, Error> {
        Self::validate_update(&input)?;
        let credentials = match &input.password {
            Some(pw) => Some(self.encrypt_password(account_id, pw)?),
            None => None,
        };
        let partial = PartialAccountUpdate {
            display_name: input.display_name,
            credentials,
            server: input.server,
            username: input.username,
        };
        with_transaction!(self, account_repository, |tx| {
            let mut existing = account_repository
                .find_by_id_for_user(tx, user_id, account_id)
                .await?
                .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
            if existing.version != expected_version {
                return Err(Error::RepositoryError(RepositoryError::Conflict));
            }
            partial.apply_to(&mut existing);
            account_repository.update(tx, existing).await
        })
    }

    async fn enable(&self, user_id: UserId, account_id: AccountId) -> Result<(), Error> {
        let account = with_transaction!(self, account_repository, |tx| {
            let account = account_repository
                .find_by_id_for_user(tx, user_id, account_id)
                .await?
                .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
            account_repository.set_enabled(tx, account_id, true).await?;
            account_repository.set_status(tx, account_id, AccountStatus::PendingFirstSync, None).await?;
            Ok(account)
        })?;
        self.event_service.notify_accounts_changed();
        tracing::info!(account = %account.log_label(), "account enabled");
        Ok(())
    }

    async fn disable(&self, user_id: UserId, account_id: AccountId) -> Result<(), Error> {
        let account = with_transaction!(self, account_repository, |tx| {
            let account = account_repository
                .find_by_id_for_user(tx, user_id, account_id)
                .await?
                .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
            account_repository.set_enabled(tx, account_id, false).await?;
            account_repository.set_status(tx, account_id, AccountStatus::Disabled, None).await?;
            Ok(account)
        })?;
        self.event_service.notify_accounts_changed();
        tracing::info!(account = %account.log_label(), "account disabled");
        Ok(())
    }

    async fn set_status(&self, account_id: AccountId, status: AccountStatus, last_error: Option<String>) -> Result<bool, Error> {
        // Status-change logging lives at the call sites (start_one, reconcile),
        // which have the full Account for a readable label.
        let saved = with_transaction!(self, account_repository, |tx| account_repository
            .set_status_if_enabled(tx, account_id, status, last_error)
            .await)?;
        if saved {
            self.event_service.notify_accounts_changed();
        }
        Ok(saved)
    }

    async fn delete_account(&self, user_id: UserId, account_id: AccountId) -> Result<(), Error> {
        let deleted = with_transaction!(self, account_repository, job_repository, |tx| {
            let existing = account_repository
                .find_by_id_for_user(tx, user_id, account_id)
                .await?
                .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
            record_account_cleanup(tx, &*job_repository, existing.id).await?;
            account_repository.delete(tx, existing).await
        })?;
        self.event_service.notify_accounts_changed();
        tracing::info!(account = %deleted.log_label(), "account deleted");
        Ok(())
    }

    async fn decrypt_credentials(&self, user_id: UserId, account_id: AccountId) -> Result<Credentials, Error> {
        let account = self.get_account(user_id, account_id).await?;
        let plaintext = self.cipher_service.decrypt(account_id, &account.credentials)?;
        serde_json::from_slice::<Credentials>(&plaintext).map_err(|e| Error::CredentialsDeserialize(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, atomic::Ordering};

    use super::*;
    use crate::{
        account::{
            repository::MockAccountRepository,
            testing::{RecordedCleanups, cleanup_job_repository, fake_existing_account},
        },
        crypto::create_cipher_service,
        event::{MockEventService, create_event_service},
        imap::TlsMode,
        jobs::repository::MockJobRepository,
        repository::testing::{TxLog, default_repository_service_builder, recording_repository},
    };

    fn cipher() -> Arc<dyn CipherService> {
        create_cipher_service("test-secret-MK-3")
    }

    fn make_params(user_id: u64, password: &str) -> CreateAccountParams {
        CreateAccountParams {
            user_id,
            display_name: "Test".into(),
            email_address: EmailAddress::new("a@b.com").unwrap(),
            server: ImapServerConfig {
                host: "imap.example.com".into(),
                port: 993,
                tls: TlsMode::Tls,
            },
            username: "a@b.com".into(),
            password: SecretString::from(password.to_string()),
        }
    }

    fn make_service(account_repo: MockAccountRepository) -> AccountServiceImpl {
        make_service_with_event(account_repo, create_event_service())
    }

    fn make_service_with_event(account_repo: MockAccountRepository, event_service: Arc<dyn EventService>) -> AccountServiceImpl {
        let repository_service = Arc::new(
            default_repository_service_builder()
                .account_repository(Arc::new(account_repo))
                .build()
                .expect("all fields provided"),
        );
        AccountServiceImpl::new(repository_service, cipher(), event_service)
    }

    /// A service whose repository opens exactly one transaction, recording how
    /// it ends in `log`.
    fn make_deletion_service(
        account_repo: MockAccountRepository,
        job_repo: MockJobRepository,
        event_service: MockEventService,
        log: &Arc<TxLog>,
    ) -> AccountServiceImpl {
        let repository_service = Arc::new(
            default_repository_service_builder()
                .repository(Arc::new(recording_repository(log)))
                .account_repository(Arc::new(account_repo))
                .job_repository(Arc::new(job_repo))
                .build()
                .expect("all fields provided"),
        );
        AccountServiceImpl::new(repository_service, cipher(), Arc::new(event_service))
    }

    #[tokio::test]
    async fn create_account_encrypts_credentials() {
        let mut repo = MockAccountRepository::new();
        repo.expect_insert().returning(|_, na| {
            assert_ne!(na.credentials.as_bytes(), b"hunter2");
            assert_ne!(na.credentials.as_bytes(), [] as [u8; 0]);
            let mut a = fake_existing_account(na.token.id(), na.user_id);
            a.credentials = na.credentials;
            Box::pin(async move { Ok(a) })
        });
        let svc = make_service(repo);
        svc.create_account(make_params(42, "hunter2")).await.unwrap();
    }

    #[tokio::test]
    async fn create_account_aad_binding_distinct_ciphertexts() {
        let captured = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let cap = captured.clone();
        let mut repo = MockAccountRepository::new();
        repo.expect_insert().returning(move |_, na| {
            cap.lock().unwrap().push(na.credentials.as_bytes().to_vec());
            let mut a = fake_existing_account(na.token.id(), na.user_id);
            a.credentials = na.credentials;
            Box::pin(async move { Ok(a) })
        });
        let svc = make_service(repo);

        svc.create_account(make_params(42, "samepass")).await.unwrap();
        svc.create_account(make_params(42, "samepass")).await.unwrap();

        let cts = captured.lock().unwrap();
        assert_eq!(cts.len(), 2);
        assert_ne!(cts[0], cts[1]);
    }

    #[tokio::test]
    async fn create_account_validation_empty_display_name() {
        let svc = make_service(MockAccountRepository::new());
        let mut p = make_params(42, "pw");
        p.display_name = "  ".into();
        let err = svc.create_account(p).await;
        assert!(matches!(err, Err(Error::Validation(_))));
    }

    #[tokio::test]
    async fn create_account_validation_empty_password() {
        let svc = make_service(MockAccountRepository::new());
        let p = make_params(42, "");
        let err = svc.create_account(p).await;
        assert!(matches!(err, Err(Error::Validation(_))));
    }

    #[tokio::test]
    async fn create_account_validation_port_zero() {
        let svc = make_service(MockAccountRepository::new());
        let mut p = make_params(42, "pw");
        p.server.port = 0;
        let err = svc.create_account(p).await;
        assert!(matches!(err, Err(Error::Validation(_))));
    }

    #[tokio::test]
    async fn decrypt_credentials_round_trip() {
        let inserted: Arc<Mutex<Option<Account>>> = Arc::new(Mutex::new(None));
        let ins = inserted.clone();
        let mut repo = MockAccountRepository::new();
        repo.expect_insert().returning(move |_, na| {
            let mut a = fake_existing_account(na.token.id(), na.user_id);
            a.credentials = na.credentials;
            *ins.lock().unwrap() = Some(a.clone());
            Box::pin(async move { Ok(a) })
        });
        let find_ins = inserted.clone();
        repo.expect_find_by_id_for_user().returning(move |_, _u, _a| {
            let a = find_ins.lock().unwrap().clone();
            Box::pin(async move { Ok(a) })
        });

        let svc = make_service(repo);
        let created = svc.create_account(make_params(42, "hunter2")).await.unwrap();
        let creds = svc.decrypt_credentials(42, created.id).await.unwrap();
        match creds {
            Credentials::Password(p) => assert_eq!(p, "hunter2"),
        }
    }

    #[tokio::test]
    async fn decrypt_credentials_tenant_mismatch_returns_not_found() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user().returning(|_, _, _| Box::pin(async { Ok(None) }));
        let svc = make_service(repo);
        let err = svc.decrypt_credentials(99, 1).await;
        assert!(matches!(err, Err(Error::RepositoryError(RepositoryError::NotFound))));
    }

    #[tokio::test]
    async fn update_account_password_re_encrypts() {
        let original_ct: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let orig = original_ct.clone();
        let mut repo = MockAccountRepository::new();
        repo.expect_insert().returning(move |_, na| {
            *orig.lock().unwrap() = na.credentials.as_bytes().to_vec();
            let mut a = fake_existing_account(na.token.id(), na.user_id);
            a.credentials = na.credentials;
            Box::pin(async move { Ok(a) })
        });
        let orig_find = original_ct.clone();
        repo.expect_find_by_id_for_user().returning(move |_, user_id, account_id| {
            let mut a = fake_existing_account(account_id, user_id);
            a.credentials = Ciphertext::from_raw(orig_find.lock().unwrap().clone());
            Box::pin(async move { Ok(Some(a)) })
        });
        let captured: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = captured.clone();
        repo.expect_update().returning(move |_, acct| {
            *cap.lock().unwrap() = acct.credentials.as_bytes().to_vec();
            Box::pin(async move { Ok(acct) })
        });

        let svc = make_service(repo);
        let created = svc.create_account(make_params(42, "old-pw")).await.unwrap();
        svc.update_account(
            42,
            created.id,
            0,
            PartialAccountInput {
                password: Some(SecretString::from("new-pw".to_string())),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let new_ct = captured.lock().unwrap().clone();
        let old_ct = original_ct.lock().unwrap().clone();
        assert_ne!(new_ct, old_ct);
    }

    #[tokio::test]
    async fn update_account_tenant_mismatch_returns_not_found() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user().returning(|_, _, _| Box::pin(async { Ok(None) }));
        let svc = make_service(repo);
        let err = svc.update_account(99, 1, 0, PartialAccountInput::default()).await;
        assert!(matches!(err, Err(Error::RepositoryError(RepositoryError::NotFound))));
    }

    #[tokio::test]
    async fn update_account_stale_version_returns_conflict() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user()
            .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
        let svc = make_service(repo);
        let err = svc
            .update_account(
                42,
                1,
                99,
                PartialAccountInput {
                    display_name: Some("X".into()),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(err, Err(Error::RepositoryError(RepositoryError::Conflict))));
    }

    #[tokio::test]
    async fn disable_sets_status_disabled_and_enabled_false() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user()
            .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
        repo.expect_set_enabled()
            .withf(|_, _id, enabled| !*enabled)
            .returning(|_, _, _| Box::pin(async { Ok(()) }));
        repo.expect_set_status()
            .withf(|_, _id, status, err| *status == AccountStatus::Disabled && err.is_none())
            .returning(|_, _, _, _| Box::pin(async { Ok(()) }));
        let svc = make_service(repo);
        svc.disable(42, 1).await.unwrap();
    }

    #[tokio::test]
    async fn enable_sets_status_pending_and_enabled_true() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user()
            .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
        repo.expect_set_enabled()
            .withf(|_, _id, enabled| *enabled)
            .returning(|_, _, _| Box::pin(async { Ok(()) }));
        repo.expect_set_status()
            .withf(|_, _id, status, err| *status == AccountStatus::PendingFirstSync && err.is_none())
            .returning(|_, _, _, _| Box::pin(async { Ok(()) }));
        let svc = make_service(repo);
        svc.enable(42, 1).await.unwrap();
    }

    fn repo_with_deletable_account() -> MockAccountRepository {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user()
            .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
        repo.expect_delete().returning(|_, acct| Box::pin(async move { Ok(acct) }));
        repo
    }

    fn database_error() -> Error {
        Error::RepositoryError(RepositoryError::Database("db error".into()))
    }

    #[tokio::test]
    async fn delete_account_records_its_cleanup_and_publishes() {
        let recorded = RecordedCleanups::default();
        let mut event_svc = MockEventService::new();
        event_svc.expect_notify_accounts_changed().times(1).return_const(());
        let log = Arc::new(TxLog::default());
        let svc = make_deletion_service(repo_with_deletable_account(), cleanup_job_repository(&recorded), event_svc, &log);

        svc.delete_account(42, 1).await.unwrap();

        assert_eq!(*recorded.lock().unwrap(), [(1, 0), (1, 10)]);
        assert_eq!(log.commits.load(Ordering::SeqCst), 1);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn delete_account_error_rolls_back_and_does_not_publish() {
        let delete_fails = || {
            let mut repo = MockAccountRepository::new();
            repo.expect_find_by_id_for_user()
                .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
            repo.expect_delete().returning(|_, _| Box::pin(async { Err(database_error()) }));
            repo
        };
        let enqueue_fails = || {
            let mut jobs = MockJobRepository::new();
            jobs.expect_enqueue_raw().returning(|_, _, _, _| Box::pin(async { Err(database_error()) }));
            jobs
        };
        let cases = [
            (delete_fails(), cleanup_job_repository(&RecordedCleanups::default())),
            (repo_with_deletable_account(), enqueue_fails()),
        ];

        for (repo, jobs) in cases {
            let mut event_svc = MockEventService::new();
            event_svc.expect_notify_accounts_changed().never();
            let log = Arc::new(TxLog::default());
            let svc = make_deletion_service(repo, jobs, event_svc, &log);

            let result = svc.delete_account(42, 1).await;

            assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Database(_)))));
            assert_eq!(log.commits.load(Ordering::SeqCst), 0);
            assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
        }
    }

    /// Nobody can have another user's mail removed.
    #[tokio::test]
    async fn delete_account_of_another_user_records_nothing() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user().returning(|_, _, _| Box::pin(async { Ok(None) }));
        repo.expect_delete().times(0);
        let mut event_svc = MockEventService::new();
        event_svc.expect_notify_accounts_changed().never();
        let log = Arc::new(TxLog::default());
        // The bare mock panics if anything is recorded.
        let svc = make_deletion_service(repo, MockJobRepository::new(), event_svc, &log);

        let result = svc.delete_account(99, 1).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::NotFound))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn disable_publishes_accounts_changed() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user()
            .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
        repo.expect_set_enabled()
            .withf(|_, _id, enabled| !*enabled)
            .returning(|_, _, _| Box::pin(async { Ok(()) }));
        repo.expect_set_status()
            .withf(|_, _id, status, err| *status == AccountStatus::Disabled && err.is_none())
            .returning(|_, _, _, _| Box::pin(async { Ok(()) }));

        let mut event_svc = MockEventService::new();
        event_svc.expect_notify_accounts_changed().times(1).return_const(());

        let svc = make_service_with_event(repo, Arc::new(event_svc));
        svc.disable(42, 1).await.unwrap();
    }

    #[tokio::test]
    async fn set_status_publishes_accounts_changed_if_it_was_saved() {
        // Nothing changes for an account that is disabled or gone.
        for enabled in [true, false] {
            let mut repo = MockAccountRepository::new();
            repo.expect_set_status_if_enabled()
                .withf(|_, _id, status, err| *status == AccountStatus::Syncing && err.is_none())
                .times(1)
                .returning(move |_, _, _, _| Box::pin(async move { Ok(enabled) }));

            let mut event_svc = MockEventService::new();
            event_svc.expect_notify_accounts_changed().times(usize::from(enabled)).return_const(());

            let svc = make_service_with_event(repo, Arc::new(event_svc));
            assert_eq!(svc.set_status(1, AccountStatus::Syncing, None).await.unwrap(), enabled);
        }
    }

    #[tokio::test]
    async fn create_account_does_not_publish_on_validation_error() {
        let repo = MockAccountRepository::new();

        let mut event_svc = MockEventService::new();
        event_svc.expect_notify_accounts_changed().never();

        let svc = make_service_with_event(repo, Arc::new(event_svc));
        let mut p = make_params(42, "pw");
        p.display_name = "  ".into();
        let err = svc.create_account(p).await;
        assert!(matches!(err, Err(Error::Validation(_))));
    }

    #[tokio::test]
    async fn enable_publishes_accounts_changed() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user()
            .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
        repo.expect_set_enabled()
            .withf(|_, _id, enabled| *enabled)
            .returning(|_, _, _| Box::pin(async { Ok(()) }));
        repo.expect_set_status()
            .withf(|_, _id, status, err| *status == AccountStatus::PendingFirstSync && err.is_none())
            .returning(|_, _, _, _| Box::pin(async { Ok(()) }));

        let mut event_svc = MockEventService::new();
        event_svc.expect_notify_accounts_changed().times(1).return_const(());

        let svc = make_service_with_event(repo, Arc::new(event_svc));
        svc.enable(42, 1).await.unwrap();
    }

    #[tokio::test]
    async fn create_account_publishes_accounts_changed() {
        let mut repo = MockAccountRepository::new();
        repo.expect_insert().returning(|_, na| {
            let mut a = fake_existing_account(na.token.id(), na.user_id);
            a.credentials = na.credentials;
            Box::pin(async move { Ok(a) })
        });

        let mut event_svc = MockEventService::new();
        event_svc.expect_notify_accounts_changed().times(1).return_const(());

        let svc = make_service_with_event(repo, Arc::new(event_svc));
        svc.create_account(make_params(42, "hunter2")).await.unwrap();
    }

    #[tokio::test]
    async fn update_account_does_not_publish() {
        let mut repo = MockAccountRepository::new();
        repo.expect_find_by_id_for_user()
            .returning(|_, user_id, account_id| Box::pin(async move { Ok(Some(fake_existing_account(account_id, user_id))) }));
        repo.expect_update().returning(|_, acct| Box::pin(async move { Ok(acct) }));

        let mut event_svc = MockEventService::new();
        event_svc.expect_notify_accounts_changed().never();

        let svc = make_service_with_event(repo, Arc::new(event_svc));
        svc.update_account(
            42,
            1,
            0,
            PartialAccountInput {
                display_name: Some("Renamed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
}

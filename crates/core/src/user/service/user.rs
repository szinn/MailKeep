use std::sync::Arc;

use crate::{
    Error, RepositoryError,
    account::record_account_cleanup,
    repository::{RepositoryService, Transaction},
    user::{
        NewUser, User, UserId, UserRepository, UserToken,
        permissions::{check_can_delete, check_can_edit, check_can_manage_users, insufficient_permissions},
    },
    with_read_only_transaction, with_transaction,
};

#[async_trait::async_trait]
pub trait UserService: Send + Sync {
    async fn add_user(&self, user: NewUser) -> Result<User, Error>;
    async fn update_user(&self, user: User) -> Result<User, Error>;
    /// Updates the user and deletes their sessions, atomically: all of them,
    /// or all but `keep_session`.
    ///
    /// Returns the ids of the deleted sessions. The web session layer also
    /// holds sessions in memory, so the caller must evict these ids from it;
    /// otherwise it can write those sessions back to the database.
    async fn update_user_and_delete_sessions(&self, user: User, keep_session: Option<&str>) -> Result<Vec<String>, Error>;
    async fn list_users(&self, start_id: Option<UserId>, page_size: Option<u64>) -> Result<Vec<User>, Error>;
    /// Deletes the user, their accounts and their sessions, and records the
    /// jobs that remove the accounts' stored mail, atomically.
    ///
    /// Fails with [`Error::Forbidden`], changing nothing, if the user with id
    /// `caller_id` may not delete them.
    ///
    /// Returns the ids of the deleted sessions. The web session layer also
    /// holds sessions in memory, so the caller must evict these ids from it;
    /// otherwise it can write those sessions back to the database.
    async fn delete_user(&self, caller_id: UserId, id: UserId) -> Result<Vec<String>, Error>;
    async fn find_by_id(&self, id: UserId) -> Result<Option<User>, Error>;
    async fn find_by_token(&self, token: UserToken) -> Result<Option<User>, Error>;
    async fn find_by_username(&self, username: &str) -> Result<Option<User>, Error>;
    /// Removes the user's SSO link and deletes their sessions, atomically.
    ///
    /// Fails with [`Error::Forbidden`], changing nothing, if the user with id
    /// `caller_id` may not edit them.
    ///
    /// Returns the ids of the deleted sessions. The web session layer also
    /// holds sessions in memory, so the caller must evict these ids from it;
    /// otherwise those sessions stay signed in.
    async fn clear_oidc_identity(&self, caller_id: UserId, id: UserId) -> Result<Vec<String>, Error>;
}

pub(crate) struct UserServiceImpl {
    repository_service: Arc<RepositoryService>,
}

impl UserServiceImpl {
    pub(crate) fn new(repository_service: Arc<RepositoryService>) -> Self {
        Self { repository_service }
    }
}

/// Loads the user making a change and the one it is made to, in the change's
/// own transaction so that their roles are the current ones. Only an admin gets
/// as far as the target.
///
/// The SQLite pool has a single connection, so transactions queue and neither
/// row can change before this one writes. Postgres or MySQL would also need to
/// lock both rows here.
async fn load_caller_and_target(
    tx: &dyn Transaction,
    user_repository: &dyn UserRepository,
    caller_id: UserId,
    target_id: UserId,
) -> Result<(User, User), Error> {
    let caller = user_repository.find_by_id(tx, caller_id).await?.ok_or_else(insufficient_permissions)?;
    check_can_manage_users(&caller)?;
    let target = user_repository
        .find_by_id(tx, target_id)
        .await?
        .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
    Ok((caller, target))
}

#[async_trait::async_trait]
impl UserService for UserServiceImpl {
    async fn add_user(&self, user: NewUser) -> Result<User, Error> {
        with_transaction!(self, user_repository, |tx| user_repository.add_user(tx, user).await)
    }

    async fn update_user(&self, user: User) -> Result<User, Error> {
        with_transaction!(self, user_repository, |tx| user_repository.update_user(tx, user).await)
    }

    async fn update_user_and_delete_sessions(&self, user: User, keep_session: Option<&str>) -> Result<Vec<String>, Error> {
        let keep_session = keep_session.map(str::to_owned);
        with_transaction!(self, user_repository, session_repository, |tx| {
            let id = user_repository.update_user(tx, user).await?.id;
            match keep_session {
                Some(keep_id) => session_repository.delete_by_user_id_except(tx, id, &keep_id).await,
                None => session_repository.delete_by_user_id(tx, id).await,
            }
        })
    }

    async fn list_users(&self, start_id: Option<UserId>, page_size: Option<u64>) -> Result<Vec<User>, Error> {
        with_read_only_transaction!(self, user_repository, |tx| user_repository.list_users(tx, start_id, page_size).await)
    }

    async fn delete_user(&self, caller_id: UserId, id: UserId) -> Result<Vec<String>, Error> {
        with_transaction!(self, user_repository, session_repository, account_repository, job_repository, |tx| {
            let (caller, user) = load_caller_and_target(tx, &*user_repository, caller_id, id).await?;
            check_can_delete(&caller, &user)?;

            // The account rows go with the user, so list them first.
            for account in account_repository.list_for_user(tx, id).await? {
                record_account_cleanup(tx, &*job_repository, account.id).await?;
            }

            user_repository.delete_user(tx, user).await?;
            session_repository.delete_by_user_id(tx, id).await
        })
    }

    async fn find_by_id(&self, id: UserId) -> Result<Option<User>, Error> {
        with_read_only_transaction!(self, user_repository, |tx| user_repository.find_by_id(tx, id).await)
    }

    async fn find_by_token(&self, token: UserToken) -> Result<Option<User>, Error> {
        with_read_only_transaction!(self, user_repository, |tx| user_repository.find_by_id(tx, token.id()).await)
    }

    async fn find_by_username(&self, username: &str) -> Result<Option<User>, Error> {
        let username = username.to_owned();
        with_read_only_transaction!(self, user_repository, |tx| user_repository.find_by_username(tx, &username).await)
    }

    async fn clear_oidc_identity(&self, caller_id: UserId, id: UserId) -> Result<Vec<String>, Error> {
        with_transaction!(self, user_repository, session_repository, |tx| {
            let (caller, user) = load_caller_and_target(tx, &*user_repository, caller_id, id).await?;
            check_can_edit(&caller, &user)?;

            user_repository.clear_oidc_identity(tx, id).await?;
            session_repository.delete_by_user_id(tx, id).await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        sync::{Arc, atomic::Ordering},
    };

    use super::{UserService, UserServiceImpl};
    use crate::{
        Error, RepositoryError,
        account::{
            Account, AccountId,
            repository::MockAccountRepository,
            testing::{RecordedCleanups, cleanup_job_repository, fake_existing_account},
        },
        auth::repository::MockSessionRepository,
        jobs::repository::MockJobRepository,
        repository::testing::{TxLog, recording_repository},
        types::Capability,
        user::{NewUser, User, UserId, UserToken, repository::user::MockUserRepository},
    };

    // ─── Helpers ─────────────────────────────────────────────────────────────

    fn create_service(user_repo: MockUserRepository) -> UserServiceImpl {
        let repository_service = Arc::new(
            crate::repository::testing::default_repository_service_builder()
                .user_repository(Arc::new(user_repo))
                .build()
                .expect("all fields provided"),
        );
        UserServiceImpl::new(repository_service)
    }

    /// A service whose repository opens exactly one transaction, recording how
    /// it ends in `log`. Its users have no accounts.
    fn create_recording_service(user_repo: MockUserRepository, session_repo: MockSessionRepository, log: &Arc<TxLog>) -> UserServiceImpl {
        create_deletion_service(user_repo, session_repo, accounts_of_user(&[]), MockJobRepository::new(), log)
    }

    fn create_deletion_service(
        user_repo: MockUserRepository,
        session_repo: MockSessionRepository,
        account_repo: MockAccountRepository,
        job_repo: MockJobRepository,
        log: &Arc<TxLog>,
    ) -> UserServiceImpl {
        let repository_service = Arc::new(
            crate::repository::testing::default_repository_service_builder()
                .repository(Arc::new(recording_repository(log)))
                .user_repository(Arc::new(user_repo))
                .session_repository(Arc::new(session_repo))
                .account_repository(Arc::new(account_repo))
                .job_repository(Arc::new(job_repo))
                .build()
                .expect("all fields provided"),
        );
        UserServiceImpl::new(repository_service)
    }

    /// Lists the accounts with the given ids and enabled flags for any user.
    fn accounts_of_user(accounts: &[(AccountId, bool)]) -> MockAccountRepository {
        let accounts = accounts.to_vec();
        let mut account_repo = MockAccountRepository::new();
        account_repo.expect_list_for_user().returning(move |_, user_id| {
            let accounts = accounts
                .iter()
                .map(|&(id, enabled)| Account {
                    enabled,
                    ..fake_existing_account(id, user_id)
                })
                .collect();
            Box::pin(async move { Ok(accounts) })
        });
        account_repo
    }

    /// The Super Admin who deletes and unlinks users in these tests.
    const CALLER: UserId = 1;

    fn user_with_role(id: UserId, role: &[Capability]) -> User {
        User::fake(id, format!("user{id}"), "hash", format!("user{id}@example.com"), role.iter().copied().collect())
    }

    /// Finds only the given users, each by their own id.
    fn user_repo_finding(users: Vec<User>) -> MockUserRepository {
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_find_by_id().returning(move |_, id| {
            let user = users.iter().find(|user| user.id == id).cloned();
            Box::pin(async move { Ok(user) })
        });
        user_repo
    }

    /// Finds `CALLER` and an ordinary user with id 7.
    fn user_repo_with_caller_and_user() -> MockUserRepository {
        user_repo_finding(vec![user_with_role(CALLER, &[Capability::SuperAdmin]), user_with_role(7, &[])])
    }

    fn database_error() -> Error {
        Error::RepositoryError(RepositoryError::Database("db error".into()))
    }

    // ─── add_user ────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_add_user_success() {
        let expected = User::fake(1, "alice", "hash", "alice@example.com", HashSet::new());
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_add_user().returning(move |_, _| {
            let expected = expected.clone();
            Box::pin(async move { Ok(expected) })
        });
        let svc = create_service(user_repo);

        let result = svc
            .add_user(NewUser::new("alice", "hash", "alice@example.com", HashSet::new(), "Alice", false).unwrap())
            .await;

        assert!(result.is_ok());
        let user = result.unwrap();
        assert_eq!(user.id, 1);
        assert_eq!(user.username, "alice");
        assert_eq!(user.email_address.as_str(), "alice@example.com");
    }

    #[tokio::test]
    async fn test_add_user_propagates_constraint_error() {
        let mut user_repo = MockUserRepository::new();
        user_repo
            .expect_add_user()
            .returning(|_, _| Box::pin(async { Err(Error::RepositoryError(RepositoryError::Constraint("duplicate email".into()))) }));
        let svc = create_service(user_repo);

        let result = svc
            .add_user(NewUser::new("alice", "hash", "alice@example.com", HashSet::new(), "Alice", false).unwrap())
            .await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Constraint(_)))));
    }

    // ─── update_user ─────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_update_user_success() {
        let updated = User::fake(1, "alice-updated", "newhash", "new@example.com", HashSet::new());
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_update_user().returning(move |_, _| {
            let updated = updated.clone();
            Box::pin(async move { Ok(updated) })
        });
        let svc = create_service(user_repo);

        let result = svc.update_user(User::fake(1, "alice", "hash", "alice@example.com", HashSet::new())).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().username, "alice-updated");
    }

    #[tokio::test]
    async fn test_update_user_not_found() {
        let mut user_repo = MockUserRepository::new();
        user_repo
            .expect_update_user()
            .returning(|_, _| Box::pin(async { Err(Error::RepositoryError(RepositoryError::NotFound)) }));
        let svc = create_service(user_repo);

        let result = svc.update_user(User::fake(999, "ghost", "hash", "ghost@example.com", HashSet::new())).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::NotFound))));
    }

    // ─── list_users ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_list_users_returns_all() {
        let users = vec![
            User::fake(1, "alice", "h1", "alice@example.com", HashSet::new()),
            User::fake(2, "bob", "h2", "bob@example.com", HashSet::new()),
        ];
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_list_users().returning(move |_, _, _| {
            let users = users.clone();
            Box::pin(async move { Ok(users) })
        });
        let svc = create_service(user_repo);

        let result = svc.list_users(None, None).await;

        assert!(result.is_ok());
        let list = result.unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].username, "alice");
        assert_eq!(list[1].username, "bob");
    }

    #[tokio::test]
    async fn test_list_users_empty() {
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_list_users().returning(|_, _, _| Box::pin(async { Ok(vec![]) }));
        let svc = create_service(user_repo);

        let result = svc.list_users(None, None).await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());
    }

    // ─── delete_user ─────────────────────────────────────────────────────────

    /// Finds and deletes the user with id 7, for `CALLER`.
    fn user_repo_with_deletable_user() -> MockUserRepository {
        let mut user_repo = user_repo_with_caller_and_user();
        user_repo
            .expect_delete_user()
            .withf(|_, user| user.id == 7)
            .times(1)
            .returning(|_, user| Box::pin(async move { Ok(user) }));
        user_repo
    }

    #[tokio::test]
    async fn test_delete_user_returns_deleted_session_ids() {
        let mut session_repo = MockSessionRepository::new();
        session_repo
            .expect_delete_by_user_id()
            .withf(|_, user_id| *user_id == 7)
            .times(1)
            .returning(|_, _| Box::pin(async { Ok(vec!["sess-1".to_owned(), "sess-2".to_owned()]) }));
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo_with_deletable_user(), session_repo, &log);

        let result = svc.delete_user(CALLER, 7).await;

        assert_eq!(result.unwrap(), vec!["sess-1".to_owned(), "sess-2".to_owned()]);
        assert_eq!(log.commits.load(Ordering::SeqCst), 1);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_delete_user_session_delete_error_rolls_back() {
        let mut session_repo = MockSessionRepository::new();
        session_repo
            .expect_delete_by_user_id()
            .returning(|_, _| Box::pin(async { Err(database_error()) }));
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo_with_deletable_user(), session_repo, &log);

        let result = svc.delete_user(CALLER, 7).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Database(_)))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_delete_user_error_rolls_back() {
        let mut user_repo = user_repo_with_caller_and_user();
        user_repo.expect_delete_user().returning(|_, _| Box::pin(async { Err(database_error()) }));
        let mut session_repo = MockSessionRepository::new();
        // Either order is fine, as the transaction undoes both.
        session_repo.expect_delete_by_user_id().returning(|_, _| Box::pin(async { Ok(vec![]) }));
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo, session_repo, &log);

        let result = svc.delete_user(CALLER, 7).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Database(_)))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_delete_user_not_found_deletes_no_sessions() {
        let user_repo = user_repo_with_caller_and_user();
        let mut session_repo = MockSessionRepository::new();
        session_repo.expect_delete_by_user_id().times(0);
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo, session_repo, &log);

        let result = svc.delete_user(CALLER, 999).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::NotFound))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_delete_user_records_cleanup_of_every_account_first() {
        let recorded = RecordedCleanups::default();
        let expected = [(11, 0), (11, 10), (12, 0), (12, 10)];

        let mut user_repo = user_repo_with_caller_and_user();
        let seen = recorded.clone();
        user_repo.expect_delete_user().times(1).returning(move |_, user| {
            // The account rows go with the user, so it would be too late now.
            assert_eq!(*seen.lock().unwrap(), expected);
            Box::pin(async move { Ok(user) })
        });
        let mut session_repo = MockSessionRepository::new();
        session_repo.expect_delete_by_user_id().returning(|_, _| Box::pin(async { Ok(vec![]) }));
        let log = Arc::new(TxLog::default());
        let accounts = accounts_of_user(&[(11, true), (12, false)]);
        let svc = create_deletion_service(user_repo, session_repo, accounts, cleanup_job_repository(&recorded), &log);

        svc.delete_user(CALLER, 7).await.unwrap();

        assert_eq!(*recorded.lock().unwrap(), expected);
        assert_eq!(log.commits.load(Ordering::SeqCst), 1);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_delete_user_cleanup_error_deletes_nothing() {
        let list_fails = || {
            let mut account_repo = MockAccountRepository::new();
            account_repo.expect_list_for_user().returning(|_, _| Box::pin(async { Err(database_error()) }));
            account_repo
        };
        let enqueue_fails = || {
            let mut job_repo = MockJobRepository::new();
            job_repo.expect_enqueue_raw().returning(|_, _, _, _| Box::pin(async { Err(database_error()) }));
            job_repo
        };
        let cases = [(list_fails(), MockJobRepository::new()), (accounts_of_user(&[(11, true)]), enqueue_fails())];

        for (account_repo, job_repo) in cases {
            let mut user_repo = user_repo_with_caller_and_user();
            user_repo.expect_delete_user().times(0);
            let mut session_repo = MockSessionRepository::new();
            session_repo.expect_delete_by_user_id().times(0);
            let log = Arc::new(TxLog::default());
            let svc = create_deletion_service(user_repo, session_repo, account_repo, job_repo, &log);

            let result = svc.delete_user(CALLER, 7).await;

            assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Database(_)))));
            assert_eq!(log.commits.load(Ordering::SeqCst), 0);
            assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
        }
    }

    // ─── who may delete and unlink whom ──────────────────────────────────────

    const SUPER_ADMIN: UserId = 1;
    const ADMIN: UserId = 2;
    const OTHER_ADMIN: UserId = 3;
    const USER: UserId = 4;
    const OTHER_USER: UserId = 5;
    const MISSING: UserId = 99;

    fn user_repo_with_every_role() -> MockUserRepository {
        user_repo_finding(vec![
            user_with_role(SUPER_ADMIN, &[Capability::SuperAdmin]),
            user_with_role(ADMIN, &[Capability::Admin]),
            user_with_role(OTHER_ADMIN, &[Capability::Admin]),
            user_with_role(USER, &[]),
            user_with_role(OTHER_USER, &[]),
        ])
    }

    /// A service that can only look users up: its mocks panic on a deletion,
    /// an account listing, a cleanup job or a session change.
    fn create_refusing_service(log: &Arc<TxLog>) -> UserServiceImpl {
        create_deletion_service(
            user_repo_with_every_role(),
            MockSessionRepository::new(),
            MockAccountRepository::new(),
            MockJobRepository::new(),
            log,
        )
    }

    #[track_caller]
    fn assert_refused(result: &Result<Vec<String>, Error>, message: &str, log: &TxLog, case: &str) {
        assert!(matches!(result, Err(Error::Forbidden(m)) if m == message), "{case}: {result:?}");
        assert_eq!(log.commits.load(Ordering::SeqCst), 0, "{case}");
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1, "{case}");
    }

    #[tokio::test]
    async fn test_delete_user_refusals_write_nothing() {
        let not_admin = "Insufficient permissions";
        let own = "You cannot delete your own account";
        let super_admin = "Cannot delete the Super Admin user";
        for (caller, target, message) in [
            (SUPER_ADMIN, SUPER_ADMIN, own),
            (ADMIN, ADMIN, own),
            (ADMIN, OTHER_ADMIN, "Only Super Admin can delete an Admin user"),
            (ADMIN, SUPER_ADMIN, super_admin),
            (USER, USER, not_admin),
            (USER, OTHER_USER, not_admin),
            (USER, ADMIN, not_admin),
            (USER, SUPER_ADMIN, not_admin),
            (USER, MISSING, not_admin),
            (MISSING, USER, not_admin),
            (MISSING, MISSING, not_admin),
        ] {
            let log = Arc::new(TxLog::default());
            let result = create_refusing_service(&log).delete_user(caller, target).await;
            assert_refused(&result, message, &log, &format!("{caller} deleting {target}"));
        }
    }

    #[tokio::test]
    async fn test_clear_oidc_identity_refusals_write_nothing() {
        let not_admin = "Insufficient permissions";
        for (caller, target, message) in [
            (ADMIN, OTHER_ADMIN, "Only Super Admin can edit an Admin user"),
            (ADMIN, SUPER_ADMIN, "Only Super Admin can edit a Super Admin user"),
            (USER, USER, not_admin),
            (USER, OTHER_USER, not_admin),
            (USER, ADMIN, not_admin),
            (USER, SUPER_ADMIN, not_admin),
            (USER, MISSING, not_admin),
            (MISSING, USER, not_admin),
            (MISSING, MISSING, not_admin),
        ] {
            let log = Arc::new(TxLog::default());
            let result = create_refusing_service(&log).clear_oidc_identity(caller, target).await;
            assert_refused(&result, message, &log, &format!("{caller} unlinking {target}"));
        }
    }

    #[tokio::test]
    async fn test_allowed_deletions_and_unlinks_go_through() {
        let session_repo = |target| {
            let mut session_repo = MockSessionRepository::new();
            session_repo
                .expect_delete_by_user_id()
                .withf(move |_, id| *id == target)
                .times(1)
                .returning(|_, _| Box::pin(async { Ok(vec![]) }));
            session_repo
        };

        for (caller, target) in [(SUPER_ADMIN, ADMIN), (SUPER_ADMIN, USER), (ADMIN, USER)] {
            let mut user_repo = user_repo_with_every_role();
            user_repo
                .expect_delete_user()
                .withf(move |_, user| user.id == target)
                .times(1)
                .returning(|_, user| Box::pin(async move { Ok(user) }));
            let log = Arc::new(TxLog::default());
            let svc = create_recording_service(user_repo, session_repo(target), &log);

            svc.delete_user(caller, target).await.unwrap();

            assert_eq!(log.commits.load(Ordering::SeqCst), 1, "{caller} deleting {target}");
        }

        for (caller, target) in [
            (SUPER_ADMIN, SUPER_ADMIN),
            (SUPER_ADMIN, ADMIN),
            (SUPER_ADMIN, USER),
            (ADMIN, ADMIN),
            (ADMIN, USER),
        ] {
            let mut user_repo = user_repo_with_every_role();
            user_repo
                .expect_clear_oidc_identity()
                .withf(move |_, id| *id == target)
                .times(1)
                .returning(|_, _| Box::pin(async { Ok(()) }));
            let log = Arc::new(TxLog::default());
            let svc = create_recording_service(user_repo, session_repo(target), &log);

            svc.clear_oidc_identity(caller, target).await.unwrap();

            assert_eq!(log.commits.load(Ordering::SeqCst), 1, "{caller} unlinking {target}");
        }
    }

    // ─── find_by_id ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_find_by_id_found() {
        let user = User::fake(1, "alice", "hash", "alice@example.com", HashSet::new());
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_find_by_id().returning(move |_, _| {
            let user = user.clone();
            Box::pin(async move { Ok(Some(user)) })
        });
        let svc = create_service(user_repo);

        let result = svc.find_by_id(1).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().unwrap().username, "alice");
    }

    #[tokio::test]
    async fn test_find_by_id_not_found() {
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_find_by_id().returning(|_, _| Box::pin(async { Ok(None) }));
        let svc = create_service(user_repo);

        let result = svc.find_by_id(999).await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    // ─── find_by_token ───────────────────────────────────────────────────────
    // The service extracts token.id() and delegates to find_by_id, so we
    // configure find_by_id rather than a separate token mock.

    #[tokio::test]
    async fn test_find_by_token_found() {
        let user = User::fake(1, "alice", "hash", "alice@example.com", HashSet::new());
        let token = user.token;
        let user_clone = user.clone();
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_find_by_id().returning(move |_, _| {
            let user_clone = user_clone.clone();
            Box::pin(async move { Ok(Some(user_clone)) })
        });
        let svc = create_service(user_repo);

        let result = svc.find_by_token(token).await;

        assert!(result.is_ok());
        let found = result.unwrap().unwrap();
        assert_eq!(found.id, 1);
        assert_eq!(found.username, "alice");
    }

    #[tokio::test]
    async fn test_find_by_token_not_found() {
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_find_by_id().returning(|_, _| Box::pin(async { Ok(None) }));
        let svc = create_service(user_repo);

        let result = svc.find_by_token(UserToken::generate()).await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    // ─── find_by_username ────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_find_by_username_found() {
        let user = User::fake(1, "alice", "hash", "alice@example.com", HashSet::new());
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_find_by_username().returning(move |_, _| {
            let user = user.clone();
            Box::pin(async move { Ok(Some(user)) })
        });
        let svc = create_service(user_repo);

        let result = svc.find_by_username("alice").await;

        assert!(result.is_ok());
        let found = result.unwrap().unwrap();
        assert_eq!(found.id, 1);
        assert_eq!(found.username, "alice");
    }

    #[tokio::test]
    async fn test_find_by_username_not_found() {
        let mut user_repo = MockUserRepository::new();
        user_repo.expect_find_by_username().returning(|_, _| Box::pin(async { Ok(None) }));
        let svc = create_service(user_repo);

        let result = svc.find_by_username("nobody").await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_find_by_username_propagates_error() {
        let mut user_repo = MockUserRepository::new();
        user_repo
            .expect_find_by_username()
            .returning(|_, _| Box::pin(async { Err(Error::RepositoryError(RepositoryError::NotFound)) }));
        let svc = create_service(user_repo);

        let result = svc.find_by_username("alice").await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::NotFound))));
    }

    // ─── update_user_and_delete_sessions ─────────────────────────────────────

    fn user_to_update() -> User {
        User::fake(7, "alice", "newhash", "alice@example.com", HashSet::new())
    }

    fn user_repo_with_successful_update() -> MockUserRepository {
        let mut user_repo = MockUserRepository::new();
        user_repo
            .expect_update_user()
            .withf(|_, user| user.id == 7)
            .times(1)
            .returning(|_, user| Box::pin(async move { Ok(user) }));
        user_repo
    }

    #[tokio::test]
    async fn test_update_user_and_delete_sessions_without_a_kept_session_deletes_all() {
        let mut session_repo = MockSessionRepository::new();
        session_repo
            .expect_delete_by_user_id()
            .withf(|_, id| *id == 7)
            .times(1)
            .returning(|_, _| Box::pin(async { Ok(vec!["sess-1".to_owned(), "sess-2".to_owned()]) }));
        session_repo.expect_delete_by_user_id_except().times(0);
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo_with_successful_update(), session_repo, &log);

        let result = svc.update_user_and_delete_sessions(user_to_update(), None).await;

        assert_eq!(result.unwrap(), vec!["sess-1".to_owned(), "sess-2".to_owned()]);
        assert_eq!(log.commits.load(Ordering::SeqCst), 1);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_update_user_and_delete_sessions_keeps_the_given_session() {
        let mut session_repo = MockSessionRepository::new();
        session_repo
            .expect_delete_by_user_id_except()
            .withf(|_, id, keep_id| *id == 7 && keep_id == "current")
            .times(1)
            .returning(|_, _, _| Box::pin(async { Ok(vec!["sess-1".to_owned()]) }));
        session_repo.expect_delete_by_user_id().times(0);
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo_with_successful_update(), session_repo, &log);

        let result = svc.update_user_and_delete_sessions(user_to_update(), Some("current")).await;

        assert_eq!(result.unwrap(), vec!["sess-1".to_owned()]);
        assert_eq!(log.commits.load(Ordering::SeqCst), 1);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_update_user_and_delete_sessions_update_error_keeps_sessions() {
        for keep_session in [None, Some("current")] {
            let mut user_repo = MockUserRepository::new();
            user_repo
                .expect_update_user()
                .returning(|_, _| Box::pin(async { Err(Error::RepositoryError(RepositoryError::Conflict)) }));
            let mut session_repo = MockSessionRepository::new();
            session_repo.expect_delete_by_user_id().times(0);
            session_repo.expect_delete_by_user_id_except().times(0);
            let log = Arc::new(TxLog::default());
            let svc = create_recording_service(user_repo, session_repo, &log);

            let result = svc.update_user_and_delete_sessions(user_to_update(), keep_session).await;

            assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Conflict))));
            assert_eq!(log.commits.load(Ordering::SeqCst), 0);
            assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn test_update_user_and_delete_sessions_session_delete_error_rolls_back() {
        let mut session_repo = MockSessionRepository::new();
        session_repo
            .expect_delete_by_user_id_except()
            .returning(|_, _, _| Box::pin(async { Err(database_error()) }));
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo_with_successful_update(), session_repo, &log);

        let result = svc.update_user_and_delete_sessions(user_to_update(), Some("current")).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Database(_)))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
    }

    // ─── clear_oidc_identity ─────────────────────────────────────────────────

    #[tokio::test]
    async fn test_clear_oidc_identity_returns_deleted_session_ids() {
        let mut user_repo = user_repo_with_caller_and_user();
        user_repo
            .expect_clear_oidc_identity()
            .withf(|_, id| *id == 7)
            .times(1)
            .returning(|_, _| Box::pin(async { Ok(()) }));
        let mut session_repo = MockSessionRepository::new();
        session_repo
            .expect_delete_by_user_id()
            .withf(|_, user_id| *user_id == 7)
            .times(1)
            .returning(|_, _| Box::pin(async { Ok(vec!["sess-1".to_owned(), "sess-2".to_owned()]) }));
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo, session_repo, &log);

        let result = svc.clear_oidc_identity(CALLER, 7).await;

        assert_eq!(result.unwrap(), vec!["sess-1".to_owned(), "sess-2".to_owned()]);
        assert_eq!(log.commits.load(Ordering::SeqCst), 1);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_clear_oidc_identity_session_delete_error_rolls_back() {
        let mut user_repo = user_repo_with_caller_and_user();
        user_repo.expect_clear_oidc_identity().returning(|_, _| Box::pin(async { Ok(()) }));
        let mut session_repo = MockSessionRepository::new();
        session_repo
            .expect_delete_by_user_id()
            .returning(|_, _| Box::pin(async { Err(database_error()) }));
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo, session_repo, &log);

        let result = svc.clear_oidc_identity(CALLER, 7).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Database(_)))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_clear_oidc_identity_not_found_changes_nothing() {
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo_with_caller_and_user(), MockSessionRepository::new(), &log);

        let result = svc.clear_oidc_identity(CALLER, 999).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::NotFound))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_clear_oidc_identity_link_clear_error_keeps_sessions() {
        let mut user_repo = user_repo_with_caller_and_user();
        user_repo
            .expect_clear_oidc_identity()
            .returning(|_, _| Box::pin(async { Err(database_error()) }));
        let mut session_repo = MockSessionRepository::new();
        session_repo.expect_delete_by_user_id().times(0);
        let log = Arc::new(TxLog::default());
        let svc = create_recording_service(user_repo, session_repo, &log);

        let result = svc.clear_oidc_identity(CALLER, 7).await;

        assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Database(_)))));
        assert_eq!(log.commits.load(Ordering::SeqCst), 0);
        assert_eq!(log.rollbacks.load(Ordering::SeqCst), 1);
    }
}

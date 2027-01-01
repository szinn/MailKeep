use std::{any::Any, pin::Pin, sync::Arc};

use derive_builder::Builder;

use crate::{
    Error,
    account::AccountRepository,
    auth::SessionRepository,
    folder::FolderRepository,
    jobs::JobRepository,
    message::{MessageAttachmentRepository, MessageLocationRepository, MessageRepository},
    stats::StatsRepository,
    storage::ExpectedFileRepository,
    unreadable::UnreadableMessageRepository,
    user::{UserRepository, UserSettingRepository},
};

#[derive(Builder)]
#[builder(pattern = "owned")]
pub struct RepositoryService {
    repository: Arc<dyn Repository>,
    account_repository: Arc<dyn AccountRepository>,
    session_repository: Arc<dyn SessionRepository>,
    user_repository: Arc<dyn UserRepository>,
    user_setting_repository: Arc<dyn UserSettingRepository>,
    job_repository: Arc<dyn JobRepository>,
    folder_repository: Arc<dyn FolderRepository>,
    message_repository: Arc<dyn MessageRepository>,
    message_location_repository: Arc<dyn MessageLocationRepository>,
    message_attachment_repository: Arc<dyn MessageAttachmentRepository>,
    stats_repository: Arc<dyn StatsRepository>,
    unreadable_message_repository: Arc<dyn UnreadableMessageRepository>,
    expected_file_repository: Arc<dyn ExpectedFileRepository>,
}

impl RepositoryService {
    /// Returns a reference to the main repository for transaction management.
    #[must_use]
    pub fn repository(&self) -> &Arc<dyn Repository> {
        &self.repository
    }

    /// Returns a reference to the account repository.
    #[must_use]
    pub fn account_repository(&self) -> &Arc<dyn AccountRepository> {
        &self.account_repository
    }

    /// Returns a reference to the session repository.
    #[must_use]
    pub fn session_repository(&self) -> &Arc<dyn SessionRepository> {
        &self.session_repository
    }

    /// Returns a reference to the user repository.
    #[must_use]
    pub fn user_repository(&self) -> &Arc<dyn UserRepository> {
        &self.user_repository
    }

    /// Returns a reference to the user setting repository.
    #[must_use]
    pub fn user_setting_repository(&self) -> &Arc<dyn UserSettingRepository> {
        &self.user_setting_repository
    }

    /// Returns a reference to the job repository.
    #[must_use]
    pub fn job_repository(&self) -> &Arc<dyn JobRepository> {
        &self.job_repository
    }

    /// Returns a reference to the folder repository.
    #[must_use]
    pub fn folder_repository(&self) -> &Arc<dyn FolderRepository> {
        &self.folder_repository
    }

    /// Returns a reference to the message repository.
    #[must_use]
    pub fn message_repository(&self) -> &Arc<dyn MessageRepository> {
        &self.message_repository
    }

    /// Returns a reference to the message location repository.
    #[must_use]
    pub fn message_location_repository(&self) -> &Arc<dyn MessageLocationRepository> {
        &self.message_location_repository
    }

    /// Returns a reference to the message attachment repository.
    #[must_use]
    pub fn message_attachment_repository(&self) -> &Arc<dyn MessageAttachmentRepository> {
        &self.message_attachment_repository
    }

    /// Returns a reference to the stats repository.
    #[must_use]
    pub fn stats_repository(&self) -> &Arc<dyn StatsRepository> {
        &self.stats_repository
    }

    /// Returns a reference to the unreadable message repository.
    #[must_use]
    pub fn unreadable_message_repository(&self) -> &Arc<dyn UnreadableMessageRepository> {
        &self.unreadable_message_repository
    }

    /// Returns a reference to the expected file repository.
    #[must_use]
    pub fn expected_file_repository(&self) -> &Arc<dyn ExpectedFileRepository> {
        &self.expected_file_repository
    }
}

#[async_trait::async_trait]
pub trait Transaction: Any + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    async fn commit(self: Box<Self>) -> Result<(), Error>;
    async fn rollback(self: Box<Self>) -> Result<(), Error>;
}

/// Execute an async operation within a read-write transaction.
///
/// Clones one or more repositories, begins a transaction, executes the body,
/// and commits on success or rolls back on error.
///
/// # Examples
/// ```ignore
/// // Single repository
/// with_transaction!(self, user_repository, |tx| {
///     user_repository.add_user(tx, user).await
/// })
///
/// // Multiple repositories
/// with_transaction!(self, user_repository, order_repository, |tx| {
///     let user = user_repository.add_user(tx, user).await?;
///     order_repository.create_order(tx, user.id, order).await
/// })
/// ```
#[macro_export]
macro_rules! with_transaction {
    ($self:expr, $($repo:ident),+ , |$tx:ident| $body:expr) => {{
        $(let $repo = $self.repository_service.$repo().clone();)+
        $crate::repository::transaction(&**$self.repository_service.repository(), |$tx| Box::pin(async move { $body })).await
    }};
}

/// Execute an async operation within a read-only transaction.
///
/// Clones one or more repositories and executes the body within a read-only
/// transaction.
///
/// # Examples
/// ```ignore
/// // Single repository
/// with_read_only_transaction!(self, user_repository, |tx| {
///     user_repository.find_by_id(tx, id).await
/// })
///
/// // Multiple repositories
/// with_read_only_transaction!(self, user_repository, order_repository, |tx| {
///     let user = user_repository.find_by_id(tx, id).await?;
///     let orders = order_repository.find_by_user(tx, user.id).await?;
///     Ok((user, orders))
/// })
/// ```
#[macro_export]
macro_rules! with_read_only_transaction {
    ($self:expr, $($repo:ident),+ , |$tx:ident| $body:expr) => {{
        $(let $repo = $self.repository_service.$repo().clone();)+
        $crate::repository::read_only_transaction(&**$self.repository_service.repository(), |$tx| Box::pin(async move { $body })).await
    }};
}

#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
#[allow(unused_lifetimes, reason = "Generated by mockall")]
pub trait Repository: Send + Sync {
    /// For work that writes. On SQLite only one of these can be open at a time,
    /// so others wait, also those of other programs. Use
    /// [`Self::begin_read_only`] for work that only reads.
    async fn begin(&self) -> Result<Box<dyn Transaction>, Error>;
    /// Everything read in this transaction comes from the same moment, whatever
    /// others write meanwhile.
    async fn begin_read_only(&self) -> Result<Box<dyn Transaction>, Error>;
    async fn close(&self) -> Result<(), Error>;
}

/// Execute a closure within a transaction, automatically committing on success
/// or rolling back on error.
///
/// # Example
/// ```ignore
/// let result = transaction(&*repository, |tx| Box::pin(async move {
///     // do stuff with tx
///     Ok(result)
/// })).await?;
/// ```
pub async fn transaction<F, T>(repository: &dyn Repository, callback: F) -> Result<T, Error>
where
    F: for<'c> FnOnce(&'c dyn Transaction) -> Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'c>> + Send,
    T: Send,
{
    let tx = repository.begin().await?;
    match callback(&*tx).await {
        Ok(result) => {
            tx.commit().await?;
            Ok(result)
        }
        Err(e) => {
            // Best effort rollback - if it fails, we still return the original
            // error
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

/// Execute a closure within a read-only transaction.
///
/// # Example
/// ```ignore
/// let result = read_only_transaction(&*repository, |tx| Box::pin(async move {
///     // do stuff with tx
///     Ok(result)
/// })).await?;
/// ```
pub async fn read_only_transaction<F, T>(repository: &dyn Repository, callback: F) -> Result<T, Error>
where
    F: for<'c> FnOnce(&'c dyn Transaction) -> Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'c>> + Send,
    T: Send,
{
    let tx = repository.begin_read_only().await?;
    callback(&*tx).await
}

/// Shared test helpers for building a fully-mocked `RepositoryService`.
#[cfg(any(test, feature = "test-support"))]
pub mod testing {
    #[cfg(test)]
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::{any::Any, sync::Arc};

    use super::{MockRepository, RepositoryServiceBuilder, Transaction};
    use crate::{
        Error,
        account::repository::MockAccountRepository,
        auth::repository::MockSessionRepository,
        folder::repository::MockFolderRepository,
        jobs::repository::MockJobRepository,
        message::repository::{MockMessageAttachmentRepository, MockMessageLocationRepository, MockMessageRepository},
        stats::repository::MockStatsRepository,
        storage::MockExpectedFileRepository,
        unreadable::repository::MockUnreadableMessageRepository,
        user::repository::{user::MockUserRepository, user_settings::MockUserSettingRepository},
    };

    /// A no-op transaction for unit tests.
    pub(crate) struct MockTransaction;

    #[async_trait::async_trait]
    impl Transaction for MockTransaction {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn commit(self: Box<Self>) -> Result<(), Error> {
            Ok(())
        }

        async fn rollback(self: Box<Self>) -> Result<(), Error> {
            Ok(())
        }
    }

    /// How a recorded transaction ended.
    #[cfg(test)]
    #[derive(Default)]
    pub(crate) struct TxLog {
        pub(crate) commits: AtomicUsize,
        pub(crate) rollbacks: AtomicUsize,
    }

    #[cfg(test)]
    struct RecordingTransaction(Arc<TxLog>);

    #[cfg(test)]
    #[async_trait::async_trait]
    impl Transaction for RecordingTransaction {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn commit(self: Box<Self>) -> Result<(), Error> {
            self.0.commits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn rollback(self: Box<Self>) -> Result<(), Error> {
            self.0.rollbacks.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Returns a `MockRepository` that opens exactly one transaction, recording
    /// how it ends in `log`.
    #[cfg(test)]
    pub(crate) fn recording_repository(log: &Arc<TxLog>) -> MockRepository {
        let log = log.clone();
        let mut repository = MockRepository::new();
        repository.expect_begin().times(1).returning(move || {
            let tx = Box::new(RecordingTransaction(log.clone())) as Box<dyn Transaction>;
            Box::pin(async move { Ok(tx) })
        });
        repository
    }

    /// Returns a `MockRepository` pre-configured to open transactions.
    pub(crate) fn make_mock_repo() -> MockRepository {
        let mut r = MockRepository::new();
        r.expect_begin()
            .returning(|| Box::pin(async { Ok(Box::new(MockTransaction) as Box<dyn Transaction>) }));
        r.expect_begin_read_only()
            .returning(|| Box::pin(async { Ok(Box::new(MockTransaction) as Box<dyn Transaction>) }));
        r
    }

    /// Returns a `RepositoryServiceBuilder` pre-populated with default mocks
    /// for all repositories. Override individual fields for the repo(s) under
    /// test before calling `.build()`.
    #[must_use]
    pub fn default_repository_service_builder() -> RepositoryServiceBuilder {
        RepositoryServiceBuilder::default()
            .repository(Arc::new(make_mock_repo()))
            .account_repository(Arc::new(MockAccountRepository::new()))
            .session_repository(Arc::new(MockSessionRepository::new()))
            .user_repository(Arc::new(MockUserRepository::new()))
            .user_setting_repository(Arc::new(MockUserSettingRepository::new()))
            .job_repository(Arc::new(MockJobRepository::new()))
            .folder_repository(Arc::new(MockFolderRepository::new()))
            .message_repository(Arc::new(MockMessageRepository::new()))
            .message_location_repository(Arc::new(MockMessageLocationRepository::new()))
            .message_attachment_repository(Arc::new(MockMessageAttachmentRepository::new()))
            .stats_repository(Arc::new(MockStatsRepository::new()))
            .unreadable_message_repository(Arc::new(MockUnreadableMessageRepository::new()))
            .expected_file_repository(Arc::new(MockExpectedFileRepository::new()))
    }
}

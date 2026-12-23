use async_trait::async_trait;

use crate::{
    Error,
    account::AccountId,
    imap::model::{ImapConnectionParams, ImapCredentials, ImapServerConfig, RemoteFolder, SyncStatus},
};

/// Driven port for the IMAP adapter. MK-6 implements `test_connection` and
/// `list_folders`; the lifecycle methods are stubbed (typed error) until MK-7.
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
#[async_trait]
pub trait ImapPort: Send + Sync {
    async fn test_connection(&self, server: &ImapServerConfig, creds: &ImapCredentials) -> Result<(), Error>;
    async fn list_folders(&self, server: &ImapServerConfig, creds: &ImapCredentials) -> Result<Vec<RemoteFolder>, Error>;
    /// Starts an account's sync. If one is running, that is stopped first, and
    /// has ended when the new one starts. Starts of one account take effect in
    /// the order they were called, so the last one's `params` apply.
    async fn start_account(&self, account_id: AccountId, params: ImapConnectionParams) -> Result<(), Error>;

    /// Refuses every start from now on, including those that are still waiting,
    /// with [`Error::Cancelled`]. For a shutdown: once this returns, no account
    /// is added to `tracked_accounts`.
    async fn refuse_starts(&self);

    /// Ends an account's sync, and returns once its tasks have ended. Returns
    /// whether this call is what stopped it: not if nothing was running, or if
    /// another call was already stopping it, which this one then waits for.
    ///
    /// If the caller gives up waiting, the tasks are aborted.
    async fn stop_account(&self, account_id: AccountId) -> Result<bool, Error>;

    /// An account that is being stopped counts as not running, though it is
    /// still in `tracked_accounts`.
    async fn status(&self, account_id: AccountId) -> Result<SyncStatus, Error>;

    /// Snapshot of the account ids the adapter currently has live sync tasks
    /// for, including those being stopped. This is the authoritative running
    /// set; it can diverge from `AccountService::list_enabled()` when an
    /// account is disabled while its tasks are still running.
    async fn tracked_accounts(&self) -> Vec<AccountId>;
}

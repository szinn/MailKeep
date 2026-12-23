//! Per-account sync task machinery.
//!
//! Two long-lived tasks run per account, each on its own connection:
//! - `poll_task` (connection #2) re-SELECTs and syncs each non-idle folder
//!   every `poll_interval`.
//! - `idle_task` (connection #1) owns the single `idle_enabled` folder: it
//!   catch-up fetches, then parks in IMAP IDLE, waking on EXISTS/timeout to
//!   re-fetch and re-enter IDLE.
//!
//! Both share `sync_folder` (see `folder_sync`), which reads the folder's saved
//! position itself, so that neither task holds one that is out of date, and the
//! exponential-backoff reconnect ([`Retries`]): retry forever, and reset on
//! success. Each reports to a [`TaskStatus`] of its own. Cancellation breaks
//! both promptly (IDLE sends DONE then logs out).

use std::{sync::Arc, time::Duration};

use async_imap::Session;
use chrono::Utc;
use mk_core::{
    Error,
    account::AccountId,
    folder::FolderService,
    imap::{FolderConfig, ImapCredentials, ImapServerConfig},
    ingest::IngestService,
    message::MessageService,
    unreadable::UnreadableMessageService,
};
use rustls::ClientConfig;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{
    commands::Transport,
    connect::connect_and_login,
    folder_sync::{ConnectionState, SyncContext, SyncMemory, sync_folder},
    status::TaskStatus,
};

/// Live handle for one tracked account's background work. To stop it cleanly,
/// `cancel` and drain `tasks` (see `ImapAdapter::stop_account`). Dropping it
/// aborts the tasks instead, which the account cleanup job relies on when a
/// stop takes too long.
pub(crate) struct AccountHandle {
    pub cancel: CancellationToken,
    pub tasks: JoinSet<()>,
    /// One for each task, in a fixed order.
    pub statuses: Vec<TaskStatus>,
}

/// Exponential-backoff delay for the n-th consecutive failure:
/// `min(5s · 2^(n-1), 300s)`. `n` is 1-based (the first failure waits 5s).
/// This 1-based curve is intentional and gentler than the spec's `5s ·
/// 2^attempt` (first retry 5s, not 10s) — do not "correct" it back to a 0-based
/// exponent. Both the poll and IDLE tasks use this, through
/// [`Retries`].
fn backoff_delay(consecutive_failures: u32) -> Duration {
    // Exponent is (failures - 1); guard the n == 0 case (no failure yet → 5s).
    let exponent = consecutive_failures.saturating_sub(1).min(6);
    let secs = 5u64.saturating_mul(1u64 << exponent);
    Duration::from_secs(secs.min(300))
}

/// The failures of a task since its last complete pass. They decide when it
/// reports `Error` and, separately, how soon it tries again: a server that
/// limits each connection makes every pass fail, but each one gets further.
#[derive(Debug, Default)]
struct Retries {
    failures: u32,
    /// The failures in a row that got nowhere.
    without_progress: u32,
}

impl Retries {
    /// A pass was complete.
    fn completed(&mut self) {
        *self = Self::default();
    }

    /// A pass failed. Returns how long to wait before the next.
    fn failed(&mut self, progressed: bool) -> Duration {
        self.failures = self.failures.saturating_add(1);
        self.without_progress = if progressed { 0 } else { self.without_progress.saturating_add(1) };
        backoff_delay(self.without_progress)
    }
}

/// Why a task's pass failed.
#[derive(Debug)]
struct PassFailure {
    error: Error,
    /// Whether every folder that failed still got further
    /// ([`SyncFailure::progressed`](crate::folder_sync::SyncFailure)). Mail in
    /// the other folders says nothing about those, and one that is refused for
    /// good must not be asked for every few seconds.
    progressed: bool,
}

/// A failure that has nothing to do with a folder, such as a lost connection.
impl From<Error> for PassFailure {
    fn from(error: Error) -> Self {
        Self { error, progressed: false }
    }
}

/// Poll-sync an account's folders on its own connection.
///
/// Runs an initial pass immediately, then loops: a pass over each polled folder
/// ([`sync_all`]) followed by a cancellation-aware wait before the next. On a
/// successful pass it waits `poll_interval`; if connecting or any folder failed
/// it waits as long as [`Retries`] says and reconnects, retrying forever. After
/// several consecutive failures the task's status becomes
/// `Error` ([`TaskStatus::failed`]); a successful pass resets the counters and
/// restores `Idle`. The decrypted credentials live in `creds` and are dropped
/// when this future ends.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn poll_task(
    account_id: AccountId,
    account_label: String,
    server: ImapServerConfig,
    creds: ImapCredentials,
    folders_cfg: Vec<FolderConfig>,
    poll_interval: Duration,
    ingest: Arc<dyn IngestService>,
    folders: Arc<dyn FolderService>,
    messages: Arc<dyn MessageService>,
    unreadable: Arc<dyn UnreadableMessageService>,
    tls: Arc<ClientConfig>,
    status: TaskStatus,
    cancel: CancellationToken,
) {
    if folders_cfg.is_empty() {
        return;
    }

    let context = SyncContext {
        account_id,
        account_label,
        ingest,
        folders,
        messages,
        unreadable,
        clock: Arc::new(Utc::now),
        status,
    };
    let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());

    loop {
        let connect = || connect_and_login(&server, &creds, tls.clone());
        let wait = poll_pass(connect, &context, &folders_cfg, poll_interval, &mut memory, &mut retries, &cancel).await;

        // Cancellation-aware wait before the next pass.
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// One pass of the poll task, with its status. Returns how long to wait before
/// the next.
async fn poll_pass<T, C, F>(
    connect: C,
    context: &SyncContext,
    folders: &[FolderConfig],
    poll_interval: Duration,
    memory: &mut SyncMemory,
    retries: &mut Retries,
    cancel: &CancellationToken,
) -> Duration
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<T>, Error>> + Send,
{
    context.status.connecting().await;
    match sync_all(connect, context, folders, memory, cancel).await {
        Ok(()) => {
            retries.completed();
            context.status.completed().await;
            poll_interval
        }
        Err(PassFailure { error, progressed }) => {
            let wait = retries.failed(progressed);
            let failures = retries.failures;
            tracing::warn!(account = %context.account_label, failures, %error, "poll pass failed");
            context.status.failed(&error, failures).await;
            wait
        }
    }
}

/// Why the IDLE task is done with a connection, other than a failure.
enum IdleEnd {
    Cancelled,
    /// It closed on an unreadable message that was tried again. The folder is
    /// up to date, so this isn't a failure, but IDLE needs a new connection.
    ConnectionUsedUp,
}

/// IDLE-sync the single `idle_enabled` folder on its own dedicated connection.
///
/// Connects, SELECTs the folder and fetches everything above its saved position
/// ([`sync_folder`]), then enters IMAP IDLE.
/// IDLE wakes on an `EXISTS`/`* ...` server notification or the 29-minute
/// timeout; either way the loop re-SELECTs and fetches new mail, then re-enters
/// IDLE. Cancellation while parked in IDLE breaks out cleanly: it sends `DONE`
/// (recovering the session), logs out, and returns.
///
/// Connection/protocol failures reconnect with the shared exponential backoff
/// ([`Retries`]); after several consecutive failures the task's status
/// becomes `Error` ([`TaskStatus::failed`]), though retries continue, and a
/// complete fetch resets the counters. The decrypted credentials in `creds`
/// drop when this future ends.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn idle_task(
    account_id: AccountId,
    account_label: String,
    server: ImapServerConfig,
    creds: ImapCredentials,
    folder: FolderConfig,
    ingest: Arc<dyn IngestService>,
    folders: Arc<dyn FolderService>,
    messages: Arc<dyn MessageService>,
    unreadable: Arc<dyn UnreadableMessageService>,
    tls: Arc<ClientConfig>,
    status: TaskStatus,
    cancel: CancellationToken,
) {
    let context = SyncContext {
        account_id,
        account_label,
        ingest,
        folders,
        messages,
        unreadable,
        clock: Arc::new(Utc::now),
        status,
    };
    let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());

    while !cancel.is_cancelled() {
        let connect = || connect_and_login(&server, &creds, tls.clone());
        let Some(wait) = idle_pass(connect, &context, &folder, &mut memory, &mut retries, &cancel).await else {
            break;
        };
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// One connection of the IDLE task, with its status. Returns how long to wait
/// before the next, or `None` if the task was cancelled.
async fn idle_pass<T, C, F>(
    connect: C,
    context: &SyncContext,
    folder: &FolderConfig,
    memory: &mut SyncMemory,
    retries: &mut Retries,
    cancel: &CancellationToken,
) -> Option<Duration>
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<T>, Error>> + Send,
{
    context.status.connecting().await;
    let outcome = match connect().await {
        Ok(session) => idle_on(session, context, folder, memory, retries, cancel).await,
        Err(e) => Err(e.into()),
    };
    match outcome {
        Ok(IdleEnd::Cancelled) => None,
        Ok(IdleEnd::ConnectionUsedUp) => Some(backoff_delay(0)),
        Err(PassFailure { error, progressed }) => {
            let wait = retries.failed(progressed);
            let failures = retries.failures;
            tracing::warn!(account = %context.account_label, failures, folder = %folder.path, %error, "IDLE connection failed");
            context.status.failed(&error, failures).await;
            Some(wait)
        }
    }
}

/// One connection's lifetime: loops fetch→IDLE→fetch until cancelled or a
/// reconnect is needed. Resets `retries` after each complete fetch.
async fn idle_on<T: Transport>(
    mut session: Session<T>,
    context: &SyncContext,
    folder: &FolderConfig,
    memory: &mut SyncMemory,
    retries: &mut Retries,
    cancel: &CancellationToken,
) -> Result<IdleEnd, PassFailure> {
    // Longest a single IDLE may sit before we DONE and re-issue it. RFC 2177
    // advises ≤29 minutes to avoid being logged off by inactivity timeouts.
    const IDLE_TIMEOUT: Duration = Duration::from_mins(29);

    loop {
        if cancel.is_cancelled() {
            let _ = session.logout().await;
            return Ok(IdleEnd::Cancelled);
        }

        let connection = sync_folder(&mut session, context, folder, memory).await.map_err(|failure| PassFailure {
            error: failure.error,
            progressed: failure.progressed,
        })?;

        // A fetch pass succeeded: forget earlier failures and report Idle
        // while parked in IDLE.
        retries.completed();
        context.status.completed().await;

        if connection != ConnectionState::Ready {
            return Ok(IdleEnd::ConnectionUsedUp);
        }

        // Enter IDLE. `idle()` consumes the session; `done()` returns
        // it.
        let mut handle = session.idle();
        handle.init().await.map_err(|e| Error::Infrastructure(format!("IMAP IDLE init failed: {e}")))?;

        // `wait_with_timeout` borrows `handle` mutably (the future is
        // `+ '_`), so the future and stop source must be dropped before
        // we can call `handle.done()` (which consumes `handle`).
        let cancelled = {
            let (idle_fut, stop) = handle.wait_with_timeout(IDLE_TIMEOUT);
            tokio::pin!(idle_fut);
            let cancelled = tokio::select! {
                res = &mut idle_fut => {
                    // EXISTS / new data / keepalive-timeout: re-fetch.
                    if let Err(e) = res {
                        drop(stop);
                        return Err(Error::Infrastructure(format!("IMAP IDLE wait failed: {e}")).into());
                    }
                    false
                }
                () = cancel.cancelled() => true,
            };
            drop(stop);
            cancelled
        };

        // Recover the session by sending DONE.
        session = handle.done().await.map_err(|e| Error::Infrastructure(format!("IMAP IDLE done failed: {e}")))?;

        if cancelled {
            let _ = session.logout().await;
            return Ok(IdleEnd::Cancelled);
        }
        // Otherwise loop: re-SELECT + fetch + re-enter IDLE.
    }
}

/// One pass over an account's polled folders, connecting with `connect`.
///
/// A folder's failure doesn't stop the others, but the pass still fails, with
/// the first folder's error. If a folder used up the connection, the remaining
/// folders get a new one. If that can't be had, the pass ends there, so that a
/// server refusing connections isn't asked once per folder.
async fn sync_all<T, C, F>(
    connect: C,
    context: &SyncContext,
    folders: &[FolderConfig],
    memory: &mut SyncMemory,
    cancel: &CancellationToken,
) -> Result<(), PassFailure>
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<T>, Error>> + Send,
{
    let account = context.account_label.as_str();
    let mut session = Some(connect().await?);
    let (mut first_error, mut progressed) = (None, true);
    for folder in folders {
        if cancel.is_cancelled() {
            break;
        }
        let mut current = match session.take() {
            Some(session) => session,
            None => match connect().await {
                Ok(session) => session,
                Err(e) => {
                    tracing::warn!(account, error = %e, "could not reconnect for the remaining folders");
                    first_error.get_or_insert(e);
                    progressed = false;
                    break;
                }
            },
        };
        match sync_folder(&mut current, context, folder, memory).await {
            Ok(connection) => {
                if connection == ConnectionState::Ready {
                    session = Some(current);
                }
            }
            Err(failure) => {
                if failure.connection == ConnectionState::Ready {
                    session = Some(current);
                }
                match failure.error {
                    // Gone from the server: nothing is wrong with the account.
                    Error::FolderNotFound(path) => {
                        tracing::warn!(account, folder = %path, "folder no longer exists on server; skipping");
                    }
                    e => {
                        tracing::warn!(account, folder = %folder.path, error = %e, "folder sync failed");
                        first_error.get_or_insert(e);
                        progressed &= failure.progressed;
                    }
                }
            }
        }
    }
    // Best-effort logout; failure here is benign.
    if let Some(mut session) = session
        && let Err(e) = session.logout().await
    {
        tracing::debug!(account, ?e, "IMAP logout failed after poll pass");
    }
    first_error.map_or(Ok(()), |error| Err(PassFailure { error, progressed }))
}

#[cfg(test)]
mod tests {
    use mk_core::{ErrorKind, imap::SyncState};

    use super::*;
    use crate::{
        status::account_status,
        test_server::{Command, Folders, Reply, TestArchive, TestServer, folder, hang_up_after, in_time, message},
    };

    #[test]
    fn backoff_delay_follows_5s_doubling_with_300s_cap() {
        // n == 0 (no failure yet) is treated as the base 5s delay.
        assert_eq!(backoff_delay(0), Duration::from_secs(5));
        // 1-based: 5s · 2^(n-1) → 5, 10, 20, 40, 80, 160, then capped at 300.
        assert_eq!(backoff_delay(1), Duration::from_secs(5));
        assert_eq!(backoff_delay(2), Duration::from_secs(10));
        assert_eq!(backoff_delay(3), Duration::from_secs(20));
        assert_eq!(backoff_delay(4), Duration::from_secs(40));
        assert_eq!(backoff_delay(5), Duration::from_secs(80));
        assert_eq!(backoff_delay(6), Duration::from_secs(160));
        // 5 · 2^6 = 320 → capped at 300.
        assert_eq!(backoff_delay(7), Duration::from_secs(300));
        // Far beyond the exponent cap stays at 300 (no overflow/panic).
        assert_eq!(backoff_delay(100), Duration::from_secs(300));
        assert_eq!(backoff_delay(u32::MAX), Duration::from_secs(300));
    }

    const REFUSED: &str = "NO [UNAVAILABLE] refused";

    /// One pass over the folders Archive, Drafts and Sent, with ids 1 to 3.
    async fn pass(server: &TestServer, archive: &TestArchive) -> Result<(), Error> {
        let folders = [folder(1, "Archive"), folder(2, "Drafts"), folder(3, "Sent")];
        let context = archive.context();
        let (mut memory, cancel) = (SyncMemory::default(), CancellationToken::new());
        let pass = in_time(sync_all(|| server.connect(), &context, &folders, &mut memory, &cancel)).await;
        pass.map_err(|failure| failure.error)
    }

    fn three_folders() -> TestServer {
        TestServer::new([("Archive", 1..=5), ("Drafts", 1..=5), ("Sent", 1..=5)])
    }

    #[tokio::test]
    async fn a_refused_folder_fails_the_pass_but_not_the_other_folders() {
        let (server, archive) = (three_folders(), TestArchive::default());
        server.script(|_, command| (command.is_fetch() && command.folder != "Sent").then(|| Reply::tagged("", REFUSED)));

        let error = pass(&server, &archive).await.unwrap_err();

        // The first failure is the one reported.
        assert_eq!(
            error.to_string(),
            "Infrastructure error: the server refused to send mail from \"Archive\": [UNAVAILABLE] refused"
        );
        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (false, false, true));
        assert_eq!(archive.stored(3), [1, 2, 3, 4, 5]);
        assert_eq!(server.connections(), 1);
    }

    #[tokio::test]
    async fn a_closed_connection_is_replaced_for_the_other_folders() {
        let (server, archive) = (three_folders(), TestArchive::default());
        server.script(|_, command| (command.is_fetch() && command.folder == "Archive").then(|| Reply::close("")));

        pass(&server, &archive).await.unwrap_err();

        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (false, true, true));
        assert_eq!(server.connections(), 2);
    }

    /// A message that is tried again and closes the connection must not cost
    /// the other folders their pass.
    #[tokio::test]
    async fn a_connection_closed_by_a_due_message_is_replaced_for_the_other_folders() {
        let (server, archive, now) = (three_folders(), TestArchive::default(), Utc::now());
        archive.add_unreadable(1, 1, 3, now).await;
        server.script(|_, command| (command.is_fetch() && command.folder == "Archive" && command.uids.contains(&3)).then(|| Reply::close("")));
        archive.set_time(now + chrono::Duration::hours(1));

        pass(&server, &archive).await.unwrap();

        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (true, true, true));
        assert_eq!(archive.stored(1), [1, 2, 4, 5]);
        assert_eq!(archive.unreadable()[0].attempts, 2);
        assert_eq!(server.connections(), 2);
    }

    /// Archive's messages arrive on the same connection, but say nothing about
    /// whether the server can read Drafts.
    #[tokio::test]
    async fn mail_from_another_folder_does_not_show_that_a_message_is_unreadable() {
        let server = TestServer::new([("Archive", 1..=5), ("Drafts", 1..=1), ("Sent", 1..=5)]);
        let archive = TestArchive::default();
        server.script(|_, command| (command.is_fetch() && command.folder == "Drafts").then(|| Reply::tagged("", REFUSED)));

        let error = pass(&server, &archive).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            "Infrastructure error: the server refused to send mail from \"Drafts\": [UNAVAILABLE] refused"
        );
        assert_eq!(archive.unreadable(), []);
        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (true, false, true));
        assert_eq!(server.connections(), 1);
    }

    #[tokio::test]
    async fn a_failed_reconnect_ends_the_pass() {
        let (server, archive) = (three_folders(), TestArchive::default());
        server.limit_connections(1);
        server.script(|_, command| command.is_fetch().then(|| Reply::close("* BYE FETCH failed\r\n")));

        let error = pass(&server, &archive).await.unwrap_err();

        assert_eq!(
            error.to_string(),
            "Infrastructure error: the server refused to send mail from \"Archive\": FETCH failed"
        );
        assert_eq!(server.connections(), 2, "one attempt to reconnect, not one per folder");
        assert_eq!(archive.saved(), []);
    }

    #[tokio::test]
    async fn no_reconnect_after_the_last_folder() {
        let (server, archive) = (three_folders(), TestArchive::default());
        server.script(|_, command| (command.is_fetch() && command.folder == "Sent").then(|| Reply::close("")));

        pass(&server, &archive).await.unwrap_err();

        assert_eq!(server.connections(), 1);
    }

    /// The rest of the failed folder's batch is still on its way, so the next
    /// folder needs a new connection.
    #[tokio::test]
    async fn a_message_that_fails_to_store_does_not_stop_the_other_folders() {
        let server = TestServer::new([("Archive", 1..=5), ("Drafts", 10..=15), ("Sent", 10..=15)]);
        let archive = TestArchive::default();
        archive.fail_to_store(Some(3));

        let error = pass(&server, &archive).await.unwrap_err();

        assert_eq!(error.to_string(), "Infrastructure error: disk full");
        assert_eq!(archive.position(1), 2);
        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (false, true, true));
        assert_eq!(server.connections(), 2);
    }

    #[tokio::test]
    async fn a_folder_gone_from_the_server_does_not_fail_the_pass() {
        let (server, archive) = (TestServer::new([("Drafts", 1..=5), ("Sent", 1..=5)]), TestArchive::default());

        pass(&server, &archive).await.unwrap();

        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (false, true, true));
    }

    #[tokio::test]
    async fn a_failed_first_connection_fails_the_pass() {
        let (server, archive) = (three_folders(), TestArchive::default());
        server.limit_connections(0);

        assert_eq!(
            pass(&server, &archive).await.unwrap_err().to_string(),
            "Infrastructure error: connection refused"
        );
        assert_eq!(server.connections(), 1);
    }

    // --- Continuing from the saved position ---

    /// Passes over Archive alone, as `poll_task` runs them.
    struct Polling {
        server: TestServer,
        archive: TestArchive,
        context: SyncContext,
        folders: Vec<FolderConfig>,
        memory: SyncMemory,
    }

    impl Polling {
        fn new(server: &TestServer, archive: &TestArchive) -> Self {
            Self {
                server: server.clone(),
                archive: archive.clone(),
                context: archive.context(),
                folders: vec![folder(1, "Archive")],
                memory: SyncMemory::default(),
            }
        }

        async fn pass(&mut self) -> Result<(), Error> {
            let cancel = CancellationToken::new();
            let connect = || self.server.connect();
            let pass = in_time(sync_all(connect, &self.context, &self.folders, &mut self.memory, &cancel)).await;
            pass.map_err(|failure| failure.error)
        }

        /// Returns how many passes it took.
        async fn until_complete(&mut self) -> u32 {
            for n in 1..=20 {
                if self.pass().await.is_ok() {
                    return n;
                }
            }
            panic!("no pass was complete: position {}", self.archive.position(1));
        }
    }

    fn uids(range: std::ops::RangeInclusive<u32>) -> Vec<u32> {
        range.collect()
    }

    #[tokio::test]
    async fn an_unchanged_folder_is_downloaded_only_once() {
        let (server, archive) = (TestServer::new([("Archive", 1..=400)]), TestArchive::default());
        let mut polling = Polling::new(&server, &archive);

        for _ in 0..3 {
            polling.pass().await.unwrap();
        }

        assert_eq!(archive.stored_log(), uids(1..=400));
        assert_eq!(archive.position(1), 400);
    }

    /// There is no old UIDVALIDITY to compare with, so nothing is reset.
    #[tokio::test]
    async fn a_first_pass_saves_the_servers_uidvalidity() {
        let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
        server.script(|_, command| {
            let select = command.text.starts_with("SELECT");
            select.then(|| Reply::tagged("* OK [UIDVALIDITY 7] valid\r\n* OK [UIDNEXT 6] next\r\n", "OK selected"))
        });
        assert_eq!(archive.row(1), None);

        Polling::new(&server, &archive).pass().await.unwrap();

        // The batch, and the end of the pass.
        assert_eq!(archive.take_changes(), ["position", "position"]);
        assert_eq!(archive.row(1), Some((7, 5)));
        assert_eq!(archive.stored(1), [1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn a_uidvalidity_change_resets_the_folder_only_once() {
        let (server, archive) = (TestServer::new([("Archive", 1..=400)]), TestArchive::default());
        archive.set_position(1, 9, 300);
        let mut polling = Polling::new(&server, &archive);

        for _ in 0..3 {
            polling.pass().await.unwrap();
        }

        // The reset, two batches, and the end of each pass.
        assert_eq!(
            archive.take_changes(),
            ["position", "locations", "position", "position", "position", "position", "position"]
        );
        assert_eq!(archive.stored_log(), uids(1..=400));
        assert_eq!(archive.row(1), Some((1, 400)));
    }

    /// The new UIDVALIDITY is already saved, so the next pass sees no change.
    /// It must download everything all the same, also after a restart.
    #[tokio::test]
    async fn a_uidvalidity_reset_cut_short_still_downloads_everything() {
        for restart in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=400)]), TestArchive::default());
            archive.set_position(1, 9, 300);
            archive.fail_to_delete_locations(true);
            let mut polling = Polling::new(&server, &archive);
            assert_eq!(polling.pass().await.unwrap_err().to_string(), "Infrastructure error: database is locked");
            assert_eq!(archive.row(1), Some((1, 0)));
            archive.fail_to_delete_locations(false);
            if restart {
                polling = Polling::new(&server, &archive);
            }

            polling.pass().await.unwrap();

            assert_eq!(archive.stored_log(), uids(1..=400));
            assert_eq!(archive.row(1), Some((1, 400)));
        }
    }

    /// Both batches close the connection when fetched whole, but every message
    /// can be fetched alone.
    #[tokio::test]
    async fn two_batches_that_close_the_connection_do_not_alternate() {
        let (server, archive) = (TestServer::new([("Archive", 1..=600)]), TestArchive::default());
        server.script(|_, command| {
            let whole = command.is_fetch() && command.uids.end() - command.uids.start() > 1;
            (whole && *command.uids.start() <= 400).then(|| Reply::close(""))
        });

        assert_eq!(Polling::new(&server, &archive).until_complete().await, 3);

        assert_eq!(archive.stored_log(), uids(1..=600));
        assert_eq!(archive.unreadable(), []);
    }

    #[tokio::test]
    async fn a_limit_per_connection_does_not_make_good_messages_unreadable() {
        for limit in [2, 3, 69, 70, 71, 200, 201] {
            let (server, archive) = (TestServer::new([("Archive", 1..=400)]), TestArchive::default());
            server.script(hang_up_after(limit));
            let mut polling = Polling::new(&server, &archive);

            for _ in 0..450 {
                if polling.pass().await.is_ok() {
                    break;
                }
            }

            assert_eq!(archive.unreadable_uids(), [] as [u32; 0], "limit {limit}");
            assert_eq!(archive.stored_log(), uids(1..=400), "limit {limit}");
            assert!(archive.synced(1));
        }
    }

    /// The same for the IDLE task, which has a new connection each time too.
    #[tokio::test]
    async fn idle_reconnects_continue_from_the_saved_position() {
        let (server, archive) = (TestServer::new([("Archive", 1..=400)]), TestArchive::default());
        let mut limited = hang_up_after(70);
        server.script(move |folders, command| {
            // The folder is up to date once the client enters IDLE.
            if command.text == "IDLE" {
                return Some(Reply::close(""));
            }
            limited(folders, command)
        });
        let (context, cancel) = (archive.context(), CancellationToken::new());
        let folder = folder(1, "Archive");
        let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());

        // The last ones find nothing new.
        let mut idled = 0;
        for _ in 0..20 {
            let session = server.connect().await.unwrap();
            let result = in_time(idle_on(session, &context, &folder, &mut memory, &mut retries, &cancel)).await;
            idled += u32::from(result.err().unwrap().error.to_string().contains("IDLE"));
            if idled == 3 {
                break;
            }
        }

        assert_eq!(idled, 3);
        assert_eq!(archive.unreadable_uids(), [] as [u32; 0]);
        assert_eq!(archive.stored_log(), uids(1..=400));
    }

    #[tokio::test]
    async fn polling_and_idle_both_look_for_skipped_mail() {
        for idle in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
            archive.set_position(1, 1, 5);
            archive.add_locations(1, 1, [1, 2, 4, 5]);
            archive.set_needs_check(1);

            if idle {
                server.script(|_, command| (command.text == "IDLE").then(|| Reply::close("")));
                let session = server.connect().await.unwrap();
                let (context, cancel) = (archive.context(), CancellationToken::new());
                let (folder, mut memory, mut retries) = (folder(1, "Archive"), SyncMemory::default(), Retries::default());
                let result = in_time(idle_on(session, &context, &folder, &mut memory, &mut retries, &cancel)).await;
                assert!(result.err().unwrap().error.to_string().contains("IDLE"));
            } else {
                Polling::new(&server, &archive).pass().await.unwrap();
            }

            assert_eq!(archive.stored_log(), [3]);
            assert!(!archive.needs_check(1));
        }
    }

    /// Starting at 0 or at an old position would download mail again.
    #[tokio::test]
    async fn a_position_that_cannot_be_read_fails_the_pass() {
        let (server, archive) = (three_folders(), TestArchive::default());
        archive.fail_to_read_folders(true);

        let error = pass(&server, &archive).await.unwrap_err();

        assert_eq!(error.to_string(), "Infrastructure error: database is locked");
        assert_eq!(server.take_commands(), ["LOGOUT"]);
        assert_eq!(archive.saved(), []);
    }

    /// Its account was deleted while the task was running.
    #[tokio::test]
    async fn a_folder_without_a_row_is_not_downloaded() {
        let (server, archive) = (three_folders(), TestArchive::default());
        archive.remove_folder(1);

        let error = pass(&server, &archive).await.unwrap_err();

        assert_eq!(error.to_string(), "Not found: folder \"Archive\" is no longer in the database");
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert!(!server.take_commands().iter().any(|command| command == "SELECT \"Archive\""));
        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (false, true, true));
    }

    // --- How soon a failing task tries again ---

    const POLL_INTERVAL: Duration = Duration::from_hours(1);

    /// One of an account's tasks, without the waiting between its passes.
    struct Task {
        idle: bool,
        server: TestServer,
        context: SyncContext,
        folders: Vec<FolderConfig>,
        memory: SyncMemory,
        retries: Retries,
    }

    impl Task {
        /// The IDLE task has only the first folder.
        fn new(idle: bool, server: &TestServer, archive: &TestArchive, folders: &[&str]) -> Self {
            Self {
                idle,
                server: server.clone(),
                context: archive.context(),
                folders: (1..).zip(folders).map(|(id, path)| folder(id, path)).collect(),
                memory: SyncMemory::default(),
                retries: Retries::default(),
            }
        }

        /// Returns how many seconds the task would wait, and its state.
        async fn pass(&mut self) -> (u64, SyncState) {
            let (cancel, connect) = (CancellationToken::new(), || self.server.connect());
            let (context, memory, retries) = (&self.context, &mut self.memory, &mut self.retries);
            let wait = if self.idle {
                in_time(idle_pass(connect, context, &self.folders[0], memory, retries, &cancel)).await.unwrap()
            } else {
                in_time(poll_pass(connect, context, &self.folders, POLL_INTERVAL, memory, retries, &cancel)).await
            };
            let status = account_status(std::slice::from_ref(&self.context.status)).await;
            (wait.as_secs(), status.state)
        }

        /// The task gets nowhere: it reports `Error` after 5 failures, and the
        /// delay grows to 5 minutes.
        async fn assert_stuck(&mut self) {
            for (n, delay) in (1..).zip([5, 10, 20, 40, 80, 160, 300, 300, 300]) {
                let (wait, state) = self.pass().await;
                assert_eq!(wait, delay, "idle {}, failure {n}", self.idle);
                assert_eq!(state == SyncState::Error, n >= 5, "idle {}, failure {n}", self.idle);
            }
        }
    }

    /// Adds a message to a folder whenever it is selected.
    fn deliver(folders: &mut Folders, command: &Command, to: &str) {
        if command.text.starts_with("SELECT") && command.folder == to {
            let mail = folders.get_mut(to).unwrap();
            let next = mail.last().map_or(1, |uid| uid + 1);
            mail.insert(next);
        }
    }

    #[test]
    fn only_progress_or_a_complete_pass_resets_the_delay() {
        let mut retries = Retries::default();
        let mut wait = |progressed| retries.failed(progressed).as_secs();
        assert_eq!([wait(false), wait(false), wait(false)], [5, 10, 20]);
        assert_eq!([wait(true), wait(true)], [5, 5]);
        assert_eq!([wait(false), wait(false)], [5, 10]);
        assert_eq!(retries.failures, 7, "progress is no complete pass");

        retries.completed();
        assert_eq!((retries.failures, retries.failed(false).as_secs()), (0, 5));
    }

    #[tokio::test]
    async fn a_folder_refused_for_good_is_asked_for_less_and_less() {
        // As a whole, or only its messages.
        for command in ["SELECT", "UID FETCH"] {
            for idle in [false, true] {
                let (server, archive) = (three_folders(), TestArchive::default());
                server.script(move |folders, received| {
                    // The other folders get mail on every pass.
                    deliver(folders, received, "Drafts");
                    deliver(folders, received, "Sent");
                    (received.folder == "Archive" && received.text.starts_with(command)).then(|| Reply::tagged("", REFUSED))
                });
                let mut task = Task::new(idle, &server, &archive, &["Archive", "Drafts", "Sent"]);

                task.assert_stuck().await;

                assert_eq!(archive.position(1), 0);
                assert_eq!(archive.position(2), if idle { 0 } else { 14 });
            }
        }
    }

    /// Drafts gets further on every pass before the server hangs up.
    #[tokio::test]
    async fn another_failing_folder_that_gets_further_does_not_reset_the_delay() {
        for folders in [["Archive", "Drafts"], ["Drafts", "Archive"]] {
            let server = TestServer::new([("Archive", 1..=5), ("Drafts", 1..=2000)]);
            let archive = TestArchive::default();
            let mut limited = hang_up_after(70);
            server.script(move |folders, command| {
                if command.is_fetch() && command.folder == "Archive" {
                    return Some(Reply::tagged("", REFUSED));
                }
                limited(folders, command)
            });

            Task::new(false, &server, &archive, &folders).assert_stuck().await;

            assert!(archive.position(if folders[0] == "Drafts" { 1 } else { 2 }) >= 9 * 69);
        }
    }

    /// The server sends messages 5 to 1 on every pass, and 1 can't be stored.
    #[tokio::test]
    async fn repeated_downloads_do_not_reset_the_delay() {
        for idle in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
            server.script(|_, command| command.is_fetch().then(|| Reply::tagged((1..=5).rev().map(message).collect::<String>(), "OK")));
            archive.fail_to_store(Some(1));

            Task::new(idle, &server, &archive, &["Archive"]).assert_stuck().await;

            assert_eq!(archive.stored_log().len(), 9 * 4);
        }
    }

    /// The connection closes on message 5, which can't be recorded either.
    /// Before each attempt, another message shows that the server sends mail.
    #[tokio::test]
    async fn a_message_that_only_shows_the_server_works_does_not_reset_the_delay() {
        for idle in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=10)]), TestArchive::default());
            archive.set_position(1, 1, 10);
            archive.add_locations(1, 1, (1..=10).filter(|uid| *uid != 5));
            archive.set_needs_check(1);
            archive.fail_to_record(true);
            server.script(|_, command| (command.is_fetch() && command.uids.contains(&5)).then(|| Reply::close("")));

            Task::new(idle, &server, &archive, &["Archive"]).assert_stuck().await;

            assert_eq!(archive.stored_log(), [] as [u32; 0]);
            assert!(server.take_commands().iter().any(|command| command.starts_with("UID FETCH 10 ")));
        }
    }

    /// Everything is downloaded again, however far each pass gets.
    #[tokio::test]
    async fn a_uidvalidity_that_keeps_changing_does_not_reset_the_delay() {
        for idle in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=400)]), TestArchive::default());
            archive.set_position(1, 1, 400);
            let (mut limited, mut uidvalidity) = (hang_up_after(70), 1);
            server.script(move |folders, command| {
                if command.text.starts_with("SELECT") {
                    uidvalidity += 1;
                    let text = format!("* OK [UIDVALIDITY {uidvalidity}] valid\r\n* OK [UIDNEXT 401] next\r\n");
                    return Some(Reply::tagged(text, "OK selected"));
                }
                limited(folders, command)
            });

            Task::new(idle, &server, &archive, &["Archive"]).assert_stuck().await;

            assert_eq!(archive.position(1), 70);
        }
    }

    #[tokio::test]
    async fn a_server_that_refuses_connections_is_asked_less_and_less() {
        for idle in [false, true] {
            let (server, archive) = (three_folders(), TestArchive::default());
            server.limit_connections(0);
            Task::new(idle, &server, &archive, &["Archive"]).assert_stuck().await;
        }
    }

    /// Archive gets further on every pass, but the server allows only one
    /// connection at a time, so Drafts never has its turn.
    #[tokio::test]
    async fn a_refused_reconnect_does_not_reset_the_delay() {
        let (server, archive) = (TestServer::new([("Archive", 1..=2000), ("Drafts", 1..=5)]), TestArchive::default());
        server.script(hang_up_after(70));
        let mut task = Task::new(false, &server, &archive, &["Archive", "Drafts"]);
        let mut waits = vec![];
        for _ in 0..4 {
            server.limit_connections(server.connections() + 1);
            waits.push(task.pass().await.0);
        }
        assert_eq!(waits, [5, 10, 20, 40]);
        assert!(archive.position(1) >= 4 * 69);
    }

    /// New mail, and mail skipped by earlier versions.
    #[tokio::test]
    async fn a_limit_per_connection_does_not_slow_down_a_download() {
        for skipped in [false, true] {
            for idle in [false, true] {
                let (server, archive) = (TestServer::new([("Archive", 1..=1400)]), TestArchive::default());
                archive.parse_nothing();
                if skipped {
                    archive.set_position(1, 1, 1400);
                    archive.set_needs_check(1);
                }
                let mut limited = hang_up_after(70);
                server.script(move |folders, command| {
                    // The folder is complete once the client enters IDLE.
                    if command.text == "IDLE" {
                        return Some(Reply::close(""));
                    }
                    limited(folders, command)
                });
                let mut task = Task::new(idle, &server, &archive, &["Archive"]);

                let mut passes = 0;
                while archive.stored_log().len() < 1400 {
                    passes += 1;
                    assert!(passes <= 30, "stored {}", archive.stored_log().len());
                    let (wait, state) = task.pass().await;
                    let complete = !idle && wait == POLL_INTERVAL.as_secs();
                    assert!(wait == 5 || complete, "skipped {skipped}, idle {idle}, pass {passes}: waits {wait} s");
                    assert_eq!(state == SyncState::Error, passes >= 5 && archive.stored_log().len() < 1400);
                }

                assert_eq!(archive.stored_log(), uids(1..=1400));
                assert_eq!(archive.unreadable(), []);
                assert!(passes >= 20);
            }
        }
    }

    /// A new message says nothing about the check that keeps failing, but it
    /// does move the folder's position.
    #[tokio::test]
    async fn a_failing_check_slows_down_until_something_new_arrives() {
        for idle in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
            archive.set_position(1, 1, 5);
            archive.set_needs_check(1);
            let refuse_check = |command: &Command| command.text.starts_with("UID SEARCH UID 1:").then(|| Reply::tagged("", REFUSED));
            server.script(move |_, command| refuse_check(command));
            let mut task = Task::new(idle, &server, &archive, &["Archive"]);
            assert_eq!([task.pass().await.0, task.pass().await.0, task.pass().await.0], [5, 10, 20]);

            server.script(move |folders, command| {
                folders.get_mut("Archive").unwrap().insert(6);
                refuse_check(command)
            });

            assert_eq!([task.pass().await.0, task.pass().await.0, task.pass().await.0], [5, 5, 10]);
        }
    }

    /// Message 1 is unreadable, and the server refuses to send more than 150
    /// messages per connection.
    #[tokio::test]
    async fn an_unreadable_message_does_not_stop_a_server_that_limits_connections() {
        for idle in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=400)]), TestArchive::default());
            let (mut connection, mut left) = (0, 0);
            server.script(move |folders, command| {
                if command.text == "IDLE" {
                    return Some(Reply::close(""));
                }
                if command.connection != connection {
                    (connection, left) = (command.connection, 150);
                }
                if !command.is_fetch() {
                    return None;
                }
                let asked = folders["Archive"].range(command.uids.clone()).copied();
                let sent: Vec<u32> = asked.clone().filter(|uid| *uid != 1).take(left).collect();
                left -= sent.len();
                let end = if sent.len() == asked.count() { "OK" } else { REFUSED };
                Some(Reply::tagged(sent.into_iter().map(message).collect::<String>(), end))
            });
            let mut task = Task::new(idle, &server, &archive, &["Archive"]);

            for _ in 0..12 {
                task.pass().await;
            }

            assert_eq!((archive.position(1), archive.unreadable_uids()), (400, vec![1]), "idle {idle}");
            assert!(archive.synced(1));
            assert_eq!(archive.stored(1), uids(2..=400));
            // Only the first batch was sent twice.
            assert!(archive.stored_log().len() <= 399 + 150, "{}", archive.stored_log().len());
        }
    }
}

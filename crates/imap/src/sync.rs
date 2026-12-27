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
//! success. Each reports to a [`TaskStatus`](crate::status::TaskStatus) of its
//! own. Cancelling the token in their [`SyncContext`] ends both at once, apart
//! from a message being saved. The connection is just dropped, except that a
//! parked IDLE sends `DONE` and logs out. It is no failure: it ends the task
//! without a warning, a retry or a change of status.
//!
//! A panic in a pass is one more failure of that pass ([`unless_crashed`]).
//! Nothing would restart a task that it ended, or say that the account's mail
//! no longer arrives.

use std::{io, panic::AssertUnwindSafe, sync::Arc, time::Duration};

use async_imap::Session;
use futures::FutureExt;
use mk_core::{
    Error,
    imap::{FolderConfig, ImapCredentials, ImapServerConfig},
};
use rustls::ClientConfig;

use crate::{
    commands::{CommandError, Transport, log_out, unless_cancelled},
    connect::connect_and_login,
    folder_sync::{ConnectionState, SyncContext, SyncMemory, sync_folder},
    silence::{Parked, SilenceLimit},
};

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

/// Does the work of a pass, and turns a panic in it into a failure. If the sync
/// was cancelled by then, that wins.
///
/// The work must open its own connection, which is then gone. What it borrows
/// outlives the panic: every change to [`SyncMemory`] and [`Retries`] is a
/// single step made after a command or a save has ended, so a panic during one
/// only leaves out what comes after it. That is as if the message in question
/// had not been tried, or not been stored, and it is asked for again.
async fn unless_crashed(context: &SyncContext, work: impl Future<Output = Result<(), PassFailure>>) -> Result<(), PassFailure> {
    let panic = match AssertUnwindSafe(work).catch_unwind().await {
        Ok(result) => return result,
        Err(panic) => panic,
    };
    // A message that was put together while running is a `String`, and may
    // contain mail or a password. This one was fixed when the code was built.
    let message = panic.downcast_ref::<&'static str>().copied().unwrap_or("(left out, since it may be private)");
    tracing::error!(account = %context.account_label, panic = message, "the sync crashed");
    if context.cancel.is_cancelled() {
        return Err(Error::Cancelled.into());
    }
    Err(Error::Infrastructure("the sync crashed and will be tried again".into()).into())
}

/// Not a warning: this is normal when an account is deleted while its mail is
/// arriving. The task keeps trying until it is stopped, by the account's
/// cleanup or by the regular check for accounts that are gone.
fn log_account_gone(context: &SyncContext) {
    tracing::info!(account = %context.account_label, "account is no longer in the database");
}

/// Connects, unless or until the sync is cancelled.
async fn connect_unless_cancelled<T, C, F>(connect: &C, context: &SyncContext) -> Result<Session<T>, Error>
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<T>, Error>> + Send,
{
    // Boxed because it is large, and only needed until the task is connected.
    unless_cancelled(&context.cancel, Box::pin(connect())).await.unwrap_or(Err(Error::Cancelled))
}

/// Poll-sync an account's folders on its own connection.
///
/// Runs an initial pass immediately, then loops: a pass over each polled folder
/// ([`sync_all`]) followed by a cancellation-aware wait before the next. On a
/// successful pass it waits `poll_interval`; if connecting or any folder failed
/// it waits as long as [`Retries`] says and reconnects, retrying forever. After
/// several consecutive failures the task's status becomes
/// `Error` ([`TaskStatus::failed`](crate::status::TaskStatus::failed)); a successful pass resets the counters and
/// restores `Idle`. The decrypted credentials live in `creds` and are dropped
/// when this future ends.
pub(crate) async fn poll_task(
    context: SyncContext,
    server: ImapServerConfig,
    creds: ImapCredentials,
    tls: Arc<ClientConfig>,
    folders: Vec<FolderConfig>,
    poll_interval: Duration,
) {
    if folders.is_empty() {
        return;
    }

    let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());

    loop {
        let connect = || connect_and_login(&server, &creds, tls.clone(), context.limits);
        let Some(wait) = poll_pass(connect, &context, &folders, poll_interval, &mut memory, &mut retries).await else {
            break;
        };
        tokio::select! {
            () = context.cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// One pass of the poll task, with its status. Returns how long to wait before
/// the next, or `None` if the task was cancelled.
async fn poll_pass<T, C, F>(
    connect: C,
    context: &SyncContext,
    folders: &[FolderConfig],
    poll_interval: Duration,
    memory: &mut SyncMemory,
    retries: &mut Retries,
) -> Option<Duration>
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<T>, Error>> + Send,
{
    context.status.connecting().await;
    match unless_crashed(context, sync_all(connect, context, folders, memory)).await {
        Ok(()) => {
            retries.completed();
            context.status.completed().await;
            Some(poll_interval)
        }
        Err(PassFailure { error: Error::Cancelled, .. }) => None,
        Err(PassFailure { error, progressed }) => {
            let wait = retries.failed(progressed);
            let failures = retries.failures;
            if matches!(error, Error::AccountRowNotFound) {
                log_account_gone(context);
            } else {
                tracing::warn!(account = %context.account_label, failures, %error, "poll pass failed");
            }
            context.status.failed(&error, failures).await;
            Some(wait)
        }
    }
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
/// becomes `Error` ([`TaskStatus::failed`](crate::status::TaskStatus::failed)), though retries continue, and a
/// complete fetch resets the counters. The decrypted credentials in `creds`
/// drop when this future ends.
pub(crate) async fn idle_task(context: SyncContext, server: ImapServerConfig, creds: ImapCredentials, tls: Arc<ClientConfig>, folder: FolderConfig) {
    let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());

    while !context.cancel.is_cancelled() {
        let connect = || connect_and_login(&server, &creds, tls.clone(), context.limits);
        let Some(wait) = idle_pass(connect, &context, &folder, &mut memory, &mut retries).await else {
            break;
        };
        tokio::select! {
            () = context.cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

/// An error about a change to or from IDLE.
fn idle_error(step: &str, error: async_imap::error::Error) -> Error {
    let problem = match error {
        // This is how async-imap reports a `BAD` answer to IDLE, with the
        // server's text, or without any that the connection closed.
        async_imap::error::Error::Io(e) if e.kind() == io::ErrorKind::ConnectionRefused => match e.to_string() {
            text if text.is_empty() => CommandError::Disconnected("the connection closed".into()),
            text => CommandError::Refused(format!("the server refused: {text}")),
        },
        other => other.into(),
    };
    Error::Infrastructure(format!("IMAP IDLE {step} failed: {problem}"))
}

/// One connection of the IDLE task, with its status. Returns how long to wait
/// before the next, or `None` if the task was cancelled.
async fn idle_pass<T, C, F>(connect: C, context: &SyncContext, folder: &FolderConfig, memory: &mut SyncMemory, retries: &mut Retries) -> Option<Duration>
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<SilenceLimit<T>>, Error>> + Send,
{
    context.status.connecting().await;
    let connection = async {
        let session = connect_unless_cancelled(&connect, context).await?;
        idle_on(session, context, folder, memory, retries).await
    };
    // Boxed because it is large.
    match unless_crashed(context, Box::pin(connection)).await {
        Ok(()) => Some(backoff_delay(0)),
        Err(PassFailure { error: Error::Cancelled, .. }) => None,
        Err(PassFailure { error, progressed }) => {
            let wait = retries.failed(progressed);
            let failures = retries.failures;
            if matches!(error, Error::AccountRowNotFound) {
                log_account_gone(context);
            } else {
                tracing::warn!(account = %context.account_label, failures, folder = %folder.path, %error, "IDLE connection failed");
            }
            context.status.failed(&error, failures).await;
            Some(wait)
        }
    }
}

/// One connection's lifetime: loops fetch→IDLE→fetch until cancelled or a
/// reconnect is needed. Resets `retries` after each complete fetch.
///
/// Returns `Ok` if the connection closed on an unreadable message that was
/// tried again. The folder is up to date, so this isn't a failure, but IDLE
/// needs a new connection.
async fn idle_on<T: Transport>(
    mut session: Session<SilenceLimit<T>>,
    context: &SyncContext,
    folder: &FolderConfig,
    memory: &mut SyncMemory,
    retries: &mut Retries,
) -> Result<(), PassFailure> {
    // Longest a single IDLE may sit before we DONE and re-issue it. RFC 2177
    // advises ≤29 minutes to avoid being logged off by inactivity timeouts.
    const IDLE_TIMEOUT: Duration = Duration::from_mins(29);

    loop {
        let synced = sync_folder(&mut session, context, folder, memory).await.map_err(|failure| PassFailure {
            error: failure.error,
            progressed: failure.progressed,
        })?;

        // A fetch pass succeeded: forget earlier failures and report Idle
        // while parked in IDLE.
        retries.completed();
        context.status.completed().await;

        if synced.connection != ConnectionState::Ready {
            return Ok(());
        }

        // Mail that arrived during the check for skipped mail would wait until
        // something else ends the IDLE. The check never runs twice, so this
        // can't go on forever.
        if synced.check_finished {
            continue;
        }

        // Enter IDLE. `idle()` consumes the session; `done()` returns
        // it.
        let mut handle = session.idle();
        let entered = unless_cancelled(&context.cancel, handle.init()).await;
        entered.ok_or(Error::Cancelled)?.map_err(|e| idle_error("init", e))?;

        // `parked` borrows `handle` mutably, and `wait_with_timeout` borrows
        // `parked` (the future is `+ '_`), so all of them must be dropped
        // before we can call `handle.done()` (which consumes `handle`).
        let cancelled = {
            let mut parked = Parked::new(&mut handle);
            let (idle_fut, stop) = parked.idle().wait_with_timeout(IDLE_TIMEOUT);
            tokio::pin!(idle_fut);
            let cancelled = tokio::select! {
                // Cancelling wins if the connection breaks at the same moment,
                // so that it isn't counted as a failure.
                biased;
                () = context.cancel.cancelled() => true,
                res = &mut idle_fut => {
                    // EXISTS / new data / keepalive-timeout: re-fetch.
                    if let Err(e) = res {
                        drop(stop);
                        return Err(idle_error("wait", e).into());
                    }
                    false
                }
            };
            drop(stop);
            cancelled
        };

        // The connection is quiet and probably works, so say goodbye. It
        // doesn't matter if that fails.
        if cancelled {
            let goodbye = async {
                if let Ok(mut session) = handle.done().await {
                    let _ = session.logout().await;
                }
            };
            let _ = tokio::time::timeout(context.limits.goodbye, goodbye).await;
            return Err(Error::Cancelled.into());
        }

        // Recover the session by sending DONE.
        let left = unless_cancelled(&context.cancel, handle.done()).await;
        session = left.ok_or(Error::Cancelled)?.map_err(|e| idle_error("done", e))?;

        // Loop: re-SELECT + fetch + re-enter IDLE.
    }
}

/// One pass over an account's polled folders, connecting with `connect`.
///
/// A folder's failure doesn't stop the others, but the pass still fails, with
/// the first folder's error. If a folder used up the connection, the remaining
/// folders get a new one. If that can't be had, the pass ends there, so that a
/// server refusing connections isn't asked once per folder.
///
/// If cancelled, the pass ends with [`Error::Cancelled`], whatever failed
/// before. It also ends at once if the account is gone.
async fn sync_all<T, C, F>(connect: C, context: &SyncContext, folders: &[FolderConfig], memory: &mut SyncMemory) -> Result<(), PassFailure>
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<T>, Error>> + Send,
{
    let account = context.account_label.as_str();
    let mut session = Some(connect_unless_cancelled(&connect, context).await?);
    let (mut first_error, mut progressed) = (None, true);
    for folder in folders {
        if context.cancel.is_cancelled() {
            return Err(Error::Cancelled.into());
        }
        let mut current = match session.take() {
            Some(session) => session,
            None => match connect_unless_cancelled(&connect, context).await {
                Ok(session) => session,
                Err(Error::Cancelled) => return Err(Error::Cancelled.into()),
                Err(e) => {
                    tracing::warn!(account, error = %e, "could not reconnect for the remaining folders");
                    first_error.get_or_insert(e);
                    progressed = false;
                    break;
                }
            },
        };
        match sync_folder(&mut current, context, folder, memory).await {
            Ok(synced) => {
                if synced.connection == ConnectionState::Ready {
                    session = Some(current);
                }
            }
            Err(failure) => {
                if failure.connection == ConnectionState::Ready {
                    session = Some(current);
                }
                match failure.error {
                    e @ (Error::Cancelled | Error::AccountRowNotFound) => return Err(e.into()),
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
        && let Some(Err(error)) = context.cancel.run_until_cancelled(log_out(&mut session, context.limits.goodbye)).await
    {
        tracing::debug!(account, %error, "IMAP logout failed after poll pass");
    }
    if context.cancel.is_cancelled() {
        return Err(Error::Cancelled.into());
    }
    first_error.map_or(Ok(()), |error| Err(PassFailure { error, progressed }))
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use mk_core::{
        ErrorKind,
        imap::{SyncState, TlsMode},
    };
    use secrecy::SecretString;
    use tokio::{
        net::TcpListener,
        time::{Instant, sleep},
    };

    use super::*;
    use crate::{
        status::account_status,
        test_server::{
            CRASHES_PARSER, Command, Folders, Logs, NilDate, PANIC_TEXT, Reply, TestArchive, TestServer, TestSession, any_server_config, cancel_when_idle,
            folder, hang_up_after, in_paused_time, in_time, message, nil_dates, stall_on,
        },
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
        let pass = in_time(sync_all(|| server.connect(), &context, &folders, &mut SyncMemory::default())).await;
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
            let connect = || self.server.connect();
            let pass = in_time(sync_all(connect, &self.context, &self.folders, &mut self.memory)).await;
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
        let context = archive.context();
        let folder = folder(1, "Archive");
        let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());

        // The last ones find nothing new.
        let mut idled = 0;
        for _ in 0..20 {
            let session = server.connect().await.unwrap();
            let result = in_time(idle_on(session, &context, &folder, &mut memory, &mut retries)).await;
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
                let context = archive.context();
                let (folder, mut memory, mut retries) = (folder(1, "Archive"), SyncMemory::default(), Retries::default());
                let result = in_time(idle_on(session, &context, &folder, &mut memory, &mut retries)).await;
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

    /// The task itself is stopped soon after, by the cleanup or by the
    /// 30-second check.
    #[tokio::test]
    async fn an_account_deleted_during_a_pass_ends_it_quietly() {
        for idle in [false, true] {
            let (server, archive) = (three_folders(), TestArchive::default());
            archive.delete_account_during(3);
            let folders = [folder(1, "Archive"), folder(2, "Drafts")];
            let (context, mut memory, mut retries) = (archive.context(), SyncMemory::default(), Retries::default());
            let (logs, _guard) = Logs::capture();

            let wait = if idle {
                in_time(idle_pass(|| server.connect(), &context, &folders[0], &mut memory, &mut retries)).await
            } else {
                in_time(poll_pass(|| server.connect(), &context, &folders, POLL_INTERVAL, &mut memory, &mut retries)).await
            };

            assert_eq!(wait, Some(backoff_delay(1)), "in case the account comes back");
            assert_eq!(archive.begun(), [1, 2, 3]);
            assert_eq!(archive.stored(1), [1, 2]);
            assert_eq!((archive.saved(), archive.unreadable()), (vec![], vec![]));
            assert_eq!(server.connections(), 1);
            let commands = server.take_commands();
            assert!(!commands.iter().any(|command| command == "SELECT \"Drafts\""), "{commands:?}");
            assert_eq!(logs.with("WARN"), [] as [String; 0]);
            assert_eq!(logs.with("ERROR"), [] as [String; 0]);
            assert_eq!(logs.with("INFO account is no longer in the database").len(), 1);
        }
    }

    // --- Cancelling ---

    /// Runs a pass over Archive, Drafts and Sent, or Archive alone with IDLE,
    /// that is cancelled. The task has failed 4 times before, so one more
    /// failure would show. Returns the commands the server got.
    async fn cancelled_pass<F: Future<Output = Result<TestSession, Error>> + Send>(
        idle: bool,
        server: &TestServer,
        context: &SyncContext,
        connect: impl Fn() -> F + Send + Sync,
    ) -> Vec<String> {
        let folders = [folder(1, "Archive"), folder(2, "Drafts"), folder(3, "Sent")];
        let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());
        for failures in 1..=4 {
            retries.failed(false);
            context.status.failed(&Error::Infrastructure("lost".into()), failures).await;
        }
        let (logs, _guard) = Logs::capture();

        let wait = if idle {
            in_time(idle_pass(connect, context, &folders[0], &mut memory, &mut retries)).await
        } else {
            in_time(poll_pass(connect, context, &folders, POLL_INTERVAL, &mut memory, &mut retries)).await
        };

        assert!(context.cancel.is_cancelled());
        assert_eq!(wait, None, "a cancelled task doesn't go on");
        assert!(matches!(retries.failures, 0 | 4), "cancelling is no failure");
        let status = account_status(std::slice::from_ref(&context.status)).await;
        assert_ne!(status.state, SyncState::Error);
        assert_eq!(status.last_error.as_deref(), Some("Infrastructure error: lost"));
        assert_eq!(logs.with("WARN"), [] as [String; 0]);
        server.take_commands()
    }

    /// Also stands for the TLS handshake and signing in, which are part of the
    /// same step.
    #[tokio::test]
    async fn cancelling_ends_a_stalled_connection_attempt() {
        for idle in [false, true] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();

            let connect = || async {
                context.cancel.cancel();
                std::future::pending::<Result<TestSession, Error>>().await
            };
            let commands = cancelled_pass(idle, &server, &context, connect).await;

            assert_eq!(commands, [] as [String; 0]);
        }
    }

    /// Otherwise it would count as a failure.
    #[tokio::test]
    async fn cancelling_wins_over_a_timeout_at_the_same_moment() {
        for idle in [false, true] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();

            let connect = || async {
                tokio::task::yield_now().await;
                context.cancel.cancel();
                Err::<TestSession, _>(Error::Infrastructure("timed out".into()))
            };
            cancelled_pass(idle, &server, &context, connect).await;
        }
    }

    #[tokio::test]
    async fn cancelling_ends_a_stalled_reconnect() {
        let (server, archive) = (three_folders(), TestArchive::default());
        archive.add_unreadable(1, 1, 3, Utc::now() - chrono::Duration::hours(2)).await;
        server.script(|_, command| (command.is_fetch() && command.uids.contains(&3)).then(|| Reply::close("")));
        let context = archive.context();

        let commands = cancelled_pass(false, &server, &context, || async {
            if server.connections() == 1 {
                context.cancel.cancel();
                std::future::pending::<()>().await;
            }
            server.connect().await
        })
        .await;

        assert!(archive.synced(1));
        assert!(!commands.iter().any(|command| command == "SELECT \"Drafts\""));
    }

    /// The connection is dropped, without waiting for the server's goodbye.
    #[tokio::test]
    async fn cancelling_a_command_ends_the_pass_at_once() {
        for (idle, stalled) in [(false, "SELECT \"Drafts\""), (true, "UID FETCH 1:5 ")] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();
            server.script(stall_on(stalled, &context.cancel));

            let commands = cancelled_pass(idle, &server, &context, || server.connect()).await;

            assert!(commands.last().unwrap().starts_with(stalled), "{commands:?}");
            assert_eq!((archive.synced(1), archive.synced(2)), (!idle, false));
            assert_eq!(server.connections(), 1);
        }
    }

    /// Whether the pass was complete until then, or a folder failed.
    #[tokio::test]
    async fn cancelling_ends_a_stalled_logout() {
        for refused in [false, true] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();
            let mut stall = stall_on("LOGOUT", &context.cancel);
            server.script(move |folders, command| {
                let refuse = refused && command.is_fetch() && command.folder == "Archive";
                stall(folders, command).or_else(|| refuse.then(|| Reply::tagged("", REFUSED)))
            });

            let folders = [folder(1, "Archive"), folder(2, "Drafts")];
            let pass = in_time(sync_all(|| server.connect(), &context, &folders, &mut SyncMemory::default())).await;

            assert!(context.cancel.is_cancelled());
            let error = pass.unwrap_err().error;
            assert!(matches!(error, Error::Cancelled), "{error:?}");
            assert_eq!((archive.synced(1), archive.synced(2)), (!refused, true));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_logout_does_not_fail_a_complete_pass() {
        for (goodbye, limited) in [(|| Reply::stall("")) as fn() -> Reply, || Reply::close("")].into_iter().zip([true, false]) {
            let (server, archive) = (three_folders(), TestArchive::default());
            server.script(move |_, command| (command.text == "LOGOUT").then(goodbye));
            let started = tokio::time::Instant::now();

            pass(&server, &archive).await.unwrap();

            assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (true, true, true));
            let limit = archive.context().limits.goodbye;
            assert_eq!(started.elapsed() >= limit, limited);
            assert!(started.elapsed() < limit * 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_a_parked_idle_says_goodbye() {
        let (server, archive) = (three_folders(), TestArchive::default());
        let context = archive.context();
        cancel_when_idle(&context.cancel);

        let commands = cancelled_pass(true, &server, &context, || server.connect()).await;

        assert_eq!(commands[commands.len() - 3..], ["IDLE", "DONE", "LOGOUT"]);
    }

    /// Otherwise it would count as a failure. Repeated, since without a rule
    /// either could win.
    #[tokio::test(start_paused = true)]
    async fn cancelling_wins_over_a_parked_idle_that_breaks_at_the_same_moment() {
        for _ in 0..20 {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();
            let cancel = context.cancel.clone();
            server.script(move |_, command| {
                (command.text == "IDLE").then(|| {
                    let cancel = cancel.clone();
                    tokio::spawn(async move {
                        sleep(Duration::from_secs(1)).await;
                        cancel.cancel();
                    });
                    // Two pieces of 20 bytes. The second can't be read.
                    Reply::stall("+ idling..........\r\n* 1 FETCH (x\r\n* OK\r\n").in_pieces(20, Duration::from_secs(1))
                })
            });

            cancelled_pass(true, &server, &context, || server.connect()).await;
        }
    }

    /// Entering IDLE, and leaving it for new mail.
    #[tokio::test]
    async fn cancelling_ends_a_stalled_change_to_or_from_idle() {
        for stalled in ["IDLE", "DONE"] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();
            let mut stall = stall_on(stalled, &context.cancel);
            server.script(move |folders, command| {
                let new_mail = || (command.text == "IDLE").then(|| Reply::stall("+ idling\r\n* 6 EXISTS\r\n"));
                stall(folders, command).or_else(new_mail)
            });

            let commands = cancelled_pass(true, &server, &context, || server.connect()).await;

            assert_eq!(commands.last().unwrap(), stalled);
        }
    }

    /// The server doesn't answer the goodbye, or hangs up on it.
    #[tokio::test(start_paused = true)]
    async fn a_goodbye_is_limited_and_cannot_fail() {
        for (command, close) in [("DONE", false), ("LOGOUT", false), ("DONE", true), ("LOGOUT", true)] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();
            cancel_when_idle(&context.cancel);
            server.script(move |_, received| (received.text == command).then(|| if close { Reply::close("") } else { Reply::stall("") }));

            let commands = cancelled_pass(true, &server, &context, || server.connect()).await;

            assert_eq!(commands.last().unwrap(), command);
        }
    }

    // --- Silence ---

    /// The first IDLE ends with news after 25 minutes, and the second without
    /// any after 29.
    #[tokio::test(start_paused = true)]
    async fn a_parked_idle_outlasts_the_limit() {
        let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
        let mut idles = 0;
        server.script(move |folders, command| {
            idles += u32::from(command.text == "IDLE");
            match (command.text.as_str(), idles) {
                ("IDLE", 1) => {
                    folders.get_mut("Archive").unwrap().insert(6);
                    // Both lines have 12 bytes.
                    Some(Reply::stall("+ idling 1\r\n* 6 EXISTS\r\n").in_pieces(12, Duration::from_mins(25)))
                }
                ("IDLE", 3) => Some(Reply::close("")),
                _ => None,
            }
        });
        let mut task = Task::new(true, &server, &archive, &["Archive"]);
        let started = Instant::now();

        in_paused_time(task.pass_without_limit()).await;

        assert_eq!(started.elapsed().as_secs(), (25 + 29) * 60);
        assert_eq!(archive.stored_log(), uids(1..=6));
        let commands = server.take_commands();
        let commands: Vec<_> = commands.iter().map(|command| command.split(' ').next().unwrap()).collect();
        assert_eq!(
            commands,
            ["SELECT", "UID", "UID", "IDLE", "DONE", "SELECT", "UID", "UID", "IDLE", "DONE", "SELECT", "IDLE"]
        );
    }

    /// The clock is on while the server hasn't agreed yet, and again from
    /// `DONE`. async-imap goes on waiting after a `NO`.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_change_to_or_from_idle_times_out() {
        for (command, answer, step) in [
            ("IDLE", (|| Reply::stall("")) as fn() -> Reply, "init"),
            ("IDLE", || Reply::tagged("", "NO not now"), "init"),
            ("DONE", || Reply::stall(""), "done"),
        ] {
            let (server, archive) = (three_folders(), TestArchive::default());
            server.script(move |_, received| {
                let new_mail = || (received.text == "IDLE").then(|| Reply::stall("+ idling\r\n* 6 EXISTS\r\n"));
                (received.text == command).then(answer).or_else(new_mail)
            });
            let mut task = Task::new(true, &server, &archive, &["Archive"]);
            let started = Instant::now();

            let wait = in_paused_time(task.pass_without_limit()).await;

            assert_eq!((wait.as_secs(), started.elapsed().as_secs()), (5, 60));
            assert_eq!(server.take_commands().last().unwrap(), command);
            let status = account_status(std::slice::from_ref(&task.context.status)).await;
            let error = format!("Infrastructure error: IMAP IDLE {step} failed: mail.example.com:993 sent nothing for 60 seconds");
            assert_eq!(status.last_error, Some(error));
        }
    }

    /// What the server sent may be somebody's mail.
    #[tokio::test]
    async fn an_idle_that_fails_says_why_without_the_servers_answer() {
        const UNREADABLE: &str = "* 1 FETCH (secret\r\n";
        const NOT_READ: &str = "the server sent an answer that couldn't be read";
        for (command, answer, problem) in [
            (
                "IDLE",
                (|| Reply::tagged(UNREADABLE, "OK")) as fn() -> Reply,
                format!("init failed: {NOT_READ}"),
            ),
            (
                "IDLE",
                || Reply::tagged(format!("+ idling\r\n{UNREADABLE}"), "OK"),
                format!("wait failed: {NOT_READ}"),
            ),
            ("DONE", || Reply::tagged(UNREADABLE, "OK"), format!("done failed: {NOT_READ}")),
            (
                "IDLE",
                || Reply::tagged("", "BAD throttled"),
                "init failed: the server refused: throttled".into(),
            ),
            ("IDLE", || Reply::close(""), "init failed: the connection closed".into()),
        ] {
            let (server, archive) = (three_folders(), TestArchive::default());
            server.script(move |_, received| {
                let new_mail = || (received.text == "IDLE").then(|| Reply::stall("+ idling\r\n* 6 EXISTS\r\n"));
                (received.text == command).then(answer).or_else(new_mail)
            });
            let mut task = Task::new(true, &server, &archive, &["Archive"]);

            task.pass().await;

            let status = account_status(std::slice::from_ref(&task.context.status)).await;
            assert_eq!(status.last_error, Some(format!("Infrastructure error: IMAP IDLE {problem}")));
        }
    }

    /// Signing in works each time, which must not hide the error.
    #[tokio::test(start_paused = true)]
    async fn an_account_whose_server_goes_silent_keeps_its_error() {
        for idle in [false, true] {
            let (server, archive) = (three_folders(), TestArchive::default());
            server.script(|_, command| command.text.starts_with("UID SEARCH").then(|| Reply::stall("")));
            let mut task = Task::new(idle, &server, &archive, &["Archive"]);
            let status = task.context.status.clone();

            for (n, delay) in (1..).zip([5, 10, 20, 40, 80, 160, 300]) {
                let during = async {
                    sleep(Duration::from_secs(30)).await;
                    account_status(std::slice::from_ref(&status)).await.state
                };
                let (wait, during) = in_paused_time(async { tokio::join!(task.pass_without_limit(), during) }).await;

                assert_eq!(wait.as_secs(), delay);
                assert_eq!(during, if n > 5 { SyncState::Error } else { SyncState::Syncing }, "attempt {n}");
                let after = account_status(std::slice::from_ref(&status)).await;
                assert_eq!(after.state == SyncState::Error, n >= 5, "attempt {n}");
                assert_eq!(
                    after.last_error.unwrap(),
                    "Infrastructure error: UID SEARCH for \"Archive\" failed: mail.example.com:993 sent nothing for 60 seconds"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_folder_does_not_stop_the_others() {
        let (server, archive) = (three_folders(), TestArchive::default());
        server.script(|_, command| (command.folder == "Archive").then(|| Reply::stall("")));
        let mut task = Task::new(false, &server, &archive, &["Archive", "Drafts", "Sent"]);

        in_paused_time(task.pass_without_limit()).await;

        assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (false, true, true));
        assert_eq!(server.connections(), 2);
    }

    // --- Crashing ---

    const CRASHED: &str = "Infrastructure error: the sync crashed and will be tried again";

    /// async-imap can't cope with a `BAD` without a text here.
    #[tokio::test]
    async fn a_crash_on_the_answer_to_idle_does_not_stop_the_mail() {
        let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
        server.script(|folders, command| {
            deliver(folders, command, "Archive");
            (command.text == "IDLE").then(|| Reply::tagged("", "BAD"))
        });
        let mut task = Task::new(true, &server, &archive, &["Archive"]);
        let (logs, _guard) = Logs::capture();

        for n in 1..=3 {
            // Each sync before it was complete.
            assert_eq!(task.pass().await, (5, SyncState::Idle));

            let status = account_status(std::slice::from_ref(&task.context.status)).await;
            assert_eq!(status.last_error.as_deref(), Some(CRASHED));
            assert_eq!(archive.stored_log(), uids(1..=5 + u32::try_from(n).unwrap()));
            assert_eq!(server.connections(), n, "the connection isn't used again");
            assert_eq!(logs.with("ERROR").len(), n);
        }
        // The text is always the same, so it can't contain anything secret.
        assert!(logs.with("ERROR")[0].contains("called `Option::unwrap()` on a `None` value"));
    }

    #[tokio::test]
    async fn a_task_that_crashes_reports_an_error_and_recovers() {
        for idle in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
            server.script(|_, command| (command.text == "IDLE").then(|| Reply::close("")));
            archive.panic_on(Some(3));
            let mut task = Task::new(idle, &server, &archive, &["Archive"]);
            let (logs, _guard) = Logs::capture();

            task.assert_stuck().await;

            let status = account_status(std::slice::from_ref(&task.context.status)).await;
            assert_eq!(status.last_error.as_deref(), Some(CRASHED));
            assert_eq!((archive.position(1), server.connections()), (0, 9));
            assert_eq!(archive.unreadable(), []);
            assert_eq!(logs.with("ERROR").len(), 9);
            assert_eq!(logs.with(PANIC_TEXT), [] as [String; 0]);

            archive.panic_on(None);
            let (_, state) = task.pass().await;

            assert_eq!(state, SyncState::Idle);
            assert_eq!((archive.stored(1), archive.position(1)), (uids(1..=5), 5));
        }
    }

    /// It is no crash of the sync, and the other folders get a new connection.
    #[tokio::test]
    async fn a_message_that_crashes_the_parser_does_not_stop_the_other_folders() {
        for place in [NilDate::BeforeBody, NilDate::AfterBody] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let mut broken = nil_dates([3], place);
            server.script(move |folders, command| if command.folder == "Archive" { broken(folders, command) } else { None });
            let mut task = Task::new(false, &server, &archive, &["Archive", "Drafts", "Sent"]);
            let (logs, _guard) = Logs::capture();

            task.pass().await;

            assert_eq!((archive.synced(1), archive.synced(2), archive.synced(3)), (false, true, true));
            assert_eq!((archive.position(1), server.connections()), (2, 2));
            let status = account_status(std::slice::from_ref(&task.context.status)).await;
            assert_eq!(
                status.last_error.as_deref(),
                Some("Infrastructure error: UID FETCH 1:5 for \"Archive\" failed: the server sent an answer that couldn't be read")
            );
            assert_eq!(logs.with("ERROR"), [] as [String; 0]);
            assert_eq!(logs.with("unwrap"), [] as [String; 0], "the panic's text isn't logged");

            for _ in 0..3 {
                task.pass().await;
            }

            assert_eq!((archive.stored(1), archive.unreadable_uids()), (vec![1, 2, 4, 5], vec![3]));
            assert!(archive.synced(1));
        }
    }

    /// Crashes the parser on each command of a pass in turn, up to those that
    /// aren't checked.
    #[tokio::test(start_paused = true)]
    async fn a_connection_is_not_used_after_an_answer_that_crashes_the_parser() {
        const UNCHECKED: [&str; 2] = ["IDLE", "LOGOUT"];
        // With new, due and skipped mail, or a folder that is refused.
        const ALL: [&str; 13] = [
            "SELECT \"Archive\"",
            "UID SEARCH UID 3:5",
            "UID FETCH 3:5",
            "UID SEARCH UID 4:4",
            "UID FETCH 4",
            "UID FETCH 4",
            "UID SEARCH UID 4:4",
            "UID SEARCH UID 1:2",
            "UID FETCH 5",
            "UID FETCH 1",
            "UID SEARCH UID 1:5",
            "UID FETCH 2",
            // IDLE syncs once more after the check for skipped mail.
            "SELECT \"Archive\"",
        ];
        for (idle, refused_folder, expected) in [
            (false, false, &ALL[..12]),
            (true, false, &ALL[..]),
            (false, true, &["SELECT \"Archive\"", "LIST \"\" *"]),
            (true, true, &["SELECT \"Archive\"", "LIST \"\" *"]),
        ] {
            let mut crashed = vec![];
            for n in 0.. {
                let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
                archive.set_position(1, 1, 2);
                archive.set_needs_check(1);
                archive.add_unreadable(1, 1, 1, Utc::now() - chrono::Duration::hours(2)).await;
                let received = Arc::new(std::sync::Mutex::new(vec![]));
                let log = received.clone();
                server.script(move |folders, command| {
                    let mut log = log.lock().unwrap();
                    log.push(command.text.clone());
                    if UNCHECKED.contains(&command.text.as_str()) {
                        return Some(Reply::close(""));
                    }
                    if log.len() == n + 1 {
                        return Some(Reply::tagged(CRASHES_PARSER, "OK"));
                    }
                    if refused_folder && command.text.starts_with("SELECT") {
                        return Some(Reply::tagged("", REFUSED));
                    }
                    let refused = command.is_fetch() && command.uids.contains(&4);
                    refused.then(|| Reply::tagged(command.messages_except(folders, 4..=4), REFUSED))
                });

                Task::new(idle, &server, &archive, &["Archive"]).pass().await;
                // Time moves on once the server has read everything.
                sleep(Duration::from_millis(1)).await;

                let received = received.lock().unwrap();
                if received.len() <= n || UNCHECKED.contains(&received[n].as_str()) {
                    break;
                }
                assert_eq!(received.len(), n + 1, "idle {idle}: {received:?}");
                assert_eq!(server.connections(), 1);
                crashed.push(received[n].split(" (").next().unwrap().to_string());
            }
            assert_eq!(crashed, expected, "idle {idle}");
        }
    }

    /// Otherwise it would count as a failure.
    #[tokio::test]
    async fn cancelling_wins_over_a_crash_at_the_same_moment() {
        for idle in [false, true] {
            let (server, archive) = (three_folders(), TestArchive::default());
            let context = archive.context();

            let connect = || async {
                context.cancel.cancel();
                panic!("simulated")
            };
            cancelled_pass(idle, &server, &context, connect).await;
        }
    }

    // --- Mail that arrives during the check for skipped mail ---

    /// It would otherwise wait until something else ends the IDLE.
    #[tokio::test]
    async fn a_finished_check_is_followed_by_one_more_sync_before_idle() {
        let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
        archive.set_position(1, 1, 5);
        archive.set_needs_check(1);
        server.script(|folders, command| {
            if command.text == "UID SEARCH UID 1:5" {
                folders.get_mut("Archive").unwrap().insert(6);
            }
            (command.text == "IDLE").then(|| Reply::close(""))
        });

        Task::new(true, &server, &archive, &["Archive"]).pass().await;

        assert!(!archive.needs_check(1));
        assert_eq!(archive.stored(1), uids(1..=6));
        let commands = server.take_commands();
        assert_eq!(commands.iter().filter(|command| command.starts_with("SELECT")).count(), 2);
        assert_eq!(commands.last().unwrap(), "IDLE");
    }

    /// A server that always warns would never get to IDLE.
    #[tokio::test]
    async fn an_unfinished_check_is_not_followed_by_another_sync() {
        let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
        archive.set_position(1, 1, 5);
        archive.set_needs_check(1);
        server.script(|_, command| match command.text.as_str() {
            "UID SEARCH UID 1:5" => Some(Reply::tagged("* NO index damaged\r\n* SEARCH\r\n", "OK")),
            "IDLE" => Some(Reply::close("")),
            _ => None,
        });

        Task::new(true, &server, &archive, &["Archive"]).pass().await;

        assert!(archive.needs_check(1));
        assert_eq!(server.take_commands(), ["SELECT \"Archive\"", "UID SEARCH UID 1:5", "IDLE"]);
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
            let wait = in_time(self.pass_without_limit()).await;
            let status = account_status(std::slice::from_ref(&self.context.status)).await;
            (wait.as_secs(), status.state)
        }

        /// Returns how long the task would wait. Can hang.
        async fn pass_without_limit(&mut self) -> Duration {
            let connect = || self.server.connect();
            let (context, memory, retries) = (&self.context, &mut self.memory, &mut self.retries);
            let wait = if self.idle {
                idle_pass(connect, context, &self.folders[0], memory, retries).await
            } else {
                poll_pass(connect, context, &self.folders, POLL_INTERVAL, memory, retries).await
            };
            wait.unwrap()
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

    /// The server accepts connections and then says nothing.
    #[tokio::test]
    async fn a_connection_that_times_out_is_an_ordinary_failure() {
        for idle in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = ImapServerConfig {
                host: "127.0.0.1".into(),
                port,
                tls: TlsMode::Tls,
            };
            let creds = ImapCredentials {
                username: "alice".into(),
                password: SecretString::from("pw"),
            };
            let mut context = TestArchive::default().context();
            context.limits.connect = Duration::from_millis(20);
            let folders = [folder(1, "Archive")];
            let (mut memory, mut retries) = (SyncMemory::default(), Retries::default());

            for (n, delay) in (1..).zip([5, 10, 20, 40, 80, 160]) {
                let connect = || connect_and_login(&server, &creds, any_server_config(), context.limits);
                let wait = if idle {
                    in_time(Box::pin(idle_pass(connect, &context, &folders[0], &mut memory, &mut retries))).await
                } else {
                    in_time(Box::pin(poll_pass(connect, &context, &folders, POLL_INTERVAL, &mut memory, &mut retries))).await
                };

                assert_eq!(wait, Some(Duration::from_secs(delay)));
                let status = account_status(std::slice::from_ref(&context.status)).await;
                assert_eq!(status.state == SyncState::Error, n >= 5, "idle {idle}, failure {n}");
                let error = status.last_error.unwrap();
                assert!(error.contains(&format!("127.0.0.1:{port} timed out after")), "{error}");
            }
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

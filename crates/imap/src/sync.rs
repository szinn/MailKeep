//! Per-account sync task machinery.
//!
//! Two long-lived tasks run per account, each on its own connection:
//! - `poll_task` (connection #2) re-SELECTs and syncs each non-idle folder
//!   every `poll_interval`.
//! - `idle_task` (connection #1) owns the single `idle_enabled` folder: it
//!   catch-up fetches, then parks in IMAP IDLE, waking on EXISTS/timeout to
//!   re-fetch and re-enter IDLE.
//!
//! Both share `sync_folder` (see `folder_sync`) and the `backoff_delay`
//! exponential-backoff reconnect: retry forever, set `SyncState::Error` after
//! [`FAILURE_ERROR_THRESHOLD`] consecutive failures, reset on success.
//! Cancellation breaks both promptly (IDLE sends DONE then logs out).

use std::{sync::Arc, time::Duration};

use async_imap::Session;
use chrono::Utc;
use mk_core::{
    Error,
    account::AccountId,
    folder::FolderService,
    imap::{FolderConfig, ImapCredentials, ImapServerConfig, SyncState, SyncStatus},
    ingest::IngestService,
    message::MessageService,
    unreadable::UnreadableMessageService,
};
use rustls::ClientConfig;
use tokio::{sync::Mutex, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::{
    commands::Transport,
    connect::connect_and_login,
    folder_sync::{ConnectionState, SyncContext, SyncMemory, sync_folder},
};

/// Live handle for one tracked account's background work. To stop it cleanly,
/// `cancel` and drain `tasks` (see `ImapAdapter::stop_account`). Dropping it
/// aborts the tasks instead, which the account cleanup job relies on when a
/// stop takes too long.
pub(crate) struct AccountHandle {
    pub cancel: CancellationToken,
    pub tasks: JoinSet<()>,
    pub status: Arc<Mutex<SyncStatus>>,
}

/// The status a freshly-started account begins life in (mid-connect).
pub(crate) fn initial_status() -> SyncStatus {
    SyncStatus {
        state: SyncState::Connecting,
        last_sync_started_at: None,
        last_sync_finished_at: None,
        last_error: None,
        messages_ingested_session: 0,
    }
}

/// The status reported for an account that is not tracked / not running.
pub(crate) fn not_running_status() -> SyncStatus {
    SyncStatus {
        state: SyncState::NotRunning,
        last_sync_started_at: None,
        last_sync_finished_at: None,
        last_error: None,
        messages_ingested_session: 0,
    }
}

/// Number of consecutive failures after which a task reports
/// `SyncState::Error`. Retries continue regardless; this only surfaces
/// sustained trouble to the status reconciliation tick (and, via it, to
/// `AccountStatus`).
const FAILURE_ERROR_THRESHOLD: u32 = 5;

/// Exponential-backoff delay for the n-th consecutive failure:
/// `min(5s · 2^(n-1), 300s)`. `n` is 1-based (the first failure waits 5s).
/// This 1-based curve is intentional and gentler than the spec's `5s ·
/// 2^attempt` (first retry 5s, not 10s) — do not "correct" it back to a 0-based
/// exponent. A success resets the counter; both the poll and IDLE tasks use
/// this.
fn backoff_delay(consecutive_failures: u32) -> Duration {
    // Exponent is (failures - 1); guard the n == 0 case (no failure yet → 5s).
    let exponent = consecutive_failures.saturating_sub(1).min(6);
    let secs = 5u64.saturating_mul(1u64 << exponent);
    Duration::from_secs(secs.min(300))
}

/// Poll-sync an account's folders on its own connection.
///
/// Runs an initial pass immediately, then loops: a pass over each polled folder
/// ([`sync_all`]) followed by a cancellation-aware wait before the next. On a
/// successful pass it waits `poll_interval`; if connecting or any folder failed
/// it waits `backoff_delay(consecutive_failures)` and reconnects, retrying
/// forever. After [`FAILURE_ERROR_THRESHOLD`] consecutive failures the status
/// is set to `Error`; a successful pass resets the counter and restores
/// `Idle`. The decrypted credentials live in `creds` and are dropped when this
/// future ends.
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
    status: Arc<Mutex<SyncStatus>>,
    cancel: CancellationToken,
) {
    if folders_cfg.is_empty() {
        return;
    }

    let context = SyncContext {
        account_id,
        account_label: account_label.clone(),
        ingest,
        folders,
        messages,
        unreadable,
        clock: Arc::new(Utc::now),
        status: status.clone(),
    };
    let mut memory = SyncMemory::default();
    let mut failures: u32 = 0;

    loop {
        {
            let mut s = status.lock().await;
            s.state = SyncState::Connecting;
            s.last_sync_started_at = Some(Utc::now());
        };

        let connect = || connect_and_login(&server, &creds, tls.clone());
        let pass = sync_all(connect, &context, &folders_cfg, &mut memory, &cancel).await;

        let wait = match pass {
            Ok(()) => {
                // Success resets the failure counter and restores Idle.
                failures = 0;
                let mut s = status.lock().await;
                s.state = SyncState::Idle;
                s.last_sync_finished_at = Some(Utc::now());
                poll_interval
            }
            Err(e) => {
                failures = failures.saturating_add(1);
                tracing::warn!(account = %account_label, failures, error = %e, "poll pass failed");
                {
                    let mut s = status.lock().await;
                    if failures >= FAILURE_ERROR_THRESHOLD {
                        s.state = SyncState::Error;
                    }
                    s.last_error = Some(e.to_string());
                };
                backoff_delay(failures)
            }
        };

        // Cancellation-aware wait before the next pass.
        tokio::select! {
            () = cancel.cancelled() => break,
            () = tokio::time::sleep(wait) => {}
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
/// Connects, SELECTs the folder (re-checking UIDVALIDITY through
/// [`sync_folder`]), fetches everything `> last_uid`, then enters IMAP IDLE.
/// IDLE wakes on an `EXISTS`/`* ...` server notification or the 29-minute
/// timeout; either way the loop re-SELECTs and fetches new mail, then re-enters
/// IDLE. Cancellation while parked in IDLE breaks out cleanly: it sends `DONE`
/// (recovering the session), logs out, and returns.
///
/// Connection/protocol failures reconnect with the shared exponential backoff
/// ([`backoff_delay`]); after [`FAILURE_ERROR_THRESHOLD`] consecutive failures
/// the status is set to `Error` (retries continue), and a successful reconnect
/// resets the counter. The decrypted credentials in `creds` drop when this
/// future ends.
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
    status: Arc<Mutex<SyncStatus>>,
    cancel: CancellationToken,
) {
    // Longest a single IDLE may sit before we DONE and re-issue it. RFC 2177
    // advises ≤29 minutes to avoid being logged off by inactivity timeouts.
    const IDLE_TIMEOUT: Duration = Duration::from_mins(29);

    let context = SyncContext {
        account_id,
        account_label: account_label.clone(),
        ingest,
        folders,
        messages,
        unreadable,
        clock: Arc::new(Utc::now),
        status: status.clone(),
    };
    let mut memory = SyncMemory::default();
    let mut failures: u32 = 0;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        {
            let mut s = status.lock().await;
            s.state = SyncState::Connecting;
            s.last_sync_started_at = Some(Utc::now());
        };

        // One connection's lifetime: connect, then loop fetch→IDLE→fetch until
        // cancelled or a reconnect is needed. `Err` counts as a failure and
        // forces a backoff + reconnect.
        let outcome: Result<IdleEnd, Error> = async {
            let mut session = connect_and_login(&server, &creds, tls.clone()).await?;
            // Local cursor, kept accurate across re-SELECTs from sync_folder's
            // returned (high_uid, uidvalidity).
            let mut cur = folder.clone();

            loop {
                if cancel.is_cancelled() {
                    let _ = session.logout().await;
                    return Ok(IdleEnd::Cancelled);
                }

                let synced = sync_folder(&mut session, &context, &cur, &mut memory).await.map_err(|failure| failure.error)?;
                cur.last_uid = synced.position;
                cur.uidvalidity = Some(synced.uidvalidity);

                // A fetch pass succeeded: reset failures and report Idle while
                // parked in IDLE.
                failures = 0;
                {
                    let mut s = status.lock().await;
                    s.state = SyncState::Idle;
                    s.last_sync_finished_at = Some(Utc::now());
                };

                if synced.connection != ConnectionState::Ready {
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
                                return Err(Error::Infrastructure(format!("IMAP IDLE wait failed: {e}")));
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
        .await;

        match outcome {
            Ok(IdleEnd::Cancelled) => break,
            Ok(IdleEnd::ConnectionUsedUp) => {
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(backoff_delay(0)) => {}
                }
            }
            Err(e) => {
                failures = failures.saturating_add(1);
                tracing::warn!(account = %account_label, failures, folder = %folder.path, error = %e, "IDLE connection failed");
                {
                    let mut s = status.lock().await;
                    if failures >= FAILURE_ERROR_THRESHOLD {
                        s.state = SyncState::Error;
                    }
                    s.last_error = Some(e.to_string());
                };
                tokio::select! {
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(backoff_delay(failures)) => {}
                }
            }
        }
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
) -> Result<(), Error>
where
    T: Transport,
    C: Fn() -> F + Send + Sync,
    F: Future<Output = Result<Session<T>, Error>> + Send,
{
    let account = context.account_label.as_str();
    let mut session = Some(connect().await?);
    let mut first_error = None;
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
                    // Gone from the server: nothing is wrong with the account.
                    Error::FolderNotFound(path) => {
                        tracing::warn!(account, folder = %path, "folder no longer exists on server; skipping");
                    }
                    e => {
                        tracing::warn!(account, folder = %folder.path, error = %e, "folder sync failed");
                        first_error.get_or_insert(e);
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
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_server::{Reply, TestArchive, TestServer, folder, in_time};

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
        let folders = [folder(1, "Archive", 0), folder(2, "Drafts", 0), folder(3, "Sent", 0)];
        let context = archive.context();
        let (mut memory, cancel) = (SyncMemory::default(), CancellationToken::new());
        in_time(sync_all(|| server.connect(), &context, &folders, &mut memory, &cancel)).await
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
}

//! Syncing one folder: which messages to fetch, and how far the saved position
//! may move.

use std::{
    collections::{BTreeSet, HashMap},
    ops::RangeInclusive,
    sync::Arc,
};

use async_imap::{
    Session,
    imap_proto::{MailboxListData, NameAttribute},
};
use chrono::Utc;
use mk_core::{
    Error,
    account::AccountId,
    folder::{FolderId, FolderService},
    imap::{FolderConfig, SyncState, SyncStatus},
    ingest::{IngestRequest, IngestService},
    message::MessageService,
};
use tokio::sync::Mutex;

use crate::commands::{self, CommandError, Transport};

/// Most messages fetched, and then saved, together.
const FETCH_BATCH: usize = 200;

/// What a sync needs besides a connection and a folder.
pub(crate) struct SyncContext {
    pub account_id: AccountId,
    /// For log lines.
    pub account_label: String,
    pub ingest: Arc<dyn IngestService>,
    pub folders: Arc<dyn FolderService>,
    pub messages: Arc<dyn MessageService>,
    pub status: Arc<Mutex<SyncStatus>>,
}

/// The UIDs of each folder's last batch that the connection closed on. They are
/// fetched one at a time from then on, so that one unreadable message can't
/// keep the rest of its batch from arriving. Kept in memory by each sync task,
/// by folder and UIDVALIDITY, since UIDs mean nothing under another one.
#[derive(Debug, Default)]
pub(crate) struct OneAtATime(HashMap<(FolderId, u32), RangeInclusive<u32>>);

impl OneAtATime {
    fn contains(&self, folder_id: FolderId, uidvalidity: u32, uid: u32) -> bool {
        self.0.get(&(folder_id, uidvalidity)).is_some_and(|uids| uids.contains(&uid))
    }
}

/// What a failed folder left the connection in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectionState {
    /// Ready for the next command.
    Ready,
    /// Working, but with answers still unread.
    Unread,
    Closed,
}

/// Why a folder's pass failed. Its position was saved as far as was safe.
#[derive(Debug)]
pub(crate) struct SyncFailure {
    pub error: Error,
    pub connection: ConnectionState,
}

/// A failure of our own, between commands.
impl From<Error> for SyncFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            connection: ConnectionState::Ready,
        }
    }
}

impl SyncFailure {
    /// Only a real refusal is called one, so that a lost connection isn't
    /// blamed on the server.
    fn from_command(path: &str, command: &str, error: &CommandError) -> Self {
        let text = match error {
            CommandError::Refused(_) | CommandError::HungUp(_) => format!("the server refused to send mail from \"{path}\": {error}"),
            CommandError::Disconnected(_) | CommandError::Failed(_) => format!("{command} for \"{path}\" failed: {error}"),
        };
        Self {
            error: Error::Infrastructure(text),
            connection: connection_after(error),
        }
    }
}

fn connection_after(error: &CommandError) -> ConnectionState {
    match error {
        CommandError::Refused(_) | CommandError::Failed(_) => ConnectionState::Ready,
        CommandError::HungUp(_) | CommandError::Disconnected(_) => ConnectionState::Closed,
    }
}

/// SELECT a folder, check UIDVALIDITY, list the UIDs above `last_uid`, then
/// fetch and store them in batches, saving the position after each. Returns the
/// new position together with the server's current UIDVALIDITY, so a caller
/// (the IDLE loop) can keep an accurate cursor across re-SELECTs.
///
/// The saved position never passes a message that wasn't stored or confirmed
/// gone (see [`position_after`]). `last_synced_at` is updated only when
/// everything listed is accounted for.
pub(crate) async fn sync_folder<T: Transport>(
    session: &mut Session<T>,
    context: &SyncContext,
    folder: &FolderConfig,
    one_at_a_time: &mut OneAtATime,
) -> Result<(u32, u32), SyncFailure> {
    let account = context.account_label.as_str();
    let selected = match commands::select(session, &folder.path).await {
        Ok(selected) => selected,
        Err(refusal @ CommandError::Refused(_)) => return Err(refused_select(session, &folder.path, &refusal).await),
        Err(e) => return Err(SyncFailure::from_command(&folder.path, "SELECT", &e)),
    };
    let uidvalidity = selected
        .uidvalidity
        .ok_or_else(|| Error::Infrastructure(format!("server returned no UIDVALIDITY for {}", folder.path)))?;

    // UIDVALIDITY rollover: if the server's value changed, the old UIDs are
    // meaningless. `handle_uidvalidity_change` resets the cursor and drops the
    // stale message locations; restart this pass from UID 1.
    let mut position = folder.last_uid;
    if let Some(known) = folder.uidvalidity
        && known != uidvalidity
    {
        handle_uidvalidity_change(folder.id, uidvalidity, &context.folders, &context.messages).await?;
        position = 0;
    }
    let start = position;

    context.status.lock().await.state = SyncState::Syncing;

    // Nothing above `uidnext - 1` exists yet. Without UIDNEXT, list to the end.
    let first = position.saturating_add(1);
    let last = selected.uidnext.map(|next| next.saturating_sub(1));
    let listed: Vec<u32> = if last.is_some_and(|last| last < first) {
        vec![]
    } else {
        let found = commands::uid_search(session, first, last)
            .await
            .map_err(|e| SyncFailure::from_command(&folder.path, "UID SEARCH", &e))?;
        if let Some(doubt) = found.doubt {
            // Not an error: a server may warn about anything, and if nothing
            // was found, the position doesn't move.
            tracing::warn!(account, folder = %folder.path, doubt, "the search for new messages may be incomplete");
        }
        found.uids.into_iter().collect()
    };

    let mut stored = 0;
    let mut rest = listed.as_slice();
    while let Some(next) = rest.first() {
        // A batch is either all fetched together or all one at a time.
        let alone = one_at_a_time.contains(folder.id, uidvalidity, *next);
        let size = rest
            .iter()
            .take(FETCH_BATCH)
            .take_while(|uid| one_at_a_time.contains(folder.id, uidvalidity, **uid) == alone)
            .count();
        let (uids, later) = rest.split_at(size);
        rest = later;

        let mut batch = Batch {
            context,
            folder,
            uidvalidity,
            uids,
            accounted: BTreeSet::new(),
            stored: 0,
        };
        let result = batch.fetch(session, alone).await;
        stored += batch.stored;

        // Save what is safe even if the batch failed.
        let reached = position_after(position, uids, &batch.accounted);
        let saved = if reached > position {
            context.folders.record_sync_progress(folder.id, uidvalidity, reached, None).await
        } else {
            Ok(())
        };
        if let Err(failure) = result {
            if let Err(e) = saved {
                tracing::warn!(account, folder = %folder.path, error = %e, "could not save the sync position");
            }
            if failure.connection == ConnectionState::Closed {
                one_at_a_time.0.insert((folder.id, uidvalidity), uids[0]..=uids[size - 1]);
            }
            return Err(failure);
        }
        saved?;
        position = reached;
    }

    // The pass is complete, even if it found nothing new: `last_synced_at` says
    // when the folder was last known to be current, not when mail last arrived.
    context.folders.record_sync_progress(folder.id, uidvalidity, position, Some(Utc::now())).await?;
    if stored == 0 {
        tracing::debug!(account, folder = %folder.path, last_uid = position, "folder sync: no new messages");
    } else {
        tracing::info!(
            account,
            folder = %folder.path,
            new = stored,
            last_uid_from = start,
            last_uid_to = position,
            "folder sync: new messages"
        );
    }
    Ok((position, uidvalidity))
}

/// The position that is safe to save after a batch: the highest of its UIDs
/// that is accounted for along with every one below it. `uids` is ascending.
///
/// This is the only place that decides how far the position moves.
fn position_after(position: u32, uids: &[u32], accounted: &BTreeSet<u32>) -> u32 {
    uids.iter().take_while(|uid| accounted.contains(uid)).last().copied().unwrap_or(position)
}

/// Messages listed by the server that are fetched and saved together.
struct Batch<'a> {
    context: &'a SyncContext,
    folder: &'a FolderConfig,
    uidvalidity: u32,
    /// Ascending.
    uids: &'a [u32],
    /// The UIDs the position may move past: stored, or confirmed gone from the
    /// server.
    accounted: BTreeSet<u32>,
    stored: u32,
}

impl Batch<'_> {
    /// Accounts for every message in the batch, or fails at the first that
    /// can't be. `alone` skips asking for them together.
    async fn fetch<T: Transport>(&mut self, session: &mut Session<T>, alone: bool) -> Result<(), SyncFailure> {
        if !alone {
            // The UIDs between those listed don't exist, so one range will do.
            let (first, last) = (self.uids[0], self.uids[self.uids.len() - 1]);
            if let Some(refusal) = self.store_range(session, first, last).await? {
                tracing::warn!(account = %self.context.account_label, folder = %self.folder.path, first, last, %refusal, "server refused a batch");
            }
            self.confirm_gone(session, &self.missing()).await?;
        }
        for uid in self.missing() {
            let refusal = self.store_range(session, uid, uid).await?;
            // It may have been deleted since it was listed.
            if !self.accounted.contains(&uid) {
                self.confirm_gone(session, &[uid]).await?;
            }
            if !self.accounted.contains(&uid) {
                let refusal = refusal.unwrap_or_else(|| CommandError::Refused(format!("message {uid} was left out")));
                return Err(SyncFailure::from_command(&self.folder.path, "UID FETCH", &refusal));
            }
        }
        Ok(())
    }

    fn missing(&self) -> Vec<u32> {
        self.uids.iter().copied().filter(|uid| !self.accounted.contains(uid)).collect()
    }

    /// Fetches a range and stores what arrives. Returns the server's refusal,
    /// if any, since some messages may have arrived before it.
    async fn store_range<T: Transport>(&mut self, session: &mut Session<T>, first: u32, last: u32) -> Result<Option<CommandError>, SyncFailure> {
        let failed = |e| SyncFailure::from_command(&self.folder.path, &format!("UID FETCH {first}:{last}"), &e);
        let mut messages = commands::uid_fetch(session, first, last).await.map_err(failed)?;
        loop {
            let message = match messages.next().await {
                Ok(Some(message)) => message,
                Ok(None) => return Ok(None),
                Err(refusal @ CommandError::Refused(_)) => return Ok(Some(refusal)),
                Err(e) => return Err(failed(e)),
            };
            let uid = message.uid;
            self.context
                .ingest
                .ingest_raw(IngestRequest {
                    account_id: self.context.account_id,
                    folder_id: self.folder.id,
                    uid,
                    uidvalidity: self.uidvalidity,
                    internal_date: message.internal_date,
                    flags: message.flags,
                    raw_bytes: message.body,
                })
                .await
                .map_err(|error| SyncFailure {
                    error,
                    connection: ConnectionState::Unread,
                })?;
            self.accounted.insert(uid);
            self.stored += 1;
            self.context.status.lock().await.messages_ingested_session += 1;
            tracing::debug!(account = %self.context.account_label, folder = %self.folder.path, uid, "ingested message");
        }
    }

    /// Accounts for those of `uids` that a new search no longer finds.
    async fn confirm_gone<T: Transport>(&mut self, session: &mut Session<T>, uids: &[u32]) -> Result<(), SyncFailure> {
        let (Some(first), Some(last)) = (uids.first(), uids.last()) else {
            return Ok(());
        };
        // Here "not found" lets the position move, so there must be no doubt
        // about it.
        let existing = commands::uid_search(session, *first, Some(*last))
            .await
            .and_then(|found| found.doubt.map_or(Ok(found.uids), |doubt| Err(CommandError::Failed(doubt))))
            .map_err(|e| SyncFailure::from_command(&self.folder.path, "UID SEARCH", &e))?;
        self.accounted.extend(uids.iter().filter(|uid| !existing.contains(uid)));
        Ok(())
    }
}

/// A folder that can't be selected is gone only if LIST doesn't show it as
/// selectable. Otherwise the server is refusing it, which must be reported.
async fn refused_select<T: Transport>(session: &mut Session<T>, path: &str, refusal: &CommandError) -> SyncFailure {
    let mut failure = SyncFailure::from_command(path, "SELECT", refusal);
    match commands::list(session).await {
        Ok(listed) if !listed.iter().any(|entry| is_selectable(entry, path)) => failure.error = Error::FolderNotFound(path.to_string()),
        Ok(_) => {}
        Err(e) => failure.connection = connection_after(&e),
    }
    failure
}

/// Whether a LIST entry shows `path` as a folder that can hold mail. Deleting a
/// folder that has subfolders usually leaves an entry that can't.
fn is_selectable(entry: &MailboxListData<'_>, path: &str) -> bool {
    // async-imap returns every spelling of INBOX in capitals.
    let same_name = entry.name == path || (entry.name == "INBOX" && path.eq_ignore_ascii_case("INBOX"));
    let only_a_name = entry.name_attributes.iter().any(|attribute| match attribute {
        NameAttribute::NoSelect => true,
        NameAttribute::Extension(name) => name.eq_ignore_ascii_case("\\NonExistent"),
        _ => false,
    });
    same_name && !only_a_name
}

/// UIDVALIDITY rollover handling: a safe-ordered cleanup invoked from every
/// SELECT path (poll and IDLE) whenever the server's UIDVALIDITY differs from
/// the one we last recorded for this folder.
///
/// **Ordering matters.** We reset the folder cursor *first*
/// (`record_sync_progress(.., new_uidvalidity, 0, None)`, without a time since
/// nothing is synced yet), then drop the now-stale message locations. If the
/// process crashes between the two steps,
/// `last_uid` is already `0`, so the next pass simply re-fetches everything
/// from UID 1 and re-upserts locations idempotently — no harm done. The reverse
/// order would be unsafe: a crash after deleting locations but before resetting
/// the cursor would leave `last_uid` high with the locations gone, so those
/// messages would be skipped on the next pass and the archive view would lose
/// their locations.
///
/// Only `message_locations` rows are dropped; the `Message`/attachment rows are
/// untouched, and re-ingest is idempotent. The end-to-end rollover behaviour is
/// proven by the greenmail tests in `integration-tests`.
async fn handle_uidvalidity_change(
    folder_id: FolderId,
    new_uidvalidity: u32,
    folders: &Arc<dyn FolderService>,
    messages: &Arc<dyn MessageService>,
) -> Result<(), Error> {
    // Safe order: reset the cursor first (a crash here just re-fetches all and
    // re-upserts locations idempotently), then drop the stale locations.
    folders.record_sync_progress(folder_id, new_uidvalidity, 0, None).await?;
    let dropped = messages.delete_locations_for_folder(folder_id).await?;
    tracing::info!(
        folder_id,
        new_uidvalidity,
        dropped,
        "UIDVALIDITY rollover: reset cursor, dropped stale locations"
    );
    Ok(())
}

/// The case table in MK-43's triage, plus the rules that follow from it.
/// Archive holds messages 1-400, fetched as 1-200 and 201-400.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_server::{Command, Folders, Reply, Saved, TestArchive, TestServer, TestSession, folder, in_time, message};

    const REFUSED: &str = "NO [UNAVAILABLE] refused";
    const REFUSED_ERROR: &str = "Infrastructure error: the server refused to send mail from \"Archive\": [UNAVAILABLE] refused";

    fn archive_server() -> TestServer {
        TestServer::new([("Archive", 1..=400)])
    }

    async fn sync_with(session: &mut TestSession, archive: &TestArchive, position: u32, one_at_a_time: &mut OneAtATime) -> Result<(u32, u32), SyncFailure> {
        let context = archive.context();
        let folder = folder(1, "Archive", position);
        in_time(sync_folder(session, &context, &folder, one_at_a_time)).await
    }

    /// Syncs on a new connection from the saved position.
    async fn sync(server: &TestServer, archive: &TestArchive, one_at_a_time: &mut OneAtATime) -> Result<(u32, u32), SyncFailure> {
        let mut session = server.connect().await.unwrap();
        sync_with(&mut session, archive, archive.position(1), one_at_a_time).await
    }

    fn uids(range: RangeInclusive<u32>) -> Vec<u32> {
        range.collect()
    }

    fn assert_complete(archive: &TestArchive) {
        assert_eq!(archive.stored(1), uids(1..=400));
        assert_eq!(archive.position(1), 400);
        assert!(archive.synced(1));
    }

    /// The pass failed with `error` and saved `position`, and the rest arrives
    /// after a restart once the server works again.
    async fn assert_stopped_at(server: &TestServer, archive: &TestArchive, failure: &SyncFailure, position: u32, error: &str) {
        assert_eq!(failure.error.to_string(), error);
        assert_eq!(archive.position(1), position);
        assert!(!archive.synced(1), "a failed pass must not count as synced");

        server.script(|_, _| None);
        sync(server, archive, &mut OneAtATime::default()).await.unwrap();
        assert_complete(archive);
    }

    /// A script that answers the `n`th FETCH (from 1) with `answer`.
    fn on_fetch(n: u32, answer: impl Fn(&Folders, &Command) -> Reply + Send + 'static) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        let mut fetches = 0;
        move |folders, command| {
            fetches += u32::from(command.is_fetch());
            (command.is_fetch() && fetches == n).then(|| answer(folders, command))
        }
    }

    /// A script that never sends `uid`, but answers `OK`.
    fn leave_out(uid: u32) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |folders, command| command.is_fetch().then(|| Reply::tagged(command.messages_except(folders, uid..=uid), "OK"))
    }

    /// A script that closes the connection at `uid` whenever it is asked for.
    fn close_at(uid: u32) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |folders, command| {
            (command.is_fetch() && command.uids.contains(&uid))
                .then(|| Reply::close(command.messages_except(folders, uid..=u32::MAX) + "* BYE FETCH failed\r\n"))
        }
    }

    #[tokio::test]
    async fn a_healthy_folder_is_fetched_in_batches() {
        let (server, archive) = (archive_server(), TestArchive::default());

        assert_eq!(sync(&server, &archive, &mut OneAtATime::default()).await.unwrap(), (400, 1));

        assert_complete(&archive);
        let commands = server.take_commands();
        assert_eq!(
            commands,
            [
                "SELECT \"Archive\"",
                "UID SEARCH UID 1:400",
                "UID FETCH 1:200 (UID FLAGS INTERNALDATE BODY.PEEK[])",
                "UID FETCH 201:400 (UID FLAGS INTERNALDATE BODY.PEEK[])",
            ]
        );
    }

    // --- First batch refused, second works ---

    #[tokio::test]
    async fn first_batch_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |_, _| Reply::tagged("", REFUSED)));

        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

        assert_complete(&archive);
    }

    #[tokio::test]
    async fn first_batch_always_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| (command.is_fetch() && *command.uids.start() <= 200).then(|| Reply::tagged("", REFUSED)));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Ready);
        assert_eq!(archive.saved(), []);
        assert_stopped_at(&server, &archive, &failure, 0, REFUSED_ERROR).await;
    }

    // --- First batch sends 1-50, then NO; second works ---

    #[tokio::test]
    async fn first_batch_partly_sent_then_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |folders, command| {
            Reply::tagged(command.messages_except(folders, 51..=u32::MAX), REFUSED)
        }));

        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

        assert_complete(&archive);
    }

    #[tokio::test]
    async fn everything_above_50_always_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|folders, command| {
            command
                .is_fetch()
                .then(|| Reply::tagged(command.messages_except(folders, 51..=u32::MAX), REFUSED))
        });

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_stopped_at(&server, &archive, &failure, 50, REFUSED_ERROR).await;
    }

    // --- Server says OK but leaves out message 100 ---

    #[tokio::test]
    async fn message_left_out_once() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |folders, command| Reply::tagged(command.messages_except(folders, 100..=100), "OK")));

        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

        assert_complete(&archive);
        assert!(server.take_commands().iter().any(|command| command == "UID SEARCH UID 100:100"));
    }

    #[tokio::test]
    async fn message_always_left_out() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(leave_out(100));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(archive.stored(1), [uids(1..=99), uids(101..=200)].concat());
        let error = "Infrastructure error: the server refused to send mail from \"Archive\": message 100 was left out";
        assert_stopped_at(&server, &archive, &failure, 99, error).await;
    }

    // --- Message 100 arrives without a body ---

    #[tokio::test]
    async fn message_without_a_body() {
        for body in ["NIL", "\"\"", "{0}\r\n"] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(move |folders, command| {
                (command.is_fetch() && command.uids.contains(&100)).then(|| {
                    let empty = format!("* 100 FETCH (UID 100 FLAGS () BODY[] {body})\r\n");
                    Reply::tagged(command.messages_except(folders, 100..=100) + &empty, "OK")
                })
            });

            let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

            let error = "Infrastructure error: the server refused to send mail from \"Archive\": message 100 was left out";
            assert_stopped_at(&server, &archive, &failure, 99, error).await;
        }
    }

    // --- Last batch refused ---

    #[tokio::test]
    async fn last_batch_always_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| (command.is_fetch() && *command.uids.start() > 200).then(|| Reply::tagged("", REFUSED)));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_stopped_at(&server, &archive, &failure, 200, REFUSED_ERROR).await;
    }

    // --- Last batch sends only message 400, then NO ---

    #[tokio::test]
    async fn last_batch_sends_only_the_newest_then_refuses() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|folders, command| {
            (command.is_fetch() && *command.uids.start() > 200).then(|| Reply::tagged(command.messages_except(folders, 201..=399), REFUSED))
        });

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(archive.stored(1), [uids(1..=200), vec![400]].concat());
        assert_stopped_at(&server, &archive, &failure, 200, REFUSED_ERROR).await;
    }

    // --- Server sends batch 1 without message 100, then closes cleanly ---

    #[tokio::test]
    async fn message_left_out_before_a_clean_close() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |folders, command| Reply::close(command.messages_except(folders, 100..=100))));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        let error = "Infrastructure error: UID FETCH 1:200 for \"Archive\" failed: the connection closed";
        assert_stopped_at(&server, &archive, &failure, 99, error).await;
    }

    // --- Server closes cleanly at message 100, every time ---

    #[tokio::test]
    async fn connection_always_closes_at_a_message() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut one_at_a_time = OneAtATime::default();
        server.script(close_at(100));

        for _ in 0..2 {
            let failure = sync(&server, &archive, &mut one_at_a_time).await.unwrap_err();
            assert_eq!(
                failure.error.to_string(),
                "Infrastructure error: the server refused to send mail from \"Archive\": FETCH failed"
            );
            assert_eq!(failure.connection, ConnectionState::Closed);
            assert_eq!(archive.position(1), 99);
            assert!(!archive.synced(1));
        }

        server.script(|_, _| None);
        sync(&server, &archive, &mut one_at_a_time).await.unwrap();
        assert_complete(&archive);
    }

    /// The closed batch, and only that one, is fetched one at a time, wherever
    /// the next pass starts.
    #[tokio::test]
    async fn a_batch_the_connection_closed_on_is_fetched_one_at_a_time() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut one_at_a_time = OneAtATime::default();
        server.script(on_fetch(2, |_, _| Reply::close("")));
        sync(&server, &archive, &mut one_at_a_time).await.unwrap_err();
        server.take_commands();
        server.script(|_, _| None);

        let mut session = server.connect().await.unwrap();
        sync_with(&mut session, &archive, 0, &mut one_at_a_time).await.unwrap();

        assert_complete(&archive);
        let commands: Vec<String> = server
            .take_commands()
            .iter()
            .filter_map(|command| command.strip_prefix("UID FETCH ")?.split(' ').next().map(str::to_string))
            .collect();
        let expected: Vec<String> = std::iter::once("1:200".to_string()).chain((201..=400).map(|uid| uid.to_string())).collect();
        assert_eq!(commands, expected);
    }

    // --- Connection cut in the middle of a message ---

    #[tokio::test]
    async fn connection_cut_in_a_message() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(2, |folders, command| {
            Reply::close(command.messages_except(folders, 251..=u32::MAX) + "* 251 FETCH (UID 251 BODY[] {500}\r\nabc")
        }));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        let error = "Infrastructure error: UID FETCH 201:400 for \"Archive\" failed: the connection closed: bytes remaining in stream";
        assert_stopped_at(&server, &archive, &failure, 250, error).await;
    }

    // --- Message fails to store ---

    #[tokio::test]
    async fn message_fails_to_store() {
        let (server, archive) = (archive_server(), TestArchive::default());
        archive.fail_to_store(Some(300));
        let mut one_at_a_time = OneAtATime::default();

        let failure = sync(&server, &archive, &mut one_at_a_time).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Unread);
        assert!(!one_at_a_time.contains(1, 1, 300), "the server did nothing wrong");
        archive.fail_to_store(None);
        assert_stopped_at(&server, &archive, &failure, 299, "Infrastructure error: disk full").await;
    }

    // --- No UIDNEXT, and a run of 200 unused UIDs ---

    #[tokio::test]
    async fn unused_uids_without_uidnext() {
        let (server, archive) = (TestServer::new([("Archive", 251..=400)]), TestArchive::default());
        server.omit_uidnext();

        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

        assert_eq!(archive.stored(1), uids(251..=400));
        assert_eq!(archive.position(1), 400);

        // `401:*` returns message 400 again, which must not be fetched.
        server.take_commands();
        assert_eq!(sync(&server, &archive, &mut OneAtATime::default()).await.unwrap(), (400, 1));
        assert_eq!(server.take_commands(), ["SELECT \"Archive\"", "UID SEARCH UID 401:*"]);
    }

    // --- Further rules ---

    #[tokio::test]
    async fn everything_refused_asks_only_a_few_times() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| command.is_fetch().then(|| Reply::tagged("", "BAD Request is throttled")));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(server.take_commands().iter().filter(|c| c.starts_with("UID FETCH")).count(), 2);
        let error = "Infrastructure error: the server refused to send mail from \"Archive\": Request is throttled";
        assert_stopped_at(&server, &archive, &failure, 0, error).await;
    }

    #[tokio::test]
    async fn a_refusal_after_everything_arrived_is_harmless() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|folders, command| command.is_fetch().then(|| Reply::tagged(command.messages_except(folders, 0..=0), REFUSED)));

        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

        assert_complete(&archive);
    }

    #[tokio::test]
    async fn messages_may_arrive_in_any_order() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |_, _| {
            Reply::close((101..=200).rev().chain(1..=50).map(message).collect::<String>())
        }));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        let error = "Infrastructure error: UID FETCH 1:200 for \"Archive\" failed: the connection closed";
        assert_stopped_at(&server, &archive, &failure, 50, error).await;
    }

    /// Deleted between the list and the batch, and between the second search
    /// and being fetched alone.
    #[tokio::test]
    async fn messages_deleted_during_the_pass_are_passed() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut fetches = 0;
        server.script(move |folders, command| {
            if !command.is_fetch() {
                return None;
            }
            fetches += 1;
            let mail = folders.get_mut("Archive").unwrap();
            match fetches {
                1 => {
                    mail.remove(&100);
                    Some(Reply::tagged(command.messages_except(folders, 150..=150), REFUSED))
                }
                2 => {
                    mail.remove(&150);
                    Some(Reply::tagged("", REFUSED))
                }
                _ => None,
            }
        });

        assert_eq!(sync(&server, &archive, &mut OneAtATime::default()).await.unwrap(), (400, 1));

        assert_eq!(archive.stored(1), [uids(1..=99), uids(101..=149), uids(151..=400)].concat());
        assert!(archive.synced(1));
    }

    #[tokio::test]
    async fn a_failed_search_is_an_error() {
        // The first search, then the one for missing messages.
        for (n, position) in [(1, 0), (2, 99)] {
            for close in [false, true] {
                let (server, archive) = (archive_server(), TestArchive::default());
                let mut searches = 0;
                server.script(move |folders, command| {
                    if command.is_fetch() {
                        return Some(Reply::tagged(command.messages_except(folders, 100..=100), "OK"));
                    }
                    searches += u32::from(command.text.starts_with("UID SEARCH"));
                    (searches == n).then(|| if close { Reply::close("") } else { Reply::tagged("", REFUSED) })
                });

                let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

                let error = if close {
                    "Infrastructure error: UID SEARCH for \"Archive\" failed: the connection closed"
                } else {
                    REFUSED_ERROR
                };
                assert_stopped_at(&server, &archive, &failure, position, error).await;
            }
        }
    }

    /// Only a server that gave a reason, or held a message back, refused.
    #[tokio::test]
    async fn a_lost_connection_is_not_called_a_refusal() {
        for (untagged, reason) in [
            ("", "the connection closed"),
            ("* BYE\r\n", "the connection closed"),
            ("* 1 FETCH (secret\r\n", "the server sent an answer that couldn't be read"),
        ] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(on_fetch(1, move |_, _| Reply::close(untagged)));

            let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

            assert_eq!(failure.connection, ConnectionState::Closed);
            let error = format!("Infrastructure error: UID FETCH 1:200 for \"Archive\" failed: {reason}");
            assert_stopped_at(&server, &archive, &failure, 0, &error).await;
        }
    }

    /// Some servers leave the SEARCH line out when nothing matches, as when the
    /// newest messages were deleted.
    #[tokio::test]
    async fn no_search_line_means_no_new_mail() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| command.text.starts_with("UID SEARCH").then(|| Reply::tagged("", "OK searched")));
        let mut session = server.connect().await.unwrap();

        let result = sync_with(&mut session, &archive, 398, &mut OneAtATime::default()).await;

        assert_eq!(result.unwrap(), (398, 1), "the position must not move");
        assert_eq!(archive.position(1), 398);
        assert!(archive.synced(1));
    }

    #[tokio::test]
    async fn no_search_line_does_not_prove_that_messages_were_deleted() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|folders, command| {
            if command.is_fetch() {
                return Some(Reply::tagged(command.messages_except(folders, 100..=100), "OK"));
            }
            (command.text == "UID SEARCH UID 100:100").then(|| Reply::tagged("", "OK searched"))
        });

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Ready);
        let error = "Infrastructure error: UID SEARCH for \"Archive\" failed: the server sent no search result";
        assert_stopped_at(&server, &archive, &failure, 99, error).await;
    }

    // --- Answers cut short by a server limit (RFC 9738) ---

    /// How a server says that it stopped early.
    #[derive(Clone, Copy, Debug)]
    enum LimitForm {
        Tagged,
        /// Used when the tagged answer has another code to give.
        Untagged,
    }

    /// Answers a SEARCH with only the newest `limit` UIDs.
    fn limited_search(folders: &Folders, command: &Command, limit: usize, form: LimitForm) -> Reply {
        let mut found: Vec<u32> = folders[&command.folder].range(command.uids.clone()).rev().copied().collect();
        let limited = found.len() > limit;
        found.truncate(limit);
        let list: Vec<String> = found.iter().map(u32::to_string).collect();
        let search = format!("* SEARCH {}\r\n", list.join(" "));
        let code = format!("[MESSAGELIMIT {limit} {}] partial", found.last().unwrap_or(&0));
        match form {
            _ if !limited => Reply::tagged(search, "OK searched"),
            LimitForm::Tagged => Reply::tagged(search, format!("OK {code}")),
            LimitForm::Untagged => Reply::tagged(format!("{search}* NO {code}\r\n"), "OK [EXPUNGEISSUED] searched"),
        }
    }

    #[tokio::test]
    async fn a_limited_search_is_repeated_for_the_older_messages() {
        for form in [LimitForm::Tagged, LimitForm::Untagged] {
            for (uidnext, first_search) in [(true, "UID SEARCH UID 1:1500"), (false, "UID SEARCH UID 1:*")] {
                let (server, archive) = (TestServer::new([("Archive", 1..=1500)]), TestArchive::default());
                if !uidnext {
                    server.omit_uidnext();
                }
                server.script(move |folders, command| command.text.starts_with("UID SEARCH").then(|| limited_search(folders, command, 1000, form)));

                sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

                assert_eq!(archive.stored(1), uids(1..=1500), "{form:?}");
                assert_eq!(archive.position(1), 1500);
                let commands = server.take_commands();
                assert_eq!(commands[1..3], [first_search, "UID SEARCH UID 1:500"]);

                // A restart has nothing left to fetch.
                server.script(|_, _| None);
                sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();
                assert!(!server.take_commands().iter().any(|command| command.starts_with("UID FETCH")));
            }
        }
    }

    /// Otherwise the older messages would look deleted.
    #[tokio::test]
    async fn a_limited_search_does_not_prove_that_messages_were_deleted() {
        for form in [LimitForm::Tagged, LimitForm::Untagged] {
            let (server, archive) = (archive_server(), TestArchive::default());
            let mut leave_out = on_fetch(1, |folders, command| Reply::tagged(command.messages_except(folders, 10..=20), "OK"));
            server.script(move |folders, command| {
                if command.text.starts_with("UID SEARCH") && *command.uids.end() <= 20 {
                    return Some(limited_search(folders, command, 5, form));
                }
                leave_out(folders, command)
            });

            sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

            assert_complete(&archive);
        }
    }

    #[tokio::test]
    async fn a_search_with_a_warning_does_not_prove_that_messages_were_deleted() {
        for warning in ["NO", "BAD"] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(move |folders, command| {
                if command.is_fetch() {
                    return Some(Reply::tagged(command.messages_except(folders, 100..=100), "OK"));
                }
                (command.text == "UID SEARCH UID 100:100").then(|| Reply::tagged(format!("* {warning} index damaged\r\n* SEARCH\r\n"), "OK"))
            });

            let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

            let error = "Infrastructure error: UID SEARCH for \"Archive\" failed: the server warned: index damaged";
            assert_stopped_at(&server, &archive, &failure, 99, error).await;
        }
    }

    #[tokio::test]
    async fn a_limited_search_that_cannot_be_continued_is_an_error() {
        const PART: &str = "* SEARCH 400 399\r\n";
        for (search, end, reason) in [
            // The second search gets the same answer as the first.
            (PART, "OK [MESSAGELIMIT 2 399] partial", "the server limited the search and can't continue it"),
            (PART, "OK [MESSAGELIMIT 2] partial", "the server limited the search and can't continue it"),
            (PART, "OK [messagelimit 2 x] partial", "the server limited the search and can't continue it"),
            ("", "OK [MESSAGELIMIT 2 399] partial", "the server sent no search result"),
        ] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(move |_, command| command.text.starts_with("UID SEARCH").then(|| Reply::tagged(search, end)));

            let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

            assert!(server.take_commands().len() <= 3);
            let error = format!("Infrastructure error: UID SEARCH for \"Archive\" failed: {reason}");
            assert_stopped_at(&server, &archive, &failure, 0, &error).await;
        }
    }

    /// Taking the missing line as "no older messages" would skip them.
    #[tokio::test]
    async fn a_continued_search_needs_a_result_line() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| {
            let limited = Reply::tagged("* SEARCH 400 399\r\n", "OK [MESSAGELIMIT 2 399] partial");
            match command.text.as_str() {
                "UID SEARCH UID 1:400" => Some(limited),
                "UID SEARCH UID 1:398" => Some(Reply::tagged("", "OK")),
                _ => None,
            }
        });

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        let error = "Infrastructure error: UID SEARCH for \"Archive\" failed: the server sent no search result";
        assert_stopped_at(&server, &archive, &failure, 0, error).await;
    }

    #[tokio::test]
    async fn messages_missing_from_a_limited_fetch_are_fetched_alone() {
        for (untagged, end) in [("", "OK [MESSAGELIMIT 50 151] partial"), ("* NO [MESSAGELIMIT 50 151] partial\r\n", "OK")] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(on_fetch(1, move |folders, command| {
                Reply::tagged(command.messages_except(folders, 1..=150) + untagged, end)
            }));

            sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

            assert_complete(&archive);
        }
    }

    #[tokio::test]
    async fn last_synced_is_updated_once_at_the_end() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let saved = |uid, synced| Saved {
            folder: 1,
            uidvalidity: 1,
            uid,
            synced,
        };

        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();
        assert_eq!(archive.saved(), [saved(200, false), saved(400, false), saved(400, true)]);

        // A pass with no new mail counts too.
        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();
        assert_eq!(archive.saved()[3..], [saved(400, true)]);
    }

    #[tokio::test]
    async fn a_uidvalidity_change_starts_again_without_counting_as_synced() {
        let (server, archive) = (archive_server(), TestArchive::default());
        // From the old UIDs, so it must not apply to the new ones.
        let mut one_at_a_time = OneAtATime(HashMap::from([((1, 9), 1..=200)]));
        server.script(|_, command| command.is_fetch().then(|| Reply::tagged("", REFUSED)));
        let mut session = server.connect().await.unwrap();
        let folder = FolderConfig {
            uidvalidity: Some(9),
            ..folder(1, "Archive", 300)
        };

        sync_folder(&mut session, &archive.context(), &folder, &mut one_at_a_time).await.unwrap_err();

        let reset = Saved {
            folder: 1,
            uidvalidity: 1,
            uid: 0,
            synced: false,
        };
        assert_eq!(archive.saved(), [reset]);
        assert!(server.take_commands().iter().any(|command| command.starts_with("UID FETCH 1:200 ")));
    }

    #[test]
    fn the_position_stops_before_the_first_message_not_accounted_for() {
        let after = |accounted: &[u32]| position_after(5, &[7, 8, 20], &accounted.iter().copied().collect());
        assert_eq!(after(&[]), 5);
        assert_eq!(after(&[8, 20]), 5);
        assert_eq!(after(&[7, 20]), 7);
        assert_eq!(after(&[7, 8, 20]), 20);
    }

    // --- SELECT ---

    fn refuse_select(untagged: &'static str, end: &'static str) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |_, command| command.text.starts_with("SELECT").then(|| Reply::tagged(untagged, end))
    }

    #[tokio::test]
    async fn a_refused_folder_that_is_still_listed_is_an_error() {
        for (end, text) in [(REFUSED, "[UNAVAILABLE] refused"), ("BAD throttled", "throttled")] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(refuse_select("", end));

            let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

            let error = format!("Infrastructure error: the server refused to send mail from \"Archive\": {text}");
            assert_stopped_at(&server, &archive, &failure, 0, &error).await;
        }
    }

    #[tokio::test]
    async fn a_refused_folder_that_is_not_listed_is_gone() {
        let (server, archive) = (TestServer::new([("Sent", 1..=3)]), TestArchive::default());

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert!(matches!(failure.error, Error::FolderNotFound(path) if path == "Archive"));
        assert_eq!(failure.connection, ConnectionState::Ready);
        assert_eq!(archive.saved(), []);
    }

    /// Deleting a folder that has subfolders leaves its name behind.
    #[tokio::test]
    async fn a_refused_folder_that_is_only_a_name_is_gone() {
        for (attributes, gone) in [
            ("\\Noselect \\HasChildren", true),
            ("\\NonExistent", true),
            ("\\nonexistent", true),
            ("\\HasChildren", false),
        ] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(move |_, command| {
                if command.text.starts_with("LIST") {
                    let list = format!("* LIST ({attributes}) \"/\" \"Archive\"\r\n* LIST () \"/\" \"Archive/2025\"\r\n");
                    return Some(Reply::tagged(list, "OK"));
                }
                command.text.starts_with("SELECT").then(|| Reply::tagged("", REFUSED))
            });

            let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

            assert_eq!(matches!(failure.error, Error::FolderNotFound(_)), gone, "{attributes}: {}", failure.error);
            assert_eq!(archive.saved(), []);
        }
    }

    #[tokio::test]
    async fn a_refused_folder_is_not_gone_if_the_list_fails() {
        const SENT: &str = "* LIST () \"/\" \"Sent\"\r\n";
        for (list, end) in [
            ("", "NO not now"),
            // INBOX always exists, so this can't be right.
            ("", "OK listed"),
            (SENT, "OK [MESSAGELIMIT 1000] partial"),
            ("", "close"),
        ] {
            let close = end == "close";
            let (server, archive) = (TestServer::new([("Sent", 1..=3)]), TestArchive::default());
            server.script(move |_, command| (command.text.starts_with("LIST")).then(|| if close { Reply::close(list) } else { Reply::tagged(list, end) }));

            let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

            assert_eq!(
                failure.error.to_string(),
                "Infrastructure error: the server refused to send mail from \"Archive\": no such folder"
            );
            let expected = if close { ConnectionState::Closed } else { ConnectionState::Ready };
            assert_eq!(failure.connection, expected);
        }
    }

    /// From the server's list to its own SELECT, as the stored name goes.
    #[tokio::test]
    async fn folders_with_quotes_or_backslashes_can_be_selected() {
        for (name, delimiter) in [("a\"b", "/"), ("Archive\\2025", "\\\\")] {
            let (server, archive) = (TestServer::new([(name, 1..=3)]), TestArchive::default());
            let mut session = server.connect().await.unwrap();
            if delimiter != "/" {
                server.script(|_, command| {
                    let list = "* LIST () \"\\\\\" \"Archive\\\\2025\"\r\n";
                    command.text.starts_with("LIST").then(|| Reply::tagged(list, "OK"))
                });
            }
            let listed = in_time(commands::list(&mut session)).await.unwrap();
            assert_eq!(listed[0].delimiter.as_deref(), Some(delimiter));

            let folder = folder(1, &listed[0].name, 0);
            in_time(sync_folder(&mut session, &archive.context(), &folder, &mut OneAtATime::default()))
                .await
                .unwrap();

            assert_eq!(archive.stored(1), [1, 2, 3]);
        }
    }

    #[tokio::test]
    async fn a_warning_during_select_does_not_stop_the_sync() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(refuse_select(
            "* NO disk nearly full\r\n* OK [UIDVALIDITY 1] valid\r\n* OK [UIDNEXT 401] next\r\n",
            "OK selected",
        ));

        sync(&server, &archive, &mut OneAtATime::default()).await.unwrap();

        assert_complete(&archive);
    }

    #[tokio::test]
    async fn a_connection_closed_by_select_is_an_error() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| command.text.starts_with("SELECT").then(|| Reply::close("")));

        let failure = sync(&server, &archive, &mut OneAtATime::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        let error = "Infrastructure error: SELECT for \"Archive\" failed: the connection closed";
        assert_stopped_at(&server, &archive, &failure, 0, error).await;
    }
}

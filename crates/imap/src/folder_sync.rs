//! Syncing one folder: which messages to fetch, and how far the saved position
//! may move.

mod batch;
mod skipped;

use std::{
    collections::{BTreeSet, HashMap},
    ops::RangeInclusive,
    sync::Arc,
};

use async_imap::{
    Session,
    imap_proto::{MailboxListData, NameAttribute},
};
use chrono::{DateTime, Utc};
use mk_core::{
    Error,
    account::AccountId,
    folder::{FolderId, FolderService},
    imap::FolderConfig,
    ingest::IngestService,
    message::MessageService,
    unreadable::{UnreadableMessage, UnreadableMessageService},
};
use tokio_util::sync::CancellationToken;

use self::{
    batch::{FIRST_UNCHECKED, Pass},
    skipped::fetch_skipped,
};
use crate::{
    commands::{self, CommandError, Transport},
    limits::Limits,
    status::TaskStatus,
};

/// What a sync needs besides a connection and a folder.
pub(crate) struct SyncContext {
    pub account_id: AccountId,
    /// For log lines.
    pub account_label: String,
    pub ingest: Arc<dyn IngestService>,
    pub folders: Arc<dyn FolderService>,
    pub messages: Arc<dyn MessageService>,
    pub unreadable: Arc<dyn UnreadableMessageService>,
    /// The current time. Decides which unreadable messages are due.
    pub clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>,
    /// The status of the task this sync belongs to.
    pub status: TaskStatus,
    /// Ends every wait on the server at once. A message being saved is saved
    /// completely first.
    pub cancel: CancellationToken,
    pub limits: Limits,
}

/// What a sync task remembers between passes, by folder and UIDVALIDITY, since
/// UIDs mean nothing under another one.
#[derive(Debug, Default)]
pub(crate) struct SyncMemory {
    /// The UIDs of each folder's last batch that the connection closed on, or
    /// that the server refused the rest of. They are fetched one at a time from
    /// then on, so that one unreadable message can't keep the rest of its batch
    /// from arriving.
    one_at_a_time: HashMap<(FolderId, u32), RangeInclusive<u32>>,
    /// How often the connection closed on a message that was asked for alone,
    /// by UID.
    closed_on: HashMap<(FolderId, u32, u32), u32>,
    /// How often a message didn't arrive as a check that the server sends mail,
    /// by UID. Only decides which are tried first, never what is recorded.
    failed_checks: HashMap<(FolderId, u32, u32), u32>,
    /// The folders still to be checked for skipped mail.
    skipped_mail: HashMap<(FolderId, u32), SkippedMail>,
}

/// What a check for skipped mail has done so far. It starts again after a
/// restart.
#[derive(Debug, Default)]
struct SkippedMail {
    /// The UIDs of all messages stored since the task started, including new
    /// ones. Those without a location look skipped, and would otherwise be
    /// fetched again whenever the check is interrupted.
    stored: BTreeSet<u32>,
    /// How many messages the check itself has fetched.
    fetched: usize,
}

impl SyncMemory {
    /// Whether to ask for a message alone, never in a range.
    fn asks_alone(&self, folder_id: FolderId, uidvalidity: u32, uid: u32) -> bool {
        self.closed_on.contains_key(&(folder_id, uidvalidity, uid)) || self.one_at_a_time.get(&(folder_id, uidvalidity)).is_some_and(|uids| uids.contains(&uid))
    }
}

/// What a pass over a folder left the connection in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectionState {
    /// Ready for the next command.
    Ready,
    /// Working, but with answers still unread: something failed on our side, or
    /// the sync was cancelled. Never held against the server or a message.
    Unread,
    Closed,
}

/// A complete pass over a folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Synced {
    pub connection: ConnectionState,
    /// Whether the folder's one-time check for skipped mail ended in this pass.
    pub check_finished: bool,
}

/// Why a folder's pass failed. Its position was saved as far as was safe.
#[derive(Debug)]
pub(crate) struct SyncFailure {
    pub error: Error,
    pub connection: ConnectionState,
    /// Whether the pass got further than the ones before it: the saved position
    /// moved, or the check for skipped mail stored a message for the first time
    /// since the task started. Set by [`sync_folder`].
    pub progressed: bool,
}

/// A failure of our own, between commands.
impl From<Error> for SyncFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            connection: ConnectionState::Ready,
            progressed: false,
        }
    }
}

impl SyncFailure {
    /// Only a real refusal is called one, so that a lost connection isn't
    /// blamed on the server.
    fn from_command(path: &str, command: &str, error: &CommandError) -> Self {
        let reported = match error {
            CommandError::Refused(_) | CommandError::HungUp(_) => Error::Infrastructure(format!("the server refused to send mail from \"{path}\": {error}")),
            CommandError::Disconnected(_) | CommandError::Failed(_) => Error::Infrastructure(format!("{command} for \"{path}\" failed: {error}")),
            CommandError::Cancelled => Error::Cancelled,
        };
        Self {
            error: reported,
            connection: connection_after(error),
            progressed: false,
        }
    }
}

fn connection_after(error: &CommandError) -> ConnectionState {
    match error {
        CommandError::Refused(_) | CommandError::Failed(_) => ConnectionState::Ready,
        CommandError::HungUp(_) | CommandError::Disconnected(_) => ConnectionState::Closed,
        CommandError::Cancelled => ConnectionState::Unread,
    }
}

/// SELECT a folder, check UIDVALIDITY, list the UIDs above the saved position,
/// then fetch and store them in batches, saving the position after each. Then
/// try again a few of the messages that couldn't be downloaded before. Last,
/// look for mail that an earlier version skipped, if that is still to be done
/// (see [`fetch_skipped`]).
///
/// The position is read from the database here, so that every pass continues
/// where the last one stopped. If it can't be read, or the folder's row is
/// gone, the pass fails before anything is asked of the server.
///
/// Returns the state of the connection, among others. It isn't `Ready` if it
/// closed on a message that was tried again, which doesn't fail the pass. The
/// check for skipped mail then waits for the next pass.
///
/// The saved position never passes a message that wasn't stored, recorded as
/// unreadable or confirmed gone (see [`batch::position_after`]).
/// `last_synced_at` is updated only when everything listed is accounted for,
/// and doesn't depend on the check for skipped mail.
///
/// Cancelling `context.cancel` ends the pass with [`Error::Cancelled`] at the
/// next wait on the server or before the next message. A message being saved is
/// saved completely, and the position moves past it if it can.
pub(crate) async fn sync_folder<T: Transport>(
    session: &mut Session<T>,
    context: &SyncContext,
    folder: &FolderConfig,
    memory: &mut SyncMemory,
) -> Result<Synced, SyncFailure> {
    let mut progressed = false;
    let result = sync_from_saved(session, context, folder, memory, &mut progressed).await;
    result.map_err(|failure| SyncFailure { progressed, ..failure })
}

/// Does the work of [`sync_folder`], and sets `progressed` as soon as the pass
/// has got further than the ones before it.
async fn sync_from_saved<T: Transport>(
    session: &mut Session<T>,
    context: &SyncContext,
    folder: &FolderConfig,
    memory: &mut SyncMemory,
    progressed: &mut bool,
) -> Result<Synced, SyncFailure> {
    let account = context.account_label.as_str();
    let saved = context.folders.get_folder(context.account_id, folder.id).await?;
    let saved = saved.ok_or_else(|| Error::FolderRowNotFound(folder.path.clone()))?;
    let selected = match commands::select(session, &context.cancel, &folder.path).await {
        Ok(selected) => selected,
        Err(refusal @ CommandError::Refused(_)) => return Err(refused_select(session, &context.cancel, &folder.path, &refusal).await),
        Err(e) => return Err(SyncFailure::from_command(&folder.path, "SELECT", &e)),
    };
    let uidvalidity = selected
        .uidvalidity
        .ok_or_else(|| Error::Infrastructure(format!("server returned no UIDVALIDITY for {}", folder.path)))?;

    // UIDVALIDITY rollover: if the server's value changed, the old UIDs are
    // meaningless. `handle_uidvalidity_change` resets the cursor and drops the
    // stale message locations; restart this pass from UID 1.
    let mut position = saved.last_uid;
    let reset = saved.uidvalidity.is_some_and(|known| known != uidvalidity);
    if reset {
        handle_uidvalidity_change(folder.id, uidvalidity, &context.folders, &context.messages).await?;
        position = 0;
    }
    let start = position;
    memory.failed_checks.retain(|(id, validity, _), _| *id != folder.id || *validity == uidvalidity);
    memory.skipped_mail.retain(|(id, validity), _| *id != folder.id || *validity == uidvalidity);
    if saved.needs_check {
        memory.skipped_mail.entry((folder.id, uidvalidity)).or_default();
    }
    let records = current_records(context, folder.id, uidvalidity).await?;

    context.status.syncing().await;

    // Nothing above `uidnext - 1` exists yet. Without UIDNEXT, or if it can't
    // be right, list to the end.
    let first = position.saturating_add(1);
    let last = selected.uidnext.filter(|next| *next > first).map(|next| next - 1);
    if let Some(uidnext) = selected.uidnext
        && uidnext < first
    {
        tracing::warn!(account, folder = %folder.path, uidnext, last_uid = position, "the server's UIDNEXT is below mail that was already seen");
    }
    let listed: Vec<u32> = if selected.uidnext == Some(first) {
        vec![]
    } else {
        let found = commands::uid_search(session, &context.cancel, first, last)
            .await
            .map_err(|e| SyncFailure::from_command(&folder.path, "UID SEARCH", &e))?;
        if let Some(doubt) = found.doubt {
            // Not an error: a server may warn about anything, and if nothing
            // was found, the position doesn't move.
            tracing::warn!(account, folder = %folder.path, doubt, "the search for new messages may be incomplete");
        }
        found.uids.into_iter().collect()
    };

    let mut pass = Pass {
        context,
        folder,
        uidvalidity,
        memory,
        start,
        position,
        moves_position: true,
        listed: &listed,
        unreadable: records.iter().map(|record| record.uid).collect(),
        downloaded: false,
        archived: BTreeSet::new(),
        not_looked_up: start,
        good_check: None,
        max_unchecked: FIRST_UNCHECKED,
    };
    let result = pass.fetch_listed(session).await;
    // After a reset, the messages may be ones that were downloaded before.
    *progressed = !reset && pass.position > start;
    let mut stored = result?;
    let (arrived, connection) = pass.try_again(session, records).await?;
    stored += arrived;
    let position = pass.position;

    // The pass is complete, even if it found nothing new: `last_synced_at` says
    // when the folder was last known to be current, not when mail last arrived.
    let recorded = context
        .folders
        .record_sync_progress(folder.id, uidvalidity, position, Some((context.clock)()))
        .await;
    recorded.map_err(|error| SyncFailure {
        error,
        connection,
        progressed: false,
    })?;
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

    let check_finished = saved.needs_check && connection == ConnectionState::Ready && fetch_skipped(session, pass, progressed).await?;
    Ok(Synced { connection, check_finished })
}

/// The folder's unreadable messages. Drops those from another UIDVALIDITY,
/// whose UIDs may belong to other messages now.
///
/// After a UIDVALIDITY change this comes last, when the position is reset and
/// the locations are gone. A crash before it is harmless: outdated records are
/// never used, and the next pass drops them.
async fn current_records(context: &SyncContext, folder_id: FolderId, uidvalidity: u32) -> Result<Vec<UnreadableMessage>, Error> {
    let mut records = context.unreadable.list_for_folder(folder_id).await?;
    if records.iter().any(|record| record.uidvalidity != uidvalidity) {
        context.unreadable.remove_outdated(folder_id, uidvalidity).await?;
        records.retain(|record| record.uidvalidity == uidvalidity);
    }
    Ok(records)
}

/// A folder that can't be selected is gone only if LIST doesn't show it as
/// selectable. Otherwise the server is refusing it, which must be reported.
async fn refused_select<T: Transport>(session: &mut Session<T>, cancel: &CancellationToken, path: &str, refusal: &CommandError) -> SyncFailure {
    let mut failure = SyncFailure::from_command(path, "SELECT", refusal);
    match commands::list(session, cancel).await {
        Ok(listed) if !listed.iter().any(|entry| is_selectable(entry, path)) => failure.error = Error::FolderNotFound(path.to_string()),
        Ok(_) => {}
        Err(cancelled @ CommandError::Cancelled) => return SyncFailure::from_command(path, "LIST", &cancelled),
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
/// The new UIDVALIDITY is saved with the cursor, so the next pass sees no
/// change and doesn't repeat the second step. If that step failed, the re-fetch
/// updates the locations of all messages still in the folder. Those of messages
/// no longer there stay, under the old UIDVALIDITY.
///
/// Records of unreadable messages are dropped after both steps, by
/// [`current_records`].
///
/// Only `message_locations` rows are dropped here; the `Message`/attachment
/// rows are untouched, and re-ingest is idempotent. The end-to-end rollover
/// behaviour is proven by the greenmail tests in `integration-tests`.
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
    use std::time::Duration;

    use tokio::time::Instant;

    use super::*;
    use crate::test_server::{
        Command, Folders, Logs, Reply, Saved, TestArchive, TestServer, TestSession, cancel_when_idle, deaf_server, folder, in_paused_time, in_time, message,
        stall_on,
    };

    pub(super) const REFUSED: &str = "NO [UNAVAILABLE] refused";
    pub(super) const REFUSED_ERROR: &str = "Infrastructure error: the server refused to send mail from \"Archive\": [UNAVAILABLE] refused";

    pub(super) fn archive_server() -> TestServer {
        TestServer::new([("Archive", 1..=400)])
    }

    pub(super) async fn sync_with(session: &mut TestSession, archive: &TestArchive, position: u32, memory: &mut SyncMemory) -> Result<(u32, u32), SyncFailure> {
        sync_at(session, archive, position, memory)
            .await
            .map(|_| (archive.position(1), archive.row(1).unwrap().0))
    }

    pub(super) async fn sync_at(
        session: &mut TestSession,
        archive: &TestArchive,
        position: u32,
        memory: &mut SyncMemory,
    ) -> Result<ConnectionState, SyncFailure> {
        archive.set_position(1, 1, position);
        let context = archive.context();
        let folder = folder(1, "Archive");
        in_time(sync_folder(session, &context, &folder, memory)).await.map(|synced| synced.connection)
    }

    /// Syncs on a new connection from the saved position.
    pub(super) async fn sync(server: &TestServer, archive: &TestArchive, memory: &mut SyncMemory) -> Result<(u32, u32), SyncFailure> {
        let mut session = server.connect().await.unwrap();
        sync_with(&mut session, archive, archive.position(1), memory).await
    }

    pub(super) fn uids(range: RangeInclusive<u32>) -> Vec<u32> {
        range.collect()
    }

    pub(super) fn assert_complete(archive: &TestArchive) {
        assert_eq!(archive.stored(1), uids(1..=400));
        assert_eq!(archive.position(1), 400);
        assert!(archive.synced(1));
    }

    /// The pass failed with `error` and saved `position`, and the rest arrives
    /// after a restart once the server works again.
    pub(super) async fn assert_stopped_at(server: &TestServer, archive: &TestArchive, failure: &SyncFailure, position: u32, error: &str) {
        assert_eq!(failure.error.to_string(), error);
        assert_eq!(archive.position(1), position);
        assert!(!archive.synced(1), "a failed pass must not count as synced");

        server.script(|_, _| None);
        sync(server, archive, &mut SyncMemory::default()).await.unwrap();
        assert_complete(archive);
    }

    /// A script that answers the `n`th FETCH (from 1) with `answer`.
    pub(super) fn on_fetch(
        n: u32,
        answer: impl Fn(&Folders, &Command) -> Reply + Send + 'static,
    ) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        let mut fetches = 0;
        move |folders, command| {
            fetches += u32::from(command.is_fetch());
            (command.is_fetch() && fetches == n).then(|| answer(folders, command))
        }
    }

    /// A script for a server that starts throttling: the `n`th FETCH (from 1)
    /// gets `answer`, and every later one is refused.
    fn throttled_from(n: u32, answer: impl Fn(&Folders, &Command) -> Reply + Send + 'static) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        let mut fetches = 0;
        move |folders, command| {
            fetches += u32::from(command.is_fetch());
            (command.is_fetch() && fetches >= n).then(|| if fetches == n { answer(folders, command) } else { Reply::tagged("", REFUSED) })
        }
    }

    /// The UIDs or ranges asked for with `UID FETCH`.
    pub(super) fn fetched(server: &TestServer) -> Vec<String> {
        let commands = server.take_commands();
        commands
            .iter()
            .filter_map(|command| command.strip_prefix("UID FETCH ")?.split(' ').next().map(str::to_string))
            .collect()
    }

    /// A script that never sends `uid`, but answers `OK`.
    fn leave_out(uid: u32) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |folders, command| command.is_fetch().then(|| Reply::tagged(command.messages_except(folders, uid..=uid), "OK"))
    }

    /// A script that closes the connection at `uid` whenever it is asked for.
    pub(super) fn close_at(uid: u32) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |folders, command| {
            (command.is_fetch() && command.uids.contains(&uid))
                .then(|| Reply::close(command.messages_except(folders, uid..=u32::MAX) + "* BYE FETCH failed\r\n"))
        }
    }

    #[tokio::test]
    async fn a_healthy_folder_is_fetched_in_batches() {
        let (server, archive) = (archive_server(), TestArchive::default());

        assert_eq!(sync(&server, &archive, &mut SyncMemory::default()).await.unwrap(), (400, 1));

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

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_complete(&archive);
    }

    #[tokio::test]
    async fn first_batch_always_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| (command.is_fetch() && *command.uids.start() <= 200).then(|| Reply::tagged("", REFUSED)));

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        // The second batch shows that the server works.
        assert_eq!(archive.stored(1), uids(201..=400));
        assert_eq!(archive.unreadable_uids(), uids(1..=200));
        assert_eq!(archive.position(1), 400);
    }

    // --- First batch sends 1-50, then NO; second works ---

    #[tokio::test]
    async fn first_batch_partly_sent_then_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |folders, command| {
            Reply::tagged(command.messages_except(folders, 51..=u32::MAX), REFUSED)
        }));

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_complete(&archive);
    }

    /// The messages that arrived before the throttling began don't show that
    /// the server still works.
    #[tokio::test]
    async fn throttling_that_starts_partway_records_nothing() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(throttled_from(1, |folders, command| {
            Reply::tagged(command.messages_except(folders, 51..=u32::MAX), REFUSED)
        }));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Ready);
        assert_eq!(archive.stored(1), uids(1..=50));
        assert_eq!(archive.unreadable(), []);
        assert_eq!(fetched(&server), ["1:200", "51", "51", "52", "52", "50", "49", "48"]);
        assert_stopped_at(&server, &archive, &failure, 50, REFUSED_ERROR).await;
    }

    // --- Server says OK but leaves out message 100 ---

    #[tokio::test]
    async fn message_left_out_once() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |folders, command| Reply::tagged(command.messages_except(folders, 100..=100), "OK")));

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_complete(&archive);
        assert!(server.take_commands().iter().any(|command| command == "UID SEARCH UID 100:100"));
    }

    #[tokio::test]
    async fn message_always_left_out() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(leave_out(100));

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_only_100_is_missing(&archive);
        assert_eq!(
            archive.unreadable()[0].last_error,
            "Infrastructure error: the server refused to send mail from \"Archive\": message 100 was left out"
        );
    }

    pub(super) fn assert_only_100_is_missing(archive: &TestArchive) {
        assert_eq!(archive.stored(1), [uids(1..=99), uids(101..=400)].concat());
        assert_eq!(archive.unreadable_uids(), [100]);
        assert_eq!(archive.position(1), 400);
        assert!(archive.synced(1));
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

            sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

            assert_only_100_is_missing(&archive);
        }
    }

    // --- Last batch refused ---

    #[tokio::test]
    async fn last_batch_always_refused() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(throttled_from(2, |_, _| Reply::tagged("", REFUSED)));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_stopped_at(&server, &archive, &failure, 200, REFUSED_ERROR).await;
    }

    // --- Last batch sends only message 400, then NO ---

    #[tokio::test]
    async fn last_batch_sends_only_the_newest_then_refuses() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(throttled_from(2, |folders, command| {
            Reply::tagged(command.messages_except(folders, 201..=399), REFUSED)
        }));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(archive.stored(1), [uids(1..=200), vec![400]].concat());
        assert_stopped_at(&server, &archive, &failure, 200, REFUSED_ERROR).await;
    }

    // --- Server sends batch 1 without message 100, then closes cleanly ---

    #[tokio::test]
    async fn message_left_out_before_a_clean_close() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |folders, command| Reply::close(command.messages_except(folders, 100..=100))));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        let error = "Infrastructure error: UID FETCH 1:200 for \"Archive\" failed: the connection closed";
        assert_stopped_at(&server, &archive, &failure, 99, error).await;
    }

    // --- Server closes cleanly at message 100, every time ---

    #[tokio::test]
    async fn connection_always_closes_at_a_message() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(close_at(100));

        for _ in 0..2 {
            let failure = sync(&server, &archive, &mut memory).await.unwrap_err();
            assert_eq!(
                failure.error.to_string(),
                "Infrastructure error: the server refused to send mail from \"Archive\": FETCH failed"
            );
            assert_eq!(failure.connection, ConnectionState::Closed);
            assert_eq!(archive.position(1), 99);
            assert!(!archive.synced(1));
        }

        server.script(|_, _| None);
        sync(&server, &archive, &mut memory).await.unwrap();
        assert_complete(&archive);
    }

    /// The closed batch, and only that one, is fetched one at a time, wherever
    /// the next pass starts.
    #[tokio::test]
    async fn a_batch_the_connection_closed_on_is_fetched_one_at_a_time() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(on_fetch(2, |_, _| Reply::close("")));
        sync(&server, &archive, &mut memory).await.unwrap_err();
        server.take_commands();
        server.script(|_, _| None);

        let mut session = server.connect().await.unwrap();
        sync_with(&mut session, &archive, 0, &mut memory).await.unwrap();

        assert_complete(&archive);
        let expected: Vec<String> = std::iter::once("1:200".to_string()).chain((201..=400).map(|uid| uid.to_string())).collect();
        assert_eq!(fetched(&server), expected);
    }

    // --- Connection cut in the middle of a message ---

    #[tokio::test]
    async fn connection_cut_in_a_message() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(2, |folders, command| {
            Reply::close(command.messages_except(folders, 251..=u32::MAX) + "* 251 FETCH (UID 251 BODY[] {500}\r\nabc")
        }));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        let error = "Infrastructure error: UID FETCH 201:400 for \"Archive\" failed: the connection closed: bytes remaining in stream";
        assert_stopped_at(&server, &archive, &failure, 250, error).await;
    }

    // --- Message fails to store ---

    #[tokio::test]
    async fn message_fails_to_store() {
        let (server, archive) = (archive_server(), TestArchive::default());
        archive.fail_to_store(Some(300));
        let mut memory = SyncMemory::default();

        let failure = sync(&server, &archive, &mut memory).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Unread);
        assert!(memory.one_at_a_time.is_empty(), "the server did nothing wrong");
        archive.fail_to_store(None);
        assert_stopped_at(&server, &archive, &failure, 299, "Infrastructure error: disk full").await;
    }

    // --- No UIDNEXT, and a run of 200 unused UIDs ---

    #[tokio::test]
    async fn unused_uids_without_uidnext() {
        let (server, archive) = (TestServer::new([("Archive", 251..=400)]), TestArchive::default());
        server.omit_uidnext();

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.stored(1), uids(251..=400));
        assert_eq!(archive.position(1), 400);

        // `401:*` returns message 400 again, which must not be fetched.
        server.take_commands();
        assert_eq!(sync(&server, &archive, &mut SyncMemory::default()).await.unwrap(), (400, 1));
        assert_eq!(server.take_commands(), ["SELECT \"Archive\"", "UID SEARCH UID 401:*"]);
    }

    /// Under a new UIDVALIDITY the UIDs belong to other messages.
    #[tokio::test]
    async fn failed_checks_are_forgotten_when_uidvalidity_changes() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        memory.failed_checks.extend([((1, 7, 5), 1), ((1, 1, 6), 1), ((2, 7, 5), 1)]);

        // From the end, so that nothing arrives.
        let mut session = server.connect().await.unwrap();
        sync_with(&mut session, &archive, 400, &mut memory).await.unwrap();

        let mut left: Vec<_> = memory.failed_checks.into_keys().collect();
        left.sort_unstable();
        assert_eq!(left, [(1, 1, 6), (2, 7, 5)], "other folders keep theirs");
    }

    /// UID 100 is another message now. The outdated record is dropped last, and
    /// also if a crash left it behind.
    #[tokio::test]
    async fn records_from_another_uidvalidity_are_dropped() {
        for (known, position, changes) in [(9, 300, vec!["position", "locations", "unreadable"]), (1, 0, vec!["unreadable"])] {
            let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
            archive.add_unreadable(1, 9, 100, now).await;
            archive.add_unreadable(1, 1, 50, now).await;
            archive.set_position(1, known, position);
            let folder = folder(1, "Archive");
            let mut session = server.connect().await.unwrap();

            in_time(sync_folder(&mut session, &archive.context(), &folder, &mut SyncMemory::default()))
                .await
                .unwrap();

            assert_eq!(archive.take_changes()[..changes.len()], changes);
            assert_eq!(archive.unreadable_uids(), [50], "the current one is kept");
            assert_eq!(archive.stored(1), [uids(1..=49), uids(51..=400)].concat());
        }
    }

    // --- Further rules ---

    #[tokio::test]
    async fn a_refusal_after_everything_arrived_is_harmless() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|folders, command| command.is_fetch().then(|| Reply::tagged(command.messages_except(folders, 0..=0), REFUSED)));

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_complete(&archive);
    }

    #[tokio::test]
    async fn messages_may_arrive_in_any_order() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(on_fetch(1, |_, _| {
            Reply::close((101..=200).rev().chain(1..=50).map(message).collect::<String>())
        }));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

        assert_eq!(sync(&server, &archive, &mut SyncMemory::default()).await.unwrap(), (400, 1));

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

                let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

            let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

        let result = sync_with(&mut session, &archive, 398, &mut SyncMemory::default()).await;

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

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

                sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

                assert_eq!(archive.stored(1), uids(1..=1500), "{form:?}");
                assert_eq!(archive.position(1), 1500);
                let commands = server.take_commands();
                assert_eq!(commands[1..3], [first_search, "UID SEARCH UID 1:500"]);

                // A restart has nothing left to fetch.
                server.script(|_, _| None);
                sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();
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

            sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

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

            let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

            let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        let error = "Infrastructure error: UID SEARCH for \"Archive\" failed: the server sent no search result";
        assert_stopped_at(&server, &archive, &failure, 0, error).await;
    }

    /// The server reports UID 1 as the lowest it got to, but lists only the
    /// newest 1,000.
    #[tokio::test]
    async fn a_limited_search_is_continued_below_the_lowest_uid_it_listed() {
        let (server, archive) = (TestServer::new([("Archive", 1..=1500)]), TestArchive::default());
        server.script(|folders, command| {
            if !command.text.starts_with("UID SEARCH") {
                return None;
            }
            let newest = folders["Archive"].range(command.uids.clone()).rev().take(1000);
            let list: Vec<String> = newest.map(u32::to_string).collect();
            Some(Reply::tagged(format!("* SEARCH {}\r\n", list.join(" ")), "OK [MESSAGELIMIT 1000 1] partial"))
        });

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.stored(1), uids(1..=1500));
        assert_eq!(server.take_commands()[1..3], ["UID SEARCH UID 1:1500", "UID SEARCH UID 1:500"]);
    }

    /// The server claims to be done, but lists nothing where messages exist.
    #[tokio::test]
    async fn a_limited_search_that_lists_nothing_is_an_error() {
        const CANNOT_CONTINUE: &str = "Infrastructure error: UID SEARCH for \"Archive\" failed: the server limited the search and can't continue it";

        // While listing new messages.
        let (server, archive) = (TestServer::new([("Archive", 1..=1500)]), TestArchive::default());
        server.script(|folders, command| match command.text.as_str() {
            "UID SEARCH UID 1:1500" => {
                let list: Vec<String> = folders["Archive"].range(501..).map(u32::to_string).collect();
                Some(Reply::tagged(format!("* SEARCH {}\r\n", list.join(" ")), "OK [MESSAGELIMIT 1000 1] partial"))
            }
            "UID SEARCH UID 1:500" => Some(Reply::tagged("* SEARCH\r\n", "OK [MESSAGELIMIT 1000 1] partial")),
            _ => None,
        });
        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();
        assert_eq!(failure.error.to_string(), CANNOT_CONTINUE);
        assert_eq!(archive.position(1), 0);
        assert_eq!(archive.stored(1), [] as [u32; 0]);

        // While confirming that a message is gone.
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut leave_out = leave_out(2);
        server.script(move |folders, command| {
            if command.text == "UID SEARCH UID 2:2" {
                return Some(Reply::tagged("* SEARCH\r\n", "OK [MESSAGELIMIT 1000 2] partial"));
            }
            leave_out(folders, command)
        });
        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();
        assert_stopped_at(&server, &archive, &failure, 1, CANNOT_CONTINUE).await;
    }

    #[tokio::test]
    async fn messages_missing_from_a_limited_fetch_are_fetched_alone() {
        for (untagged, end) in [("", "OK [MESSAGELIMIT 50 151] partial"), ("* NO [MESSAGELIMIT 50 151] partial\r\n", "OK")] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(on_fetch(1, move |folders, command| {
                Reply::tagged(command.messages_except(folders, 1..=150) + untagged, end)
            }));

            sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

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

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();
        assert_eq!(archive.saved(), [saved(200, false), saved(400, false), saved(400, true)]);

        // A pass with no new mail counts too.
        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();
        assert_eq!(archive.saved()[3..], [saved(400, true)]);
    }

    #[tokio::test]
    async fn a_uidvalidity_change_starts_again_without_counting_as_synced() {
        let (server, archive) = (archive_server(), TestArchive::default());
        // From the old UIDs, so it must not apply to the new ones.
        let mut memory = SyncMemory {
            one_at_a_time: HashMap::from([((1, 9), 1..=200)]),
            ..SyncMemory::default()
        };
        server.script(|_, command| command.is_fetch().then(|| Reply::tagged("", REFUSED)));
        let mut session = server.connect().await.unwrap();
        archive.set_position(1, 9, 300);
        let folder = folder(1, "Archive");

        sync_folder(&mut session, &archive.context(), &folder, &mut memory).await.unwrap_err();

        let reset = Saved {
            folder: 1,
            uidvalidity: 1,
            uid: 0,
            synced: false,
        };
        assert_eq!(archive.saved(), [reset]);
        assert!(server.take_commands().iter().any(|command| command.starts_with("UID FETCH 1:200 ")));
    }

    /// The server lost some mail, or gave out its UIDs again. There must be a
    /// trace of it, since the next message may get a UID below the position.
    #[tokio::test]
    async fn a_uidnext_below_the_position_is_logged() {
        for (position, warnings) in [(400, 0), (401, 1)] {
            let (server, archive) = (archive_server(), TestArchive::default());
            let (logs, _guard) = Logs::capture();
            let mut session = server.connect().await.unwrap();

            let result = sync_with(&mut session, &archive, position, &mut SyncMemory::default()).await;

            assert_eq!(result.unwrap(), (position, 1), "the position stays");
            // `402:*` returns message 400, which must not be fetched.
            let search = (warnings == 1).then_some("UID SEARCH UID 402:*");
            let expected: Vec<&str> = std::iter::once("SELECT \"Archive\"").chain(search).collect();
            assert_eq!(server.take_commands(), expected);
            assert_eq!(archive.stored(1), [] as [u32; 0]);
            assert!(archive.synced(1));
            assert_eq!(logs.with("WARN").len(), warnings);
            assert_eq!(logs.with("UIDNEXT").len(), warnings);
        }
    }

    /// A UIDNEXT that is wrong must not hide new mail.
    #[tokio::test]
    async fn new_mail_is_found_despite_a_uidnext_below_the_position() {
        for uidnext in [0, 1, 300, 398] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(move |_, command| {
                let select = command.text.starts_with("SELECT");
                select.then(|| Reply::tagged(format!("* OK [UIDVALIDITY 1] valid\r\n* OK [UIDNEXT {uidnext}] next\r\n"), "OK selected"))
            });
            let mut session = server.connect().await.unwrap();

            let result = sync_with(&mut session, &archive, 398, &mut SyncMemory::default()).await;

            assert_eq!(result.unwrap(), (400, 1));
            assert_eq!(archive.stored(1), [399, 400]);
            assert_eq!(server.take_commands()[1], "UID SEARCH UID 399:*");
        }
    }

    // --- Cancelling ---

    /// A pass on a new connection that is cancelled before it is complete.
    pub(super) async fn sync_cancelled(server: &TestServer, archive: &TestArchive, memory: &mut SyncMemory, cancel: &CancellationToken) {
        let (logs, _guard) = Logs::capture();
        let context = SyncContext {
            cancel: cancel.clone(),
            ..archive.context()
        };
        let mut session = server.connect().await.unwrap();

        let failure = in_time(sync_folder(&mut session, &context, &folder(1, "Archive"), memory)).await.unwrap_err();

        assert!(cancel.is_cancelled());
        assert!(matches!(failure.error, Error::Cancelled), "{}", failure.error);
        assert_eq!(failure.connection, ConnectionState::Unread, "the connection can't be used again");
        assert_eq!(logs.with("WARN"), [] as [String; 0]);
    }

    fn assert_nothing_remembered(memory: &SyncMemory) {
        assert!(memory.one_at_a_time.is_empty() && memory.closed_on.is_empty() && memory.failed_checks.is_empty());
    }

    #[tokio::test]
    async fn cancelling_ends_a_stalled_command() {
        for (command, position) in [("SELECT", 0), ("UID SEARCH", 0), ("UID FETCH 1:200 ", 0), ("UID FETCH 201:400 ", 200)] {
            let (server, archive, cancel) = (archive_server(), TestArchive::default(), CancellationToken::new());
            let mut memory = SyncMemory::default();
            server.script(stall_on(command, &cancel));

            sync_cancelled(&server, &archive, &mut memory, &cancel).await;

            assert!(server.take_commands().last().unwrap().starts_with(command), "nothing follows it");
            assert_eq!(archive.position(1), position);
            assert!(!archive.synced(1));
            assert_nothing_remembered(&memory);

            server.script(|_, _| None);
            sync(&server, &archive, &mut memory).await.unwrap();
            assert_complete(&archive);
            assert_eq!(archive.stored_log().len(), 400, "nothing is downloaded twice");
        }
    }

    /// The folder may still exist.
    #[tokio::test]
    async fn cancelling_after_a_refused_select_is_not_a_refusal() {
        let (server, archive, cancel) = (archive_server(), TestArchive::default(), CancellationToken::new());
        let mut stall = stall_on("LIST", &cancel);
        server.script(move |folders, command| {
            let select = command.text.starts_with("SELECT");
            select.then(|| Reply::tagged("", REFUSED)).or_else(|| stall(folders, command))
        });

        sync_cancelled(&server, &archive, &mut SyncMemory::default(), &cancel).await;
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_partway_through_a_message_keeps_those_before_it() {
        let (server, archive, cancel) = (archive_server(), TestArchive::default(), CancellationToken::new());
        let mut memory = SyncMemory::default();
        // Once the client waits for the rest of message 51.
        cancel_when_idle(&cancel);
        server.script(on_fetch(1, move |folders, command| {
            Reply::stall(command.messages_except(folders, 51..=u32::MAX) + "* 51 FETCH (UID 51 BODY[] {500}\r\nabc")
        }));

        sync_cancelled(&server, &archive, &mut memory, &cancel).await;

        assert_eq!(archive.stored_log(), uids(1..=50));
        assert_eq!(archive.position(1), 50);
        assert_nothing_remembered(&memory);
        fetched(&server);
        sync(&server, &archive, &mut memory).await.unwrap();
        assert_eq!(fetched(&server), ["51:250", "251:400"]);
        assert_complete(&archive);
    }

    /// The server is healthy, and the rest of the batch has already arrived.
    #[tokio::test]
    async fn cancelling_during_a_save_finishes_only_that_message() {
        let (server, archive, cancel) = (archive_server(), TestArchive::default(), CancellationToken::new());
        archive.cancel_during(120, &cancel);

        sync_cancelled(&server, &archive, &mut SyncMemory::default(), &cancel).await;

        assert_eq!(archive.begun(), uids(1..=120));
        assert_eq!(archive.stored_log(), uids(1..=120));
        assert_eq!(archive.position(1), 120);
        assert!(!archive.synced(1));
    }

    /// Message 200 is the last of its batch, so the position is that of a whole
    /// batch, but the next one isn't asked for.
    #[tokio::test]
    async fn cancelling_during_the_last_save_of_a_batch_starts_no_other() {
        let (server, archive, cancel) = (archive_server(), TestArchive::default(), CancellationToken::new());
        archive.cancel_during(200, &cancel);

        sync_cancelled(&server, &archive, &mut SyncMemory::default(), &cancel).await;

        assert_eq!(archive.position(1), 200);
        assert_eq!(fetched(&server), ["1:200"]);
    }

    /// Its folder's row is gone, so the position can't be saved. That is no
    /// reason for a warning.
    #[tokio::test]
    async fn cancelling_the_sync_of_a_deleted_account_is_quiet() {
        let (server, archive, cancel) = (archive_server(), TestArchive::default(), CancellationToken::new());
        archive.cancel_during(5, &cancel);
        let rows = archive.clone();
        server.script(move |_, command| {
            if command.is_fetch() {
                rows.remove_folder(1);
            }
            None
        });

        sync_cancelled(&server, &archive, &mut SyncMemory::default(), &cancel).await;

        assert_eq!(archive.begun(), uids(1..=5));
        assert_eq!(archive.saved(), []);
    }

    // --- Silence ---

    /// A pass on a new connection from the saved position, which may take
    /// hours. Only for tests with paused time.
    pub(super) async fn slow_sync(server: &TestServer, archive: &TestArchive, memory: &mut SyncMemory) -> Result<ConnectionState, SyncFailure> {
        let mut session = server.connect().await.unwrap();
        let folder = folder(1, "Archive");
        let synced = in_paused_time(sync_folder(&mut session, &archive.context(), &folder, memory)).await;
        synced.map(|synced| synced.connection)
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_download_arrives_complete() {
        let large = format!("Subject: large\r\n\r\n{}", "x".repeat(100_000));
        // The second one byte by byte.
        for (body, size) in [(large.as_str(), 1000), ("Subject: small\r\n\r\nhi", 1)] {
            let (server, archive) = (TestServer::new([("Archive", 1..=1)]), TestArchive::default());
            let answer = format!("* 1 FETCH (UID 1 BODY[] {{{}}}\r\n{body})\r\n", body.len());
            server.script(move |_, command| {
                command
                    .is_fetch()
                    .then(|| Reply::tagged(answer.clone(), "OK").in_pieces(size, Duration::from_secs(50)))
            });
            let started = Instant::now();

            slow_sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

            assert!(started.elapsed() > Duration::from_mins(45));
            assert_eq!(archive.last_body(), body);
            assert_eq!((archive.position(1), archive.synced(1)), (1, true));
        }
    }

    /// Partway through the first message, and through message 251.
    #[tokio::test(start_paused = true)]
    async fn a_download_that_stops_saves_only_what_came_before() {
        for (batch, range, last) in [(1, "1:200", 0), (2, "201:400", 250)] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(on_fetch(batch, move |folders, command| {
                let next = last + 1;
                let part = format!("* {next} FETCH (UID {next} BODY[] {{500}}\r\nabc");
                Reply::stall(command.messages_except(folders, next..=u32::MAX) + &part)
            }));
            let mut memory = SyncMemory::default();
            let started = Instant::now();

            let failure = slow_sync(&server, &archive, &mut memory).await.unwrap_err();

            assert_eq!(started.elapsed().as_secs(), 60);
            assert_eq!(failure.connection, ConnectionState::Closed);
            assert_eq!(failure.progressed, last > 0);
            assert_eq!(archive.stored(1), uids(1..=last));
            assert_eq!(archive.saved().is_empty(), last == 0);
            assert_eq!(memory.one_at_a_time.len(), 1, "as when the connection closes");
            let error = format!("Infrastructure error: UID FETCH {range} for \"Archive\" failed: mail.example.com:993 sent nothing for 60 seconds");
            assert_stopped_at(&server, &archive, &failure, last, &error).await;
        }
    }

    /// The server is slow too, but never for as long as the limit.
    #[tokio::test(start_paused = true)]
    async fn slow_saves_do_not_time_out_the_next_command() {
        let (server, archive) = (archive_server(), TestArchive::default());
        archive.save_slowly(Duration::from_mins(2));
        archive.set_needs_check(1);
        server.script(|folders, command| {
            command
                .is_fetch()
                .then(|| Reply::tagged(command.messages_except(folders, 0..=0), "OK").after(Duration::from_secs(59)))
        });

        slow_sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_complete(&archive);
        assert!(!archive.needs_check(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_without_an_answer_times_out() {
        for command in ["SELECT", "UID SEARCH"] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(move |_, received| received.text.starts_with(command).then(|| Reply::stall("")));

            let failure = slow_sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

            assert_eq!(failure.connection, ConnectionState::Closed);
            let error = format!("Infrastructure error: {command} for \"Archive\" failed: mail.example.com:993 sent nothing for 60 seconds");
            assert_stopped_at(&server, &archive, &failure, 0, &error).await;
        }
    }

    /// Without the list, nobody knows whether the folder is gone.
    #[tokio::test(start_paused = true)]
    async fn a_refused_folder_is_not_gone_if_the_list_times_out() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| match command.text.as_str() {
            "SELECT \"Archive\"" => Some(Reply::tagged("", REFUSED)),
            _ => Some(Reply::stall("")),
        });

        let failure = slow_sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        assert_eq!(failure.error.to_string(), REFUSED_ERROR);
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_that_the_server_does_not_take_times_out() {
        let archive = TestArchive::default();
        let mut session = deaf_server().await;
        let started = Instant::now();

        let folder = folder(1, "Archive");
        let synced = in_paused_time(sync_folder(&mut session, &archive.context(), &folder, &mut SyncMemory::default())).await;

        let failure = synced.unwrap_err();
        assert_eq!(started.elapsed().as_secs(), 60);
        assert_eq!(failure.connection, ConnectionState::Closed);
        assert_eq!(
            failure.error.to_string(),
            "Infrastructure error: SELECT for \"Archive\" failed: mail.example.com:993 sent nothing for 60 seconds"
        );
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

            let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

            let error = format!("Infrastructure error: the server refused to send mail from \"Archive\": {text}");
            assert_stopped_at(&server, &archive, &failure, 0, &error).await;
        }
    }

    #[tokio::test]
    async fn a_refused_folder_that_is_not_listed_is_gone() {
        let (server, archive) = (TestServer::new([("Sent", 1..=3)]), TestArchive::default());

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

            let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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

            let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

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
            let listed = in_time(commands::list(&mut session, &CancellationToken::new())).await.unwrap();
            assert_eq!(listed[0].delimiter.as_deref(), Some(delimiter));

            let folder = folder(1, &listed[0].name);
            in_time(sync_folder(&mut session, &archive.context(), &folder, &mut SyncMemory::default()))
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

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_complete(&archive);
    }

    #[tokio::test]
    async fn a_connection_closed_by_select_is_an_error() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| command.text.starts_with("SELECT").then(|| Reply::close("")));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        let error = "Infrastructure error: SELECT for \"Archive\" failed: the connection closed";
        assert_stopped_at(&server, &archive, &failure, 0, error).await;
    }
}

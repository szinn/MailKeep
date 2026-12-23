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
use chrono::{DateTime, Utc};
use mk_core::{
    Error, RepositoryError,
    account::AccountId,
    folder::{FolderId, FolderService},
    imap::{FolderConfig, SyncState, SyncStatus},
    ingest::{IngestRequest, IngestService},
    message::MessageService,
    unreadable::{UnreadableMessage, UnreadableMessageService},
};
use tokio::sync::Mutex;

use crate::commands::{self, CommandError, Transport};

/// Most messages fetched, and then saved, together.
const FETCH_BATCH: usize = 200;

/// Most messages tried as the check that the server still sends mail. More than
/// one, since an archived message may itself have become unreadable.
const CHECK_MESSAGES: usize = 3;

/// How far below the position to look for archived messages for that check,
/// before searching the whole folder.
const CHECK_RANGE: u32 = 1000;

/// How many messages may be refused in a row before that check. It doubles
/// after each check that succeeds, up to the maximum, so that many unreadable
/// messages need few checks, and a server that stops sending mail is asked for
/// only a few more.
const FIRST_UNCHECKED: usize = 2;
const MAX_UNCHECKED: usize = 16;

/// Most unreadable messages tried again in one pass over a folder, so that they
/// can't hold up new mail for long.
const RETRIES_PER_PASS: usize = 10;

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
    pub status: Arc<Mutex<SyncStatus>>,
}

/// What a sync task remembers between passes, by folder and UIDVALIDITY, since
/// UIDs mean nothing under another one.
#[derive(Debug, Default)]
pub(crate) struct SyncMemory {
    /// The UIDs of each folder's last batch that the connection closed on. They
    /// are fetched one at a time from then on, so that one unreadable message
    /// can't keep the rest of its batch from arriving.
    one_at_a_time: HashMap<(FolderId, u32), RangeInclusive<u32>>,
    /// How often the connection closed on a message that was asked for alone,
    /// by UID.
    closed_on: HashMap<(FolderId, u32, u32), u32>,
    /// How often a message didn't arrive as a check that the server sends mail,
    /// by UID. Only decides which are tried first, never what is recorded.
    failed_checks: HashMap<(FolderId, u32, u32), u32>,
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

/// How to get a run of messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fetch {
    /// In one range.
    Together,
    Alone,
    /// Not now: they are recorded as unreadable.
    Skip,
}

/// SELECT a folder, check UIDVALIDITY, list the UIDs above the saved position,
/// then fetch and store them in batches, saving the position after each. Then
/// try again a few of the messages that couldn't be downloaded before.
///
/// The position is read from the database here, so that every pass continues
/// where the last one stopped. If it can't be read, or the folder's row is
/// gone, the pass fails before anything is asked of the server.
///
/// Returns the state of the connection. It isn't `Ready` if it closed on a
/// message that was tried again, which doesn't fail the pass.
///
/// The saved position never passes a message that wasn't stored, recorded as
/// unreadable or confirmed gone (see [`position_after`]). `last_synced_at` is
/// updated only when everything listed is accounted for.
pub(crate) async fn sync_folder<T: Transport>(
    session: &mut Session<T>,
    context: &SyncContext,
    folder: &FolderConfig,
    memory: &mut SyncMemory,
) -> Result<ConnectionState, SyncFailure> {
    let account = context.account_label.as_str();
    let saved = context.folders.get_folder(context.account_id, folder.id).await?;
    let saved = saved.ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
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
    let mut position = saved.last_uid;
    if let Some(known) = saved.uidvalidity
        && known != uidvalidity
    {
        handle_uidvalidity_change(folder.id, uidvalidity, &context.folders, &context.messages).await?;
        position = 0;
    }
    let start = position;
    memory.failed_checks.retain(|(id, validity, _), _| *id != folder.id || *validity == uidvalidity);
    let records = current_records(context, folder.id, uidvalidity).await?;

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

    let mut pass = Pass {
        context,
        folder,
        uidvalidity,
        memory,
        start,
        position,
        listed: &listed,
        unreadable: records.iter().map(|record| record.uid).collect(),
        downloaded: false,
        archived: BTreeSet::new(),
        not_looked_up: start,
        good_check: None,
        max_unchecked: FIRST_UNCHECKED,
    };
    let mut stored = 0;
    let mut rest = listed.as_slice();
    while let Some(next) = rest.first() {
        // Everything in a batch is fetched the same way. A range can't include
        // a message that is to be skipped or asked for alone.
        let how = pass.how_to_fetch(*next);
        let size = rest.iter().take(FETCH_BATCH).take_while(|uid| pass.how_to_fetch(**uid) == how).count();
        let (uids, later) = rest.split_at(size);
        rest = later;

        let mut batch = Batch::new(&mut pass, uids);
        let result = batch.fetch(session, how).await;
        stored += batch.stored.len();
        let reached = position_after(batch.pass.position, uids, &batch.accounted);

        // Save what is safe even if the batch failed.
        let saved = if reached > pass.position {
            context.folders.record_sync_progress(folder.id, uidvalidity, reached, None).await
        } else {
            Ok(())
        };
        if let Err(failure) = result {
            if let Err(e) = saved {
                tracing::warn!(account, folder = %folder.path, error = %e, "could not save the sync position");
            }
            if failure.connection == ConnectionState::Closed && how == Fetch::Together {
                pass.memory.one_at_a_time.insert((folder.id, uidvalidity), uids[0]..=uids[size - 1]);
            }
            return Err(failure);
        }
        saved?;
        pass.position = reached;
    }

    let (arrived, connection) = pass.try_again(session, records).await?;
    stored += arrived;
    let position = pass.position;

    // The pass is complete, even if it found nothing new: `last_synced_at` says
    // when the folder was last known to be current, not when mail last arrived.
    let saved = context
        .folders
        .record_sync_progress(folder.id, uidvalidity, position, Some((context.clock)()))
        .await;
    saved.map_err(|error| SyncFailure { error, connection })?;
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
    Ok(connection)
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

/// The position that is safe to save after a batch: the highest of its UIDs
/// that is accounted for along with every one below it. `uids` is ascending.
///
/// This is the only place that decides how far the position moves.
fn position_after(position: u32, uids: &[u32], accounted: &BTreeSet<u32>) -> u32 {
    uids.iter().take_while(|uid| accounted.contains(uid)).last().copied().unwrap_or(position)
}

/// One pass over the selected folder.
struct Pass<'a> {
    context: &'a SyncContext,
    folder: &'a FolderConfig,
    uidvalidity: u32,
    memory: &'a mut SyncMemory,
    /// The position at the start.
    start: u32,
    /// The last saved position.
    position: u32,
    /// The new messages, ascending.
    listed: &'a [u32],
    /// The UIDs recorded as unreadable.
    unreadable: BTreeSet<u32>,
    /// Whether any of the folder's messages has arrived in this pass, and so
    /// on this connection.
    downloaded: bool,
    /// Messages known to be in the archive: those stored in this pass, and
    /// older ones once [`Batch::find_archived`] has looked them up.
    archived: BTreeSet<u32>,
    /// Archived messages up to this UID haven't been looked up yet.
    not_looked_up: u32,
    /// The last message that arrived as a check that the server sends mail.
    good_check: Option<u32>,
    /// How many messages may be refused before the next check.
    max_unchecked: usize,
}

impl Pass<'_> {
    fn how_to_fetch(&self, uid: u32) -> Fetch {
        if self.unreadable.contains(&uid) {
            Fetch::Skip
        } else if self.memory.asks_alone(self.folder.id, self.uidvalidity, uid) {
            Fetch::Alone
        } else {
            Fetch::Together
        }
    }

    /// The key of a message in [`SyncMemory::closed_on`].
    fn key(&self, uid: u32) -> (FolderId, u32, u32) {
        (self.folder.id, self.uidvalidity, uid)
    }

    /// How often the connection closed on a message.
    fn closed_count(&self, uid: u32) -> u32 {
        self.memory.closed_on.get(&self.key(uid)).copied().unwrap_or(0)
    }

    fn failed_checks(&self, uid: u32) -> u32 {
        self.memory.failed_checks.get(&self.key(uid)).copied().unwrap_or(0)
    }

    /// Forgets the failures of a message that has arrived.
    fn arrived(&mut self, uid: u32) {
        let key = self.key(uid);
        self.memory.closed_on.remove(&key);
        self.memory.failed_checks.remove(&key);
        self.downloaded = true;
    }

    /// Asks again for the recorded messages that are due, the longest overdue
    /// first. Returns how many arrived, and the state of the connection.
    ///
    /// The server failing again is no reason to fail the pass. Only a failure
    /// of our own is, such as a full disk.
    async fn try_again<T: Transport>(&mut self, session: &mut Session<T>, records: Vec<UnreadableMessage>) -> Result<(usize, ConnectionState), SyncFailure> {
        let clock = &self.context.clock;
        let now = clock();
        let mut due: Vec<_> = records.into_iter().filter(|record| record.next_try_at <= now).collect();
        due.sort_by_key(|record| (record.next_try_at, record.uid));
        let (folder_id, uidvalidity) = (self.folder.id, self.uidvalidity);
        let unreadable = &self.context.unreadable;

        let mut arrived = 0;
        for uid in due.iter().take(RETRIES_PER_PASS).map(|record| record.uid) {
            let uids = [uid];
            let mut batch = Batch::new(self, &uids);
            let failure = match batch.fetch_one(session, uid).await {
                Ok(refusal) => refusal,
                Err(failure) if failure.connection == ConnectionState::Unread => return Err(failure),
                Err(failure) => Some(failure),
            };
            arrived += batch.stored.len();
            let connection = failure.as_ref().map_or(ConnectionState::Ready, |failure| failure.connection);
            let saved = match &failure {
                Some(failure) if !batch.accounted.contains(&uid) => {
                    tracing::debug!(account = %self.context.account_label, folder = %self.folder.path, uid, error = %failure.error, "message still can't be downloaded");
                    let error = failure.error.to_string();
                    unreadable.record_failure(folder_id, uidvalidity, uid, &error, clock()).await.map(|_| ())
                }
                _ => {
                    tracing::info!(account = %self.context.account_label, folder = %self.folder.path, uid, "unreadable message has arrived or is gone");
                    unreadable.remove(folder_id, uidvalidity, uid).await
                }
            };
            saved.map_err(|error| SyncFailure { error, connection })?;
            if connection == ConnectionState::Closed {
                return Ok((arrived, connection));
            }
        }
        Ok((arrived, ConnectionState::Ready))
    }
}

/// Messages listed by the server that are fetched and saved together.
struct Batch<'p, 'a> {
    pass: &'p mut Pass<'a>,
    /// Ascending.
    uids: &'p [u32],
    /// The UIDs the position may move past: stored, recorded as unreadable, or
    /// confirmed gone from the server.
    accounted: BTreeSet<u32>,
    stored: BTreeSet<u32>,
    /// Messages that failed alone since the last one arrived. They may be
    /// unreadable, or the server may have stopped sending mail.
    refused: Vec<(u32, SyncFailure)>,
}

impl<'p, 'a> Batch<'p, 'a> {
    fn new(pass: &'p mut Pass<'a>, uids: &'p [u32]) -> Self {
        Self {
            pass,
            uids,
            accounted: BTreeSet::new(),
            stored: BTreeSet::new(),
            refused: vec![],
        }
    }

    /// Accounts for every message in the batch, or fails.
    async fn fetch<T: Transport>(&mut self, session: &mut Session<T>, how: Fetch) -> Result<(), SyncFailure> {
        match how {
            Fetch::Skip => {
                self.accounted.extend(self.uids);
                return Ok(());
            }
            Fetch::Together => {
                // The UIDs between those listed don't exist, so one range will
                // do.
                let (first, last) = (self.uids[0], self.uids[self.uids.len() - 1]);
                if let Some(refusal) = self.store_range(session, first, last).await? {
                    let (account, folder) = (&self.pass.context.account_label, &self.pass.folder.path);
                    tracing::warn!(%account, %folder, first, last, %refusal, "server refused a batch");
                }
                self.confirm_gone(session, &self.missing()).await?;
            }
            Fetch::Alone => {}
        }
        for uid in self.missing() {
            // It may have come with the answer about another one.
            if self.accounted.contains(&uid) {
                continue;
            }
            self.fetch_alone(session, uid).await?;
            // One may be unreadable. Several in a row look like throttling, so
            // find out before asking for the rest.
            if self.refused.len() >= self.pass.max_unchecked {
                self.settle(session).await?;
            }
        }
        self.settle(session).await
    }

    fn missing(&self) -> Vec<u32> {
        self.uids.iter().copied().filter(|uid| !self.accounted.contains(uid)).collect()
    }

    /// Asks for a message that didn't arrive with its batch. If the server
    /// refuses it, it goes to `refused` for [`Self::settle`] to decide.
    async fn fetch_alone<T: Transport>(&mut self, session: &mut Session<T>, uid: u32) -> Result<(), SyncFailure> {
        let key = self.pass.key(uid);
        let closed_before = self.pass.closed_count(uid);
        // If the connection closes again, it is too late to check.
        let server_works = closed_before > 0 && (self.pass.downloaded || self.server_sends_mail(session, Some(uid)).await?);

        match self.fetch_one(session, uid).await {
            Ok(None) => {
                self.pass.memory.closed_on.remove(&key);
                // It was still missing before, so it arrived just now, after
                // the others were refused.
                if self.stored.contains(&uid) {
                    self.record_refused().await?;
                }
                Ok(())
            }
            Ok(Some(refusal)) => {
                self.refused.push((uid, refusal));
                Ok(())
            }
            Err(failure) => {
                if failure.connection == ConnectionState::Closed && !self.accounted.contains(&uid) {
                    self.pass.memory.closed_on.insert(key, closed_before + 1);
                    // The pass fails either way, but the next one can go on
                    // after this message.
                    if server_works && let Err(e) = self.record(uid, &failure.error).await {
                        tracing::warn!(account = %self.pass.context.account_label, folder = %self.pass.folder.path, uid, error = %e, "could not record an unreadable message");
                    }
                }
                Err(failure)
            }
        }
    }

    /// Asks for one message alone. Returns why it didn't come, or `None` if it
    /// is accounted for.
    async fn fetch_one<T: Transport>(&mut self, session: &mut Session<T>, uid: u32) -> Result<Option<SyncFailure>, SyncFailure> {
        let refusal = self.store_range(session, uid, uid).await?;
        // It may have been deleted since it was listed.
        if !self.accounted.contains(&uid) {
            self.confirm_gone(session, &[uid]).await?;
        }
        if self.accounted.contains(&uid) {
            return Ok(None);
        }
        let refusal = refusal.unwrap_or_else(|| CommandError::Refused(format!("message {uid} was left out")));
        Ok(Some(SyncFailure::from_command(&self.pass.folder.path, "UID FETCH", &refusal)))
    }

    /// Records the refused messages if the server still sends other mail.
    /// Otherwise it is refusing everything, and nothing is recorded.
    async fn settle<T: Transport>(&mut self, session: &mut Session<T>) -> Result<(), SyncFailure> {
        if self.refused.is_empty() {
            return Ok(());
        }
        if self.server_sends_mail(session, None).await? {
            self.pass.max_unchecked = (self.pass.max_unchecked * 2).min(MAX_UNCHECKED);
            return Ok(self.record_refused().await?);
        }
        Err(self.refused.swap_remove(0).1)
    }

    /// Call only when a message has arrived since they were refused.
    async fn record_refused(&mut self) -> Result<(), Error> {
        for (uid, refusal) in std::mem::take(&mut self.refused) {
            self.record(uid, &refusal.error).await?;
        }
        Ok(())
    }

    /// Records a message as unreadable, so that the position may pass it.
    async fn record(&mut self, uid: u32, error: &Error) -> Result<(), Error> {
        let Pass {
            context, folder, uidvalidity, ..
        } = *self.pass;
        let now = (context.clock)();
        context.unreadable.record_failure(folder.id, uidvalidity, uid, &error.to_string(), now).await?;
        tracing::warn!(account = %context.account_label, folder = %folder.path, uid, %error, "message can't be downloaded; recorded to try again later");
        self.accounted.insert(uid);
        self.pass.unreadable.insert(uid);
        let key = self.pass.key(uid);
        self.pass.memory.closed_on.remove(&key);
        Ok(())
    }

    /// Whether the server sends any message of this folder now, other than
    /// `asking`, the one about to be asked for. What arrives is not stored.
    ///
    /// Tries the one that arrived last time, then those that never failed as a
    /// check: the newest archived ones, then the newest new ones. The rest
    /// follow, the least failed first. So each pass moves on to others, and a
    /// few unreadable messages can't block the folder.
    async fn server_sends_mail<T: Transport>(&mut self, session: &mut Session<T>, asking: Option<u32>) -> Result<bool, SyncFailure> {
        self.find_archived(session, asking).await?;
        let archived = &self.pass.archived;
        let new = self.pass.listed.iter().rev().filter(|uid| !archived.contains(uid));
        let known = self.pass.good_check;
        let all = known
            .iter()
            .chain(archived.iter().rev().chain(new).filter(|uid| Some(**uid) != known))
            .copied()
            .filter(|uid| self.can_check_with(*uid, asking));
        let failures = |uid: &u32| self.pass.failed_checks(*uid);
        let mut candidates: Vec<u32> = all.clone().filter(|uid| failures(uid) == 0).take(CHECK_MESSAGES).collect();
        if candidates.len() < CHECK_MESSAGES {
            let mut failed: Vec<u32> = all.filter(|uid| failures(uid) > 0).collect();
            failed.sort_by_key(failures);
            candidates.extend(failed);
            candidates.truncate(CHECK_MESSAGES);
        }
        for uid in candidates {
            if self.arrives(session, uid).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether a message may be used to check the server: not one that is
    /// recorded or was refused.
    fn can_check_with(&self, uid: u32, asking: Option<u32>) -> bool {
        let pass = &self.pass;
        // If checks kept closing the connection, `asking` would never be asked
        // for. So don't use one that closed it more often than `asking` did.
        let may_close = asking.is_none_or(|asking| pass.closed_count(uid) <= pass.closed_count(asking));
        may_close && asking != Some(uid) && !pass.unreadable.contains(&uid) && !self.refused.iter().any(|(refused, _)| *refused == uid)
    }

    /// Looks up archived messages to check the server with, from the newest
    /// down, until there are enough that haven't failed as one. A partial list
    /// will do, since nothing is concluded from what is missing.
    async fn find_archived<T: Transport>(&mut self, session: &mut Session<T>, asking: Option<u32>) -> Result<(), SyncFailure> {
        while self.pass.not_looked_up > 0 {
            let usable = self.pass.archived.iter().rev();
            let usable = usable.filter(|uid| self.pass.failed_checks(**uid) == 0 && self.can_check_with(**uid, asking));
            if usable.take(CHECK_MESSAGES).count() == CHECK_MESSAGES {
                break;
            }
            let last = self.pass.not_looked_up;
            let first = if last == self.pass.start {
                last.saturating_sub(CHECK_RANGE - 1).max(1)
            } else {
                1
            };
            let found = commands::uid_search_some(session, first, last)
                .await
                .map_err(|e| SyncFailure::from_command(&self.pass.folder.path, "UID SEARCH", &e))?;
            // A server that limits its answers lists the highest UIDs.
            self.pass.not_looked_up = found.first().unwrap_or(&first) - 1;
            self.pass.archived.extend(found);
        }
        Ok(())
    }

    /// Downloads a message only to see whether it arrives.
    async fn arrives<T: Transport>(&mut self, session: &mut Session<T>, uid: u32) -> Result<bool, SyncFailure> {
        let mut arrived = false;
        let result = async {
            let mut messages = commands::uid_fetch(session, uid, uid).await?;
            while let Some(message) = messages.next().await? {
                arrived |= message.uid == uid;
            }
            Ok(())
        }
        .await;
        let key = self.pass.key(uid);
        if arrived {
            self.pass.arrived(uid);
            self.pass.good_check = Some(uid);
        } else {
            *self.pass.memory.failed_checks.entry(key).or_default() += 1;
        }
        match result {
            Ok(()) | Err(CommandError::Refused(_)) => Ok(arrived),
            Err(e) => {
                let failure = SyncFailure::from_command(&self.pass.folder.path, &format!("UID FETCH {uid}"), &e);
                if failure.connection == ConnectionState::Closed && !arrived {
                    *self.pass.memory.closed_on.entry(key).or_default() += 1;
                }
                Err(failure)
            }
        }
    }

    /// Fetches a range and stores what arrives. Returns the server's refusal,
    /// if any, since some messages may have arrived before it.
    async fn store_range<T: Transport>(&mut self, session: &mut Session<T>, first: u32, last: u32) -> Result<Option<CommandError>, SyncFailure> {
        let (context, folder) = (self.pass.context, self.pass.folder);
        let failed = |e| SyncFailure::from_command(&folder.path, &format!("UID FETCH {first}:{last}"), &e);
        let mut messages = commands::uid_fetch(session, first, last).await.map_err(failed)?;
        loop {
            let message = match messages.next().await {
                Ok(Some(message)) => message,
                Ok(None) => return Ok(None),
                Err(refusal @ CommandError::Refused(_)) => return Ok(Some(refusal)),
                Err(e) => return Err(failed(e)),
            };
            let uid = message.uid;
            context
                .ingest
                .ingest_raw(IngestRequest {
                    account_id: context.account_id,
                    folder_id: folder.id,
                    uid,
                    uidvalidity: self.pass.uidvalidity,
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
            self.stored.insert(uid);
            // It may not be the one that was asked for.
            self.refused.retain(|(refused, _)| *refused != uid);
            self.pass.arrived(uid);
            self.pass.archived.insert(uid);
            context.status.lock().await.messages_ingested_session += 1;
            tracing::debug!(account = %context.account_label, folder = %folder.path, uid, "ingested message");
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
            .map_err(|e| SyncFailure::from_command(&self.pass.folder.path, "UID SEARCH", &e))?;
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
    use super::*;
    use crate::test_server::{Command, Folders, Reply, Saved, TestArchive, TestServer, TestSession, folder, in_time, message};

    const REFUSED: &str = "NO [UNAVAILABLE] refused";
    const REFUSED_ERROR: &str = "Infrastructure error: the server refused to send mail from \"Archive\": [UNAVAILABLE] refused";

    fn archive_server() -> TestServer {
        TestServer::new([("Archive", 1..=400)])
    }

    async fn sync_with(session: &mut TestSession, archive: &TestArchive, position: u32, memory: &mut SyncMemory) -> Result<(u32, u32), SyncFailure> {
        sync_at(session, archive, position, memory)
            .await
            .map(|_| (archive.position(1), archive.row(1).0))
    }

    async fn sync_at(session: &mut TestSession, archive: &TestArchive, position: u32, memory: &mut SyncMemory) -> Result<ConnectionState, SyncFailure> {
        archive.set_position(1, 1, position);
        let context = archive.context();
        let folder = folder(1, "Archive");
        in_time(sync_folder(session, &context, &folder, memory)).await
    }

    /// Syncs on a new connection from the saved position.
    async fn sync(server: &TestServer, archive: &TestArchive, memory: &mut SyncMemory) -> Result<(u32, u32), SyncFailure> {
        let mut session = server.connect().await.unwrap();
        sync_with(&mut session, archive, archive.position(1), memory).await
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
        sync(server, archive, &mut SyncMemory::default()).await.unwrap();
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
    fn fetched(server: &TestServer) -> Vec<String> {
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
    fn close_at(uid: u32) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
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
        assert_eq!(fetched(&server), ["1:200", "51", "52", "50", "49", "48"]);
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

    fn assert_only_100_is_missing(archive: &TestArchive) {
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

    // --- Unreadable messages ---

    /// Refuses `uids` whenever they are asked for, and sends the others.
    fn refuse(refused: RangeInclusive<u32>) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |folders, command| {
            let hit = command.uids.start() <= refused.end() && refused.start() <= command.uids.end();
            (command.is_fetch() && hit).then(|| Reply::tagged(command.messages_except(folders, refused.clone()), REFUSED))
        }
    }

    async fn sync_from(server: &TestServer, archive: &TestArchive, position: u32, now: DateTime<Utc>) -> Result<ConnectionState, SyncFailure> {
        archive.set_time(now);
        let mut session = server.connect().await.unwrap();
        sync_at(&mut session, archive, position, &mut SyncMemory::default()).await
    }

    fn hours(n: i64) -> chrono::Duration {
        chrono::Duration::hours(n)
    }

    /// Even if every pass starts from the same position, and after a restart.
    #[tokio::test]
    async fn a_recorded_message_is_not_asked_for_until_it_is_due() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        server.script(refuse(100..=100));

        let connection = sync_from(&server, &archive, 0, now).await.unwrap();

        assert_eq!(connection, ConnectionState::Ready);
        assert_only_100_is_missing(&archive);
        let record = &archive.unreadable()[0];
        assert_eq!((record.folder_id, record.uidvalidity, record.attempts), (1, 1, 1));
        assert_eq!(record.next_try_at, now + hours(1));

        server.take_commands();
        sync_from(&server, &archive, 0, now + hours(1) - chrono::Duration::seconds(1)).await.unwrap();
        assert_eq!(fetched(&server), ["1:99", "101:300", "301:400"]);
        assert_eq!(archive.position(1), 400);
        assert_eq!(archive.unreadable()[0].attempts, 1);
    }

    /// Message 101 arrives after 100 failed, so no check is needed.
    #[tokio::test]
    async fn a_new_message_that_arrives_next_is_check_enough() {
        let (server, archive) = (TestServer::new([("Archive", 99..=101)]), TestArchive::default());
        server.script(|_, command| {
            let refused = command.is_fetch() && command.uids.contains(&100);
            refused.then(|| Reply::tagged("", REFUSED))
        });

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(fetched(&server), ["99:101", "99", "100", "101"]);
        assert_eq!(archive.stored(1), [99, 101]);
        assert_eq!(archive.unreadable_uids(), [100]);
    }

    #[tokio::test]
    async fn the_newest_archived_message_is_the_check_and_is_not_stored_again() {
        let (server, archive, now) = (TestServer::new([("Archive", 1..=100)]), TestArchive::default(), Utc::now());
        server.script(refuse(100..=100));

        sync_from(&server, &archive, 99, now).await.unwrap();

        assert_eq!(fetched(&server), ["100", "100", "99"], "the batch, alone, then the check");
        assert_eq!(archive.stored_log(), [] as [u32; 0]);
        assert_eq!(archive.unreadable_uids(), [100]);
        assert_eq!(archive.position(1), 100);
    }

    /// Messages 97 to 99 are archived but damaged since, or already recorded.
    #[tokio::test]
    async fn the_check_tries_a_few_messages() {
        for (damaged, recorded, passes) in [(98..=100, 97, true), (97..=100, 1, false)] {
            let (server, archive, now) = (TestServer::new([("Archive", 1..=100)]), TestArchive::default(), Utc::now());
            archive.add_unreadable(1, 1, recorded, now).await;
            server.script(refuse(damaged));

            let result = sync_from(&server, &archive, 99, now).await;

            let asked = fetched(&server);
            if passes {
                assert_eq!(asked, ["100", "100", "99", "98", "96"]);
                result.unwrap();
                assert_eq!(archive.unreadable_uids(), [recorded, 100]);
            } else {
                assert_eq!(result.unwrap_err().error.to_string(), REFUSED_ERROR);
                assert_eq!(archive.unreadable_uids(), [recorded]);
                assert_eq!(archive.saved(), []);
            }
        }
    }

    /// Nothing can show that the server works, so the message isn't recorded.
    /// The error has the server's own words.
    #[tokio::test]
    async fn the_only_message_in_a_folder_is_an_error() {
        for (untagged, end, reason) in [
            ("", Some(REFUSED), "[UNAVAILABLE] refused"),
            ("", Some("OK"), "message 1 was left out"),
            ("* BYE FETCH failed\r\n", None, "FETCH failed"),
        ] {
            let (server, archive) = (TestServer::new([("Archive", 1..=1)]), TestArchive::default());
            server.script(move |_, command| {
                command
                    .is_fetch()
                    .then(|| end.map_or_else(|| Reply::close(untagged), |end| Reply::tagged(untagged, end)))
            });
            let mut memory = SyncMemory::default();

            for _ in 0..4 {
                let failure = sync(&server, &archive, &mut memory).await.unwrap_err();
                assert_eq!(
                    failure.error.to_string(),
                    format!("Infrastructure error: the server refused to send mail from \"Archive\": {reason}")
                );
            }
            assert_eq!(archive.unreadable(), []);
            assert_eq!(archive.saved(), []);

            // It is still asked for, and arrives once the server can send it.
            server.script(|_, _| None);
            sync(&server, &archive, &mut memory).await.unwrap();
            assert_eq!(archive.stored(1), [1]);
        }
    }

    #[tokio::test]
    async fn a_message_the_connection_closes_on_twice_is_recorded() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(close_at(100));

        // Closed on the batch, then once on the message alone.
        for _ in 0..2 {
            sync(&server, &archive, &mut memory).await.unwrap_err();
            assert_eq!(archive.unreadable(), []);
        }
        assert_eq!(archive.position(1), 99);
        server.take_commands();
        let stored = archive.stored_log();

        // Nothing has arrived on the new connection, so the check comes first.
        let failure = sync(&server, &archive, &mut memory).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        assert_eq!(fetched(&server), ["99", "100"]);
        assert_eq!(archive.stored_log(), stored, "the check must not be stored again");
        assert_eq!(archive.unreadable_uids(), [100]);
        assert_eq!(archive.position(1), 100);
        assert!(!archive.synced(1), "the folder isn't finished");

        sync(&server, &archive, &mut memory).await.unwrap();
        assert_only_100_is_missing(&archive);
    }

    #[tokio::test]
    async fn a_message_the_connection_closed_on_only_once_arrives() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(close_at(100));
        for _ in 0..2 {
            sync(&server, &archive, &mut memory).await.unwrap_err();
        }

        server.script(|_, _| None);
        sync(&server, &archive, &mut memory).await.unwrap();

        assert_complete(&archive);
        assert_eq!(archive.unreadable(), []);
        assert!(memory.closed_on.is_empty());
    }

    #[tokio::test]
    async fn a_server_that_always_closes_the_connection_records_nothing() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(on_fetch(2, |_, _| Reply::close("")));
        sync(&server, &archive, &mut memory).await.unwrap_err();
        server.script(|_, command| command.is_fetch().then(|| Reply::close("")));

        for _ in 0..10 {
            sync(&server, &archive, &mut memory).await.unwrap_err();
        }

        assert_eq!(archive.unreadable(), []);
        assert_eq!(archive.position(1), 200);
        server.script(|_, _| None);
        sync(&server, &archive, &mut memory).await.unwrap();
        assert_complete(&archive);
    }

    /// The first closed the connection before; the second is refused.
    #[tokio::test]
    async fn several_unreadable_messages_are_all_recorded() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(|folders, command| {
            if command.is_fetch() && command.uids.contains(&100) {
                return Some(Reply::close(""));
            }
            refuse(150..=151)(folders, command)
        });

        for _ in 0..3 {
            sync(&server, &archive, &mut memory).await.unwrap_err();
        }
        sync(&server, &archive, &mut memory).await.unwrap();

        assert_eq!(archive.unreadable_uids(), [100, 150, 151]);
        assert_eq!(archive.stored(1), [uids(1..=99), uids(101..=149), uids(152..=400)].concat());
        assert_eq!(archive.position(1), 400);
    }

    /// The archived messages were each dropped on once, when the network was
    /// bad. They are still the only way to show that the server works.
    #[tokio::test]
    async fn checks_the_connection_dropped_on_are_tried_again() {
        let (server, archive) = (TestServer::new([("Archive", 1..=3)]), TestArchive::default());
        let mut memory = SyncMemory::default();
        let mut session = server.connect().await.unwrap();
        // Two passes in which the check is cut off.
        for _ in 0..2 {
            server.script(|_, command| {
                command.is_fetch().then(|| {
                    if *command.uids.start() == 3 {
                        Reply::tagged("", REFUSED)
                    } else {
                        Reply::close("")
                    }
                })
            });
            sync_with(&mut session, &archive, 2, &mut memory).await.unwrap_err();
            session = server.connect().await.unwrap();
        }
        assert_eq!(fetched(&server), ["3", "3", "2", "3", "1"]);
        server.script(refuse(3..=3));

        sync_with(&mut session, &archive, 2, &mut memory).await.unwrap();

        assert_eq!(fetched(&server), ["3", "2"]);
        assert_eq!(archive.unreadable_uids(), [3]);
        assert!(!memory.closed_on.contains_key(&(1, 1, 2)), "it arrived");
    }

    /// Refuses every range that includes one of the `bad` messages.
    fn refuse_ranges_with(bad: Vec<u32>) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |_, command| {
            let refused = command.is_fetch() && bad.iter().any(|uid| command.uids.contains(uid));
            refused.then(|| Reply::tagged("", REFUSED))
        }
    }

    /// Runs passes from the saved position until one is complete, and returns
    /// how many it took.
    async fn passes_until_complete(server: &TestServer, archive: &TestArchive, start: u32, memory: &mut SyncMemory) -> u32 {
        for n in 1..=30 {
            let mut session = server.connect().await.unwrap();
            if sync_with(&mut session, archive, archive.position(1).max(start), memory).await.is_ok() {
                return n;
            }
        }
        panic!("the folder is blocked: position {}", archive.position(1));
    }

    /// The newest archived messages can't be read any more, so they can't show
    /// that the server works. The next pass must try others.
    #[tokio::test]
    async fn unreadable_checks_do_not_block_the_folder() {
        for restart in [false, true] {
            let (server, archive) = (TestServer::new([("Archive", 1..=1022)]), TestArchive::default());
            let mut memory = SyncMemory::default();
            server.script(refuse_ranges_with(uids(998..=1002)));
            if restart {
                let mut session = server.connect().await.unwrap();
                sync_with(&mut session, &archive, 1000, &mut memory).await.unwrap_err();
                assert_eq!(archive.unreadable(), [], "nothing has arrived");
                memory = SyncMemory::default();
            }

            assert_eq!(passes_until_complete(&server, &archive, 1000, &mut memory).await, 2);

            assert_eq!(archive.stored(1), uids(1003..=1022));
            assert_eq!(archive.unreadable_uids(), [1001, 1002]);
            assert_eq!(archive.position(1), 1022);
        }
    }

    /// Message 2 always closes the connection. Message 1 did only once.
    #[tokio::test]
    async fn the_check_that_failed_least_is_tried_first() {
        let (server, archive) = (TestServer::new([("Archive", 1..=3)]), TestArchive::default());
        let mut memory = SyncMemory::default();
        let mut dropped = false;
        server.script(move |_, command| {
            if !command.is_fetch() {
                return None;
            }
            match *command.uids.start() {
                3 => Some(Reply::tagged("", REFUSED)),
                1 if dropped => None,
                uid => {
                    dropped |= uid == 1;
                    Some(Reply::close(""))
                }
            }
        });

        assert_eq!(passes_until_complete(&server, &archive, 2, &mut memory).await, 4);

        let checks: Vec<_> = fetched(&server).into_iter().filter(|range| range != "3").collect();
        assert_eq!(checks, ["2", "1", "2", "1"]);
        assert_eq!(archive.unreadable_uids(), [3]);
        assert!(!memory.failed_checks.contains_key(&(1, 1, 1)), "it arrived");
        assert_eq!(memory.failed_checks[&(1, 1, 2)], 2);
    }

    /// 4001-4004 are all there is near the position, and all are unreadable.
    #[tokio::test]
    async fn checks_reach_below_an_unreadable_range() {
        let (server, archive) = (TestServer::new([("Archive", 1..=5001)]), TestArchive::default());
        let mut refuse = refuse_ranges_with(vec![4001, 4002, 4003, 4004, 5001]);
        server.script(move |folders, command| {
            folders.get_mut("Archive").unwrap().retain(|uid| !(4005..=5000).contains(uid));
            refuse(folders, command)
        });

        assert_eq!(passes_until_complete(&server, &archive, 5000, &mut SyncMemory::default()).await, 2);

        let checks: Vec<_> = fetched(&server).into_iter().filter(|range| range != "5001").collect();
        assert_eq!(checks, ["4004", "4003", "4002", "4001", "4000"]);
        assert_eq!(archive.unreadable_uids(), [5001]);
    }

    /// Each search lists only the newest 3 messages, so more than one is needed
    /// to get past those that failed.
    #[tokio::test]
    async fn checks_reach_further_down_when_searches_are_limited() {
        let (server, archive) = (TestServer::new([("Archive", 1..=100)]), TestArchive::default());
        let mut refuse = refuse_ranges_with(uids(93..=100));
        server.script(move |folders, command| {
            if command.text.starts_with("UID SEARCH") {
                let mut newest: Vec<u32> = folders["Archive"].range(command.uids.clone()).rev().take(3).copied().collect();
                newest.reverse();
                let list: Vec<String> = newest.iter().map(u32::to_string).collect();
                let end = if newest.len() < 3 {
                    "OK done".into()
                } else {
                    format!("OK [MESSAGELIMIT 3 {}] partial", newest[0])
                };
                return Some(Reply::tagged(format!("* SEARCH {}\r\n", list.join(" ")), end));
            }
            refuse(folders, command)
        });

        assert_eq!(passes_until_complete(&server, &archive, 99, &mut SyncMemory::default()).await, 3);

        assert_eq!(archive.unreadable_uids(), [100]);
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

    /// The only possible check closes the connection every time, which must not
    /// keep the message itself from being asked for.
    #[tokio::test]
    async fn a_check_that_always_closes_does_not_block_a_message_that_works_again() {
        let (server, archive) = (TestServer::new([("Archive", 1..=2)]), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(|_, command| command.is_fetch().then(|| Reply::close("")));
        for _ in 0..3 {
            let mut session = server.connect().await.unwrap();
            sync_with(&mut session, &archive, 1, &mut memory).await.unwrap_err();
        }
        server.script(close_at(1));

        for _ in 0..3 {
            let mut session = server.connect().await.unwrap();
            if sync_with(&mut session, &archive, 1, &mut memory).await.is_ok() {
                break;
            }
        }

        assert_eq!(archive.stored(1), [2]);
        assert_eq!(archive.unreadable(), []);
    }

    /// Message 2 arrives before 1 is refused, so it doesn't show that the
    /// server still works, and needn't be asked for again.
    #[tokio::test]
    async fn an_unrequested_message_is_not_asked_for_again_and_proves_nothing_earlier() {
        let (server, archive) = (TestServer::new([("Archive", 1..=2)]), TestArchive::default());
        server.script(|_, command| {
            command.is_fetch().then(|| {
                let sent = if command.text.starts_with("UID FETCH 1 ") {
                    message(2)
                } else {
                    String::new()
                };
                Reply::tagged(sent, REFUSED)
            })
        });

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.error.to_string(), REFUSED_ERROR);
        // The batch, 1 alone, and 2 only as the check.
        assert_eq!(fetched(&server), ["1:2", "1", "2"]);
        assert_eq!(archive.unreadable(), []);
        assert_eq!(archive.saved(), []);
    }

    /// Message 1 comes after all, with the answer about 2.
    #[tokio::test]
    async fn a_refused_message_that_arrives_unrequested_is_not_recorded() {
        let (server, archive) = (TestServer::new([("Archive", 1..=3)]), TestArchive::default());
        server.script(|_, command| {
            let range = command.text.strip_prefix("UID FETCH ")?.split(' ').next()?;
            match range {
                "1:3" | "1" => Some(Reply::tagged("", REFUSED)),
                "2" => Some(Reply::tagged(message(1), REFUSED)),
                _ => None,
            }
        });

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.stored(1), [1, 3]);
        assert_eq!(archive.unreadable_uids(), [2]);
        assert_eq!(archive.position(1), 3);
    }

    /// A few checks are enough for 200 refused messages, and the archive is
    /// searched only once.
    #[tokio::test]
    async fn many_refused_messages_need_few_checks() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(refuse(201..=400));
        let mut session = server.connect().await.unwrap();

        sync_with(&mut session, &archive, 200, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.unreadable_uids(), uids(201..=400));
        assert_eq!(archive.stored_log(), [] as [u32; 0]);
        let commands = server.take_commands();
        let count = |prefix: &str| commands.iter().filter(|command| command.starts_with(prefix)).count();
        // Checks after 2, 4, 8 and then every 16 refusals: 4 + 170 / 16.
        assert_eq!(count("UID FETCH 200 "), 15);
        assert_eq!(count("UID FETCH"), 1 + 200 + 15);
        // New messages, the batch, each message alone, and the archive.
        assert_eq!(count("UID SEARCH"), 1 + 1 + 200 + 1);
    }

    /// The checks have become rare, but the server must not be asked for all
    /// the rest once it stops sending mail.
    #[tokio::test]
    async fn throttling_after_many_refusals_records_nothing_more() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut checks = 0;
        server.script(move |folders, command| {
            checks += u32::from(command.text.starts_with("UID FETCH 200 "));
            if command.is_fetch() && checks > 5 {
                return Some(Reply::tagged("", REFUSED));
            }
            refuse(201..=400)(folders, command)
        });
        let mut session = server.connect().await.unwrap();

        let failure = sync_with(&mut session, &archive, 200, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.error.to_string(), REFUSED_ERROR);
        // 2 + 4 + 8 + 16 + 16 were followed by a check that arrived.
        assert_eq!(archive.unreadable_uids(), uids(201..=246));
        assert_eq!(archive.position(1), 246);
        let asked = fetched(&server);
        assert_eq!(asked[asked.len() - 3..], ["200", "199", "198"]);
        assert_eq!(asked.len(), 1 + 46 + 5 + 16 + 3);
    }

    /// An archived message that is itself damaged is tried only once.
    #[tokio::test]
    async fn a_check_that_failed_is_not_repeated() {
        let (server, archive) = (TestServer::new([("Archive", 1..=210)]), TestArchive::default());
        server.script(refuse(200..=210));
        let mut session = server.connect().await.unwrap();

        sync_with(&mut session, &archive, 200, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.unreadable_uids(), uids(201..=210));
        assert_eq!(fetched(&server).iter().filter(|range| *range == "200").count(), 1);
    }

    /// The check needs only a few messages, not a complete list.
    #[tokio::test]
    async fn a_limited_search_is_enough_for_the_check() {
        let (server, archive) = (TestServer::new([("Archive", 1..=100)]), TestArchive::default());
        server.script(|folders, command| {
            if command.text == "UID SEARCH UID 1:99" {
                return Some(Reply::tagged("* SEARCH 98 99\r\n", "OK [MESSAGELIMIT 2] partial"));
            }
            refuse(100..=100)(folders, command)
        });
        let mut session = server.connect().await.unwrap();

        sync_with(&mut session, &archive, 99, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(fetched(&server), ["100", "100", "99"]);
        assert_eq!(archive.unreadable_uids(), [100]);
    }

    /// In a large folder only the newest archived messages are searched for,
    /// unless there are too few of them.
    #[tokio::test]
    async fn the_check_searches_the_newest_messages_first() {
        for (uids, searches) in [
            (1..=5000, vec!["UID SEARCH UID 4000:4999"]),
            (4998..=5000, vec!["UID SEARCH UID 4000:4999", "UID SEARCH UID 1:4997"]),
        ] {
            let (server, archive) = (TestServer::new([("Archive", uids)]), TestArchive::default());
            server.script(refuse(5000..=5000));
            let mut session = server.connect().await.unwrap();

            sync_with(&mut session, &archive, 4999, &mut SyncMemory::default()).await.unwrap();

            let commands = server.take_commands();
            let archived: Vec<_> = commands.iter().filter(|c| c.starts_with("UID SEARCH") && !c.contains("5000")).collect();
            assert_eq!(archived, searches);
            assert_eq!(archive.unreadable_uids(), [5000]);
        }
    }

    /// A first sync can take hours, so the wait starts at the failure.
    #[tokio::test]
    async fn the_next_try_is_counted_from_the_failure() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        let clock = archive.clone();
        server.script(move |folders, command| {
            if command.text.starts_with("UID FETCH 100 ") {
                clock.set_time(now + hours(3));
            }
            refuse(100..=100)(folders, command)
        });

        sync_from(&server, &archive, 0, now).await.unwrap();
        assert_eq!(archive.unreadable()[0].next_try_at, now + hours(4));

        // The same when it is tried again.
        let clock = archive.clone();
        server.script(move |folders, command| {
            if command.is_fetch() {
                clock.set_time(now + hours(10));
            }
            refuse(100..=100)(folders, command)
        });
        sync_from(&server, &archive, 400, now + hours(4)).await.unwrap();
        assert_eq!(archive.unreadable()[0].next_try_at, now + hours(12));
    }

    /// The position must not pass a message whose record wasn't saved.
    #[tokio::test]
    async fn a_message_that_cannot_be_recorded_stops_the_position() {
        // Refused, and closed on.
        for close in [false, true] {
            let (server, archive) = (archive_server(), TestArchive::default());
            let mut memory = SyncMemory::default();
            archive.fail_to_record(true);
            if close {
                server.script(close_at(100));
                for _ in 0..2 {
                    sync(&server, &archive, &mut memory).await.unwrap_err();
                }
            } else {
                server.script(refuse(100..=100));
            }

            let failure = sync(&server, &archive, &mut memory).await.unwrap_err();

            let expected = if close {
                "Infrastructure error: the server refused to send mail from \"Archive\": FETCH failed"
            } else {
                "Infrastructure error: database is locked"
            };
            assert_eq!(archive.unreadable(), []);
            archive.fail_to_record(false);
            assert_stopped_at(&server, &archive, &failure, 99, expected).await;
        }
    }

    // --- Trying again ---

    /// The message is safe in storage, and handing it over twice changes
    /// nothing there. Its record stays until it can be removed.
    #[tokio::test]
    async fn a_record_that_cannot_be_removed_is_kept() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        archive.add_unreadable(1, 1, 100, now).await;
        archive.fail_to_record(true);

        let failure = sync_from(&server, &archive, 400, now + hours(1)).await.unwrap_err();

        assert_eq!(failure.error.to_string(), "Infrastructure error: database is locked");
        assert_eq!(failure.connection, ConnectionState::Ready);
        assert_eq!(archive.stored(1), [100]);
        assert_eq!(archive.unreadable_uids(), [100]);
        assert_eq!(archive.saved(), [], "neither the position nor \"last synced\" changes");

        archive.fail_to_record(false);
        sync_from(&server, &archive, 400, now + hours(1)).await.unwrap();
        assert_eq!(archive.stored(1), [100]);
        assert_eq!(archive.unreadable(), []);
        assert_eq!(archive.position(1), 400);
    }

    #[tokio::test]
    async fn a_due_message_that_arrives_is_stored_and_forgotten() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        server.script(refuse(100..=100));
        sync_from(&server, &archive, 0, now).await.unwrap();

        // Still refused an hour later.
        server.take_commands();
        sync_from(&server, &archive, 400, now + hours(1)).await.unwrap();
        assert_eq!(archive.position(1), 400);
        assert_eq!(fetched(&server), ["100"], "a recorded message needs no check");
        let record = &archive.unreadable()[0];
        assert_eq!((record.attempts, record.next_try_at), (2, now + hours(3)));

        server.script(|_, _| None);
        sync_from(&server, &archive, 400, now + hours(3)).await.unwrap();
        assert_complete(&archive);
        assert_eq!(archive.unreadable(), []);
    }

    #[tokio::test]
    async fn a_due_message_that_no_longer_exists_is_forgotten() {
        let (server, archive, now) = (TestServer::new([("Archive", 1..=99)]), TestArchive::default(), Utc::now());
        archive.add_unreadable(1, 1, 100, now).await;

        sync_from(&server, &archive, 400, now + hours(1)).await.unwrap();

        assert_eq!(fetched(&server), ["100"]);
        assert_eq!(archive.unreadable(), []);
        assert_eq!(archive.stored(1), [] as [u32; 0]);
    }

    /// The record must outlive a failure to store, which isn't the server's
    /// fault and must be seen.
    #[tokio::test]
    async fn a_due_message_that_fails_to_store_stays_recorded() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        archive.add_unreadable(1, 1, 100, now).await;
        archive.fail_to_store(Some(100));

        let failure = sync_from(&server, &archive, 400, now + hours(1)).await.unwrap_err();

        assert_eq!(failure.error.to_string(), "Infrastructure error: disk full");
        assert_eq!(failure.connection, ConnectionState::Unread);
        let record = &archive.unreadable()[0];
        assert_eq!((record.uid, record.attempts), (100, 1));
    }

    #[tokio::test]
    async fn a_connection_that_closes_on_a_due_message_does_not_fail_the_pass() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        archive.add_unreadable(1, 1, 100, now).await;
        archive.add_unreadable(1, 1, 101, now).await;
        server.script(close_at(100));

        let connection = sync_from(&server, &archive, 400, now + hours(1)).await.unwrap();

        assert_eq!((archive.position(1), connection), (400, ConnectionState::Closed));
        assert!(archive.synced(1));
        let attempts: Vec<_> = archive.unreadable().iter().map(|record| (record.uid, record.attempts)).collect();
        assert_eq!(attempts, [(100, 2), (101, 1)]);
    }

    #[tokio::test]
    async fn only_a_few_due_messages_are_tried_after_new_mail() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        // Recorded in reverse, so the highest UID has waited longest.
        for uid in 1..=15 {
            archive.add_unreadable(1, 1, uid, now - chrono::Duration::minutes(i64::from(uid))).await;
        }

        sync_from(&server, &archive, 398, now + hours(1)).await.unwrap();

        let expected: Vec<u32> = [399, 400].into_iter().chain((6..=15).rev()).collect();
        assert_eq!(archive.stored_log(), expected);
        assert_eq!(archive.unreadable_uids(), uids(1..=5));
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
    async fn everything_refused_asks_only_a_few_times() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| command.is_fetch().then(|| Reply::tagged("", "BAD Request is throttled")));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        // Nothing is archived, so the newest of the new messages are the check.
        assert_eq!(fetched(&server), ["1:200", "1", "2", "400", "399", "398"]);
        assert_eq!(archive.unreadable(), []);
        let error = "Infrastructure error: the server refused to send mail from \"Archive\": Request is throttled";
        assert_stopped_at(&server, &archive, &failure, 0, error).await;
    }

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
            let listed = in_time(commands::list(&mut session)).await.unwrap();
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

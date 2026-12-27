//! Fetching messages in batches, and deciding what may be recorded as
//! unreadable.

use std::collections::BTreeSet;

use async_imap::Session;
use mk_core::{Error, folder::FolderId, imap::FolderConfig, ingest::IngestRequest, unreadable::UnreadableMessage};

use super::{ConnectionState, SyncContext, SyncFailure, SyncMemory};
use crate::commands::{self, CommandError, ServerDate, Transport};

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
pub(super) const FIRST_UNCHECKED: usize = 2;
const MAX_UNCHECKED: usize = 16;

/// Most unreadable messages tried again in one pass over a folder, so that they
/// can't hold up new mail for long.
const RETRIES_PER_PASS: usize = 10;

/// How to get a run of messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fetch {
    /// In one range.
    Together,
    Alone,
    /// Not now: they are recorded as unreadable, or already archived.
    Skip,
}

/// The position that is safe to save after a batch: the highest of its UIDs
/// that is accounted for along with every one below it. `uids` is ascending.
///
/// This is the only place that decides how far the position moves.
pub(super) fn position_after(position: u32, uids: &[u32], accounted: &BTreeSet<u32>) -> u32 {
    uids.iter().take_while(|uid| accounted.contains(uid)).last().copied().unwrap_or(position)
}

/// One pass over the selected folder, for new mail or for skipped mail.
pub(super) struct Pass<'a> {
    pub(super) context: &'a SyncContext,
    pub(super) folder: &'a FolderConfig,
    pub(super) uidvalidity: u32,
    pub(super) memory: &'a mut SyncMemory,
    /// The position at the start.
    pub(super) start: u32,
    /// The last saved position.
    pub(super) position: u32,
    /// Whether the position follows the listed messages. Not when looking for
    /// skipped mail, which is all below it.
    pub(super) moves_position: bool,
    /// The messages to go through, ascending.
    pub(super) listed: &'a [u32],
    /// The UIDs recorded as unreadable.
    pub(super) unreadable: BTreeSet<u32>,
    /// Whether any of the folder's messages has arrived in this pass, and so
    /// on this connection.
    pub(super) downloaded: bool,
    /// Messages known to be in the archive: those stored in this pass, and
    /// older ones once they have been looked up. They aren't fetched, except to
    /// check that the server sends mail.
    pub(super) archived: BTreeSet<u32>,
    /// Archived messages up to this UID haven't been looked up yet.
    pub(super) not_looked_up: u32,
    /// The last message that arrived as a check that the server sends mail.
    pub(super) good_check: Option<u32>,
    /// How many messages may be refused before the next check.
    pub(super) max_unchecked: usize,
}

impl Pass<'_> {
    fn how_to_fetch(&self, uid: u32) -> Fetch {
        if self.unreadable.contains(&uid) || self.archived.contains(&uid) {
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

    /// Fetches the listed messages in batches, and saves the position after
    /// each if it moves. Returns how many were stored.
    pub(super) async fn fetch_listed<T: Transport>(&mut self, session: &mut Session<T>) -> Result<usize, SyncFailure> {
        let Pass {
            context,
            folder,
            uidvalidity,
            listed: mut rest,
            ..
        } = *self;
        let mut stored = 0;
        while let Some(next) = rest.first() {
            // Everything in a batch is fetched the same way. A range can't
            // include a message that is to be skipped or asked for alone.
            let how = self.how_to_fetch(*next);
            let size = rest.iter().take(FETCH_BATCH).take_while(|uid| self.how_to_fetch(**uid) == how).count();
            let (uids, later) = rest.split_at(size);
            rest = later;

            let mut batch = Batch::new(self, uids);
            let result = batch.fetch(session, how).await;
            stored += batch.stored.len();
            let accounted = batch.accounted;
            let reached = if self.moves_position {
                position_after(self.position, uids, &accounted)
            } else {
                self.position
            };

            // Save what is safe even if the batch failed.
            let saved = if reached > self.position {
                context.folders.record_sync_progress(folder.id, uidvalidity, reached, None).await
            } else {
                Ok(())
            };
            if let Err(failure) = result {
                match saved {
                    Ok(()) => self.position = reached,
                    // Its account may have been deleted, which is why it stops.
                    Err(e) if matches!(failure.error, Error::Cancelled | Error::AccountRowNotFound) => {
                        tracing::debug!(account = %context.account_label, folder = %folder.path, error = %e, "could not save the sync position of a stopped sync");
                    }
                    Err(e) => tracing::warn!(account = %context.account_label, folder = %folder.path, error = %e, "could not save the sync position"),
                }
                // Also when the server only refused the rest: if it limits each
                // connection, asking for the whole batch again would use up the
                // next one on the same messages. `Unread` isn't the server's
                // doing.
                if failure.connection != ConnectionState::Unread && how == Fetch::Together {
                    self.memory.one_at_a_time.insert((folder.id, uidvalidity), uids[0]..=uids[size - 1]);
                }
                return Err(failure);
            }
            saved?;
            self.position = reached;
        }
        Ok(stored)
    }

    /// Asks again for the recorded messages that are due, the longest overdue
    /// first. Returns how many arrived, and the state of the connection.
    ///
    /// The server failing again is no reason to fail the pass. Only a failure
    /// of our own is, such as a full disk, or being cancelled.
    pub(super) async fn try_again<T: Transport>(
        &mut self,
        session: &mut Session<T>,
        records: Vec<UnreadableMessage>,
    ) -> Result<(usize, ConnectionState), SyncFailure> {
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
            let failure = match batch.fetch_one(session, uid, ServerDate::LeaveOut).await {
                Ok(refusal) => refusal,
                // If the message was stored all the same, its record goes
                // first.
                Err(failure) if failure.connection == ConnectionState::Unread && !batch.accounted.contains(&uid) => return Err(failure),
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
            saved.map_err(|error| SyncFailure {
                error,
                connection,
                progressed: false,
            })?;
            match failure {
                Some(failure) if connection == ConnectionState::Unread => return Err(failure),
                _ if connection == ConnectionState::Closed => return Ok((arrived, connection)),
                _ => {}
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
                if let Some(refusal) = self.store_range(session, first, last, ServerDate::Ask).await? {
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

        // The date may be what the connection closed on. The archive can do
        // without it, but not without the message.
        let date = if closed_before > 0 { ServerDate::LeaveOut } else { ServerDate::Ask };
        match self.fetch_one(session, uid, date).await {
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
    ///
    /// If it doesn't come with its date, it is asked for once more without. So
    /// a refusal is never only about the date, and the check in
    /// [`Self::arrives`], which leaves it out too, is a fair comparison.
    async fn fetch_one<T: Transport>(&mut self, session: &mut Session<T>, uid: u32, date: ServerDate) -> Result<Option<SyncFailure>, SyncFailure> {
        let mut refusal = self.store_range(session, uid, uid, date).await?;
        if date == ServerDate::Ask && !self.accounted.contains(&uid) {
            refusal = self.store_range(session, uid, uid, ServerDate::LeaveOut).await?.or(refusal);
        }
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
            let found = commands::uid_search_some(session, &self.pass.context.cancel, first, last)
                .await
                .map_err(|e| SyncFailure::from_command(&self.pass.folder.path, "UID SEARCH", &e))?;
            // A server that limits its answers lists the highest UIDs.
            self.pass.not_looked_up = found.first().unwrap_or(&first) - 1;
            self.pass.archived.extend(found);
        }
        Ok(())
    }

    /// Downloads a message, without its date, only to see whether it arrives.
    async fn arrives<T: Transport>(&mut self, session: &mut Session<T>, uid: u32) -> Result<bool, SyncFailure> {
        let mut arrived = false;
        let result = async {
            let mut messages = commands::uid_fetch(session, &self.pass.context.cancel, uid, uid, ServerDate::LeaveOut).await?;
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
        } else if !matches!(result, Err(CommandError::Cancelled)) {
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
    async fn store_range<T: Transport>(
        &mut self,
        session: &mut Session<T>,
        first: u32,
        last: u32,
        date: ServerDate,
    ) -> Result<Option<CommandError>, SyncFailure> {
        let (context, folder) = (self.pass.context, self.pass.folder);
        let failed = |e| SyncFailure::from_command(&folder.path, &format!("UID FETCH {first}:{last}"), &e);
        let mut messages = commands::uid_fetch(session, &context.cancel, first, last, date).await.map_err(failed)?;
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
                    progressed: false,
                })?;
            self.accounted.insert(uid);
            self.stored.insert(uid);
            // It may not be the one that was asked for.
            self.refused.retain(|(refused, _)| *refused != uid);
            self.pass.arrived(uid);
            self.pass.archived.insert(uid);
            if let Some(check) = self.pass.memory.skipped_mail.get_mut(&(folder.id, self.pass.uidvalidity)) {
                check.stored.insert(uid);
            }
            context.status.message_stored().await;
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
        let existing = commands::uid_search(session, &self.pass.context.cancel, *first, Some(*last))
            .await
            .and_then(|found| found.doubt.map_or(Ok(found.uids), |doubt| Err(CommandError::Failed(doubt))))
            .map_err(|e| SyncFailure::from_command(&self.pass.folder.path, "UID SEARCH", &e))?;
        self.accounted.extend(uids.iter().filter(|uid| !existing.contains(uid)));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{ops::RangeInclusive, panic::AssertUnwindSafe};

    use chrono::{DateTime, Utc};
    use futures::FutureExt;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        folder_sync::tests::{
            REFUSED, REFUSED_ERROR, archive_server, assert_complete, assert_only_100_is_missing, assert_stopped_at, close_at, fetched, on_fetch, slow_sync,
            sync, sync_at, sync_cancelled, sync_with, uids,
        },
        test_server::{
            Command, Folders, NilDate, Reply, TestArchive, TestServer, cancel_when_idle, message, message_with_date, nil_dates, nil_dates_if_asked, stall_on,
        },
    };

    // --- Cancelling ---

    /// The connection closed on message 100 before, so one more failure would
    /// record it. Cancelling isn't one, while asking for it or while checking
    /// that the server sends mail.
    #[tokio::test]
    async fn cancelling_twice_on_a_message_records_nothing() {
        for command in ["UID FETCH 100 ", "UID FETCH 99 "] {
            let (server, archive, mut memory) = (archive_server(), TestArchive::default(), SyncMemory::default());
            server.script(close_at(100));
            for _ in 0..2 {
                sync(&server, &archive, &mut memory).await.unwrap_err();
            }
            assert_eq!(memory.closed_on, [((1, 1, 100), 1)].into());

            for _ in 0..2 {
                let cancel = CancellationToken::new();
                server.script(stall_on(command, &cancel));
                sync_cancelled(&server, &archive, &mut memory, &cancel).await;
            }

            assert_eq!(archive.unreadable(), []);
            assert_eq!(memory.closed_on, [((1, 1, 100), 1)].into());
            assert!(memory.failed_checks.is_empty());
            assert_eq!(archive.position(1), 99);
            server.script(|_, _| None);
            sync(&server, &archive, &mut memory).await.unwrap();
            assert_complete(&archive);
        }
    }

    // --- Crashing ---

    /// The pass is cut off while a message is being stored. That is neither the
    /// server's doing nor the message's, so what is known about either stays as
    /// it was, in memory and in the database.
    #[tokio::test]
    async fn a_crash_leaves_what_is_known_about_messages_as_it_was() {
        let crash = async |server: &TestServer, archive: &TestArchive, memory: &mut SyncMemory| {
            AssertUnwindSafe(sync(server, archive, memory)).catch_unwind().await.unwrap_err();
        };
        let now = Utc::now();

        // The connection closed on message 100 before, and the server is
        // checked before asking for it again.
        let (server, archive, mut memory) = (archive_server(), TestArchive::default(), SyncMemory::default());
        server.script(close_at(100));
        for _ in 0..2 {
            sync(&server, &archive, &mut memory).await.unwrap_err();
        }
        server.script(|_, _| None);
        archive.panic_on(Some(100));
        for _ in 0..3 {
            crash(&server, &archive, &mut memory).await;
            assert_eq!(memory.closed_on, [((1, 1, 100), 1)].into());
            assert!(memory.failed_checks.is_empty());
            assert_eq!(archive.unreadable(), []);
            assert_eq!(archive.position(1), 99);
        }
        archive.panic_on(None);
        sync(&server, &archive, &mut memory).await.unwrap();
        assert_complete(&archive);

        // A message recorded as unreadable is due.
        let (archive, mut memory) = (TestArchive::default(), SyncMemory::default());
        archive.set_position(1, 1, 400);
        archive.add_unreadable(1, 1, 100, now - hours(2)).await;
        let before = archive.unreadable();
        archive.panic_on(Some(100));
        let mut session = server.connect().await.unwrap();
        let pass = AssertUnwindSafe(sync_at(&mut session, &archive, 400, &mut memory)).catch_unwind();
        pass.await.unwrap_err();
        assert_eq!(archive.unreadable(), before);
    }

    /// Message 1 was left out each time, which means nothing until the check
    /// that follows.
    #[tokio::test]
    async fn cancelling_records_no_refused_message() {
        let (server, archive, cancel) = (archive_server(), TestArchive::default(), CancellationToken::new());
        archive.cancel_during(2, &cancel);
        let mut fetches = 0;
        server.script(move |_, command| {
            fetches += u32::from(command.is_fetch());
            (command.is_fetch() && fetches <= 3).then(|| Reply::tagged("", "OK"))
        });

        sync_cancelled(&server, &archive, &mut SyncMemory::default(), &cancel).await;

        assert_eq!(archive.stored_log(), [2]);
        assert_eq!(archive.unreadable(), []);
        assert_eq!(archive.position(1), 0);
    }

    #[tokio::test]
    async fn cancelling_does_not_lengthen_the_wait_of_a_due_message() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        let mut memory = SyncMemory::default();
        archive.set_position(1, 1, 400);
        archive.add_unreadable(1, 1, 100, now - hours(2)).await;
        let before = archive.unreadable();

        for _ in 0..2 {
            let cancel = CancellationToken::new();
            server.script(stall_on("UID FETCH 100 ", &cancel));
            sync_cancelled(&server, &archive, &mut memory, &cancel).await;
        }

        assert_eq!(archive.unreadable(), before);
    }

    /// Its record goes with it. The next due message isn't asked for.
    #[tokio::test]
    async fn a_due_message_saved_while_cancelling_loses_its_record() {
        let (server, archive, now, cancel) = (archive_server(), TestArchive::default(), Utc::now(), CancellationToken::new());
        archive.set_position(1, 1, 400);
        archive.add_unreadable(1, 1, 100, now - hours(3)).await;
        archive.add_unreadable(1, 1, 101, now - hours(2)).await;
        archive.cancel_during(100, &cancel);

        sync_cancelled(&server, &archive, &mut SyncMemory::default(), &cancel).await;

        assert_eq!(archive.stored_log(), [100]);
        assert_eq!(archive.unreadable_uids(), [101]);
        assert_eq!(archive.unreadable()[0].attempts, 1);
        assert_eq!(fetched(&server), ["100"]);
    }

    // --- A deleted account ---

    /// Neither the server nor the message is to blame.
    #[tokio::test]
    async fn deleting_the_account_leaves_what_is_known_about_messages_as_it_was() {
        // A new message that the connection closed on once.
        let (server, archive, mut memory) = (archive_server(), TestArchive::default(), SyncMemory::default());
        server.script(close_at(100));
        for _ in 0..2 {
            sync(&server, &archive, &mut memory).await.unwrap_err();
        }
        server.script(|_, _| None);
        archive.delete_account_during(100);

        let failure = sync(&server, &archive, &mut memory).await.unwrap_err();

        assert!(matches!(failure.error, Error::AccountRowNotFound), "{failure:?}");
        assert_eq!(failure.connection, ConnectionState::Unread);
        assert_eq!(memory.closed_on, [((1, 1, 100), 1)].into());
        assert_eq!((archive.unreadable(), archive.position(1)), (vec![], 99));

        // A recorded message that is due.
        let (archive, now) = (TestArchive::default(), Utc::now());
        archive.set_position(1, 1, 400);
        archive.add_unreadable(1, 1, 100, now - hours(2)).await;
        let before = archive.unreadable();
        archive.delete_account_during(100);

        let failure = sync_from(&server, &archive, 400, now).await.unwrap_err();

        assert!(matches!(failure.error, Error::AccountRowNotFound), "{failure:?}");
        assert_eq!((archive.unreadable(), archive.saved()), (before, vec![]));
    }

    // --- Silence ---

    /// A script that goes silent at `uid` whenever it is asked for.
    fn go_silent_at(uid: u32) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        move |folders, command| (command.is_fetch() && command.uids.contains(&uid)).then(|| Reply::stall(command.messages_except(folders, uid..=u32::MAX)))
    }

    /// As when the connection closes on it.
    #[tokio::test(start_paused = true)]
    async fn a_message_that_times_out_twice_is_recorded_if_others_arrive() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(go_silent_at(100));

        // On the batch, then once on the message alone.
        for _ in 0..2 {
            let failure = slow_sync(&server, &archive, &mut memory).await.unwrap_err();
            assert_eq!(failure.connection, ConnectionState::Closed);
            assert_eq!((archive.unreadable(), archive.position(1)), (vec![], 99));
        }
        server.take_commands();

        slow_sync(&server, &archive, &mut memory).await.unwrap_err();

        assert_eq!(fetched(&server), ["99", "100"], "the check comes first");
        assert_eq!((archive.unreadable_uids(), archive.position(1)), (vec![100], 100));
        assert_eq!(
            archive.unreadable()[0].last_error,
            "Infrastructure error: UID FETCH 100:100 for \"Archive\" failed: mail.example.com:993 sent nothing for 60 seconds"
        );

        slow_sync(&server, &archive, &mut memory).await.unwrap();
        assert_only_100_is_missing(&archive);
    }

    #[tokio::test(start_paused = true)]
    async fn a_server_that_is_always_silent_records_nothing() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(|_, command| command.is_fetch().then(|| Reply::stall("")));

        for _ in 0..10 {
            slow_sync(&server, &archive, &mut memory).await.unwrap_err();
        }

        assert_eq!((archive.unreadable(), archive.saved()), (vec![], vec![]));
        server.script(|_, _| None);
        slow_sync(&server, &archive, &mut memory).await.unwrap();
        assert_complete(&archive);
    }

    /// The connection closed on message 100 before. Now the check that the
    /// server sends mail goes silent, so nothing is known about 100.
    #[tokio::test(start_paused = true)]
    async fn a_check_that_times_out_counts_against_itself() {
        let (server, archive, mut memory) = (archive_server(), TestArchive::default(), SyncMemory::default());
        server.script(close_at(100));
        for _ in 0..2 {
            slow_sync(&server, &archive, &mut memory).await.unwrap_err();
        }
        server.script(go_silent_at(99));

        let failure = slow_sync(&server, &archive, &mut memory).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        assert_eq!((archive.unreadable(), archive.position(1)), (vec![], 99));
        assert_eq!(memory.closed_on, [((1, 1, 100), 1), ((1, 1, 99), 1)].into());
        assert_eq!(memory.failed_checks, [((1, 1, 99), 1)].into());
        server.script(|_, _| None);
        slow_sync(&server, &archive, &mut memory).await.unwrap();
        assert_complete(&archive);
    }

    /// Like a closed connection: it is tried again later, and the pass is
    /// complete.
    #[tokio::test(start_paused = true)]
    async fn a_due_message_that_times_out_does_not_fail_the_pass() {
        let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
        archive.set_position(1, 1, 400);
        archive.set_time(now);
        for uid in [100, 101] {
            archive.add_unreadable(1, 1, uid, now - hours(2)).await;
        }
        server.script(go_silent_at(100));

        let connection = slow_sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!((archive.position(1), connection), (400, ConnectionState::Closed));
        assert!(archive.synced(1));
        let tries: Vec<_> = archive
            .unreadable()
            .iter()
            .map(|record| (record.uid, record.attempts, record.next_try_at))
            .collect();
        assert_eq!(tries, [(100, 2, now + hours(2)), (101, 1, now - hours(1))]);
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

        assert_eq!(fetched(&server), ["99:101", "99", "100", "100", "101"]);
        assert_eq!(archive.stored(1), [99, 101]);
        assert_eq!(archive.unreadable_uids(), [100]);
    }

    #[tokio::test]
    async fn the_newest_archived_message_is_the_check_and_is_not_stored_again() {
        let (server, archive, now) = (TestServer::new([("Archive", 1..=100)]), TestArchive::default(), Utc::now());
        server.script(refuse(100..=100));

        sync_from(&server, &archive, 99, now).await.unwrap();

        assert_eq!(
            fetched(&server),
            ["100", "100", "100", "99"],
            "the batch, alone with and without its date, then the check"
        );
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
                assert_eq!(asked, ["100", "100", "100", "99", "98", "96"]);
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
        assert_eq!(fetched(&server), ["3", "3", "3", "2", "3", "3", "1"]);
        server.script(refuse(3..=3));

        sync_with(&mut session, &archive, 2, &mut memory).await.unwrap();

        assert_eq!(fetched(&server), ["3", "3", "2"]);
        assert_eq!(archive.unreadable_uids(), [3]);
        assert!(!memory.closed_on.contains_key(&(1, 1, 2)), "it arrived");
    }

    // --- Answers that crash the parser ---

    const PLACES: [NilDate; 2] = [NilDate::BeforeBody, NilDate::AfterBody];

    /// As when the connection closes on it.
    #[tokio::test]
    async fn a_message_that_crashes_the_parser_is_recorded_and_the_rest_arrives() {
        for place in PLACES {
            let (server, archive) = (archive_server(), TestArchive::default());
            let mut memory = SyncMemory::default();
            server.script(nil_dates([100], place));

            // On the batch, then twice on the message alone.
            for recorded in [vec![], vec![], vec![100]] {
                let failure = sync(&server, &archive, &mut memory).await.unwrap_err();
                assert_eq!(failure.connection, ConnectionState::Closed);
                assert_eq!(archive.unreadable_uids(), recorded);
            }
            assert_eq!(
                archive.unreadable()[0].last_error,
                "Infrastructure error: UID FETCH 100:100 for \"Archive\" failed: the server sent an answer that couldn't be read"
            );

            sync(&server, &archive, &mut memory).await.unwrap();
            assert_only_100_is_missing(&archive);
            assert_eq!(archive.stored_log().len(), 399, "nothing is stored twice");
        }
    }

    #[tokio::test]
    async fn several_messages_that_crash_the_parser_are_all_recorded() {
        // In one batch, in two, and both.
        for (broken, passes) in [(vec![100, 101], 6), (vec![100, 300], 7), (vec![100, 101, 300], 9)] {
            for place in PLACES {
                let (server, archive) = (archive_server(), TestArchive::default());
                server.script(nil_dates(broken.clone(), place));

                assert_eq!(passes_until_complete(&server, &archive, 0, &mut SyncMemory::default()).await, passes);

                assert_eq!(archive.unreadable_uids(), broken);
                let others: Vec<u32> = (1..=400).filter(|uid| !broken.contains(uid)).collect();
                assert_eq!(archive.stored_log(), others, "each is stored once");
                assert_eq!(archive.position(1), 400);
            }
        }
    }

    /// Nothing shows that the server sends any mail.
    #[tokio::test]
    async fn a_folder_that_always_crashes_the_parser_records_nothing() {
        for place in PLACES {
            let (server, archive) = (archive_server(), TestArchive::default());
            let mut memory = SyncMemory::default();
            server.script(nil_dates(1..=400, place));

            for _ in 0..10 {
                let failure = sync(&server, &archive, &mut memory).await.unwrap_err();
                assert_eq!(failure.connection, ConnectionState::Closed);
            }

            assert_eq!((archive.unreadable(), archive.saved()), (vec![], vec![]));
            server.script(|_, _| None);
            sync(&server, &archive, &mut memory).await.unwrap();
            assert_complete(&archive);
        }
    }

    #[tokio::test]
    async fn a_due_message_that_crashes_the_parser_does_not_fail_the_pass() {
        for place in PLACES {
            let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
            archive.add_unreadable(1, 1, 100, now).await;
            archive.add_unreadable(1, 1, 101, now).await;
            server.script(nil_dates([100], place));

            let connection = sync_from(&server, &archive, 400, now + hours(1)).await.unwrap();

            assert_eq!((connection, archive.synced(1)), (ConnectionState::Closed, true));
            let attempts: Vec<_> = archive.unreadable().iter().map(|record| (record.uid, record.attempts)).collect();
            assert_eq!(attempts, [(100, 2), (101, 1)]);
        }
    }

    /// One more failure on message 100 would record it. The answer has arrived
    /// whole, or only up to the date.
    #[tokio::test(start_paused = true)]
    async fn cancelling_during_an_answer_that_crashes_the_parser_records_nothing() {
        for whole in [true, false] {
            let (server, archive, mut memory) = (archive_server(), TestArchive::default(), SyncMemory::default());
            server.script(nil_dates([100], NilDate::BeforeBody));
            for _ in 0..2 {
                sync(&server, &archive, &mut memory).await.unwrap_err();
            }
            assert_eq!(memory.closed_on, [((1, 1, 100), 1)].into());

            let cancel = CancellationToken::new();
            let (mut broken, asked) = (nil_dates([100], NilDate::BeforeBody), cancel.clone());
            server.script(move |folders, command| {
                if !command.text.starts_with("UID FETCH 100 ") {
                    return None;
                }
                if whole {
                    asked.cancel();
                    return broken(folders, command);
                }
                cancel_when_idle(&asked);
                Some(Reply::stall("* 100 FETCH (UID 100 INTERNALDATE N"))
            });
            sync_cancelled(&server, &archive, &mut memory, &cancel).await;

            assert_eq!((archive.unreadable(), archive.position(1)), (vec![], 99));
            assert_eq!(memory.closed_on, [((1, 1, 100), 1)].into());
        }
    }

    // --- Broken server dates ---

    /// The messages asked for with `UID FETCH`, and whether with their date.
    fn fetched_with_date(server: &TestServer) -> Vec<(String, bool)> {
        let commands = server.take_commands();
        let fetches = commands.iter().filter_map(|command| command.strip_prefix("UID FETCH ")?.split_once(' '));
        fetches
            .map(|(uids, items)| match items {
                "(UID FLAGS INTERNALDATE BODY.PEEK[])" => (uids.into(), true),
                "(UID FLAGS BODY.PEEK[])" => (uids.into(), false),
                _ => panic!("asked for {items}"),
            })
            .collect()
    }

    /// All others keep their server date.
    #[tokio::test]
    async fn messages_with_a_broken_date_are_archived_without_it() {
        for (broken, passes) in [
            (vec![100], 3),
            (vec![100, 101], 4),
            (vec![100, 300], 5),
            (vec![100, 101, 102], 5),
            (vec![100, 101, 300], 6),
        ] {
            for place in PLACES {
                let (server, archive) = (archive_server(), TestArchive::default());
                let mut memory = SyncMemory::default();
                server.script(nil_dates_if_asked(broken.clone(), place));

                assert_eq!(passes_until_complete(&server, &archive, 0, &mut memory).await, passes);

                assert_complete(&archive);
                assert_eq!(archive.stored_log(), uids(1..=400), "each is stored once");
                assert_eq!(archive.unreadable(), []);
                assert_eq!(archive.without_server_date(), broken);
                assert!(memory.closed_on.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn the_date_is_left_out_only_for_the_check_and_a_message_that_failed_alone() {
        let (server, archive) = (TestServer::new([("Archive", 1..=5)]), TestArchive::default());
        let mut memory = SyncMemory::default();
        server.script(nil_dates_if_asked([3], NilDate::BeforeBody));

        let mut asked = vec![];
        for _ in 0..3 {
            let _ = sync(&server, &archive, &mut memory).await;
            asked.push(fetched_with_date(&server));
        }

        let with = |uids: &str| (uids.to_string(), true);
        let without = |uids: &str| (uids.to_string(), false);
        assert_eq!(
            asked,
            [vec![with("1:5")], vec![with("3")], vec![without("2"), without("3"), with("4"), with("5")]]
        );
        assert_eq!(archive.stored_log(), uids(1..=5));
        assert_eq!(archive.without_server_date(), [3]);
    }

    /// Those tried as the check arrive without their date, but are neither
    /// stored nor taken for archived.
    #[tokio::test]
    async fn a_folder_with_only_broken_dates_gets_further_in_each_pass() {
        for place in PLACES {
            let (server, archive) = (TestServer::new([("Archive", 1..=20)]), TestArchive::default());
            let mut memory = SyncMemory::default();
            server.script(nil_dates_if_asked(1..=20, place));

            // The batch, then message 1 alone.
            for _ in 0..2 {
                sync(&server, &archive, &mut memory).await.unwrap_err();
                assert_eq!(archive.stored_log(), [] as [u32; 0]);
            }
            for uid in 1..=20 {
                let result = sync(&server, &archive, &mut memory).await;
                assert_eq!(result.is_ok(), uid == 20);
                assert_eq!(archive.stored_log(), uids(1..=uid));
                assert_eq!(archive.position(1), uid);
            }
            assert_eq!(archive.unreadable(), []);
        }
    }

    /// The new task doesn't know which message failed, so it finds out again.
    #[tokio::test]
    async fn a_message_with_a_broken_date_arrives_after_a_restart() {
        for passes_before in [1, 2] {
            let (server, archive) = (archive_server(), TestArchive::default());
            server.script(nil_dates_if_asked([100], NilDate::BeforeBody));
            let mut memory = SyncMemory::default();
            for _ in 0..passes_before {
                sync(&server, &archive, &mut memory).await.unwrap_err();
            }

            assert_eq!(passes_until_complete(&server, &archive, 0, &mut SyncMemory::default()).await, 3);

            assert_eq!(archive.stored_log(), uids(1..=400));
            assert_eq!((archive.unreadable(), archive.without_server_date()), (vec![], vec![100]));
        }
    }

    #[tokio::test]
    async fn a_recorded_message_with_a_broken_date_arrives_when_it_is_due() {
        for place in PLACES {
            let (server, archive, now) = (archive_server(), TestArchive::default(), Utc::now());
            for uid in [100, 101] {
                archive.add_unreadable(1, 1, uid, now).await;
            }
            server.script(nil_dates_if_asked([100, 101], place));

            let connection = sync_from(&server, &archive, 400, now + hours(1)).await.unwrap();

            assert_eq!((connection, archive.synced(1)), (ConnectionState::Ready, true));
            assert_eq!(fetched_with_date(&server), [("100".into(), false), ("101".into(), false)]);
            assert_eq!((archive.stored_log(), archive.unreadable()), (vec![100, 101], vec![]));
        }
    }

    /// A script that refuses `uids` when they are asked for with their date,
    /// and sends the others.
    fn refuse_dates(refused: RangeInclusive<u32>) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
        let mut refuse = refuse(refused);
        move |folders, command| command.text.contains("INTERNALDATE").then(|| refuse(folders, command))?
    }

    /// Nothing is wrong with the messages, so none may be recorded. That must
    /// not change if the connection drops once, on a message or on the check.
    #[tokio::test]
    async fn a_server_that_refuses_every_date_sends_everything_without_it() {
        for archived in [0, 200] {
            for drop_at in [None, Some(archived + 1), Some(archived + 2), Some(400)] {
                let (server, archive) = (archive_server(), TestArchive::default());
                let mut memory = SyncMemory::default();
                let (mut refuse, mut drop_at) = (refuse_dates(1..=400), drop_at);
                let passes = 1 + u32::from(drop_at.is_some());
                server.script(move |folders, command| {
                    let dropped = drop_at.take_if(|uid| command.text.starts_with(&format!("UID FETCH {uid} (UID FLAGS BODY")));
                    dropped.map(|_| Reply::close("")).or_else(|| refuse(folders, command))
                });

                assert_eq!(passes_until_complete(&server, &archive, archived, &mut memory).await, passes);

                assert_eq!(archive.stored_log(), uids(archived + 1..=400));
                assert_eq!(archive.without_server_date(), uids(archived + 1..=400));
                assert_eq!((archive.unreadable(), archive.position(1)), (vec![], 400));
            }
        }
    }

    /// The connection dropped before, on the check, and messages 201 to 400 are
    /// still refused for their date.
    #[tokio::test]
    async fn a_dropped_check_does_not_get_good_messages_recorded() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        // Message 201 is refused with and without its date, and 200 is the
        // check.
        let mut dropped = false;
        server.script(move |_, command| {
            command.is_fetch().then(|| {
                dropped |= command.uids.contains(&200);
                if dropped { Reply::close("") } else { Reply::tagged("", REFUSED) }
            })
        });
        let mut session = server.connect().await.unwrap();
        sync_with(&mut session, &archive, 200, &mut memory).await.unwrap_err();
        assert_eq!(memory.closed_on, [((1, 1, 200), 1)].into());
        server.script(refuse_dates(1..=400));

        assert_eq!(passes_until_complete(&server, &archive, 200, &mut memory).await, 1);

        assert_eq!((archive.stored_log(), archive.unreadable()), (uids(201..=400), vec![]));
    }

    #[tokio::test]
    async fn a_message_refused_only_for_its_date_arrives_in_the_same_pass() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(refuse_dates(100..=100));

        sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        let asked = [("1:200", true), ("100", true), ("100", false), ("201:400", true)];
        assert_eq!(fetched_with_date(&server), asked.map(|(uids, date)| (uids.to_string(), date)));
        assert_complete(&archive);
        assert_eq!((archive.unreadable(), archive.without_server_date()), (vec![], vec![100]));
    }

    /// That counts as closing on the message, so once more is needed to record
    /// it.
    #[tokio::test]
    async fn a_connection_that_closes_on_the_request_without_the_date_counts() {
        let (server, archive) = (archive_server(), TestArchive::default());
        let mut memory = SyncMemory::default();
        let (mut refuse, mut close) = (refuse_dates(100..=100), close_at(100));
        server.script(move |folders, command| refuse(folders, command).or_else(|| close(folders, command)));

        let failure = sync(&server, &archive, &mut memory).await.unwrap_err();
        assert_eq!(failure.connection, ConnectionState::Closed);
        assert_eq!((archive.unreadable(), archive.position(1)), (vec![], 99));
        assert_eq!(memory.closed_on, [((1, 1, 100), 1)].into());

        sync(&server, &archive, &mut memory).await.unwrap_err();
        assert_eq!((archive.unreadable_uids(), archive.position(1)), (vec![100], 100));
    }

    /// Every message that could show that the server works has a broken date.
    #[tokio::test]
    async fn broken_dates_do_not_keep_a_refused_message_from_being_recorded() {
        for place in PLACES {
            let (server, archive) = (archive_server(), TestArchive::default());
            let mut broken = nil_dates_if_asked(1..=399, place);
            server.script(move |folders, command| refuse(400..=400)(folders, command).or_else(|| broken(folders, command)));

            assert_eq!(passes_until_complete(&server, &archive, 399, &mut SyncMemory::default()).await, 1);

            assert_eq!((archive.stored_log(), archive.unreadable_uids()), (vec![], vec![400]));
        }
    }

    /// Message 3 or 4 arrives as the check, which records 1 and 2, and is still
    /// stored afterwards.
    #[tokio::test]
    async fn broken_dates_and_refusals_in_one_folder_are_told_apart() {
        for place in PLACES {
            let (server, archive) = (TestServer::new([("Archive", 1..=4)]), TestArchive::default());
            let mut broken = nil_dates_if_asked([3, 4], place);
            let mut refused = refuse_ranges_with(vec![1, 2]);
            server.script(move |folders, command| refused(folders, command).or_else(|| broken(folders, command)));

            passes_until_complete(&server, &archive, 0, &mut SyncMemory::default()).await;

            assert_eq!((archive.stored_log(), archive.unreadable_uids()), (vec![3, 4], vec![1, 2]));
        }
    }

    /// The parser passes these on, or leaves them out.
    #[tokio::test]
    async fn other_bad_dates_do_not_stop_a_message() {
        for date in [
            "",
            "INTERNALDATE \"\" ",
            "INTERNALDATE \"yesterday\" ",
            "INTERNALDATE \"31-Feb-2026 00:00:00 +0000\" ",
            "INTERNALDATE 01-Jan-2026 ",
        ] {
            let (server, archive) = (TestServer::new([("Archive", 1..=3)]), TestArchive::default());
            server.script(move |_, command| {
                let sent = || [message(1), message_with_date(2, date), message(3)].concat();
                command.is_fetch().then(|| Reply::tagged(sent(), "OK"))
            });

            sync(&server, &archive, &mut SyncMemory::default()).await.unwrap();

            assert_eq!(fetched(&server), ["1:3"], "{date}");
            assert_eq!((archive.stored_log(), archive.without_server_date()), (uids(1..=3), vec![2]), "{date}");
        }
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
        // The batch, 1 alone with and without its date, and 2 only as the
        // check.
        assert_eq!(fetched(&server), ["1:2", "1", "1", "2"]);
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
        assert_eq!(count("UID FETCH"), 1 + 2 * 200 + 15);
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
        assert_eq!(asked.len(), 1 + 2 * 46 + 5 + 2 * 16 + 3);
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

        assert_eq!(fetched(&server), ["100", "100", "100", "99"]);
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

    #[tokio::test]
    async fn everything_refused_asks_only_a_few_times() {
        let (server, archive) = (archive_server(), TestArchive::default());
        server.script(|_, command| command.is_fetch().then(|| Reply::tagged("", "BAD Request is throttled")));

        let failure = sync(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        // Nothing is archived, so the newest of the new messages are the check.
        assert_eq!(fetched(&server), ["1:200", "1", "1", "2", "2", "400", "399", "398"]);
        assert_eq!(archive.unreadable(), []);
        let error = "Infrastructure error: the server refused to send mail from \"Archive\": Request is throttled";
        assert_stopped_at(&server, &archive, &failure, 0, error).await;
    }

    #[test]
    fn the_position_stops_before_the_first_message_not_accounted_for() {
        let after = |accounted: &[u32]| position_after(5, &[7, 8, 20], &accounted.iter().copied().collect());
        assert_eq!(after(&[]), 5);
        assert_eq!(after(&[8, 20]), 5);
        assert_eq!(after(&[7, 20]), 7);
        assert_eq!(after(&[7, 8, 20]), 20);
    }
}

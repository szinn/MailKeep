//! Finding mail that earlier versions skipped.
//!
//! They could move a folder's saved position past messages that the server had
//! refused to send. Each folder from that time is checked once, after its next
//! complete pass.

use std::collections::BTreeSet;

use async_imap::Session;

use super::{
    SyncFailure,
    batch::{FIRST_UNCHECKED, Pass},
};
use crate::commands::{self, Found, Transport};

/// Fetches the messages up to the saved position that the server has but the
/// archive doesn't, by the same rules as new mail. The position doesn't move.
///
/// `pass` has just completed on this connection. The folder's `needs_check` is
/// cleared only when every message the server has is accounted for. Until then,
/// each pass goes on where the last one stopped (see
/// [`SkippedMail`](super::SkippedMail)). Sets `progressed` if it stored a
/// message that the task hadn't stored before.
///
/// Returns whether the check is finished.
pub(super) async fn fetch_skipped<T: Transport>(session: &mut Session<T>, pass: Pass<'_>, progressed: &mut bool) -> Result<bool, SyncFailure> {
    let Pass {
        context,
        folder,
        uidvalidity,
        memory,
        position,
        unreadable,
        downloaded,
        ..
    } = pass;
    let account = context.account_label.as_str();
    let found = if position == 0 {
        // Nothing was passed over yet, and there is no UID to search for.
        Found {
            uids: BTreeSet::new(),
            doubt: None,
        }
    } else {
        commands::uid_search(session, &context.cancel, 1, Some(position))
            .await
            .map_err(|e| SyncFailure::from_command(&folder.path, "UID SEARCH", &e))?
    };

    let located = context.messages.list_uids_in_folder(folder.id, uidvalidity).await?;
    let key = (folder.id, uidvalidity);
    let stored = &memory.skipped_mail.entry(key).or_default().stored;
    let stored_before = stored.len();
    let mut archived: BTreeSet<u32> = located.into_iter().chain(stored.iter().copied()).collect();
    // Those gone from the server are no use for checking that it sends mail.
    archived.retain(|uid| found.uids.contains(uid));

    let listed: Vec<u32> = found.uids.into_iter().collect();
    let result = Pass {
        context,
        folder,
        uidvalidity,
        memory: &mut *memory,
        start: position,
        position,
        moves_position: false,
        listed: &listed,
        unreadable,
        downloaded,
        archived,
        // A search would take skipped messages for archived ones.
        not_looked_up: 0,
        good_check: None,
        max_unchecked: FIRST_UNCHECKED,
    }
    .fetch_listed(session)
    .await;
    // Count what arrived before a failure too.
    let check = memory.skipped_mail.entry(key).or_default();
    let new = check.stored.len() - stored_before;
    *progressed |= new > 0;
    check.fetched += new;
    let fetched = check.fetched;
    result?;

    if let Some(doubt) = found.doubt {
        // Not an error, as when listing new messages, but other messages may
        // exist. So search again in the next pass.
        tracing::warn!(account, folder = %folder.path, doubt, "the search for skipped mail may be incomplete");
        return Ok(false);
    }
    context.folders.set_needs_check(folder.id, false).await?;
    memory.skipped_mail.remove(&key);
    tracing::info!(account, folder = %folder.path, fetched, "looked for mail skipped by earlier versions");
    Ok(true)
}

/// Archive holds messages 1-400, and an earlier version synced it up to 400.
#[cfg(test)]
mod tests {
    use chrono::Utc;
    use tokio_util::sync::CancellationToken;

    use crate::{
        folder_sync::{
            ConnectionState, SyncFailure, SyncMemory, sync_folder,
            tests::{REFUSED, REFUSED_ERROR, archive_server, close_at, fetched, slow_sync, sync_cancelled, uids},
        },
        test_server::{Command, Logs, NilDate, Reply, Saved, TestArchive, TestServer, folder, hang_up_after, in_time, message, nil_dates_if_asked, stall_on},
    };

    const FINISHED: &str = "looked for mail skipped by earlier versions";
    const CHECK_SEARCH: &str = "UID SEARCH UID 1:400";

    /// An archive in which messages `skipped` have no location.
    fn archive_without(skipped: impl IntoIterator<Item = u32>) -> TestArchive {
        let archive = TestArchive::default();
        let skipped: Vec<u32> = skipped.into_iter().collect();
        archive.set_position(1, 1, 400);
        archive.set_needs_check(1);
        archive.add_locations(1, 1, (1..=400).filter(|uid| !skipped.contains(uid)));
        archive
    }

    /// One pass on a new connection.
    async fn pass(server: &TestServer, archive: &TestArchive, memory: &mut SyncMemory) -> Result<ConnectionState, SyncFailure> {
        let mut session = server.connect().await.unwrap();
        in_time(sync_folder(&mut session, &archive.context(), &folder(1, "Archive"), memory))
            .await
            .map(|synced| synced.connection)
    }

    /// Runs passes until the check is finished.
    async fn finish_check(server: &TestServer, archive: &TestArchive, memory: &mut SyncMemory) {
        for _ in 0..450 {
            let result = pass(server, archive, memory).await;
            if !archive.needs_check(1) {
                result.unwrap();
                return;
            }
        }
        panic!("the check never finished");
    }

    /// A check has run and left the position alone.
    fn assert_finished(archive: &TestArchive) {
        assert!(!archive.needs_check(1));
        assert_eq!(archive.row(1), Some((1, 400)));
        assert!(archive.saved().iter().all(|saved| saved.uid == 400));
    }

    #[tokio::test]
    async fn skipped_mail_is_fetched_once() {
        let skipped = [vec![50], uids(100..=120), vec![400]].concat();
        let (server, archive) = (archive_server(), archive_without(skipped.clone()));
        let (logs, _guard) = Logs::capture();
        let mut memory = SyncMemory::default();

        assert_eq!(pass(&server, &archive, &mut memory).await.unwrap(), ConnectionState::Ready);

        // Not the archived messages in between.
        assert_eq!(fetched(&server), ["50", "100:120", "400"]);
        assert_eq!(archive.stored_log(), skipped);
        assert_finished(&archive);
        let lines = logs.with(FINISHED);
        assert_eq!(lines.len(), 1);
        assert!(
            lines[0].starts_with("INFO") && lines[0].contains("folder=Archive") && lines[0].contains("fetched=23"),
            "{lines:?}"
        );

        // Neither the next pass nor a restart checks again.
        for mut memory in [memory, SyncMemory::default()] {
            pass(&server, &archive, &mut memory).await.unwrap();
            assert_eq!(server.take_commands(), ["SELECT \"Archive\""]);
        }
        assert_eq!(logs.with(FINISHED).len(), 1);
    }

    #[tokio::test]
    async fn a_folder_without_the_flag_is_not_checked() {
        let (server, archive) = (archive_server(), TestArchive::default());
        archive.set_position(1, 1, 400);
        let (logs, _guard) = Logs::capture();

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(server.take_commands(), ["SELECT \"Archive\""]);
        assert_eq!(logs.with(FINISHED), [] as [String; 0]);
    }

    /// What arrived earlier in the pass has no location yet, but isn't
    /// downloaded again.
    #[tokio::test]
    async fn new_mail_and_due_messages_come_first() {
        let (server, archive, now) = (archive_server(), archive_without([5, 10, 399, 400]), Utc::now());
        archive.set_position(1, 1, 398);
        archive.parse_nothing();
        archive.add_unreadable(1, 1, 10, now - chrono::Duration::hours(2)).await;

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.stored_log(), [399, 400, 10, 5]);
        assert!(!archive.needs_check(1));
        assert_eq!(archive.row(1), Some((1, 400)));
    }

    /// The folder is current before the check starts, whatever comes of it.
    #[tokio::test]
    async fn last_synced_does_not_depend_on_the_check() {
        let (server, archive) = (archive_server(), archive_without([5]));
        server.script(|_, command| (command.text == CHECK_SEARCH).then(|| Reply::tagged("", REFUSED)));

        let failure = pass(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(failure.error.to_string(), REFUSED_ERROR);
        let synced = Saved {
            folder: 1,
            uidvalidity: 1,
            uid: 400,
            synced: true,
        };
        assert_eq!(archive.saved(), [synced]);
        assert!(archive.needs_check(1));
    }

    #[tokio::test]
    async fn new_mail_arrives_even_if_the_check_always_fails() {
        // The search refused or closed on, or no mail after the new message.
        for (command, close) in [("UID SEARCH UID 1:", false), ("UID SEARCH UID 1:", true), ("UID FETCH ", false)] {
            let (server, archive) = (archive_server(), archive_without([5]));
            let mut memory = SyncMemory::default();
            for newest in 401..=406 {
                let mut new_mail_sent = false;
                server.script(move |folders, received| {
                    folders.get_mut("Archive").unwrap().insert(newest);
                    if received.is_fetch() && !new_mail_sent {
                        new_mail_sent = true;
                        return None;
                    }
                    let fails = received.text.starts_with(command);
                    fails.then(|| if close { Reply::close("") } else { Reply::tagged("", REFUSED) })
                });

                let failure = pass(&server, &archive, &mut memory).await.unwrap_err();

                if !close {
                    assert_eq!(failure.error.to_string(), REFUSED_ERROR);
                }
                assert_eq!(archive.row(1), Some((1, newest)));
                assert_eq!(archive.stored_log(), uids(401..=newest));
            }
            assert_eq!(archive.unreadable(), []);
            assert!(archive.needs_check(1));

            server.script(|_, _| None);
            pass(&server, &archive, &mut memory).await.unwrap();
            assert_eq!(archive.stored_log(), [uids(401..=406), vec![5]].concat());
            assert!(!archive.needs_check(1));
        }
    }

    // --- Unreadable and deleted messages ---

    #[tokio::test]
    async fn a_skipped_message_that_is_still_refused_is_recorded() {
        let (server, archive) = (archive_server(), archive_without(99..=101));
        server.script(|_, command| {
            let refused = command.is_fetch() && command.uids.contains(&100);
            refused.then(|| Reply::tagged("", REFUSED))
        });
        let mut memory = SyncMemory::default();

        pass(&server, &archive, &mut memory).await.unwrap();

        assert_eq!(fetched(&server), ["99:101", "99", "100", "100", "101"]);
        assert_eq!(archive.stored_log(), [99, 101]);
        assert_eq!(archive.unreadable_uids(), [100]);
        assert_finished(&archive);
    }

    #[tokio::test]
    async fn a_skipped_message_with_a_broken_date_arrives() {
        let (server, archive) = (archive_server(), archive_without(99..=101));
        server.script(nil_dates_if_asked([100], NilDate::BeforeBody));

        finish_check(&server, &archive, &mut SyncMemory::default()).await;

        assert_eq!(archive.stored_log(), [99, 100, 101]);
        assert_eq!((archive.unreadable(), archive.without_server_date()), (vec![], vec![100]));
        assert_finished(&archive);
    }

    /// The archived messages show that the server works. They aren't stored
    /// again.
    #[tokio::test]
    async fn the_only_skipped_message_is_recorded_if_archived_mail_arrives() {
        let (server, archive) = (archive_server(), archive_without([400]));
        server.script(|_, command| {
            let refused = command.is_fetch() && command.uids.contains(&400);
            refused.then(|| Reply::tagged("", REFUSED))
        });

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(fetched(&server), ["400", "400", "400", "399"]);
        assert_eq!(archive.stored_log(), [] as [u32; 0]);
        assert_eq!(archive.unreadable_uids(), [400]);
        assert_finished(&archive);
    }

    /// Archived messages that are gone from the server can't show that it
    /// works.
    #[tokio::test]
    async fn the_check_leaves_out_archived_mail_that_was_deleted() {
        let (server, archive) = (archive_server(), archive_without([1]));
        server.script(|folders, command| {
            folders.get_mut("Archive").unwrap().retain(|uid| *uid < 398);
            (command.is_fetch() && *command.uids.start() == 1).then(|| Reply::tagged("", REFUSED))
        });

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(fetched(&server), ["1", "1", "1", "397"]);
        assert_eq!(archive.unreadable_uids(), [1]);
        assert_finished(&archive);
    }

    /// Nothing is archived when the server has to be checked. The messages it
    /// lists must not be taken for archived ones.
    #[tokio::test]
    async fn refusals_do_not_hide_the_rest_of_the_skipped_mail() {
        let (server, archive) = (archive_server(), archive_without(1..=400));
        server.script(|_, command| {
            let refused = command.is_fetch() && *command.uids.start() <= 2;
            refused.then(|| Reply::tagged("", REFUSED))
        });

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.unreadable_uids(), [1, 2]);
        assert_eq!(archive.stored_log(), uids(3..=400));
        assert_finished(&archive);
    }

    #[tokio::test]
    async fn a_skipped_message_the_connection_closes_on_is_recorded() {
        let (server, archive) = (archive_server(), archive_without(uids(50..=150)));
        archive.parse_nothing();
        server.script(close_at(100));
        let mut memory = SyncMemory::default();

        // Closed on the range, then twice on the message alone.
        for _ in 0..3 {
            assert_eq!(archive.unreadable(), []);
            pass(&server, &archive, &mut memory).await.unwrap_err();
        }
        pass(&server, &archive, &mut memory).await.unwrap();

        assert_eq!(archive.stored_log(), [uids(50..=99), uids(101..=150)].concat());
        assert_eq!(archive.unreadable_uids(), [100]);
        assert_finished(&archive);
    }

    /// They have their own times to be tried again.
    #[tokio::test]
    async fn recorded_messages_are_left_out() {
        let (server, archive) = (archive_server(), archive_without([7, 8, 9]));
        archive.add_unreadable(1, 1, 8, Utc::now()).await;

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(fetched(&server), ["7", "9"]);
        assert_eq!(archive.unreadable()[0].attempts, 1);
        assert_finished(&archive);
    }

    /// Deleted long ago, and during the check.
    #[tokio::test]
    async fn mail_deleted_from_the_server_is_ignored() {
        let (server, archive) = (archive_server(), archive_without(100..=110));
        server.script(|folders, command| {
            let mail = folders.get_mut("Archive").unwrap();
            mail.retain(|uid| !(100..=105).contains(uid));
            if command.is_fetch() {
                mail.remove(&108);
            }
            None
        });

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.stored_log(), [106, 107, 109, 110]);
        assert_eq!(archive.unreadable(), []);
        assert_finished(&archive);
    }

    // --- Interrupted checks ---

    /// None of the messages ever gets a location, so only the memory can tell
    /// which were fetched already.
    #[tokio::test]
    async fn a_limit_per_connection_does_not_repeat_or_stop_the_check() {
        for limit in [2, 3, 69, 70, 71, 200, 201] {
            let (server, archive) = (archive_server(), archive_without(1..=400));
            archive.parse_nothing();
            server.script(hang_up_after(limit));
            let (logs, _guard) = Logs::capture();

            finish_check(&server, &archive, &mut SyncMemory::default()).await;

            assert_eq!(archive.stored_log(), uids(1..=400), "limit {limit}");
            assert_eq!(archive.unreadable_uids(), [] as [u32; 0], "limit {limit}");
            assert_finished(&archive);
            let lines = logs.with(FINISHED);
            assert_eq!(lines.len(), 1);
            assert!(lines[0].contains("fetched=400"), "{lines:?}");
        }
    }

    /// The messages that have a location by then are not fetched again.
    #[tokio::test]
    async fn an_interrupted_check_runs_again_after_a_restart() {
        let (server, archive) = (archive_server(), archive_without(1..=400));
        server.script(hang_up_after(70));
        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();
        assert_eq!(archive.stored_log(), uids(1..=70));
        assert!(archive.needs_check(1));

        finish_check(&server, &archive, &mut SyncMemory::default()).await;

        assert_eq!(archive.stored_log(), uids(1..=400));
        assert_finished(&archive);
    }

    #[tokio::test]
    async fn a_message_that_fails_to_store_keeps_the_check_going() {
        let (server, archive) = (archive_server(), archive_without([5, 6, 300]));
        archive.parse_nothing();
        archive.fail_to_store(Some(6));
        let mut memory = SyncMemory::default();

        let failure = pass(&server, &archive, &mut memory).await.unwrap_err();

        assert_eq!(failure.error.to_string(), "Infrastructure error: disk full");
        assert_eq!(failure.connection, ConnectionState::Unread);
        assert!(archive.needs_check(1));

        archive.fail_to_store(None);
        pass(&server, &archive, &mut memory).await.unwrap();
        assert_eq!(archive.stored_log(), [5, 6, 300]);
        assert_finished(&archive);
    }

    #[tokio::test]
    async fn a_check_whose_end_cannot_be_saved_downloads_nothing_again() {
        let (server, archive) = (archive_server(), archive_without([5]));
        archive.parse_nothing();
        archive.fail_to_finish_check(true);
        let (logs, _guard) = Logs::capture();
        let mut memory = SyncMemory::default();
        for _ in 0..2 {
            let failure = pass(&server, &archive, &mut memory).await.unwrap_err();
            assert_eq!(failure.error.to_string(), "Infrastructure error: database is locked");
        }
        assert_eq!(logs.with(FINISHED), [] as [String; 0]);

        archive.fail_to_finish_check(false);
        pass(&server, &archive, &mut memory).await.unwrap();

        assert_eq!(archive.stored_log(), [5]);
        assert_eq!(logs.with(FINISHED).len(), 1);
        assert_finished(&archive);
    }

    /// The pass is complete, so the check waits for the next one.
    #[tokio::test]
    async fn a_connection_closed_by_a_due_message_postpones_the_check() {
        let (server, archive, now) = (archive_server(), archive_without([5, 100]), Utc::now());
        archive.add_unreadable(1, 1, 100, now - chrono::Duration::hours(2)).await;
        server.script(close_at(100));
        let mut memory = SyncMemory::default();

        assert_eq!(pass(&server, &archive, &mut memory).await.unwrap(), ConnectionState::Closed);
        assert!(archive.needs_check(1));
        assert_eq!(archive.stored_log(), [] as [u32; 0]);

        assert_eq!(pass(&server, &archive, &mut memory).await.unwrap(), ConnectionState::Ready);
        assert_eq!(archive.stored_log(), [5]);
        assert_finished(&archive);
    }

    /// Silence partway through message 71 is like a closed connection.
    #[tokio::test(start_paused = true)]
    async fn a_check_that_times_out_goes_on_in_the_next_pass() {
        let (server, archive) = (archive_server(), archive_without(1..=400));
        archive.parse_nothing();
        server.script(|folders, command| {
            command
                .is_fetch()
                .then(|| Reply::stall(command.messages_except(folders, 71..=u32::MAX) + "* 71 FETCH (UID 71 BODY[] {500}\r\nabc"))
        });
        let mut memory = SyncMemory::default();

        let failure = slow_sync(&server, &archive, &mut memory).await.unwrap_err();

        assert_eq!(failure.connection, ConnectionState::Closed);
        assert!(failure.progressed && archive.needs_check(1));
        assert_eq!(archive.row(1), Some((1, 400)));

        server.script(|_, _| None);
        slow_sync(&server, &archive, &mut memory).await.unwrap();
        assert_eq!(archive.stored_log(), uids(1..=400), "nothing is downloaded twice");
        assert_finished(&archive);
    }

    // --- Cancelled checks ---

    /// None of the messages has a location yet, so only the memory can tell
    /// which were fetched already.
    #[tokio::test]
    async fn a_cancelled_check_goes_on_in_the_next_pass() {
        let (server, archive, cancel) = (archive_server(), archive_without(1..=400), CancellationToken::new());
        archive.parse_nothing();
        archive.cancel_during(70, &cancel);
        let mut memory = SyncMemory::default();

        sync_cancelled(&server, &archive, &mut memory, &cancel).await;

        assert_eq!(archive.begun(), uids(1..=70));
        assert!(archive.needs_check(1));
        assert_eq!(archive.row(1), Some((1, 400)));

        pass(&server, &archive, &mut memory).await.unwrap();
        assert_eq!(archive.stored_log(), uids(1..=400));
        assert_finished(&archive);
    }

    #[tokio::test]
    async fn cancelling_ends_a_stalled_check() {
        for command in [CHECK_SEARCH, "UID FETCH 5 "] {
            let (server, archive, cancel) = (archive_server(), archive_without([5]), CancellationToken::new());
            server.script(stall_on(command, &cancel));

            sync_cancelled(&server, &archive, &mut SyncMemory::default(), &cancel).await;

            assert!(archive.needs_check(1));
            assert_eq!((archive.begun(), archive.unreadable()), (vec![], vec![]));
        }
    }

    // --- Searches that may be incomplete ---

    #[tokio::test]
    async fn a_doubtful_search_does_not_finish_the_check() {
        for (list, stored) in [("* NO index damaged\r\n* SEARCH 7\r\n", vec![7]), ("", vec![])] {
            let (server, archive) = (archive_server(), archive_without([5, 7]));
            archive.parse_nothing();
            server.script(move |_, command| (command.text == CHECK_SEARCH).then(|| Reply::tagged(list, "OK searched")));
            let (logs, _guard) = Logs::capture();
            let mut memory = SyncMemory::default();

            // Not an error: a server may warn about anything.
            for _ in 0..2 {
                pass(&server, &archive, &mut memory).await.unwrap();
                assert_eq!(archive.stored_log(), stored);
                assert!(archive.needs_check(1));
            }
            assert_eq!(logs.with(FINISHED), [] as [String; 0]);

            server.script(|_, _| None);
            pass(&server, &archive, &mut memory).await.unwrap();
            assert_eq!(archive.stored(1), [5, 7]);
            assert_eq!(archive.stored_log().len(), 2);
            assert_finished(&archive);
        }
    }

    #[tokio::test]
    async fn a_limited_search_is_continued_or_an_error() {
        const NEWEST: &str = "* SEARCH 399 400\r\n";
        let limited = |command: &Command| (command.text == CHECK_SEARCH).then(|| Reply::tagged(NEWEST, "OK [MESSAGELIMIT 2 399] partial"));
        let (server, archive) = (archive_server(), archive_without([5]));
        server.script(move |_, command| limited(command));

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(server.take_commands()[1..3], [CHECK_SEARCH, "UID SEARCH UID 1:398"]);
        assert_eq!(archive.stored_log(), [5]);
        assert_finished(&archive);

        // Here the server doesn't say how far it got.
        let (server, archive) = (archive_server(), archive_without([5]));
        server.script(|_, command| (command.text == CHECK_SEARCH).then(|| Reply::tagged(NEWEST, "OK [MESSAGELIMIT 2] partial")));

        let failure = pass(&server, &archive, &mut SyncMemory::default()).await.unwrap_err();

        assert_eq!(
            failure.error.to_string(),
            "Infrastructure error: UID SEARCH for \"Archive\" failed: the server limited the search and can't continue it"
        );
        assert!(archive.needs_check(1));
    }

    // --- Folders that aren't finished, and UIDVALIDITY ---

    /// Everything arrives as new mail, so the check has nothing left to fetch.
    #[tokio::test]
    async fn a_folder_that_was_never_finished_is_downloaded_once() {
        for cut_short in [false, true] {
            let (server, archive) = (archive_server(), TestArchive::default());
            archive.set_needs_check(1);
            archive.parse_nothing();
            let mut memory = SyncMemory::default();
            if cut_short {
                server.script(|_, command| (command.is_fetch() && *command.uids.start() > 200).then(|| Reply::close("")));
                pass(&server, &archive, &mut memory).await.unwrap_err();
                assert_eq!(archive.row(1), Some((1, 200)));
                assert!(archive.needs_check(1), "only a complete pass is followed by the check");
                server.script(|_, _| None);
            }

            pass(&server, &archive, &mut memory).await.unwrap();

            assert_eq!(archive.stored_log(), uids(1..=400));
            assert_eq!(archive.row(1), Some((1, 400)));
            assert!(!archive.needs_check(1));
        }
    }

    #[tokio::test]
    async fn an_empty_folder_has_nothing_to_check() {
        let (server, archive) = (archive_server(), TestArchive::default());
        archive.set_needs_check(1);
        let mut mail = Some(());
        server.script(move |folders, _| {
            if mail.take().is_some() {
                folders.get_mut("Archive").unwrap().clear();
            }
            None
        });

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(server.take_commands(), ["SELECT \"Archive\""]);
        assert!(!archive.needs_check(1));
    }

    #[tokio::test]
    async fn a_uidvalidity_change_downloads_everything_once() {
        let (server, archive) = (archive_server(), TestArchive::default());
        archive.set_needs_check(1);
        archive.set_position(1, 9, 300);
        archive.add_locations(1, 9, 1..=300);
        archive.parse_nothing();

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.stored_log(), uids(1..=400));
        assert_eq!(archive.row(1), Some((1, 400)));
        assert!(!archive.needs_check(1));
    }

    /// The locations of an earlier UIDVALIDITY can be left over. Under it, the
    /// UIDs belonged to other messages.
    #[tokio::test]
    async fn locations_from_another_uidvalidity_do_not_count() {
        let (server, archive) = (archive_server(), archive_without([5, 6]));
        archive.add_locations(1, 9, [5]);
        archive.add_locations(2, 1, [6]);

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_eq!(archive.stored_log(), [5, 6]);
        assert_finished(&archive);
    }

    /// The same for what an unfinished check remembers.
    #[tokio::test]
    async fn an_unfinished_check_is_forgotten_when_uidvalidity_changes() {
        let (server, archive) = (archive_server(), archive_without(1..=400));
        archive.parse_nothing();
        server.script(hang_up_after(70));
        let mut memory = SyncMemory::default();
        pass(&server, &archive, &mut memory).await.unwrap_err();
        server.script(|_, command| {
            let select = command.text.starts_with("SELECT");
            select.then(|| Reply::tagged("* OK [UIDVALIDITY 2] valid\r\n* OK [UIDNEXT 401] next\r\n", "OK selected"))
        });

        pass(&server, &archive, &mut memory).await.unwrap();

        assert_eq!(archive.stored_log(), [uids(1..=70), uids(1..=400)].concat());
        assert_eq!(archive.row(1), Some((2, 400)));
        assert!(!archive.needs_check(1));
        assert!(memory.skipped_mail.is_empty());
    }

    /// A message pushed by the server during the check must not move the
    /// position either.
    #[tokio::test]
    async fn unrequested_mail_during_the_check_does_not_move_the_position() {
        let (server, archive) = (archive_server(), archive_without([5]));
        server.script(|_, command| {
            let fetch = command.text.starts_with("UID FETCH 5 ");
            fetch.then(|| Reply::tagged(message(410) + &message(5), "OK"))
        });

        pass(&server, &archive, &mut SyncMemory::default()).await.unwrap();

        assert_finished(&archive);
    }
}

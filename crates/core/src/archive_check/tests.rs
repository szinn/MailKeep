mod world;

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use Failure::{Damaged, Missing, Unreadable};
use StoredFileKind::{Attachment, Message};
use world::{BYTES, World, check_call, cipher, counts, day, details, folder, hash, listed, message_problem, no_access, path, path_of};

use super::*;
use crate::{
    Error,
    account::AccountToken,
    message::SENTINEL_FROM,
    storage::{FileCheck, MessageDetails, StoredFileKind, UnreadableFolder},
};

// ─── Without problems ────────────────────────────────────────────────────────

#[tokio::test]
async fn good_files_are_counted() {
    let mut world = World::new();
    for name in ["a", "b", "c"] {
        world.add_message(name, FileCheck::Good);
        world.queue(name);
    }
    world.add_attachment("plan", "a", FileCheck::Good);
    world.queue("waiting");
    world.store(1, Message, "waiting", FileCheck::Good);
    world.add_account(2);
    world.store(2, Message, "a", FileCheck::Good);

    let report = world.check().await;

    let progress = CheckProgress {
        checked: counts(5, 1),
        total: counts(5, 1),
    };
    assert_eq!(
        report,
        CheckReport {
            progress,
            ..CheckReport::default()
        }
    );
    assert_eq!(report.problem_count(), 0);
}

#[tokio::test]
async fn the_database_is_read_first_then_missing_files_then_the_others() {
    let mut world = World::new();
    world.add_message("damaged", FileCheck::Damaged);
    world.record("missing");

    let (_, world) = world.try_check().await;

    let (damaged, missing) = (check_call(Message, "damaged"), check_call(Message, "missing"));
    assert_eq!(
        world.calls(),
        [
            "accounts",
            "hashes",
            "hashes",
            "queued",
            "folders",
            "accounts",
            "files 1",
            &missing,
            &damaged,
            // Again.
            &missing,
            &damaged,
            "find message",
            "find message",
            "exists",
        ]
    );
}

// ─── The secret ──────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_wrong_secret_stops_it_before_storage_is_read() {
    let mut world = World::new();
    world.add_account(2);
    world.add_message("a", FileCheck::Damaged);

    let (result, world) = world.check_with_secret("wrong horse").await;

    let error = result.unwrap_err();
    assert!(matches!(error, Error::WrongEncryptionSecret), "{error:?}");
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains("horse") && !text.contains("hunter2"), "{text}");
    }
    assert_eq!(world.calls(), ["accounts"]);
}

#[tokio::test]
async fn one_password_that_opens_is_enough() {
    let mut world = World::new();
    for id in [2, 3, 4] {
        world.add_account(id);
    }
    world.accounts[0].credentials = None;
    world.accounts[1].credentials = Some(cipher("an older one").encrypt(2, b"{}"));
    // Of another account.
    world.accounts[2].credentials = world.accounts[3].credentials.clone();

    assert_eq!(world.check().await, CheckReport::default());
}

/// One that opens lets the check start, but says nothing about the others.
#[tokio::test]
async fn the_report_tells_of_each_account_whether_its_password_opened() {
    let mut world = World::new();
    for id in [1, 2, 3] {
        if id > 1 {
            world.add_account(id);
        }
        world.messages.push((id, hash("letter"), details("letter")));
        world.store(id, Message, "letter", FileCheck::Damaged);
    }
    world.accounts[1].credentials = Some(cipher("an older one").encrypt(2, b"{}"));
    world.accounts[2].credentials = None;

    let report = world.check().await;

    let passwords: Vec<_> = report.accounts.iter().map(|account| (account.token.id(), account.password)).collect();
    assert_eq!(
        passwords,
        [(1, SavedPassword::Opened), (2, SavedPassword::NotOpened), (3, SavedPassword::Unreadable)]
    );
}

#[tokio::test]
async fn the_secret_is_not_called_wrong_if_no_password_can_be_read() {
    let mut without_password = World::new();
    without_password.accounts[0].credentials = None;
    let mut without_id = World::default();
    without_id.unreadable_accounts = 1;
    for world in [without_password, without_id] {
        let (result, world) = world.try_check().await;
        assert!(matches!(result, Err(Error::EncryptionSecretUntested)), "{result:?}");
        assert_eq!(world.calls(), ["accounts"]);
    }
}

#[tokio::test]
async fn without_accounts_nothing_is_checked() {
    let mut world = World::default();
    world.store(1, Message, "a", FileCheck::Good);

    let (result, world) = world.try_check().await;

    assert!(matches!(result, Err(Error::NoAccountsToCheck)), "{result:?}");
    assert_eq!(world.calls(), ["accounts"]);
}

// ─── Problems ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn failed_messages_are_listed_with_what_is_known() {
    let mut world = World::new();
    for (name, failure) in [("damaged", FileCheck::Damaged), ("unreadable", no_access()), ("good", FileCheck::Good)] {
        world.add_message(name, failure);
    }
    world.record("missing");

    let report = world.check().await;

    assert_eq!(
        report.accounts,
        [AccountReport {
            token: AccountToken::new(1),
            display_name: Some("Account 1".into()),
            email_address: Some("1@example.com".into()),
            may_be_deleted: false,
            password: SavedPassword::Opened,
            mass_failures: vec![],
            files: vec![
                message_problem("damaged", Damaged),
                message_problem("missing", Missing),
                message_problem("unreadable", Unreadable("Permission denied".into())),
            ],
            folders: vec![],
            unreadable_rows: 0,
        }]
    );
    assert_eq!(report.problem_count(), 3);
    assert_eq!(report.progress.checked.messages, 4, "a missing file counts too");
    assert!(!report.stopped);
}

#[tokio::test]
async fn messages_that_were_never_processed_are_known_from_their_jobs() {
    let mut world = World::new();
    world.queue("missing");
    world.queue("damaged");
    world.queue("missing");
    world.queue("missing");
    world.store(1, Message, "damaged", FileCheck::Damaged);

    let report = world.check().await;

    let found: Vec<_> = report.accounts[0]
        .files
        .iter()
        .map(|problem| (problem.failure.clone(), problem.file.clone()))
        .collect();
    // The fake's day is the number of jobs that were passed on.
    let from_jobs = |jobs| {
        ProblemFile::Message(Lookup::Found(MessageDetails {
            received: Some(day(jobs)),
            ..MessageDetails::default()
        }))
    };
    assert_eq!(found, [(Damaged, from_jobs(1)), (Missing, from_jobs(3))]);
}

#[tokio::test]
async fn failed_attachments_tell_the_state_of_their_message() {
    for (message_file, failure) in [
        (FileCheck::Good, None),
        (FileCheck::Damaged, Some(Damaged)),
        (FileCheck::Missing, Some(Missing)),
        (no_access(), Some(Unreadable("Permission denied".into()))),
    ] {
        let mut world = World::new();
        world.record("letter");
        if message_file != FileCheck::Missing {
            world.store(1, Message, "letter", message_file.clone());
        }
        world.add_attachment("plan", "letter", FileCheck::Damaged);
        world.attachments[0].2.other_messages = 2;
        let expected = AttachmentUse {
            details: world.attachments[0].2.clone(),
            message_file: Some(message_file),
        };

        let report = world.check().await;

        let mut files: Vec<_> = failure.map(|failure| message_problem("letter", failure)).into_iter().collect();
        files.push(FileProblem {
            failure: Damaged,
            path: path(Attachment, "plan"),
            file: ProblemFile::Attachment(Lookup::Found(expected)),
        });
        assert_eq!(report.accounts[0].files, files);
    }
}

#[tokio::test]
async fn the_message_of_an_attachment_can_be_unknown() {
    let mut world = World::new();
    world.add_attachment("plan", "letter", FileCheck::Damaged);
    world.attachments[0].2.message_hash = None;

    let report = world.check().await;

    match &report.accounts[0].files[0].file {
        ProblemFile::Attachment(Lookup::Found(found)) => assert_eq!(found.message_file, None),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn files_that_the_database_does_not_expect_are_checked_too() {
    let mut world = World::new();
    for kind in [Message, Attachment] {
        world.store(1, kind, "good", FileCheck::Good);
        world.store(1, kind, "damaged", FileCheck::Damaged);
    }

    let report = world.check().await;

    let found: Vec<_> = report.accounts[0].files.iter().map(|problem| problem.file.clone()).collect();
    assert_eq!(found, [ProblemFile::Message(Lookup::NotFound), ProblemFile::Attachment(Lookup::NotFound)]);
    assert_eq!(report.progress.checked, counts(2, 2));
}

#[tokio::test]
async fn the_placeholder_for_a_missing_sender_is_left_out() {
    let mut world = World::new();
    world.add_message("letter", FileCheck::Damaged);
    world.add_attachment("plan", "letter", FileCheck::Damaged);
    world.messages[0].2.sender = Some(SENTINEL_FROM.into());
    world.attachments[0].2.message.sender = Some(SENTINEL_FROM.into());

    let report = world.check().await;

    let senders = report.accounts[0].files.iter().map(|problem| match &problem.file {
        ProblemFile::Message(Lookup::Found(message)) => message.sender.clone(),
        ProblemFile::Attachment(Lookup::Found(attachment)) => attachment.details.message.sender.clone(),
        other => panic!("{other:?}"),
    });
    assert_eq!(senders.collect::<Vec<_>>(), [None, None]);
}

#[tokio::test]
async fn failed_files_are_sorted_by_kind_failure_and_date() {
    let mut world = World::new();
    world.add_attachment("plan", "letter", FileCheck::Damaged);
    for (name, check, received) in [
        ("undated", FileCheck::Damaged, None),
        ("old", FileCheck::Damaged, Some(day(1))),
        ("new", FileCheck::Damaged, Some(day(9))),
        ("newest", no_access(), Some(day(20))),
    ] {
        world.add_message(name, check);
        world.messages.last_mut().unwrap().2.received = received;
    }
    world.add_message("letter", FileCheck::Good);

    let paths: Vec<_> = listed(&world.check().await).into_iter().map(|(_, path)| path).collect();

    let messages = ["new", "old", "undated", "newest"].map(|name| path(Message, name));
    assert_eq!(paths[..4], messages);
    assert_eq!(paths[4], path(Attachment, "plan"));
}

#[tokio::test]
async fn most_of_the_files_failing_is_one_line_and_others_are_still_listed() {
    let mut world = World::new();
    for n in 0..30 {
        let check = if n < 25 { FileCheck::Damaged } else { FileCheck::Good };
        world.add_message(&format!("message {n}"), check);
    }
    world.record("missing");
    for n in 0..10 {
        world.add_attachment(&format!("good {n}"), "missing", FileCheck::Good);
    }
    world.add_attachment("plan", "message 0", FileCheck::Damaged);

    let report = world.check().await;

    let line = MassFailure {
        cause: MassFailureCause::Undecryptable,
        kind: Message,
        failed: 25,
        total: 31,
    };
    assert_eq!(report.accounts[0].mass_failures, [line]);
    assert_eq!(listed(&report), [(Missing, path(Message, "missing")), (Damaged, path(Attachment, "plan"))]);
    assert_eq!(report.problem_count(), 3);
    match &report.accounts[0].files[1].file {
        ProblemFile::Attachment(Lookup::Found(plan)) => assert_eq!(plan.message_file, Some(FileCheck::Damaged)),
        other => panic!("{other:?}"),
    }
}

/// Its password shows that the secret is another, so a few files are enough.
#[tokio::test]
async fn a_few_files_are_one_line_if_the_accounts_password_did_not_open() {
    use SavedPassword::{NotOpened, Opened, Unreadable};
    for (password, damaged, stop, line) in [
        (NotOpened, 4, false, Some((4, 6))),
        (NotOpened, 1, true, Some((1, 1))),
        (NotOpened, 3, false, None),
        (Opened, 4, false, None),
        (Unreadable, 4, false, None),
    ] {
        let mut world = World::new();
        world.add_account(2);
        let mut names: Vec<_> = (0..6).map(|n| format!("message {n}")).collect();
        names.sort_by_key(|name| hash(name).as_hex());
        for (n, name) in names.iter().enumerate() {
            world.add_message(name, if n < damaged { FileCheck::Damaged } else { FileCheck::Good });
        }
        world.accounts[0].credentials = match password {
            Opened => world.accounts[0].credentials.clone(),
            NotOpened => Some(cipher("an older one").encrypt(1, b"{}")),
            Unreadable => None,
        };
        if stop {
            world.before(check_call(Message, &names[0]), |world| world.control.stop());
        }

        let report = world.check().await;

        let case = format!("{password:?} {damaged} {stop}");
        let account = &report.accounts[0];
        assert_eq!((account.password, report.stopped), (password, stop), "{case}");
        let expected = line.map(|(failed, total)| MassFailure {
            cause: MassFailureCause::Undecryptable,
            kind: Message,
            failed,
            total,
        });
        assert_eq!(account.mass_failures, Vec::from_iter(expected), "{case}");
        assert_eq!(account.files.len(), if line.is_some() { 0 } else { damaged }, "{case}");
    }
}

/// That says nothing about the secret.
#[tokio::test]
async fn a_few_missing_files_are_listed_whatever_the_password() {
    let mut world = World::new();
    world.add_account(2);
    world.accounts[0].credentials = Some(cipher("an older one").encrypt(1, b"{}"));
    world.record("missing");

    let report = world.check().await;

    assert_eq!(report.accounts[0].mass_failures, []);
    assert_eq!(listed(&report), [(Missing, path(Message, "missing"))]);
}

/// The folder of the account isn't mounted.
#[tokio::test]
async fn most_of_the_files_missing_is_one_line_for_that_account_only() {
    let mut world = World::new();
    for n in 0..30 {
        world.record(&format!("message {n}"));
    }
    world.add_account(2);
    world.messages.push((2, hash("other"), details("other")));

    let report = world.check().await;

    let line = MassFailure {
        cause: MassFailureCause::Missing,
        kind: Message,
        failed: 30,
        total: 30,
    };
    assert_eq!(report.accounts[0].mass_failures, [line]);
    assert_eq!(report.accounts[0].files, []);
    assert_eq!((report.accounts[1].mass_failures.len(), report.accounts[1].files.len()), (0, 1));
}

// ─── What can't be read ──────────────────────────────────────────────────────

/// Names of messages that are in the same folder, and of one that isn't.
fn names_in_one_folder() -> (Vec<String>, String) {
    let mut folders: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for n in 0.. {
        let name = format!("message {n}");
        let names = folders.entry(folder(Message, &name)).or_default();
        names.push(name);
        if names.len() == 3 && folders.len() > 1 {
            break;
        }
    }
    let same = folders.values().find(|names| names.len() == 3).unwrap().clone();
    let other = folders.values().find(|names| names.len() < 3).unwrap()[0].clone();
    (same, other)
}

#[tokio::test]
async fn an_unreadable_folder_is_one_problem_and_the_check_goes_on() {
    let (names, other) = names_in_one_folder();
    let mut world = World::new();
    world.add_message(&names[0], FileCheck::Good);
    world.add_message(&names[1], FileCheck::Good);
    // Nobody can tell that this one is missing.
    world.queue(&names[2]);
    world.add_message(&other, FileCheck::Damaged);
    world.hide_folder(&folder(Message, &names[0]));

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert_eq!(
        report.accounts[0].folders,
        [FolderProblem {
            path: folder(Message, &names[0]),
            reason: "Permission denied".into(),
            expected_files: 3,
        }]
    );
    assert_eq!(listed(&report), [(Damaged, path(Message, &other))]);
    assert_eq!(report.problem_count(), 2);
    assert_eq!(report.progress.checked, counts(1, 0));
    assert_eq!(report.progress.total, counts(1, 0));
    assert_eq!(world.reads(Message, &names[0]), 0);
}

#[tokio::test]
async fn files_found_in_an_unreadable_folder_are_not_listed_one_by_one() {
    let mut world = World::new();
    world.add_message("recorded", FileCheck::Good);
    world.record("missing");
    world.store(1, Message, "not expected", FileCheck::Good);
    world.hide_folder("raw/1");
    world.folders_partly_readable = true;

    let report = world.check().await;

    assert_eq!(report.accounts[0].files, []);
    assert_eq!(report.accounts[0].folders[0].expected_files, 2);
}

#[tokio::test]
async fn a_file_found_in_an_unreadable_folder_counts_once() {
    let mut world = World::new();
    world.add_message("recorded", FileCheck::Good);
    for n in 0..30 {
        world.record(&format!("missing {n}"));
    }
    world.hide_folder(&folder(Message, "recorded"));
    world.folders_partly_readable = true;

    let report = world.check().await;

    let account = &report.accounts[0];
    assert_eq!(account.mass_failures[0].total, 31);
    // None of the others is in the same folder.
    assert_eq!((account.mass_failures[0].failed, account.folders[0].expected_files), (30, 1));
}

#[tokio::test]
async fn files_in_an_unreadable_folder_count_as_the_accounts() {
    let mut world = World::new();
    for n in 0..30 {
        world.record(&format!("message {n}"));
    }
    for n in 0..30 {
        world.add_attachment(&format!("attachment {n}"), "message 0", FileCheck::Good);
    }
    world.hide_folder("attachments/1");

    let report = world.check().await;

    assert_eq!(report.accounts[0].folders[0].expected_files, 30);
    // All of the messages.
    assert_eq!(report.accounts[0].mass_failures.len(), 1);
}

#[tokio::test]
async fn a_folder_that_can_be_read_again_is_checked_after_all() {
    let (names, other) = names_in_one_folder();
    let mut world = World::new();
    world.add_message(&names[0], FileCheck::Good);
    world.add_message(&names[1], FileCheck::Damaged);
    world.record(&names[2]);
    world.add_message(&other, FileCheck::Good);
    world.hide_folder(&folder(Message, &names[0]));
    world.before(check_call(Message, &other), |world| world.unreadable_folders.clear());

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert_eq!(report.accounts[0].folders, []);
    assert_eq!(
        report.accounts[0].files,
        [message_problem(&names[1], Damaged), message_problem(&names[2], Missing)]
    );
    assert_eq!(report.progress.checked.messages, 4);
    assert_eq!(report.progress.total, report.progress.checked);
    assert_eq!(world.reads(Message, &other), 1);
}

#[tokio::test]
async fn a_folder_that_becomes_unreadable_later_is_only_named_if_its_files_were_not_checked() {
    let (names, other) = names_in_one_folder();
    let mut world = World::new();
    world.add_message(&names[0], FileCheck::Good);
    world.add_message(&other, FileCheck::Good);
    let hidden = folder(Message, &names[0]);
    world.hide_folder(&hidden);
    let checked = folder(Message, &other);
    world.before(check_call(Message, &other), |world| {
        // When storage is listed again, after this file was read.
        world.before("files 1", move |world| world.hide_folder(&checked));
    });

    let report = world.check().await;

    let folders: Vec<_> = report.accounts[0].folders.iter().map(|folder| folder.path.clone()).collect();
    assert_eq!(folders, [hidden]);
}

#[tokio::test]
async fn entries_that_cannot_be_read_are_counted_as_a_problem() {
    let mut world = World::new();
    world.add_account(2);
    world.add_message("a", FileCheck::Good);
    world.unreadable_rows = vec![(1, Message), (1, Attachment), (1, Attachment)];
    // One of account 1, one of a deleted account, and two of who knows whom.
    world.jobs = vec![(Some(1), None), (Some(7), None), (None, None), (None, Some(hash("a")))];
    world.unreadable_accounts = 1;

    let report = world.check().await;

    assert_eq!(report.accounts.len(), 1);
    assert_eq!(report.accounts[0].unreadable_rows, 4);
    assert_eq!((report.unreadable_rows, report.unreadable_accounts), (2, 1));
    assert_eq!(report.problem_count(), 3);
    assert_eq!(report.progress.checked, counts(1, 0));
}

// ─── Other accounts ──────────────────────────────────────────────────────────

#[tokio::test]
async fn folders_of_deleted_and_unknown_accounts_are_only_counted() {
    let mut world = World::new();
    world.add_message("a", FileCheck::Good);
    // Jobs outlive their account.
    world.jobs.push((Some(7), Some(hash("gone"))));
    world.store(7, Message, "left behind", FileCheck::Damaged);
    world.store(7, Attachment, "left behind", FileCheck::Damaged);
    world.empty_folders = vec![1, 8];

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert_eq!(report.unknown_folders, 2);
    assert_eq!(report.accounts, []);
    assert_eq!(report.problem_count(), 0);
    assert!(!world.calls().iter().any(|call| call == "files 7" || call.contains("/7/")));
}

// ─── Beside a server ─────────────────────────────────────────────────────────

#[tokio::test]
async fn an_account_added_during_the_check_is_not_an_unknown_folder() {
    let mut world = World::new();
    world.before("folders", |world| {
        world.add_account(2);
        world.store(2, Message, "new", FileCheck::Good);
    });
    assert_eq!(world.check().await, CheckReport::default());
}

#[tokio::test]
async fn mail_stored_during_the_check_is_not_missing() {
    let mut world = World::new();
    world.add_message("a", FileCheck::Good);
    // Before storage is listed, so that it is stored but not expected, and
    // after, so that it is expected but not listed.
    world.before("folders", |world| world.add_message("b", FileCheck::Good));
    world.queue("c");
    world.before(check_call(Message, "c"), |world| world.store(1, Message, "c", FileCheck::Good));

    let report = world.check().await;

    assert_eq!(report.problem_count(), 0);
    assert_eq!(report.progress.checked.messages, 3);
}

#[tokio::test]
async fn files_replaced_during_the_check_are_not_reported() {
    let mut world = World::new();
    world.add_message("damaged", FileCheck::Damaged);
    world.record("missing");
    world.add_message("unreadable", no_access());
    world.add_attachment("plan", "damaged", FileCheck::Damaged);
    // The last file to be read.
    world.before(check_call(Attachment, "plan"), |world| {
        world.before(check_call(Message, "missing"), |world| {
            for name in ["damaged", "missing", "unreadable"] {
                world.store(1, Message, name, FileCheck::Good);
            }
        });
    });

    let report = world.check().await;

    assert_eq!(listed(&report), [(Damaged, path(Attachment, "plan"))]);
}

/// Reading a folder that is back can take hours.
#[tokio::test]
async fn failures_are_looked_at_again_after_the_folders_of_all_accounts() {
    let mut world = World::new();
    world.add_account(2);
    world.add_message("damaged", FileCheck::Damaged);
    world.store(2, Message, "hidden", FileCheck::Good);
    let hidden = path_of(2, Message, &hash("hidden"));
    let folder = UnreadableFolder {
        path: "raw/2".into(),
        reason: "Permission denied".into(),
    };
    world.unreadable_folders = vec![(2, folder)];
    world.before(check_call(Message, "damaged"), |world| world.unreadable_folders.clear());
    world.before(format!("check {hidden}"), |world| world.store(1, Message, "damaged", FileCheck::Good));

    assert_eq!(world.check().await.accounts, []);
}

#[tokio::test]
async fn the_last_look_decides_how_a_file_failed() {
    let mut world = World::new();
    world.add_message("a", FileCheck::Damaged);
    world.before(check_call(Message, "a"), |world| {
        // The second time.
        world.before(check_call(Message, "a"), |world| world.files.clear());
    });

    let report = world.check().await;

    assert_eq!(listed(&report), [(Missing, path(Message, "a"))]);
}

/// After a changed secret that would read the whole archive twice.
#[tokio::test]
async fn files_that_cannot_be_decrypted_like_most_are_read_only_once() {
    let mut world = World::new();
    let names: Vec<_> = (0..30).map(|n| format!("message {n}")).collect();
    for name in &names {
        world.add_message(name, FileCheck::Damaged);
    }
    world.record("missing");
    world.add_message("locked", no_access());
    for n in 0..10 {
        world.add_attachment(&format!("good {n}"), "message 0", FileCheck::Good);
    }
    world.add_attachment("plan", "message 0", FileCheck::Damaged);

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert_eq!((report.accounts[0].mass_failures.len(), report.accounts[0].files.len()), (1, 3));
    for name in &names {
        assert_eq!(world.reads(Message, name), 1, "{name}");
    }
    let others = [(Message, "missing"), (Message, "locked"), (Attachment, "plan")];
    assert_eq!(others.map(|(kind, name)| world.reads(kind, name)), [2; 3]);
}

/// The messages were most of the files only together with the attachments.
#[tokio::test]
async fn files_are_looked_at_again_if_they_are_no_longer_most_of_them() {
    let mut world = World::new();
    let names: Vec<_> = (0..20).map(|n| format!("message {n}")).collect();
    for (n, name) in names.iter().enumerate() {
        world.add_message(name, if n < 18 { FileCheck::Damaged } else { FileCheck::Good });
    }
    for n in 0..15 {
        let check = if n < 6 { FileCheck::Damaged } else { FileCheck::Good };
        world.add_attachment(&format!("plan {n}"), "message 19", check);
    }
    let in_order = |range: std::ops::Range<u8>| {
        let mut names: Vec<_> = range.map(|n| format!("plan {n}")).collect();
        names.sort_by_key(|name| hash(name).as_hex());
        names
    };
    let first_damaged = in_order(0..6).remove(0);
    // While the last file is read for the first time.
    let last = in_order(0..15).pop().unwrap();
    world.before(check_call(Attachment, &last), move |world| {
        world.before(check_call(Attachment, &first_damaged), |world| {
            for n in 0..6 {
                world.store(1, Attachment, &format!("plan {n}"), FileCheck::Good);
            }
            world.store(1, Message, "message 0", FileCheck::Good);
        });
    });

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert_eq!(report.accounts[0].mass_failures, []);
    assert_eq!(report.accounts[0].files.len(), 17);
    assert!(
        listed(&report)
            .iter()
            .all(|(failure, file)| *failure == Damaged && *file != path(Message, "message 0"))
    );
    for name in &names[..18] {
        assert_eq!(world.reads(Message, name), 2, "{name}");
    }
}

/// Its rows go first, and its files some time later.
#[tokio::test]
async fn an_account_deleted_during_the_check_is_not_reported() {
    for call in ["folders", "files 1", "exists"] {
        let mut world = World::new();
        world.add_account(2);
        world.add_message("damaged", FileCheck::Damaged);
        world.record("missing");
        world.unreadable_rows = vec![(1, Message)];
        world.before(call, |world| world.delete_account(1));

        let report = world.check().await;

        assert_eq!(report.accounts, [], "{call}");
        assert_eq!(report.unknown_folders, 0, "{call}");
    }
}

/// So that it isn't counted and checked as well.
#[tokio::test]
async fn an_account_deleted_before_storage_is_listed_is_only_an_unknown_folder() {
    let mut world = World::new();
    world.add_account(2);
    world.add_message("damaged", FileCheck::Damaged);
    world.before("folders", |world| {
        world.delete_account(1);
        world.empty_folders.push(1);
    });

    let (report, world) = world.try_check().await;

    assert_eq!(report.unwrap().unknown_folders, 1);
    assert!(!world.calls().contains(&"files 1".to_owned()));
}

#[tokio::test]
async fn a_message_that_is_no_longer_expected_is_not_missing() {
    let mut world = World::new();
    world.record("message");
    world.attach("plan", "message");
    world.before("find message", |world| world.messages.clear());
    world.before("find attachment", |world| world.attachments.clear());

    assert_eq!(world.check().await.accounts, []);
}

#[tokio::test]
async fn storage_that_disappears_ends_the_check_with_an_error() {
    for call in [
        "folders".to_owned(),
        "files 1".to_owned(),
        check_call(Message, "a"),
        check_call(Message, "missing"),
    ] {
        let mut world = World::new();
        world.add_message("a", FileCheck::Good);
        world.record("missing");
        world.before(call.clone(), |world| world.storage_lost = true);

        let (result, _) = world.try_check().await;

        assert!(matches!(result, Err(Error::StorageLost(_))), "{call}: {result:?}");
    }
}

// ─── Without an answer from the database ─────────────────────────────────────

const LASTING: usize = usize::MAX;

/// A damaged and a missing message, and a damaged attachment.
fn three_problems() -> World {
    let mut world = World::new();
    world.add_message("damaged", FileCheck::Damaged);
    world.record("missing");
    world.add_attachment("plan", "damaged", FileCheck::Damaged);
    world
}

#[tokio::test(start_paused = true)]
async fn a_short_database_error_changes_nothing() {
    let expected = three_problems().check().await;
    for call in ["find message", "find attachment", "exists"] {
        let mut world = three_problems();
        world.failing = vec![(call, 2)];
        assert_eq!(world.check().await, expected, "{call}");
    }

    // Nor does it hide that an account is gone.
    let mut world = three_problems();
    world.failing = vec![("exists", 2)];
    world.before("exists", |world| world.delete_account(1));
    assert_eq!(world.check().await.accounts, []);
}

#[tokio::test(start_paused = true)]
async fn messages_that_cannot_be_looked_up_are_listed_without_details() {
    let mut world = three_problems();
    world.failing = vec![("find message", LASTING)];
    // Without an answer, nobody can tell that it's no longer expected.
    world.before("find message", |world| world.messages.retain(|row| row.1 != hash("missing")));

    let report = world.check().await;

    let files = &report.accounts[0].files;
    let unknown = |name, failure| FileProblem {
        file: ProblemFile::Message(Lookup::Failed),
        ..message_problem(name, failure)
    };
    assert_eq!(files[..2], [unknown("damaged", Damaged), unknown("missing", Missing)]);
    // The other lookups still work.
    assert!(matches!(files[2].file, ProblemFile::Attachment(Lookup::Found(_))), "{:?}", files[2]);
    assert!(!report.accounts[0].may_be_deleted);
}

#[tokio::test(start_paused = true)]
async fn an_attachment_that_cannot_be_looked_up_is_not_called_unused() {
    let mut world = three_problems();
    world.attach("missing plan", "damaged");
    world.failing = vec![("find attachment", LASTING)];
    world.before("find attachment", |world| world.attachments.clear());

    let report = world.check().await;

    let files = &report.accounts[0].files;
    assert_eq!(files[0], message_problem("damaged", Damaged));
    let attachments: Vec<_> = files[2..].iter().map(|problem| (problem.failure.clone(), problem.file.clone())).collect();
    let unknown = ProblemFile::Attachment(Lookup::Failed);
    assert_eq!(attachments, [(Damaged, unknown.clone()), (Missing, unknown)]);
}

#[tokio::test(start_paused = true)]
async fn an_account_that_cannot_be_looked_up_stays_in_the_report() {
    let mut expected = three_problems().check().await;
    expected.accounts[0].may_be_deleted = true;
    let mut world = three_problems();
    world.failing = vec![("exists", LASTING)];
    world.before("exists", |world| world.delete_account(1));

    assert_eq!(world.check().await, expected);
}

/// Each call can take seconds, so thousands of them must not be tried again.
#[tokio::test(start_paused = true)]
async fn a_lasting_database_error_does_not_hold_up_the_result() {
    let mut world = World::new();
    for n in 0..100 {
        world.add_message(&format!("damaged {n}"), FileCheck::Damaged);
        world.add_message(&format!("good {n}"), FileCheck::Good);
    }
    world.failing = vec![("find message", LASTING)];

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert_eq!(report.accounts[0].files.len(), 100);
    assert!(
        report.accounts[0]
            .files
            .iter()
            .all(|problem| problem.file == ProblemFile::Message(Lookup::Failed))
    );
    assert!(world.asked("find message") < 30, "{}", world.asked("find message"));
    assert_eq!(world.asked("exists"), 1);
}

#[tokio::test(start_paused = true)]
async fn lookups_go_on_once_the_database_answers_again() {
    let mut world = World::new();
    for n in 0..10 {
        world.add_message(&format!("damaged {n}"), FileCheck::Damaged);
    }
    // Enough for more than one message.
    world.failing = vec![("find message", 6)];

    let report = world.check().await;

    let failed = report.accounts[0]
        .files
        .iter()
        .filter(|problem| problem.file == ProblemFile::Message(Lookup::Failed));
    assert!((1..10).contains(&failed.count()));
}

#[tokio::test(start_paused = true)]
async fn a_database_error_before_any_file_was_read_ends_the_check() {
    for call in ["accounts", "hashes", "queued"] {
        let mut world = three_problems();
        world.failing = vec![(call, 1)];

        let (result, world) = world.try_check().await;

        assert!(matches!(result, Err(Error::RepositoryError(_))), "{call}: {result:?}");
        assert!(!world.calls().iter().any(|call| call.starts_with("check")), "{call}");
    }
}

/// Not taken for a database without an answer.
#[tokio::test(start_paused = true)]
async fn storage_that_disappears_during_the_lookups_is_an_error() {
    let mut world = World::new();
    world.add_message("letter", FileCheck::Good);
    world.add_attachment("plan", "letter", FileCheck::Damaged);
    world.before("find attachment", |world| world.storage_lost = true);

    let (result, _) = world.try_check().await;

    assert!(matches!(result, Err(Error::StorageLost(_))), "{result:?}");
}

// ─── Stopping ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_stop_finishes_the_file_and_returns_what_was_found() {
    let mut world = World::new();
    world.record("missing");
    world.add_message("replaced", FileCheck::Damaged);
    for n in 0..5 {
        world.add_attachment(&format!("plan {n}"), "replaced", FileCheck::Damaged);
    }
    world.before(check_call(Message, "replaced"), |world| {
        world.control.stop();
        world.before(check_call(Message, "missing"), |world| world.store(1, Message, "replaced", FileCheck::Good));
    });

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert!(report.stopped);
    assert_eq!(listed(&report), [(Missing, path(Message, "missing"))]);
    assert_eq!((report.progress.checked.files(), report.progress.total.files()), (2, 7));
    assert_eq!((report.progress.checked.bytes, report.progress.total.bytes), (BYTES, 6 * BYTES));
    assert_eq!(world.reads(Message, "replaced"), 2, "failures are looked at again");
}

/// Of the files that were read, all failed.
#[tokio::test]
async fn most_of_the_files_read_before_a_stop_failing_is_one_line() {
    let mut world = World::new();
    for n in 0..50 {
        world.add_message(&format!("message {n}"), FileCheck::Damaged);
    }
    // These don't tell anything about the secret.
    for n in 0..30 {
        world.record(&format!("missing {n}"));
    }
    world.add_attachment("plan", "message 0", no_access());
    world.hide_folder("attachments/1");
    let mut names: Vec<_> = (0..50).map(|n| format!("message {n}")).collect();
    names.sort_by_key(|name| hash(name).as_hex());
    world.before(check_call(Message, &names[21]), |world| world.control.stop());

    let report = world.check().await;

    let line = MassFailure {
        cause: MassFailureCause::Undecryptable,
        kind: Message,
        failed: 22,
        total: 22,
    };
    assert_eq!(report.accounts[0].mass_failures, [line]);
    assert_eq!(report.accounts[0].files.len(), 30);
}

/// The message is read only to tell whether the attachment is lost.
#[tokio::test]
async fn a_message_found_to_be_damaged_after_a_stop_is_listed_too() {
    for (check, failure) in [
        (FileCheck::Good, None),
        (FileCheck::Damaged, Some(Damaged)),
        (no_access(), Some(Unreadable("Permission denied".into()))),
    ] {
        let mut world = World::new();
        world.add_message("letter", check.clone());
        world.attach("plan", "letter");
        world.before(check_call(Attachment, "plan"), |world| world.control.stop());

        let report = world.check().await;

        assert!(report.stopped);
        let files = &report.accounts[0].files;
        let mut expected: Vec<_> = failure.map(|failure| message_problem("letter", failure)).into_iter().collect();
        assert_eq!(files[..files.len() - 1], expected);
        expected.push(files.last().unwrap().clone());
        assert_eq!(*files, expected);
        match &files.last().unwrap().file {
            ProblemFile::Attachment(Lookup::Found(plan)) => assert_eq!(plan.message_file, Some(check)),
            other => panic!("{other:?}"),
        }
        assert_eq!((report.progress.checked.messages, report.progress.checked.attachments), (1, 1));
        assert_eq!(report.progress.checked, report.progress.total);
    }
}

#[tokio::test]
async fn a_message_in_a_folder_that_can_be_read_at_last_is_listed_and_counted() {
    let mut world = World::new();
    world.add_message("letter", FileCheck::Damaged);
    world.add_attachment("plan", "letter", FileCheck::Damaged);
    world.hide_folder("raw/1");
    world.before("find attachment", |world| world.unreadable_folders.clear());

    let report = world.check().await;

    assert_eq!(listed(&report), [(Damaged, path(Message, "letter")), (Damaged, path(Attachment, "plan"))]);
    assert_eq!(report.accounts[0].folders[0].expected_files, 0);
    assert_eq!((report.progress.checked.messages, report.progress.total.messages), (1, 1));
}

#[tokio::test]
async fn messages_found_to_be_damaged_after_a_stop_can_be_most_of_them() {
    let mut world = World::new();
    let mut names: Vec<_> = (0..30).map(|n| format!("message {n}")).collect();
    names.sort_by_key(|name| hash(name).as_hex());
    for name in &names {
        world.add_message(name, FileCheck::Damaged);
        world.attach(&format!("missing {name}"), name);
    }
    for n in 0..50 {
        world.add_attachment(&format!("good {n}"), &names[0], FileCheck::Good);
    }
    world.before(check_call(Message, &names[0]), |world| world.control.stop());

    let report = world.check().await;

    let line = MassFailure {
        cause: MassFailureCause::Undecryptable,
        kind: Message,
        failed: 30,
        total: 30,
    };
    assert_eq!(report.accounts[0].mass_failures, [line]);
    assert_eq!(report.accounts[0].files.len(), 30);
    assert!(report.accounts[0].files.iter().all(|problem| problem.failure == Missing));
}

/// A good message that is read only for its attachment can make the others less
/// than most.
#[tokio::test]
async fn files_are_looked_at_again_even_if_that_shows_only_at_the_end() {
    let mut world = World::new();
    let mut names: Vec<_> = (0..43).map(|n| format!("message {n}")).collect();
    names.sort_by_key(|name| hash(name).as_hex());
    for (n, name) in names.iter().enumerate() {
        world.add_message(name, if n < 21 { FileCheck::Damaged } else { FileCheck::Good });
    }
    world.attach("of a damaged message", &names[0]);
    world.attach("of an unread message", &names[42]);
    world.before(check_call(Message, &names[40]), |world| world.control.stop());
    let replaced = names[0].clone();
    world.before(check_call(Message, &names[42]), move |world| {
        world.store(1, Message, &replaced, FileCheck::Good);
    });

    let (report, world) = world.try_check().await;

    let report = report.unwrap();
    assert!(report.stopped);
    let account = &report.accounts[0];
    assert_eq!(account.mass_failures, []);
    for name in &names[..21] {
        assert_eq!(world.reads(Message, name), 2, "{name}");
    }
    let (attachments, messages): (Vec<_>, Vec<_>) = account.files.iter().partition(|file| file.failure == Missing);
    assert_eq!(messages.len(), 20);
    assert!(messages.iter().all(|file| file.path != path(Message, &names[0])));
    assert_eq!(attachments.len(), 2);
    for attachment in attachments {
        match &attachment.file {
            ProblemFile::Attachment(Lookup::Found(found)) => assert_eq!(found.message_file, Some(FileCheck::Good)),
            other => panic!("{other:?}"),
        }
    }
}

#[tokio::test]
async fn a_stop_before_any_file_was_read_reports_no_problems() {
    for call in ["accounts", "hashes", "queued", "folders", "files 1"] {
        let mut world = World::new();
        world.add_account(2);
        world.add_message("a", FileCheck::Damaged);
        for name in ["b", "c", "d"] {
            world.record(name);
            world.queue(name);
        }
        world.before(call, |world| world.control.stop());

        let report = world.check().await;

        assert!(report.stopped, "{call}");
        assert_eq!(report.problem_count(), 0, "{call}");
        assert_eq!(report.progress.checked, FileCounts::default(), "{call}");
    }
}

#[tokio::test]
async fn a_stop_after_the_last_file_changes_nothing() {
    let mut world = World::new();
    world.add_message("a", FileCheck::Good);
    world.before(check_call(Message, "a"), |world| world.control.stop());
    assert!(!world.check().await.stopped);
}

#[tokio::test]
async fn progress_is_visible_during_the_check() {
    let mut world = World::new();
    world.add_message("a", FileCheck::Good);
    world.add_attachment("plan", "a", FileCheck::Good);
    let seen = Arc::new(Mutex::new(vec![]));
    for call in ["files 1".to_owned(), check_call(Message, "a"), check_call(Attachment, "plan")] {
        let seen = seen.clone();
        world.before(call, move |world| seen.lock().unwrap().push(world.control.progress()));
    }

    world.check().await;

    let total = counts(1, 1);
    let at = |checked| CheckProgress { checked, total };
    assert_eq!(*seen.lock().unwrap(), [CheckProgress::default(), at(counts(0, 0)), at(counts(1, 0))]);
}

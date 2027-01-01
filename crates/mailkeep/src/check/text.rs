//! What `mailkeep check` says. The wording was approved in MK-50.
//!
//! Everything from mail, the database or a file system goes through [`shown`],
//! because it can hold anything.

use mk_core::{
    archive_check::{
        AccountReport, AttachmentUse, CheckProgress, CheckReport, Failure, FileProblem, FolderProblem, Lookup, MassFailure, MassFailureCause, ProblemFile,
        SavedPassword,
    },
    storage::{FileCheck, MessageDetails, StoredFileKind},
};

use crate::text::{MAX_SHOWN, count, printable, size, size_of, thousands};

const KEEP_ON_SERVER: &str = "\
Don't delete the messages listed as damaged or missing from your mail server.
It may have the only good copy.
";

const RESTORE: &str = "\
If you have a backup of the storage folder, you can restore a file to the same
place, and then run this again.
";

const UNCHANGED: &str = "Nothing was changed. Dates are in UTC.\n";

const NO_ANSWER: &str = "The database didn't answer, so nothing more is known about it.";

/// The longest line of a paragraph.
const WIDTH: usize = 78;

/// Everything that was found.
pub(super) fn report(report: &CheckReport) -> String {
    let mut sections = vec![summary(report)];
    for account in &report.accounts {
        sections.push(heading(account));
        sections.extend(problems(account, report));
    }

    if report.unreadable_rows > 0 {
        let text = format!("{} couldn't be read, so this list may be incomplete.", entries(report.unreadable_rows));
        sections.push(paragraph("", &text));
    }
    if report.unreadable_accounts > 0 {
        let their = if report.unreadable_accounts == 1 { "its" } else { "their" };
        let accounts = count(report.unreadable_accounts, "account");
        sections.push(paragraph(
            "",
            &format!("{accounts} in the database couldn't be read, so {their} mail wasn't checked."),
        ));
    }
    if report.unknown_folders > 0 {
        sections.push(unknown_folders(report));
    }

    if report.accounts.iter().any(has_bad_message) {
        sections.push(KEEP_ON_SERVER.to_owned());
    }
    let can_be_restored = |file: &FileProblem| matches!(file.failure, Failure::Damaged | Failure::Missing);
    if report.accounts.iter().flat_map(|account| &account.files).any(can_be_restored) {
        sections.push(RESTORE.to_owned());
    }
    if report.problem_count() > 0 {
        sections.push(UNCHANGED.to_owned());
    }
    sections.join("\n")
}

fn summary(report: &CheckReport) -> String {
    let CheckProgress { checked, total } = &report.progress;
    let problems = match report.problem_count() {
        0 => "No problems found".to_owned(),
        problems => format!("{} found", count(problems as u64, "problem")),
    };
    if !report.stopped {
        let (messages, attachments) = (count(checked.messages, "message"), count(checked.attachments, "attachment"));
        return format!("Checked {messages} and {attachments} ({}). {problems}.\n", size(checked.bytes));
    }
    // The total may not be known then.
    if checked.files() == 0 {
        return format!("Stopped before any file was checked. {problems} so far.\n");
    }
    let (files, total_files) = (thousands(checked.files()), count(total.files(), "file"));
    format!(
        "Stopped after {files} of {total_files} ({}). {problems} so far.\n",
        size_of(checked.bytes, total.bytes)
    )
}

fn heading(account: &AccountReport) -> String {
    let names = [&account.display_name, &account.email_address];
    let names: Vec<_> = names.into_iter().filter_map(|name| known(name.as_deref())).collect();
    if names.is_empty() {
        format!("{}\n", account.token)
    } else {
        format!("{}  ({})\n", names.join(", "), account.token)
    }
}

/// One section for each problem of the account.
fn problems(account: &AccountReport, report: &CheckReport) -> Vec<String> {
    let context = Context::of(account, report);
    let mut sections = vec![];
    if account.may_be_deleted {
        sections.push(paragraph(
            "  ",
            "This account may have been deleted during the check. The database didn't answer.",
        ));
    }
    sections.extend(
        account
            .mass_failures
            .iter()
            .map(|failure| mass_failure(failure, account.password, report.stopped)),
    );
    sections.extend(account.files.iter().map(|problem| item(&file(problem, &context))));
    sections.extend(account.folders.iter().map(|problem| item(&folder(problem))));
    if account.unreadable_rows > 0 {
        let entries = entries(account.unreadable_rows);
        let text = format!("{entries} of this account couldn't be read, so this list may be incomplete.");
        sections.push(paragraph("  ", &text));
    }
    sections
}

fn mass_failure(failure: &MassFailure, password: SavedPassword, stopped: bool) -> String {
    let (failed, total) = (thousands(failure.failed), count(failure.total, kind_name(failure.kind)));
    // It's more than half of them, so a single one is all there is.
    let is_one = failure.total == 1;
    match failure.cause {
        MassFailureCause::Undecryptable => {
            let of_total = if stopped {
                format!("{failed} of the {total} read so far")
            } else {
                format!("{failed} of {total}")
            };
            let secret = match password {
                SavedPassword::Opened => ", although the encryption secret is right for this account's password",
                SavedPassword::NotOpened => ", and neither can this account's password",
                SavedPassword::Unreadable => "",
            };
            let (reason, them) = if is_one {
                ("It was probably saved with another secret, so it isn't listed as damaged.", "it")
            } else {
                ("They were probably saved with another secret, so they aren't listed as damaged.", "them")
            };
            let mut text = paragraph("  ", &format!("{of_total} can't be decrypted{secret}. {reason}"));
            if failure.kind == StoredFileKind::Message {
                let advice = format!("Don't delete {them} from your mail server. It may have the only readable copy.");
                text += &paragraph("  ", &advice);
            }
            text
        }
        MassFailureCause::Missing => {
            let are = if is_one { "is" } else { "are" };
            paragraph("  ", &format!("{failed} of {total} {are} missing. Check that all of the storage is mounted."))
        }
    }
}

/// What the lines about a file depend on besides the file.
struct Context {
    /// Some database entries couldn't be read, so nothing is known to be in
    /// none of them.
    has_unreadable_rows: bool,
    /// A message that can't be decrypted isn't called damaged, because most of
    /// the account's can't.
    most_messages_undecryptable: bool,
}

impl Context {
    fn of(account: &AccountReport, report: &CheckReport) -> Self {
        Self {
            has_unreadable_rows: account.unreadable_rows > 0 || report.unreadable_rows > 0,
            most_messages_undecryptable: has_mass_failure(account, MassFailureCause::Undecryptable),
        }
    }
}

fn has_mass_failure(account: &AccountReport, cause: MassFailureCause) -> bool {
    let is_it = |failure: &MassFailure| failure.cause == cause && failure.kind == StoredFileKind::Message;
    account.mass_failures.iter().any(is_it)
}

/// The lines about a file. The first one is its title.
fn file(problem: &FileProblem, context: &Context) -> Vec<String> {
    let (name, mut details) = match &problem.file {
        ProblemFile::Message(message) => ("message".to_owned(), message_lines(message, context)),
        ProblemFile::Attachment(attachment) => {
            let file_name = attachment.found().and_then(|found| known(found.details.file_name.as_deref()));
            let name = file_name.map_or_else(|| "attachment".to_owned(), |name| format!("attachment \"{name}\""));
            (name, attachment_lines(attachment, context))
        }
    };
    let title = match &problem.failure {
        Failure::Damaged => format!("Damaged {name}"),
        Failure::Missing => format!("Missing {name}"),
        Failure::Unreadable(reason) => format!("Couldn't read {name}: {}", shown(reason)),
    };
    details.insert(0, title);
    details.push(shown(&problem.path));
    details
}

fn message_lines(message: &Lookup<MessageDetails>, context: &Context) -> Vec<String> {
    let message = match message {
        Lookup::Found(message) => message,
        Lookup::NotFound if context.has_unreadable_rows => return vec!["No readable database entry names this message.".to_owned()],
        Lookup::NotFound => return vec!["The database has no record of this message.".to_owned()],
        Lookup::Failed => return vec![NO_ANSWER.to_owned()],
    };
    let place = match (received(message), folders(message)) {
        (Some(received), Some(folders)) => Some(format!("Received {received} in {folders}")),
        (Some(received), None) => Some(format!("Received {received}")),
        (None, Some(folders)) => Some(format!("In {folders}")),
        (None, None) => message.in_no_folder.then(|| "Not in any folder".to_owned()),
    };
    [place, sender_and_subject(message)].into_iter().flatten().collect()
}

fn attachment_lines(attachment: &Lookup<AttachmentUse>, context: &Context) -> Vec<String> {
    let AttachmentUse { details, message_file } = match attachment {
        Lookup::Found(found) => found,
        Lookup::NotFound if context.has_unreadable_rows => return vec!["No readable database entry names this attachment.".to_owned()],
        Lookup::NotFound => return vec!["No message uses this attachment.".to_owned()],
        Lookup::Failed => return vec![NO_ANSWER.to_owned()],
    };
    let message = &details.message;
    let place = match (received(message), folders(message)) {
        (Some(received), Some(folders)) => Some(format!("In the message received {received} in {folders}")),
        (Some(received), None) => Some(format!("In the message received {received}")),
        (None, Some(folders)) => Some(format!("In a message in {folders}")),
        (None, None) => message.in_no_folder.then(|| "In a message that is in no folder".to_owned()),
    };
    let others = (details.other_messages > 0).then(|| format!("In {} too", count(details.other_messages, "other message")));
    let state = match message_file {
        Some(FileCheck::Good) => "The message is intact, so the attachment isn't lost.",
        Some(FileCheck::Damaged) if context.most_messages_undecryptable => "The message can't be decrypted.",
        Some(FileCheck::Damaged) => "The message is damaged too.",
        Some(FileCheck::Missing) => "The message is missing too.",
        Some(FileCheck::Unreadable(_)) => "The message couldn't be read either.",
        None => "It isn't known whether the message is intact.",
    };
    [place, sender_and_subject(message), others, Some(state.to_owned())]
        .into_iter()
        .flatten()
        .collect()
}

fn received(message: &MessageDetails) -> Option<String> {
    message.received.map(|received| received.format("%Y-%m-%d %H:%M").to_string())
}

fn folders(message: &MessageDetails) -> Option<String> {
    let folders: Vec<_> = message.folders.iter().map(|folder| format!("\"{}\"", shown(folder))).collect();
    (!folders.is_empty()).then(|| folders.join(", "))
}

fn sender_and_subject(message: &MessageDetails) -> Option<String> {
    match (known(message.sender.as_deref()), known(message.subject.as_deref())) {
        (Some(sender), Some(subject)) => Some(format!("From {sender}: \"{subject}\"")),
        (Some(sender), None) => Some(format!("From {sender}")),
        (None, Some(subject)) => Some(format!("Subject: \"{subject}\"")),
        (None, None) => None,
    }
}

/// The lines about a folder. The first one is its title.
fn folder(problem: &FolderProblem) -> Vec<String> {
    let is_attachments = problem.path.split('/').next() == Some("attachments");
    let kind = if is_attachments {
        StoredFileKind::Attachment
    } else {
        StoredFileKind::Message
    };
    let files = count(problem.expected_files, kind_name(kind));
    let content = match problem.expected_files {
        0 => "Some files in it may not have been checked.".to_owned(),
        1 => format!("{files} in it wasn't checked."),
        _ => format!("{files} in it weren't checked."),
    };
    vec![format!("Couldn't read a folder: {}", shown(&problem.reason)), content, shown(&problem.path)]
}

fn unknown_folders(report: &CheckReport) -> String {
    let folders = count(report.unknown_folders, "folder");
    // They may belong to one of those accounts.
    if report.unreadable_accounts > 0 {
        return format!("Not checked: {folders} that couldn't be matched to an account.\n");
    }
    let (do_not, them) = if report.unknown_folders == 1 { ("doesn't", "it") } else { ("don't", "them") };
    format!("Not checked: {folders} that {do_not} belong to a current account. Run\n\"mailkeep leftovers\" to see {them}.\n")
}

/// Whether the mail server may have the only good copy of a message that is
/// reported as damaged or missing.
fn has_bad_message(account: &AccountReport) -> bool {
    let can_be_damaged = !has_mass_failure(account, MassFailureCause::Undecryptable);
    let is_bad = |problem: &FileProblem| match &problem.file {
        ProblemFile::Message(_) => matches!(problem.failure, Failure::Damaged | Failure::Missing),
        ProblemFile::Attachment(attachment) => {
            let message = attachment.found().and_then(|found| found.message_file.as_ref());
            match message {
                Some(FileCheck::Damaged) => can_be_damaged,
                Some(FileCheck::Missing) => true,
                _ => false,
            }
        }
    };
    has_mass_failure(account, MassFailureCause::Missing) || account.files.iter().any(is_bad)
}

fn kind_name(kind: StoredFileKind) -> &'static str {
    match kind {
        StoredFileKind::Message => "message",
        StoredFileKind::Attachment => "attachment",
    }
}

fn entries(number: u64) -> String {
    let entries = if number == 1 { "entry" } else { "entries" };
    format!("{} database {entries}", thousands(number))
}

fn shown(text: &str) -> String {
    printable(text, MAX_SHOWN)
}

/// `text` as it can be shown, unless it's blank.
fn known(text: Option<&str>) -> Option<String> {
    text.filter(|text| !text.trim().is_empty()).map(shown)
}

/// The first line as a title, and the others indented below it.
fn item(lines: &[String]) -> String {
    format!("  {}\n", lines.join("\n    "))
}

/// `text` in lines of at most [`WIDTH`] characters that start with `indent`.
fn paragraph(indent: &str, text: &str) -> String {
    let mut lines = vec![];
    let mut line = indent.to_owned();
    for word in text.split(' ') {
        let is_first = line.len() == indent.len();
        if !is_first && line.len() + 1 + word.len() > WIDTH {
            lines.push(std::mem::replace(&mut line, indent.to_owned()));
        } else if !is_first {
            line.push(' ');
        }
        line.push_str(word);
    }
    lines.push(line);
    lines.join("\n") + "\n"
}

/// Shown as progress once the check is stopping, in parts that each make sense
/// without the next ones.
pub(super) const STOPPING: [&str; 2] = ["Stopping.", " Press Ctrl+C again to quit without results."];

/// How far the check has come, in parts like [`STOPPING`].
pub(super) fn progress(progress: &CheckProgress) -> [String; 2] {
    let CheckProgress { checked, total } = progress;
    let (files, total_files) = (thousands(checked.files()), count(total.files(), "file"));
    [
        format!("Checked {files} of {total_files}"),
        format!(" ({})", size_of(checked.bytes, total.bytes)),
    ]
}

/// Goes after [`progress`].
pub(super) fn time_left(seconds: u64) -> String {
    match (seconds + 30) / 60 {
        0 => ", less than a minute left".to_owned(),
        minutes @ 1..=90 => format!(", about {} left", count(minutes, "minute")),
        minutes => format!(", about {} left", count((minutes + 30) / 60, "hour")),
    }
}

#[cfg(test)]
mod tests {
    use mk_core::{account::AccountToken, archive_check::FileCounts, storage::AttachmentDetails};

    use super::*;

    const ID: u64 = 3_482_910_577_120_948_213; // A_KYW2RCUH7U6FW

    fn counts(messages: u64, attachments: u64, bytes: u64) -> FileCounts {
        FileCounts { messages, attachments, bytes }
    }

    const SAMPLE_TOTAL: FileCounts = FileCounts {
        messages: 98_211,
        attachments: 21_406,
        bytes: 31_200_000_000,
    };

    /// A full check that found this.
    fn checked(accounts: Vec<AccountReport>) -> CheckReport {
        CheckReport {
            progress: CheckProgress {
                checked: SAMPLE_TOTAL,
                total: SAMPLE_TOTAL,
            },
            accounts,
            ..CheckReport::default()
        }
    }

    fn stopped(checked: FileCounts, accounts: Vec<AccountReport>) -> CheckReport {
        CheckReport {
            progress: CheckProgress { checked, total: SAMPLE_TOTAL },
            stopped: true,
            accounts,
            ..CheckReport::default()
        }
    }

    fn account() -> AccountReport {
        AccountReport {
            token: AccountToken::new(ID),
            display_name: Some("Work".into()),
            email_address: Some("anna@example.com".into()),
            may_be_deleted: false,
            password: SavedPassword::Opened,
            mass_failures: vec![],
            files: vec![],
            folders: vec![],
            unreadable_rows: 0,
        }
    }

    fn with_files(files: Vec<FileProblem>) -> CheckReport {
        checked(vec![AccountReport { files, ..account() }])
    }

    fn message(received: &str, folders: &[&str], from: Option<(&str, &str)>) -> MessageDetails {
        MessageDetails {
            received: Some(format!("{received}:59Z").parse().unwrap()),
            folders: folders.iter().map(ToString::to_string).collect(),
            in_no_folder: false,
            sender: from.map(|(sender, _)| sender.into()),
            subject: from.map(|(_, subject)| subject.into()),
        }
    }

    fn attachment(name: &str, message: MessageDetails, message_file: Option<FileCheck>) -> ProblemFile {
        ProblemFile::Attachment(Lookup::Found(AttachmentUse {
            details: AttachmentDetails {
                file_name: Some(name.into()),
                message,
                message_hash: None,
                other_messages: 0,
            },
            message_file,
        }))
    }

    fn problem(failure: Failure, path: &str, file: ProblemFile) -> FileProblem {
        let root = if matches!(file, ProblemFile::Message(_)) { "raw" } else { "attachments" };
        FileProblem {
            failure,
            path: format!("{root}/{ID}/{path}/<hash>.bin"),
            file,
        }
    }

    fn denied() -> Failure {
        Failure::Unreadable("Permission denied".into())
    }

    /// What is said about one file, without the indentation.
    fn about(problem: FileProblem) -> String {
        let text = report(&with_files(vec![problem]));
        let lines = text.lines().skip(4).take_while(|line| !line.is_empty());
        lines.map(|line| line.trim_start().to_owned() + "\n").collect()
    }

    fn mass(cause: MassFailureCause, kind: StoredFileKind, failed: u64, total: u64) -> AccountReport {
        AccountReport {
            mass_failures: vec![MassFailure { cause, kind, failed, total }],
            ..account()
        }
    }

    /// The paragraphs between the heading of the only account and the last one.
    fn paragraphs(report: &CheckReport) -> String {
        let text = super::report(report);
        let parts: Vec<_> = text.split("\n\n").collect();
        parts[2..parts.len() - 1].join("\n\n")
    }

    const DO_NOT_DELETE: &str = "Don't delete the messages listed as damaged or missing";
    const RESTORE: &str = "If you have a backup of the storage folder";

    #[test]
    fn the_approved_list_of_problems() {
        let found = with_files(vec![
            problem(
                Failure::Damaged,
                "2c/f2",
                ProblemFile::Message(Lookup::Found(message("2026-11-03T14:22", &["INBOX"], None))),
            ),
            problem(
                Failure::Damaged,
                "7a/01",
                ProblemFile::Message(Lookup::Found(message(
                    "2026-10-17T08:05",
                    &["INBOX", "Archive"],
                    Some(("billing@example.org", "Invoice 1042")),
                ))),
            ),
            problem(
                Failure::Missing,
                "b4/9e",
                ProblemFile::Message(Lookup::Found(message(
                    "2026-09-30T19:41",
                    &["Sent"],
                    Some(("anna@example.com", "Photos from Sunday")),
                ))),
            ),
            problem(
                Failure::Damaged,
                "03/d8",
                attachment(
                    "plan.pdf",
                    message("2026-10-20T11:15", &["INBOX"], Some(("tom@example.org", "New floor plan"))),
                    Some(FileCheck::Good),
                ),
            ),
            problem(
                denied(),
                "e1/55",
                attachment(
                    "map.png",
                    message("2026-10-21T09:30", &["INBOX"], Some(("tom@example.org", "Directions"))),
                    Some(FileCheck::Good),
                ),
            ),
        ]);
        insta::assert_snapshot!(report(&found), @r#"
        Checked 98,211 messages and 21,406 attachments (31.2 GB). 5 problems found.

        Work, anna@example.com  (A_KYW2RCUH7U6FW)

          Damaged message
            Received 2026-11-03 14:22 in "INBOX"
            raw/3482910577120948213/2c/f2/<hash>.bin

          Damaged message
            Received 2026-10-17 08:05 in "INBOX", "Archive"
            From billing@example.org: "Invoice 1042"
            raw/3482910577120948213/7a/01/<hash>.bin

          Missing message
            Received 2026-09-30 19:41 in "Sent"
            From anna@example.com: "Photos from Sunday"
            raw/3482910577120948213/b4/9e/<hash>.bin

          Damaged attachment "plan.pdf"
            In the message received 2026-10-20 11:15 in "INBOX"
            From tom@example.org: "New floor plan"
            The message is intact, so the attachment isn't lost.
            attachments/3482910577120948213/03/d8/<hash>.bin

          Couldn't read attachment "map.png": Permission denied
            In the message received 2026-10-21 09:30 in "INBOX"
            From tom@example.org: "Directions"
            The message is intact, so the attachment isn't lost.
            attachments/3482910577120948213/e1/55/<hash>.bin

        Don't delete the messages listed as damaged or missing from your mail server.
        It may have the only good copy.

        If you have a backup of the storage folder, you can restore a file to the same
        place, and then run this again.

        Nothing was changed. Dates are in UTC.
        "#);
    }

    #[test]
    fn the_approved_result_without_problems() {
        assert_eq!(
            report(&checked(vec![])),
            "Checked 98,211 messages and 21,406 attachments (31.2 GB). No problems found.\n"
        );
        let one = CheckReport {
            progress: CheckProgress {
                checked: counts(1, 1, 999),
                total: counts(1, 1, 999),
            },
            ..CheckReport::default()
        };
        assert_eq!(report(&one), "Checked 1 message and 1 attachment (999 B). No problems found.\n");
    }

    #[test]
    fn a_stopped_check_says_so() {
        let some = counts(12_000, 408, 4_100_000_000);
        assert_eq!(
            report(&stopped(some, vec![])),
            "Stopped after 12,408 of 119,617 files (4.1 of 31.2 GB). No problems found so far.\n"
        );
        assert_eq!(
            report(&stopped(FileCounts::default(), vec![])),
            "Stopped before any file was checked. No problems found so far.\n"
        );
        let files = vec![problem(
            Failure::Damaged,
            "2c/f2",
            ProblemFile::Message(Lookup::Found(message("2026-11-03T14:22", &["INBOX"], None))),
        )];
        insta::assert_snapshot!(report(&stopped(some, vec![AccountReport { files, ..account() }])), @r#"
        Stopped after 12,408 of 119,617 files (4.1 of 31.2 GB). 1 problem found so far.

        Work, anna@example.com  (A_KYW2RCUH7U6FW)

          Damaged message
            Received 2026-11-03 14:22 in "INBOX"
            raw/3482910577120948213/2c/f2/<hash>.bin

        Don't delete the messages listed as damaged or missing from your mail server.
        It may have the only good copy.

        If you have a backup of the storage folder, you can restore a file to the same
        place, and then run this again.

        Nothing was changed. Dates are in UTC.
        "#);
    }

    #[test]
    fn the_approved_lines_for_most_of_the_files() {
        let lines = [MassFailureCause::Undecryptable, MassFailureCause::Missing].map(|cause| MassFailure {
            cause,
            kind: StoredFileKind::Message,
            failed: 12_408,
            total: 12_410,
        });
        let found = checked(vec![AccountReport {
            mass_failures: lines.to_vec(),
            ..account()
        }]);
        insta::assert_snapshot!(report(&found), @"
        Checked 98,211 messages and 21,406 attachments (31.2 GB). 2 problems found.

        Work, anna@example.com  (A_KYW2RCUH7U6FW)

          12,408 of 12,410 messages can't be decrypted, although the encryption secret
          is right for this account's password. They were probably saved with another
          secret, so they aren't listed as damaged.
          Don't delete them from your mail server. It may have the only readable copy.

          12,408 of 12,410 messages are missing. Check that all of the storage is
          mounted.

        Don't delete the messages listed as damaged or missing from your mail server.
        It may have the only good copy.

        Nothing was changed. Dates are in UTC.
        ");
    }

    #[test]
    fn most_of_the_files_read_before_a_stop() {
        let some = counts(30, 0, 1_000);
        let undecryptable = mass(MassFailureCause::Undecryptable, StoredFileKind::Message, 25, 30);
        insta::assert_snapshot!(paragraphs(&stopped(some, vec![undecryptable])), @"
          25 of the 30 messages read so far can't be decrypted, although the
          encryption secret is right for this account's password. They were probably
          saved with another secret, so they aren't listed as damaged.
          Don't delete them from your mail server. It may have the only readable copy.
        ");
        // Of all messages: missing ones are looked for before any is read.
        let missing = mass(MassFailureCause::Missing, StoredFileKind::Attachment, 25, 30);
        insta::assert_snapshot!(paragraphs(&stopped(some, vec![missing])), @"  25 of 30 attachments are missing. Check that all of the storage is mounted.");
    }

    /// The secret may be right for one account and wrong for another.
    #[test]
    fn whether_the_secret_is_right_is_said_of_each_account_by_itself() {
        let accounts = || {
            [SavedPassword::Opened, SavedPassword::NotOpened, SavedPassword::Unreadable]
                .map(|password| AccountReport {
                    password,
                    ..mass(MassFailureCause::Undecryptable, StoredFileKind::Message, 12_408, 12_410)
                })
                .to_vec()
        };
        insta::assert_snapshot!(paragraphs(&checked(accounts())), @"
          12,408 of 12,410 messages can't be decrypted, although the encryption secret
          is right for this account's password. They were probably saved with another
          secret, so they aren't listed as damaged.
          Don't delete them from your mail server. It may have the only readable copy.

        Work, anna@example.com  (A_KYW2RCUH7U6FW)

          12,408 of 12,410 messages can't be decrypted, and neither can this account's
          password. They were probably saved with another secret, so they aren't
          listed as damaged.
          Don't delete them from your mail server. It may have the only readable copy.

        Work, anna@example.com  (A_KYW2RCUH7U6FW)

          12,408 of 12,410 messages can't be decrypted. They were probably saved with
          another secret, so they aren't listed as damaged.
          Don't delete them from your mail server. It may have the only readable copy.
        ");
        let after_a_stop = paragraphs(&stopped(counts(30, 0, 1_000), accounts())).replace("\n  ", " ");
        assert_eq!(
            after_a_stop.matches("12,408 of the 12,410 messages read so far can't be").count(),
            3,
            "{after_a_stop}"
        );
        assert_eq!(after_a_stop.matches("is right for this account's password").count(), 1, "{after_a_stop}");
        assert_eq!(after_a_stop.matches("and neither can this").count(), 1, "{after_a_stop}");
    }

    #[test]
    fn one_undecryptable_message_is_one() {
        let one = AccountReport {
            password: SavedPassword::NotOpened,
            ..mass(MassFailureCause::Undecryptable, StoredFileKind::Message, 1, 1)
        };
        insta::assert_snapshot!(paragraphs(&checked(vec![one])), @"
          1 of 1 message can't be decrypted, and neither can this account's password.
          It was probably saved with another secret, so it isn't listed as damaged.
          Don't delete it from your mail server. It may have the only readable copy.
        ");
    }

    /// Possible beside many of the other kind.
    #[test]
    fn one_file_can_be_most_of_them() {
        let one = |cause| vec![mass(cause, StoredFileKind::Attachment, 1, 1)];
        let some = counts(30, 1, 1_000);
        let texts = [
            checked(one(MassFailureCause::Undecryptable)),
            stopped(some, one(MassFailureCause::Undecryptable)),
            checked(one(MassFailureCause::Missing)),
        ]
        .map(|found| paragraphs(&found));
        insta::assert_snapshot!(texts.join("\n\n"), @"
          1 of 1 attachment can't be decrypted, although the encryption secret is
          right for this account's password. It was probably saved with another
          secret, so it isn't listed as damaged.

          1 of the 1 attachment read so far can't be decrypted, although the
          encryption secret is right for this account's password. It was probably
          saved with another secret, so it isn't listed as damaged.

          1 of 1 attachment is missing. Check that all of the storage is mounted.
        ");
    }

    #[test]
    fn folders_without_an_account_are_only_a_note() {
        let note = |unknown_folders, unreadable_accounts| {
            let text = report(&CheckReport {
                unknown_folders,
                unreadable_accounts,
                ..checked(vec![])
            });
            text.split("\n\n").find(|part| part.starts_with("Not checked")).unwrap().trim_end().to_owned()
        };
        insta::assert_snapshot!([note(2, 0), note(1, 0), note(2, 1), note(1, 1)].join("\n\n"), @r#"
        Not checked: 2 folders that don't belong to a current account. Run
        "mailkeep leftovers" to see them.

        Not checked: 1 folder that doesn't belong to a current account. Run
        "mailkeep leftovers" to see it.

        Not checked: 2 folders that couldn't be matched to an account.

        Not checked: 1 folder that couldn't be matched to an account.
        "#);
        let text = report(&CheckReport {
            unknown_folders: 2,
            ..checked(vec![])
        });
        insta::assert_snapshot!(text, @r#"
        Checked 98,211 messages and 21,406 attachments (31.2 GB). No problems found.

        Not checked: 2 folders that don't belong to a current account. Run
        "mailkeep leftovers" to see them.
        "#);
    }

    #[test]
    fn what_could_not_be_read_from_the_database() {
        let found = CheckReport {
            unreadable_accounts: 1,
            unreadable_rows: 3,
            ..checked(vec![AccountReport {
                unreadable_rows: 3,
                may_be_deleted: true,
                ..account()
            }])
        };
        insta::assert_snapshot!(report(&found), @"
        Checked 98,211 messages and 21,406 attachments (31.2 GB). 3 problems found.

        Work, anna@example.com  (A_KYW2RCUH7U6FW)

          This account may have been deleted during the check. The database didn't
          answer.

          3 database entries of this account couldn't be read, so this list may be
          incomplete.

        3 database entries couldn't be read, so this list may be incomplete.

        1 account in the database couldn't be read, so its mail wasn't checked.

        Nothing was changed. Dates are in UTC.
        ");
        let other_numbers = CheckReport {
            unreadable_accounts: 2_000,
            unreadable_rows: 1,
            ..checked(vec![AccountReport {
                unreadable_rows: 1,
                ..account()
            }])
        };
        insta::assert_snapshot!(paragraphs(&other_numbers), @"
          1 database entry of this account couldn't be read, so this list may be
          incomplete.

        1 database entry couldn't be read, so this list may be incomplete.

        2,000 accounts in the database couldn't be read, so their mail wasn't checked.
        ");
    }

    #[test]
    fn folders_that_could_not_be_read() {
        let folder = |path: &str, expected_files| FolderProblem {
            path: format!("{path}/{ID}/2c"),
            reason: "Permission denied".into(),
            expected_files,
        };
        let folders = vec![folder("raw", 312), folder("raw", 1), folder("attachments", 2_000), folder("raw", 0)];
        insta::assert_snapshot!(paragraphs(&checked(vec![AccountReport { folders, ..account() }])), @"
          Couldn't read a folder: Permission denied
            312 messages in it weren't checked.
            raw/3482910577120948213/2c

          Couldn't read a folder: Permission denied
            1 message in it wasn't checked.
            raw/3482910577120948213/2c

          Couldn't read a folder: Permission denied
            2,000 attachments in it weren't checked.
            attachments/3482910577120948213/2c

          Couldn't read a folder: Permission denied
            Some files in it may not have been checked.
            raw/3482910577120948213/2c
        ");
    }

    #[test]
    fn a_message_of_which_little_is_known() {
        let full = message("2026-10-17T08:05", &["INBOX", "Archive"], Some(("billing@example.org", "Invoice 1042")));
        let cases = [
            Lookup::Found(MessageDetails {
                received: None,
                ..full.clone()
            }),
            Lookup::Found(MessageDetails {
                folders: vec![],
                subject: None,
                ..full.clone()
            }),
            Lookup::Found(MessageDetails {
                in_no_folder: true,
                subject: Some("Invoice 1042".into()),
                ..MessageDetails::default()
            }),
            // Its folders may just be unreadable.
            Lookup::Found(MessageDetails::default()),
            // Empty is the same as unknown.
            Lookup::Found(MessageDetails {
                sender: Some(String::new()),
                subject: Some(" ".into()),
                ..full
            }),
            Lookup::NotFound,
            Lookup::Failed,
        ];
        let texts = cases.map(|details| about(problem(denied(), "2c/f2", ProblemFile::Message(details))));
        insta::assert_snapshot!(texts.join("\n"), @r#"
        Couldn't read message: Permission denied
        In "INBOX", "Archive"
        From billing@example.org: "Invoice 1042"
        raw/3482910577120948213/2c/f2/<hash>.bin

        Couldn't read message: Permission denied
        Received 2026-10-17 08:05
        From billing@example.org
        raw/3482910577120948213/2c/f2/<hash>.bin

        Couldn't read message: Permission denied
        Not in any folder
        Subject: "Invoice 1042"
        raw/3482910577120948213/2c/f2/<hash>.bin

        Couldn't read message: Permission denied
        raw/3482910577120948213/2c/f2/<hash>.bin

        Couldn't read message: Permission denied
        Received 2026-10-17 08:05 in "INBOX", "Archive"
        raw/3482910577120948213/2c/f2/<hash>.bin

        Couldn't read message: Permission denied
        The database has no record of this message.
        raw/3482910577120948213/2c/f2/<hash>.bin

        Couldn't read message: Permission denied
        The database didn't answer, so nothing more is known about it.
        raw/3482910577120948213/2c/f2/<hash>.bin
        "#);
    }

    #[test]
    fn an_attachment_of_which_little_is_known() {
        let in_message = |received: Option<&str>, folders: &[&str]| MessageDetails {
            received: received.map(|received| format!("{received}:00Z").parse().unwrap()),
            folders: folders.iter().map(ToString::to_string).collect(),
            in_no_folder: received.is_none() && folders.is_empty(),
            ..MessageDetails::default()
        };
        let without_name = AttachmentUse {
            details: AttachmentDetails {
                message: in_message(None, &["INBOX"]),
                ..AttachmentDetails::default()
            },
            message_file: Some(FileCheck::Good),
        };
        let cases = [
            ProblemFile::Attachment(Lookup::Found(without_name)),
            attachment("plan.pdf", in_message(None, &[]), Some(FileCheck::Good)),
            attachment("plan.pdf", in_message(Some("2026-10-20T11:15"), &[]), Some(FileCheck::Good)),
            attachment("plan.pdf", MessageDetails::default(), None),
            ProblemFile::Attachment(Lookup::NotFound),
            ProblemFile::Attachment(Lookup::Failed),
        ];
        let texts = cases.map(|file| about(problem(Failure::Damaged, "03/d8", file)));
        insta::assert_snapshot!(texts.join("\n"), @r#"
        Damaged attachment
        In a message in "INBOX"
        The message is intact, so the attachment isn't lost.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Damaged attachment "plan.pdf"
        In a message that is in no folder
        The message is intact, so the attachment isn't lost.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Damaged attachment "plan.pdf"
        In the message received 2026-10-20 11:15
        The message is intact, so the attachment isn't lost.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Damaged attachment "plan.pdf"
        It isn't known whether the message is intact.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Damaged attachment
        No message uses this attachment.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Damaged attachment
        The database didn't answer, so nothing more is known about it.
        attachments/3482910577120948213/03/d8/<hash>.bin
        "#);
    }

    /// An entry that couldn't be read may be the one.
    #[test]
    fn a_file_is_not_called_unknown_if_entries_could_not_be_read() {
        let found = |of_account, of_report| {
            let files = [ProblemFile::Message(Lookup::NotFound), ProblemFile::Attachment(Lookup::NotFound)];
            let account = AccountReport {
                files: files.map(|file| problem(Failure::Damaged, "2c/f2", file)).to_vec(),
                unreadable_rows: of_account,
                ..account()
            };
            report(&CheckReport {
                unreadable_rows: of_report,
                ..checked(vec![account])
            })
        };
        let unknown = ["The database has no record of this message.", "No message uses this attachment."];
        let unsure = [
            "No readable database entry names this message.",
            "No readable database entry names this attachment.",
        ];
        for (text, shown, hidden) in [(found(0, 0), unknown, unsure), (found(1, 0), unsure, unknown), (found(0, 1), unsure, unknown)] {
            assert!(shown.iter().all(|line| text.contains(line)), "{text}");
            assert!(!hidden.iter().any(|line| text.contains(line)), "{text}");
        }
    }

    /// Not "damaged", because the line about most messages says otherwise.
    #[test]
    fn an_attachment_of_a_message_that_cannot_be_decrypted_like_most() {
        let found = |message_file| {
            checked(vec![AccountReport {
                files: vec![with_message_file(Some(message_file), 0)],
                ..mass(MassFailureCause::Undecryptable, StoredFileKind::Message, 30, 30)
            }])
        };
        let text = report(&found(FileCheck::Damaged));
        assert!(text.contains("\n    The message can't be decrypted.\n"), "{text}");
        assert!(!text.contains("The message is damaged too.") && !text.contains(DO_NOT_DELETE), "{text}");

        let text = report(&found(FileCheck::Missing));
        assert!(text.contains("\n    The message is missing too.\n") && text.contains(DO_NOT_DELETE), "{text}");
    }

    /// An attachment with this state of its message, used by so many others.
    fn with_message_file(message_file: Option<FileCheck>, other_messages: u64) -> FileProblem {
        let mut file = attachment("plan.pdf", message("2026-10-20T11:15", &["INBOX"], None), message_file);
        if let ProblemFile::Attachment(Lookup::Found(found)) = &mut file {
            found.details.other_messages = other_messages;
        }
        problem(Failure::Missing, "03/d8", file)
    }

    #[test]
    fn the_state_of_an_attachments_message() {
        let cases = [
            (Some(FileCheck::Damaged), 2),
            (Some(FileCheck::Missing), 1),
            (Some(FileCheck::Unreadable("Permission denied".into())), 0),
            (None, 0),
        ];
        let texts = cases.map(|(state, others)| about(with_message_file(state, others)));
        insta::assert_snapshot!(texts.join("\n"), @r#"
        Missing attachment "plan.pdf"
        In the message received 2026-10-20 11:15 in "INBOX"
        In 2 other messages too
        The message is damaged too.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Missing attachment "plan.pdf"
        In the message received 2026-10-20 11:15 in "INBOX"
        In 1 other message too
        The message is missing too.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Missing attachment "plan.pdf"
        In the message received 2026-10-20 11:15 in "INBOX"
        The message couldn't be read either.
        attachments/3482910577120948213/03/d8/<hash>.bin

        Missing attachment "plan.pdf"
        In the message received 2026-10-20 11:15 in "INBOX"
        It isn't known whether the message is intact.
        attachments/3482910577120948213/03/d8/<hash>.bin
        "#);
    }

    #[test]
    fn the_mail_server_is_mentioned_only_if_a_message_is_damaged_or_missing() {
        let a_message = |failure| with_files(vec![problem(failure, "2c/f2", ProblemFile::Message(Lookup::Failed))]);
        let an_attachment = |state| with_files(vec![with_message_file(state, 0)]);
        let most = |cause, kind| checked(vec![mass(cause, kind, 30, 30)]);
        let cases = [
            (a_message(Failure::Damaged), true),
            (a_message(Failure::Missing), true),
            (a_message(denied()), false),
            (an_attachment(Some(FileCheck::Damaged)), true),
            (an_attachment(Some(FileCheck::Missing)), true),
            (an_attachment(Some(FileCheck::Good)), false),
            (an_attachment(Some(FileCheck::Unreadable("Permission denied".into()))), false),
            (an_attachment(None), false),
            (most(MassFailureCause::Missing, StoredFileKind::Message), true),
            (most(MassFailureCause::Missing, StoredFileKind::Attachment), false),
            // The text about them says that they aren't listed as damaged.
            (most(MassFailureCause::Undecryptable, StoredFileKind::Message), false),
        ];
        for (found, expected) in cases {
            let text = report(&found);
            assert_eq!(text.contains(DO_NOT_DELETE), expected, "{text}");
        }
    }

    #[test]
    fn a_backup_is_mentioned_only_if_a_listed_file_is_damaged_or_missing() {
        let of = |failure| with_files(vec![problem(failure, "03/d8", ProblemFile::Attachment(Lookup::NotFound))]);
        let rows = checked(vec![AccountReport {
            unreadable_rows: 1,
            ..account()
        }]);
        for (found, expected) in [(of(Failure::Damaged), true), (of(Failure::Missing), true), (of(denied()), false), (rows, false)] {
            let text = report(&found);
            assert_eq!(text.contains(RESTORE), expected, "{text}");
            assert!(text.ends_with("\n\nNothing was changed. Dates are in UTC.\n"), "{text}");
        }
    }

    #[test]
    fn the_heading_shows_what_is_known_of_the_account() {
        let heading = |display_name: Option<&str>, email_address: Option<&str>| {
            let text = report(&checked(vec![AccountReport {
                display_name: display_name.map(Into::into),
                email_address: email_address.map(Into::into),
                unreadable_rows: 1,
                ..account()
            }]));
            text.lines().nth(2).unwrap().to_owned()
        };
        assert_eq!(heading(Some("Work"), None), "Work  (A_KYW2RCUH7U6FW)");
        assert_eq!(heading(Some(""), Some("anna@example.com")), "anna@example.com  (A_KYW2RCUH7U6FW)");
        assert_eq!(heading(None, None), "A_KYW2RCUH7U6FW");
    }

    #[test]
    fn nothing_from_mail_or_the_database_can_garble_the_output() {
        const BAD: &str = "a\r\nb\x1b[2J\u{202e}\u{9b}";
        const ESCAPED: &str = r"a\r\nb\u{1b}[2J\u{202e}\u{9b}";
        let details = message("2026-10-20T11:15", &[BAD, BAD], Some((BAD, BAD)));
        let unreadable = || Failure::Unreadable(BAD.into());
        let found = checked(vec![AccountReport {
            display_name: Some(BAD.into()),
            email_address: Some(BAD.into()),
            files: vec![
                FileProblem {
                    path: BAD.into(),
                    failure: unreadable(),
                    file: ProblemFile::Message(Lookup::Found(details.clone())),
                },
                FileProblem {
                    path: BAD.into(),
                    failure: unreadable(),
                    file: attachment(BAD, details, Some(FileCheck::Unreadable(BAD.into()))),
                },
            ],
            folders: vec![FolderProblem {
                path: BAD.into(),
                reason: BAD.into(),
                expected_files: 1,
            }],
            ..account()
        }]);

        let text = report(&found);

        assert!(text.chars().all(|c| c == '\n' || (!c.is_control() && c != '\u{202e}')), "{text:?}");
        // Account 2, message 6, attachment 7, folder 2.
        assert_eq!(text.matches(ESCAPED).count(), 17, "{text}");
    }

    #[test]
    fn long_texts_are_shortened_but_never_a_path() {
        let long = "x".repeat(5_000);
        let details = message("2026-10-20T11:15", &[&long], Some((&long, &long)));
        let path = format!("attachments/{}/2c/f2/{}.bin", i64::MAX, "f".repeat(64));
        let file = FileProblem {
            path: path.clone(),
            failure: Failure::Damaged,
            file: attachment(&long, details, None),
        };
        let found = checked(vec![AccountReport {
            display_name: Some(long.clone()),
            files: vec![file],
            ..account()
        }]);

        let text = report(&found);

        assert!(text.contains(&format!("    {path}\n")), "{text}");
        assert_eq!(text.matches(&("x".repeat(200) + "…")).count(), 5, "{text}");
        assert!(!text.contains(&"x".repeat(201)), "{text}");
    }

    #[test]
    fn the_approved_progress() {
        let now = CheckProgress {
            checked: counts(12_000, 408, 4_100_000_000),
            total: SAMPLE_TOTAL,
        };
        assert_eq!(
            progress(&now).concat() + &time_left(6 * 60),
            "Checked 12,408 of 119,617 files (4.1 of 31.2 GB), about 6 minutes left"
        );
    }

    #[test]
    fn progress_shows_both_sizes_in_the_unit_of_the_second() {
        let of = |checked, total| {
            progress(&CheckProgress {
                checked: counts(0, 0, checked),
                total: counts(1, 0, total),
            })
            .concat()
        };
        let lines = [
            of(0, 0),
            of(5, 999),
            of(999, 1_000),
            of(40_000_000, 31_200_000_000),
            of(999_949, 999_950),
            of(1, 1_500_000_000_000),
        ];
        insta::assert_snapshot!(lines.join("\n"), @"
        Checked 0 of 1 file (0 of 0 B)
        Checked 0 of 1 file (5 of 999 B)
        Checked 0 of 1 file (1.0 of 1.0 KB)
        Checked 0 of 1 file (0.0 of 31.2 GB)
        Checked 0 of 1 file (1.0 of 1.0 MB)
        Checked 0 of 1 file (0.0 of 1.5 TB)
        ");
    }

    #[test]
    fn the_time_left_is_rounded() {
        const MINUTE: u64 = 60;
        const HOUR: u64 = 60 * MINUTE;
        let texts = [1, 29, 30, 89, 90, 90 * MINUTE, 91 * MINUTE, 2 * HOUR + 31 * MINUTE, 1_000 * HOUR].map(time_left);
        insta::assert_snapshot!(texts.join("\n"), @"
        , less than a minute left
        , less than a minute left
        , about 1 minute left
        , about 1 minute left
        , about 2 minutes left
        , about 90 minutes left
        , about 2 hours left
        , about 3 hours left
        , about 1,000 hours left
        ");
    }
}

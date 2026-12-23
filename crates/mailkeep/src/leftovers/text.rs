//! What `mailkeep leftovers` says. The wording was approved in MK-39.
//!
//! Dates are in UTC, like those in MailKeep's log.

use std::fmt::Write as _;

use mk_core::{
    LeftoverRefusal,
    account::{AccountId, AccountToken, CleanupStatus, DeletedAccount, LeftoverSelection, Leftovers},
    storage::{AccountFiles, UnexpectedItem},
};

pub(super) const QUESTION: &str = "\nIt can't be undone. Delete? [y/N] ";

pub(super) const QUEUED: &str = "
Queued. The server removes the files in the background, or at its next start
if it isn't running. Run \"mailkeep leftovers\" again to check.
";

pub(super) const DECLINED: &str = "\nNothing was changed.\n";

const NO_RECORD: &str = "    This database has no record of this account. The database may be an older
    copy, or the storage may belong to another MailKeep.
";

/// Most characters shown of a job's error or a file's name. Either can be as
/// long as it likes.
const MAX_SHOWN: usize = 200;

/// Everything that was found.
pub(super) fn list(leftovers: &Leftovers) -> String {
    let deleted = leftovers.deleted();
    let mut sections = Vec::new();

    if leftovers.storage_looks_unmounted() {
        sections.push("No account folders found in storage. Check that the storage path is mounted.\n".to_owned());
    } else if deleted.is_empty() && !may_hold_leftovers(leftovers) {
        sections.push("No mail left behind by deleted accounts.\n".to_owned());
    }

    if !deleted.is_empty() {
        let still_have = if deleted.len() == 1 { "still has" } else { "still have" };
        sections.push(format!("{} {still_have} mail in storage:\n", count(deleted.len() as u64, "deleted account")));
        sections.extend(deleted.iter().map(deleted_account));
    }

    if !leftovers.unrecognized().is_empty() {
        sections.push("Unrecognized, will not be deleted:\n".to_owned());
        for (&account_id, files) in leftovers.unrecognized() {
            sections.push(account(account_id, files) + NO_RECORD);
        }
    }

    if !leftovers.unexpected().is_empty() {
        sections.push("Unexpected items in storage, will not be deleted:\n".to_owned());
        sections.push(leftovers.unexpected().iter().map(unexpected_item).collect());
    }

    // Suggest only what would work now.
    let can_be_deleted = |account: &&DeletedAccount| leftovers.select(&[account.account_id()]).is_ok();
    if let Some(account) = deleted.iter().find(can_be_deleted) {
        sections.push(format!(
            "Nothing was changed. To delete a deleted account's mail:\n  mailkeep leftovers --delete {}\n",
            AccountToken::new(account.account_id())
        ));
    } else if !leftovers.database_has_accounts() {
        // The reason why nothing here can be deleted, even if it looks so.
        sections.push(format!("{}\n", LeftoverRefusal::NoAccounts));
    } else if sections.len() > 1 || may_hold_leftovers(leftovers) {
        sections.push("Nothing was changed.\n".to_owned());
    }
    sections.join("\n")
}

/// Whether something found may be a deleted account's mail, although the
/// database doesn't show it.
fn may_hold_leftovers(leftovers: &Leftovers) -> bool {
    !leftovers.unrecognized().is_empty() || leftovers.unexpected().iter().any(|item| item.account_id.is_some())
}

/// What is about to be deleted.
pub(super) fn to_delete(selection: &LeftoverSelection) -> String {
    let accounts = selection.accounts();
    let mut text = format!("This permanently deletes the mail of {}:\n\n", count(accounts.len() as u64, "deleted account"));
    for account in accounts {
        line(
            &mut text,
            format_args!("  {}  {}", AccountToken::new(account.account_id()), totals(account.files())),
        );
    }
    text
}

fn line(text: &mut String, line: std::fmt::Arguments<'_>) {
    // Writing to a String is infallible.
    let _ = writeln!(text, "{line}");
}

fn deleted_account(deleted: &DeletedAccount) -> String {
    let account_id = deleted.account_id();
    let status = match deleted.last_cleanup() {
        CleanupStatus::Never => "Never cleaned up".to_owned(),
        CleanupStatus::Waiting { last_error: None } => "Cleanup is waiting to run".to_owned(),
        CleanupStatus::Waiting { last_error: Some(error) } => {
            format!("Cleanup is waiting to try again. Last error: {}", cleanup_error(account_id, error))
        }
        CleanupStatus::Running => "Cleanup is running".to_owned(),
        CleanupStatus::Failed { at, error: None } => format!("Last cleanup failed on {}", at.format(DATE)),
        CleanupStatus::Failed { at, error: Some(error) } => {
            format!("Last cleanup failed on {}: {}", at.format(DATE), cleanup_error(account_id, error))
        }
        CleanupStatus::Finished { at } => format!("Last cleanup finished on {}, but files remain", at.format(DATE)),
    };
    let mut text = account(account_id, deleted.files());
    line(&mut text, format_args!("    {status}"));
    text
}

const DATE: &str = "%Y-%m-%d";

/// The account's ID and what is stored for it.
fn account(account_id: AccountId, files: &AccountFiles) -> String {
    let mut text = format!("  {}  (folder {account_id})\n    {}\n", AccountToken::new(account_id), totals(files));
    if let (Some(first), Some(last)) = (files.first_saved_at, files.last_saved_at) {
        let (first, last) = (first.format(DATE).to_string(), last.format(DATE).to_string());
        if first == last {
            line(&mut text, format_args!("    Saved {first}"));
        } else {
            line(&mut text, format_args!("    Saved {first} to {last}"));
        }
    }
    text
}

fn totals(files: &AccountFiles) -> String {
    let mut parts = vec![count(files.messages, "message"), count(files.attachments, "attachment")];
    if files.other_items > 0 {
        parts.push(count(files.other_items, "other item"));
    }
    parts.push(size(files.bytes));
    parts.join(", ")
}

fn unexpected_item(item: &UnexpectedItem) -> String {
    let link = if item.is_link { " (link)" } else { "" };
    format!("  {}{link}\n", printable(&item.name, MAX_SHOWN))
}

/// What went wrong in a cleanup, without what only helps in a log: that it was
/// the cleanup of this account, the kinds of error and the system's numbers.
fn cleanup_error(account_id: AccountId, error: &str) -> String {
    const KIND: &str = "Infrastructure error: ";
    let prefix = format!("{KIND}cleanup of account {account_id} failed: ");
    let mut text = error.strip_prefix(&prefix).unwrap_or(error).replace(KIND, "");
    while let Some((start, end)) = os_error_number(&text) {
        text.replace_range(start..end, "");
    }
    printable(&text, MAX_SHOWN)
}

/// Where ` (os error 13)` is in `text`.
fn os_error_number(text: &str) -> Option<(usize, usize)> {
    const START: &str = " (os error ";
    text.match_indices(START).find_map(|(start, _)| {
        let number = &text[start + START.len()..];
        let digits = number.bytes().take_while(u8::is_ascii_digit).count();
        (digits > 0 && number[digits..].starts_with(')')).then_some((start, start + START.len() + digits + 1))
    })
}

/// `text` on one line of at most about `limit` characters, with everything
/// escaped that could garble a terminal: control and invisible characters, line
/// breaks and marks that change the direction of text.
///
/// Leaves `\` alone, so text that is escaped already stays as it is.
pub(super) fn printable(text: &str, limit: usize) -> String {
    let mut shown = String::new();
    let mut length = 0;
    for c in text.chars() {
        let escaped = match c {
            '\\' | '\'' | '"' => c.to_string(),
            _ => c.escape_debug().to_string(),
        };
        length += escaped.chars().count();
        if length > limit {
            shown.push('…');
            break;
        }
        shown += &escaped;
    }
    shown
}

/// `1 message` or `12,408 messages`.
fn count(number: u64, noun: &str) -> String {
    let plural = if number == 1 { "" } else { "s" };
    format!("{} {noun}{plural}", thousands(number))
}

fn thousands(number: u64) -> String {
    let digits = number.to_string();
    let mut text = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// In the units that the web pages use: 1 KB is 1,000 bytes.
fn size(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["KB", "MB", "GB", "TB"];
    if bytes < 1000 {
        return format!("{bytes} B");
    }
    // In tenths, rounded, so that 999,999 bytes are 1.0 MB and not 1000.0 KB.
    let mut unit_size = 1000_u128;
    let mut tenths = 0;
    for unit in UNITS {
        tenths = (u128::from(bytes) * 10 + unit_size / 2) / unit_size;
        if tenths < 10_000 {
            return format!("{}.{} {unit}", tenths / 10, tenths % 10);
        }
        unit_size *= 1000;
    }
    format!("{}.{} TB", tenths / 10, tenths % 10)
}

#[cfg(test)]
mod tests {
    use mk_core::jobs::JobStatus;

    use super::{
        super::testing::{FIRST, SECOND, UNRECOGNIZED, World, files},
        *,
    };

    const DAY: (&str, &str) = ("2026-07-04", "2026-07-04");

    async fn listed(world: World) -> String {
        list(&world.list().await)
    }

    /// The status line of a deleted account with these cleanups.
    async fn status(cleanups: &[(JobStatus, Option<&str>)]) -> String {
        let mut world = World::new().deleted(FIRST, files(1, 0, 1, DAY));
        for (status, error) in cleanups {
            world = world.cleanup(FIRST, status.clone(), *error);
        }
        listed(world).await.lines().nth(5).unwrap().to_owned()
    }

    /// The counts of an account with these files.
    async fn count_line(files: AccountFiles) -> String {
        listed(World::new().deleted(FIRST, files)).await.lines().nth(3).unwrap().to_owned()
    }

    #[tokio::test]
    async fn the_approved_list() {
        insta::assert_snapshot!(listed(World::sample()).await, @r#"
        2 deleted accounts still have mail in storage:

          A_KYW2RCUH7U6FW  (folder 3482910577120948213)
            12,408 messages, 3,117 attachments, 4.2 GB
            Saved 2026-07-04 to 2026-11-30
            Never cleaned up

          A_8CAENZ33AH8UV  (folder 7719035562148830127)
            96 messages, 0 attachments, 11.3 MB
            Saved 2026-12-01 to 2026-12-20
            Last cleanup failed on 2026-12-21: remove raw mail: Permission denied

        Unrecognized, will not be deleted:

          A_4424DDJ2DGYV2  (folder 1204775310986641902)
            5,310 messages, 802 attachments, 1.1 GB
            Saved 2026-08-02 to 2026-12-22
            This database has no record of this account. The database may be an older
            copy, or the storage may belong to another MailKeep.

        Nothing was changed. To delete a deleted account's mail:
          mailkeep leftovers --delete A_KYW2RCUH7U6FW
        "#);
    }

    #[tokio::test]
    async fn one_deleted_account() {
        let list = listed(World::new().deleted(FIRST, files(1, 1, 999, DAY))).await;
        insta::assert_snapshot!(list, @"
        1 deleted account still has mail in storage:

          A_KYW2RCUH7U6FW  (folder 3482910577120948213)
            1 message, 1 attachment, 999 B
            Saved 2026-07-04
            Never cleaned up

        Nothing was changed. To delete a deleted account's mail:
          mailkeep leftovers --delete A_KYW2RCUH7U6FW
        ");
    }

    #[tokio::test]
    async fn nothing_found() {
        assert_eq!(listed(World::new()).await, "No mail left behind by deleted accounts.\n");
    }

    #[tokio::test]
    async fn a_database_without_accounts() {
        insta::assert_snapshot!(listed(World::without_accounts()).await, @"
        No mail left behind by deleted accounts.

        The database has no accounts, so it may be new or incomplete. Nothing was changed.
        ");
        let world = World::without_accounts()
            .deleted(FIRST, files(1, 0, 1, DAY))
            .unrecognized(UNRECOGNIZED, files(2, 0, 1_000, DAY));
        insta::assert_snapshot!(listed(world).await, @"
        1 deleted account still has mail in storage:

          A_KYW2RCUH7U6FW  (folder 3482910577120948213)
            1 message, 0 attachments, 1 B
            Saved 2026-07-04
            Never cleaned up

        Unrecognized, will not be deleted:

          A_4424DDJ2DGYV2  (folder 1204775310986641902)
            2 messages, 0 attachments, 1.0 KB
            Saved 2026-07-04
            This database has no record of this account. The database may be an older
            copy, or the storage may belong to another MailKeep.

        The database has no accounts, so it may be new or incomplete. Nothing was changed.
        ");
    }

    #[tokio::test]
    async fn storage_without_any_account_folder() {
        assert_eq!(
            listed(World::new().storage_is_empty()).await,
            "No account folders found in storage. Check that the storage path is mounted.\n"
        );
        let with_items = World::new().storage_is_empty().unexpected("raw/lost+found", false, None);
        insta::assert_snapshot!(listed(with_items).await, @"
        No account folders found in storage. Check that the storage path is mounted.

        Unexpected items in storage, will not be deleted:

          raw/lost+found

        Nothing was changed.
        ");
    }

    /// Whether anything here was left by a deleted account can't be told.
    #[tokio::test]
    async fn only_unrecognized_accounts() {
        let list = listed(World::new().unrecognized(UNRECOGNIZED, files(2, 0, 1_000, DAY))).await;
        insta::assert_snapshot!(list, @"
        Unrecognized, will not be deleted:

          A_4424DDJ2DGYV2  (folder 1204775310986641902)
            2 messages, 0 attachments, 1.0 KB
            Saved 2026-07-04
            This database has no record of this account. The database may be an older
            copy, or the storage may belong to another MailKeep.

        Nothing was changed.
        ");
    }

    #[tokio::test]
    async fn only_unexpected_items() {
        let world = World::new().unexpected("raw/007", false, None).unexpected("raw/old-backup", true, None);
        insta::assert_snapshot!(listed(world).await, @"
        No mail left behind by deleted accounts.

        Unexpected items in storage, will not be deleted:

          raw/007
          raw/old-backup (link)

        Nothing was changed.
        ");
    }

    /// The link may lead to a deleted account's mail.
    #[tokio::test]
    async fn only_a_link_in_place_of_an_account_folder() {
        let world = World::new().unexpected("raw/7", true, Some(7));
        insta::assert_snapshot!(listed(world).await, @"
        Unexpected items in storage, will not be deleted:

          raw/7 (link)

        Nothing was changed.
        ");
    }

    #[tokio::test]
    async fn everything_at_once() {
        let world = World::sample().unexpected("raw/007", false, None).unexpected("raw/old-backup", true, None);
        insta::assert_snapshot!(listed(world).await, @"
        2 deleted accounts still have mail in storage:

          A_KYW2RCUH7U6FW  (folder 3482910577120948213)
            12,408 messages, 3,117 attachments, 4.2 GB
            Saved 2026-07-04 to 2026-11-30
            Never cleaned up

          A_8CAENZ33AH8UV  (folder 7719035562148830127)
            96 messages, 0 attachments, 11.3 MB
            Saved 2026-12-01 to 2026-12-20
            Last cleanup failed on 2026-12-21: remove raw mail: Permission denied

        Unrecognized, will not be deleted:

          A_4424DDJ2DGYV2  (folder 1204775310986641902)
            5,310 messages, 802 attachments, 1.1 GB
            Saved 2026-08-02 to 2026-12-22
            This database has no record of this account. The database may be an older
            copy, or the storage may belong to another MailKeep.

        Unexpected items in storage, will not be deleted:

          raw/007
          raw/old-backup (link)

        Nothing was changed. To delete a deleted account's mail:
          mailkeep leftovers --delete A_KYW2RCUH7U6FW
        ");
    }

    #[tokio::test]
    async fn the_suggested_account_is_one_that_can_be_deleted_now() {
        let waiting = || World::sample().cleanup(FIRST, JobStatus::Pending, None);
        let list = listed(waiting()).await;
        assert!(list.ends_with("mail:\n  mailkeep leftovers --delete A_8CAENZ33AH8UV\n"), "{list}");

        let a_link = format!("raw/{SECOND}");
        let none = [
            waiting().unexpected(&a_link, true, Some(SECOND)),
            waiting().cleanup(SECOND, JobStatus::Running, None),
        ];
        for world in none {
            let list = listed(world).await;
            assert!(list.starts_with(|c: char| c.is_ascii_digit()), "{list}");
            assert!(list.ends_with("\n\nNothing was changed.\n"), "{list}");
            assert!(!list.contains("--delete"), "{list}");
        }
    }

    #[tokio::test]
    async fn every_status() {
        let error = |text: &str| format!("Infrastructure error: cleanup of account {FIRST} failed: {text}");
        let denied = error("remove raw mail: Infrastructure error: Permission denied (os error 13)");
        let several = error(
            "remove raw mail: Infrastructure error: Permission denied (os error 13); remove attachments: Storage unavailable: storage directory \
             /library/attachments is missing",
        );
        let lines = [
            status(&[]).await,
            status(&[(JobStatus::Pending, None)]).await,
            status(&[(JobStatus::Pending, Some(&denied))]).await,
            status(&[(JobStatus::Running, Some(&denied))]).await,
            status(&[(JobStatus::Completed, Some(&denied))]).await,
            status(&[(JobStatus::Failed, Some(&denied))]).await,
            status(&[(JobStatus::Failed, Some(&several))]).await,
            status(&[(JobStatus::Failed, None)]).await,
        ];
        insta::assert_snapshot!(lines.join("\n"), @"
        Never cleaned up
        Cleanup is waiting to run
        Cleanup is waiting to try again. Last error: remove raw mail: Permission denied
        Cleanup is running
        Last cleanup finished on 2026-12-21, but files remain
        Last cleanup failed on 2026-12-21: remove raw mail: Permission denied
        Last cleanup failed on 2026-12-21: remove raw mail: Permission denied; remove attachments: Storage unavailable: storage directory /library/attachments is missing
        Last cleanup failed on 2026-12-21
        ");
    }

    #[tokio::test]
    async fn a_job_error_cannot_garble_the_list() {
        let error = "one\r\ntwo\ttab \u{1b}[2J \u{202e}right\u{2066} \u{200b}\u{feff} \u{2028} \u{7f}\u{9b} it's \"C:\\x\" é";
        insta::assert_snapshot!(status(&[(JobStatus::Failed, Some(error))]).await, @r#"    Last cleanup failed on 2026-12-21: one\r\ntwo\ttab \u{1b}[2J \u{202e}right\u{2066} \u{200b}\u{feff} \u{2028} \u{7f}\u{9b} it's "C:\x" é"#);

        let long = status(&[(JobStatus::Failed, Some(&"\u{202e}é".repeat(5_000)))]).await;
        let shown = long.strip_prefix("    Last cleanup failed on 2026-12-21: ").unwrap();
        assert!((190..=201).contains(&shown.chars().count()), "{shown}");
        assert!(shown.ends_with("\\u{202e}…") || shown.ends_with("é…"), "{shown}");
    }

    /// Storage has escaped them, which must not happen twice.
    #[tokio::test]
    async fn an_unexpected_name_is_shortened_but_not_escaped_again() {
        let world = World::new()
            .unexpected(r"raw/a\nb\\c", false, None)
            .unexpected(&format!("raw/{}", "x".repeat(1_000)), true, None);
        let list = listed(world).await;
        assert!(list.contains("\n  raw/a\\nb\\\\c\n"), "{list}");
        assert!(list.contains(&format!("\n  raw/{}… (link)\n", "x".repeat(196))), "{list}");
    }

    #[tokio::test]
    async fn counts() {
        let day = |messages, attachments, bytes| files(messages, attachments, bytes, DAY);
        let with_others = |other_items| AccountFiles {
            other_items,
            ..day(12_408, 3_117, 4_200_000_000)
        };
        let lines = [
            count_line(day(0, 1, 0)).await,
            count_line(day(1, 0, 999)).await,
            count_line(day(999, 1_000, 1_000)).await,
            count_line(day(1_000_000, 2, 999_949)).await,
            count_line(day(1, 1, 999_950)).await,
            count_line(day(1, 1, 999_999_999)).await,
            count_line(day(1, 1, 1_500_000_000_000)).await,
            count_line(day(u64::MAX, 1, u64::MAX)).await,
            count_line(with_others(1)).await,
            count_line(with_others(1_002)).await,
        ];
        insta::assert_snapshot!(lines.join("\n"), @"
        0 messages, 1 attachment, 0 B
        1 message, 0 attachments, 999 B
        999 messages, 1,000 attachments, 1.0 KB
        1,000,000 messages, 2 attachments, 999.9 KB
        1 message, 1 attachment, 1.0 MB
        1 message, 1 attachment, 1.0 GB
        1 message, 1 attachment, 1.5 TB
        18,446,744,073,709,551,615 messages, 1 attachment, 18446744.1 TB
        12,408 messages, 3,117 attachments, 1 other item, 4.2 GB
        12,408 messages, 3,117 attachments, 1,002 other items, 4.2 GB
        ");
    }

    #[tokio::test]
    async fn an_empty_folder_has_no_dates() {
        let list = listed(World::new().deleted(FIRST, AccountFiles::default())).await;
        insta::assert_snapshot!(list, @"
        1 deleted account still has mail in storage:

          A_KYW2RCUH7U6FW  (folder 3482910577120948213)
            0 messages, 0 attachments, 0 B
            Never cleaned up

        Nothing was changed. To delete a deleted account's mail:
          mailkeep leftovers --delete A_KYW2RCUH7U6FW
        ");
    }

    #[tokio::test]
    async fn the_delete_question_shows_other_items_too() {
        let account = |account_id: AccountId, other_items| {
            let files = AccountFiles {
                other_items,
                ..files(12_408, 3_117, 4_200_000_000, DAY)
            };
            World::new().deleted(account_id, files)
        };
        let selection = account(FIRST, 2).list().await.select(&[FIRST]).unwrap();
        insta::assert_snapshot!(to_delete(&selection), @"
        This permanently deletes the mail of 1 deleted account:

          A_KYW2RCUH7U6FW  12,408 messages, 3,117 attachments, 2 other items, 4.2 GB
        ");
    }
}

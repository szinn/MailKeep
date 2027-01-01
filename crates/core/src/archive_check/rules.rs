use crate::{
    archive_check::{Failure, FileCounts, MassFailure, MassFailureCause, SavedPassword},
    storage::StoredFileKind,
    types::ContentHash,
};

pub(super) const KINDS: [StoredFileKind; 2] = [StoredFileKind::Message, StoredFileKind::Attachment];

/// Up to this many failures are listed one by one, because they may have
/// different causes.
const FEW: u64 = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FailedFile {
    pub kind: StoredFileKind,
    pub hash: ContentHash,
    pub failure: Failure,
}

impl MassFailureCause {
    fn is_of(self, failure: &Failure) -> bool {
        match self {
            Self::Undecryptable => *failure == Failure::Damaged,
            Self::Missing => *failure == Failure::Missing,
        }
    }
}

impl MassFailure {
    pub(super) fn covers(&self, file: &FailedFile) -> bool {
        file.kind == self.kind && self.cause.is_of(&file.failure)
    }
}

/// Find out whether most of an account's files failed in the same way.
///
/// That is so if it's more than half, and more than a few, of its messages, its
/// attachments or both together. Then each kind of which more than half failed
/// is in the result.
///
/// For files that can't be decrypted, more than half is enough if the account's
/// password didn't open either, because then the cause is known.
///
/// `read` is what files that can't be decrypted are compared with, and `all`
/// what missing files are.
pub(super) fn find_mass_failures(failures: &[FailedFile], password: SavedPassword, read: FileCounts, all: FileCounts) -> Vec<MassFailure> {
    let mut found = vec![];
    let few_undecryptable = if password == SavedPassword::NotOpened { 0 } else { FEW };
    for (cause, total, few) in [
        (MassFailureCause::Undecryptable, read, few_undecryptable),
        (MassFailureCause::Missing, all, FEW),
    ] {
        let mut failed = FileCounts::default();
        for file in failures.iter().filter(|file| cause.is_of(&file.failure)) {
            failed.add(file.kind);
        }
        let more_than_half = |kind| failed.of(kind) * 2 > total.of(kind);
        let most_of_a_kind = KINDS.into_iter().any(|kind| failed.of(kind) > few && more_than_half(kind));
        let most_of_all = failed.files() > few && failed.files() * 2 > total.files();
        if most_of_a_kind || most_of_all {
            found.extend(KINDS.into_iter().filter(|&kind| more_than_half(kind)).map(|kind| MassFailure {
                cause,
                kind,
                failed: failed.of(kind),
                total: total.of(kind),
            }));
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use MassFailureCause::{Missing, Undecryptable};
    use SavedPassword::{NotOpened, Opened, Unreadable};
    use StoredFileKind::{Attachment, Message};

    use super::*;

    fn counts(messages: u64, attachments: u64) -> FileCounts {
        FileCounts {
            messages,
            attachments,
            bytes: 0,
        }
    }

    fn failed(failure: &Failure, messages: u64, attachments: u64) -> Vec<FailedFile> {
        let file = |kind| FailedFile {
            kind,
            hash: ContentHash::compute(b"any"),
            failure: failure.clone(),
        };
        let messages = (0..messages).map(|_| file(Message));
        messages.chain((0..attachments).map(|_| file(Attachment))).collect()
    }

    fn mass(cause: MassFailureCause, kind: StoredFileKind, failed: u64, total: u64) -> MassFailure {
        MassFailure { cause, kind, failed, total }
    }

    #[test]
    fn most_is_more_than_half_and_more_than_twenty() {
        // Failed and all messages, failed and all attachments, and which of the
        // two become one line.
        let cases = [
            ((0, 0), (0, 0), (false, false)),
            ((20, 20), (0, 0), (false, false)),
            ((21, 21), (0, 0), (true, false)),
            ((21, 41), (0, 0), (true, false)),
            ((21, 42), (0, 0), (false, false)),
            ((1000, 2000), (0, 1), (false, false)),
            ((1001, 2000), (0, 5000), (true, false)),
            ((0, 5000), (21, 30), (false, true)),
            // One is enough for the other, if more than half of that failed.
            ((30, 40), (3, 4), (true, true)),
            ((30, 40), (2, 4), (true, false)),
            // Only both together are enough.
            ((15, 20), (15, 20), (true, true)),
            ((18, 20), (5, 15), (true, false)),
            ((10, 20), (11, 20), (false, true)),
            ((10, 20), (10, 20), (false, false)),
        ];
        for (failure, cause) in [(Failure::Damaged, Undecryptable), (Failure::Missing, Missing)] {
            for (messages, attachments, expected) in cases {
                let found = find_mass_failures(
                    &failed(&failure, messages.0, attachments.0),
                    Opened,
                    counts(messages.1, attachments.1),
                    counts(messages.1, attachments.1),
                );

                let mut lines = vec![];
                if expected.0 {
                    lines.push(mass(cause, Message, messages.0, messages.1));
                }
                if expected.1 {
                    lines.push(mass(cause, Attachment, attachments.0, attachments.1));
                }
                assert_eq!(found, lines, "{cause:?} {messages:?} {attachments:?}");
            }
        }
    }

    #[test]
    fn a_few_are_enough_only_if_the_password_did_not_open_either() {
        let total = counts(4, 9);
        let found = |failure, messages, password| find_mass_failures(&failed(&failure, messages, 0), password, total, total);
        assert_eq!(found(Failure::Damaged, 3, NotOpened), [mass(Undecryptable, Message, 3, 4)]);
        assert_eq!(found(Failure::Damaged, 2, NotOpened), []);
        assert_eq!(found(Failure::Missing, 4, NotOpened), []);
        for password in [Opened, Unreadable] {
            assert_eq!(found(Failure::Damaged, 4, password), []);
        }
        assert_eq!(find_mass_failures(&[], NotOpened, counts(0, 0), counts(0, 0)), []);
    }

    #[test]
    fn causes_are_not_added_up() {
        let mut failures = failed(&Failure::Damaged, 20, 0);
        failures.extend(failed(&Failure::Missing, 20, 0));
        assert_eq!(find_mass_failures(&failures, Opened, counts(40, 0), counts(40, 0)), []);
    }

    #[test]
    fn unreadable_files_are_never_a_mass_failure() {
        let failures = failed(&Failure::Unreadable("Permission denied".into()), 100, 0);
        assert_eq!(find_mass_failures(&failures, Opened, counts(100, 0), counts(100, 0)), []);
    }

    /// Files that weren't read may open, but they are there.
    #[test]
    fn only_undecryptable_files_are_compared_with_the_files_read() {
        let (read, all) = (counts(30, 0), counts(5000, 0));
        let damaged = failed(&Failure::Damaged, 25, 0);
        assert_eq!(find_mass_failures(&damaged, Opened, read, all), [mass(Undecryptable, Message, 25, 30)]);
        assert_eq!(find_mass_failures(&failed(&Failure::Missing, 25, 0), Opened, read, all), []);
    }

    #[test]
    fn only_the_files_of_its_cause_and_kind_are_covered() {
        let line = mass(Undecryptable, Message, 21, 21);
        let file = |kind, failure| FailedFile {
            kind,
            hash: ContentHash::compute(b"any"),
            failure,
        };
        assert!(line.covers(&file(Message, Failure::Damaged)));
        assert!(!line.covers(&file(Message, Failure::Missing)));
        assert!(!line.covers(&file(Attachment, Failure::Damaged)));
    }
}

use crate::{
    account::AccountToken,
    archive_check::CheckProgress,
    storage::{AttachmentDetails, FileCheck, MessageDetails, StoredFileKind},
};

/// The result of a check.
///
/// Names, subjects and folders come from other people and aren't safe to print
/// as they are.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckReport {
    /// What was checked, and what there was to check.
    pub progress: CheckProgress,
    /// Whether it was stopped before everything was checked.
    pub stopped: bool,
    /// Accounts with problems, by ascending ID.
    pub accounts: Vec<AccountReport>,
    /// Accounts in the database that can't be told apart, because their ID
    /// can't be read. Their files weren't checked.
    pub unreadable_accounts: u64,
    /// Entries for messages in the database that can't be read, and don't tell
    /// whose they are. The others are in [`AccountReport::unreadable_rows`].
    pub unreadable_rows: u64,
    /// Folders of deleted and unknown accounts, which weren't checked. Not a
    /// problem. If `unreadable_accounts` isn't 0, it may include the folders of
    /// those.
    pub unknown_folders: u64,
}

impl CheckReport {
    /// The number of things to show: a [`MassFailure`] and a count of entries
    /// that can't be read are one each.
    #[must_use]
    pub fn problem_count(&self) -> usize {
        let unassigned = usize::from(self.unreadable_accounts > 0) + usize::from(self.unreadable_rows > 0);
        self.accounts.iter().map(AccountReport::problem_count).sum::<usize>() + unassigned
    }
}

/// The problems of one account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountReport {
    pub token: AccountToken,
    pub display_name: Option<String>,
    pub email_address: Option<String>,
    /// The database gave no answer to whether the account still exists. If it
    /// was deleted during the check, its missing files are no problem.
    pub may_be_deleted: bool,
    /// Tells whether the encryption secret is right for this account.
    pub password: SavedPassword,
    /// Failures of so many files that they aren't in `files`.
    pub mass_failures: Vec<MassFailure>,
    /// Messages, then attachments. Of each, the damaged, the missing and the
    /// unreadable ones, and the latest first.
    pub files: Vec<FileProblem>,
    pub folders: Vec<FolderProblem>,
    /// Entries for messages and attachments in the database that can't be read,
    /// so that their files may be missing unnoticed.
    pub unreadable_rows: u64,
}

impl AccountReport {
    #[must_use]
    pub fn problem_count(&self) -> usize {
        self.mass_failures.len() + self.files.len() + self.folders.len() + usize::from(self.unreadable_rows > 0)
    }
}

/// What became of an account's saved password when the secret was tested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SavedPassword {
    Opened,
    /// Probably saved with another secret, like the account's mail then.
    NotOpened,
    /// It couldn't be read from the database.
    Unreadable,
}

/// Most of an account's messages or attachments failed in the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MassFailure {
    pub cause: MassFailureCause,
    pub kind: StoredFileKind,
    pub failed: u64,
    /// All of the account's files of this kind. But if the check was stopped
    /// and the cause is [`MassFailureCause::Undecryptable`], it means "of the
    /// files read": without missing and unreadable files, and those not
    /// reached.
    pub total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MassFailureCause {
    /// They were probably saved with another secret.
    Undecryptable,
    /// A part of the storage probably isn't mounted.
    Missing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileProblem {
    pub failure: Failure,
    /// Relative to the storage folder.
    pub path: String,
    pub file: ProblemFile,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    Damaged,
    Missing,
    /// Holds a short reason to show, such as `Permission denied`.
    Unreadable(String),
}

impl Failure {
    /// What failed, or `None` for a good file.
    pub(super) fn of(check: FileCheck) -> Option<Self> {
        match check {
            FileCheck::Good => None,
            FileCheck::Damaged => Some(Self::Damaged),
            FileCheck::Missing => Some(Self::Missing),
            FileCheck::Unreadable(reason) => Some(Self::Unreadable(reason)),
        }
    }
}

impl From<Failure> for FileCheck {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Damaged => Self::Damaged,
            Failure::Missing => Self::Missing,
            Failure::Unreadable(reason) => Self::Unreadable(reason),
        }
    }
}

/// A file with a problem, and what the database knows about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProblemFile {
    /// [`Lookup::NotFound`] if only the account is known.
    Message(Lookup<MessageDetails>),
    /// [`Lookup::NotFound`] if no message uses it.
    Attachment(Lookup<AttachmentUse>),
}

/// The answer of the database to a question about one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lookup<T> {
    Found(T),
    /// The database has nothing about it.
    NotFound,
    /// The database gave no answer, so nothing can be said. A missing file may
    /// then not be expected any longer.
    Failed,
}

impl<T> Lookup<T> {
    #[must_use]
    pub fn found(&self) -> Option<&T> {
        match self {
            Self::Found(found) => Some(found),
            Self::NotFound | Self::Failed => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentUse {
    pub details: AttachmentDetails,
    /// The state of the message's own file. If it's good, the attachment isn't
    /// lost. `None` if the database doesn't tell which file it is.
    pub message_file: Option<FileCheck>,
}

/// A folder that can't be read, or not completely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FolderProblem {
    /// Relative to the storage folder, such as `raw/7/2c`.
    pub path: String,
    /// As in [`Failure::Unreadable`].
    pub reason: String,
    /// How many of the files that the database expects in it couldn't be read.
    pub expected_files: u64,
}

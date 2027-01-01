use std::collections::{BTreeMap, HashMap, HashSet};

use crate::{
    account::{AccountId, AccountToken},
    archive_check::{
        Failure, FileCounts, FolderProblem, MassFailure, MassFailureCause, SavedPassword,
        rules::{FailedFile, find_mass_failures},
    },
    jobs::JobId,
    storage::{ExpectedAccount, FileCheck, StorageCheckService, StoredFile, StoredFileKind, StoredFiles, UnreadableFolder},
    types::ContentHash,
};

pub(super) type FileId = (StoredFileKind, ContentHash);

/// An account while it is checked.
pub(super) struct AccountCheck {
    pub id: AccountId,
    pub token: AccountToken,
    pub display_name: Option<String>,
    pub email_address: Option<String>,
    pub password: SavedPassword,
    /// The files of recorded messages.
    pub recorded: HashSet<FileId>,
    /// Messages that aren't recorded, and the jobs that name them.
    pub queued: HashMap<ContentHash, Vec<JobId>>,
    pub unreadable_rows: u64,
    pub files: FilesToCheck,
    pub folders: UnreadableFolders,
    pub outcome: Outcome,
}

/// What to check of an account, as far as storage and the database tell.
#[derive(Default)]
pub(super) struct FilesToCheck {
    /// Expected by the database, but not found when storage was listed.
    pub unlisted: Vec<StoredFile>,
    pub listed: Vec<StoredFile>,
}

#[derive(Default)]
pub(super) struct Outcome {
    pub checked: FileCounts,
    pub failures: Vec<FailedFile>,
    /// What the last look showed at files that had failed, and at messages
    /// that were read only for an attachment.
    pub last_look: HashMap<FileId, FileCheck>,
    /// What a stop left unchecked.
    pub left_out: HashMap<FileId, StoredFile>,
}

impl FilesToCheck {
    pub(super) fn counts(&self) -> FileCounts {
        let mut counts = FileCounts::default();
        for file in self.unlisted.iter().chain(&self.listed) {
            counts.add_file(file);
        }
        counts
    }
}

impl AccountCheck {
    pub(super) fn new(account: ExpectedAccount, password: SavedPassword) -> Self {
        Self {
            id: account.id,
            token: account.token,
            display_name: account.display_name,
            email_address: account.email_address,
            password,
            recorded: HashSet::new(),
            queued: HashMap::new(),
            unreadable_rows: 0,
            files: FilesToCheck::default(),
            folders: UnreadableFolders::default(),
            outcome: Outcome::default(),
        }
    }

    fn expected(&self) -> impl Iterator<Item = FileId> {
        let queued = self.queued.keys().map(|hash| (StoredFileKind::Message, *hash));
        self.recorded.iter().copied().chain(queued)
    }

    fn expects(&self, kind: StoredFileKind, hash: &ContentHash) -> bool {
        self.recorded.contains(&(kind, *hash)) || (kind == StoredFileKind::Message && self.queued.contains_key(hash))
    }

    /// Take over what was found in storage.
    pub(super) fn set_found(&mut self, found: StoredFiles, storage: &dyn StorageCheckService) {
        let mut folders = UnreadableFolders::new(found.unreadable);
        self.files = self.compare(found.files, &mut folders, storage, |_, _| true);
        self.folders = folders;
    }

    /// Take over what was found when storage was listed again, because some
    /// folders couldn't be read. Returns the files in those that can be checked
    /// now.
    pub(super) fn set_found_again(&mut self, found: StoredFiles, storage: &dyn StorageCheckService) -> FilesToCheck {
        let earlier = std::mem::take(&mut self.folders);
        let already_listed: HashSet<_> = self.files.listed.iter().map(|file| (file.kind, file.hash)).collect();
        let mut folders = UnreadableFolders::new(found.unreadable);
        // The files elsewhere were checked before.
        folders.0.retain(|path, _| earlier.overlaps(path));
        let files = self.compare(found.files, &mut folders, storage, |kind, hash| {
            !already_listed.contains(&(kind, *hash)) && earlier.holding(&storage.relative_path(self.id, kind, hash)).is_some()
        });
        self.folders = folders;
        files
    }

    /// Sort the files that are `wanted` into those to check, and those that
    /// can't be, which are added to `folders`.
    fn compare(
        &self,
        listed: Vec<StoredFile>,
        folders: &mut UnreadableFolders,
        storage: &dyn StorageCheckService,
        wanted: impl Fn(StoredFileKind, &ContentHash) -> bool,
    ) -> FilesToCheck {
        let hashes: HashSet<_> = listed.iter().map(|file| (file.kind, file.hash)).collect();
        let mut unlisted = vec![];
        for (kind, hash) in self.expected() {
            if hashes.contains(&(kind, hash)) || !wanted(kind, &hash) {
                continue;
            }
            if !folders.add_unchecked((kind, hash), &storage.relative_path(self.id, kind, &hash)) {
                unlisted.push(StoredFile { kind, hash, bytes: None });
            }
        }
        let listed = listed.into_iter().filter(|file| wanted(file.kind, &file.hash)).collect();
        FilesToCheck { unlisted, listed }
    }

    /// Add a file that failed, unless it's in a folder that is reported as a
    /// whole because it can't be read either.
    pub(super) fn add_failure(&mut self, kind: StoredFileKind, hash: ContentHash, failure: Failure, path: &str) {
        if matches!(failure, Failure::Unreadable(_)) && self.folders.add_failed((kind, hash), path) {
            return;
        }
        self.outcome.failures.push(FailedFile { kind, hash, failure });
    }

    /// The account's files that failed in the same way, if it's most of them.
    pub(super) fn mass_failures(&self, was_stopped: bool) -> Vec<MassFailure> {
        let all = self.files.counts().plus(self.folders.unchecked());
        let read = if was_stopped { self.opened() } else { all };
        find_mass_failures(&self.outcome.failures, self.password, read, all)
    }

    /// Take out the failures to look at again: the server may have replaced the
    /// file meanwhile.
    ///
    /// Not those that can't be decrypted like most files. They won't be listed,
    /// and reading them again could take as long as the whole check.
    pub(super) fn take_unsure(&mut self, mass_failures: &[MassFailure]) -> Vec<FailedFile> {
        let undecryptable = |line: &&MassFailure| line.cause == MassFailureCause::Undecryptable;
        let lines: Vec<_> = mass_failures.iter().filter(undecryptable).collect();
        let last_look = &self.outcome.last_look;
        let is_unsure = |file: &mut FailedFile| !last_look.contains_key(&(file.kind, file.hash)) && !lines.iter().any(|line| line.covers(file));
        self.outcome.failures.extract_if(.., is_unsure).collect()
    }

    /// The files that were checked and were neither missing nor unreadable.
    fn opened(&self) -> FileCounts {
        let mut not_opened = self.folders.failed();
        for file in self.outcome.failures.iter().filter(|file| file.failure != Failure::Damaged) {
            not_opened.add(file.kind);
        }
        self.outcome.checked.minus(not_opened)
    }

    pub(super) fn folder_problems(&self) -> Vec<FolderProblem> {
        let problem = |(path, contents): (&String, &Contents)| {
            let failed = contents.failed.iter().filter(|(kind, hash)| self.expects(*kind, hash)).count();
            FolderProblem {
                path: path.clone(),
                reason: contents.reason.clone(),
                expected_files: (contents.unchecked.len() + failed) as u64,
            }
        };
        self.folders.0.iter().map(problem).collect()
    }
}

/// Folders that can't be read, by path.
#[derive(Default)]
pub(super) struct UnreadableFolders(BTreeMap<String, Contents>);

struct Contents {
    reason: String,
    /// Expected files that weren't found, so they are in no other count.
    unchecked: HashSet<FileId>,
    /// Files that were found and checked, but couldn't be read.
    failed: HashSet<FileId>,
}

impl UnreadableFolders {
    fn new(folders: Vec<UnreadableFolder>) -> Self {
        let contents = |reason| Contents {
            reason,
            unchecked: HashSet::new(),
            failed: HashSet::new(),
        };
        Self(folders.into_iter().map(|folder| (folder.path, contents(folder.reason))).collect())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The innermost of the folders that `path` is in.
    fn holding(&self, path: &str) -> Option<&str> {
        let mut rest = path;
        while let Some((parent, _)) = rest.rsplit_once('/') {
            if let Some((folder, _)) = self.0.get_key_value(parent) {
                return Some(folder);
            }
            rest = parent;
        }
        None
    }

    fn contents_around(&mut self, path: &str) -> Option<&mut Contents> {
        let folder = self.holding(path)?.to_owned();
        self.0.get_mut(&folder)
    }

    /// Add an expected file that wasn't found to the folder that it's in.
    /// Returns `false` if it's in none of them.
    fn add_unchecked(&mut self, file: FileId, path: &str) -> bool {
        let contents = self.contents_around(path);
        contents.map(|contents| contents.unchecked.insert(file)).is_some()
    }

    /// Take out a file that was checked after all. Returns whether it was
    /// there.
    pub(super) fn take_unchecked(&mut self, file: FileId, path: &str) -> bool {
        self.contents_around(path).is_some_and(|contents| contents.unchecked.remove(&file))
    }

    /// Add a file that couldn't be read to the folder that it's in. Returns
    /// `false` if it's in none of them.
    fn add_failed(&mut self, file: FileId, path: &str) -> bool {
        let Some(contents) = self.contents_around(path) else {
            return false;
        };
        if !contents.unchecked.contains(&file) {
            contents.failed.insert(file);
        }
        true
    }

    /// Whether `path` is one of the folders, in one, or around one.
    fn overlaps(&self, path: &str) -> bool {
        let around = |folder: &str| folder.strip_prefix(path).is_some_and(|rest| rest.starts_with('/'));
        self.0.contains_key(path) || self.holding(path).is_some() || self.0.keys().any(|folder| around(folder))
    }

    fn unchecked(&self) -> FileCounts {
        count(self.0.values().flat_map(|contents| &contents.unchecked))
    }

    fn failed(&self) -> FileCounts {
        count(self.0.values().flat_map(|contents| &contents.failed))
    }
}

fn count<'a>(files: impl Iterator<Item = &'a FileId>) -> FileCounts {
    let mut counts = FileCounts::default();
    for (kind, _) in files {
        counts.add(*kind);
    }
    counts
}

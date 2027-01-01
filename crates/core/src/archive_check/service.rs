use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, HashMap},
    mem,
    sync::Arc,
};

use crate::{
    Error,
    account::AccountId,
    archive_check::{
        AccountReport, AttachmentUse, CheckControl, CheckProgress, CheckReport, Failure, FileProblem, Lookup, MassFailure, ProblemFile, SavedPassword,
        account::{AccountCheck, Outcome},
        patience::Patience,
        rules::{FailedFile, KINDS},
    },
    crypto::CipherService,
    jobs::JobId,
    message::SENTINEL_FROM,
    repository::RepositoryService,
    storage::{ExpectedAccount, ExpectedAccounts, FileCheck, HashPosition, MessageDetails, StorageCheckService, StoredFile, StoredFileKind},
    types::ContentHash,
    with_read_only_transaction,
};

/// How many entries to read from the database at a time.
const PAGE_SIZE: u32 = 1000;

/// Finds damaged, missing and unreadable files of the current accounts.
#[async_trait::async_trait]
pub trait ArchiveCheckService: Send + Sync {
    /// Read every file, one at a time. Changes nothing. Can run beside a
    /// server.
    ///
    /// Nothing was checked after [`Error::WrongEncryptionSecret`],
    /// [`Error::EncryptionSecretUntested`] and [`Error::NoAccountsToCheck`].
    /// It's [`Error::StorageLost`] if storage disappears meanwhile, or all of
    /// its files would look missing.
    ///
    /// A database error ends the check only before files are read. Afterwards,
    /// the report tells what couldn't be looked up: see [`Lookup::Failed`] and
    /// [`AccountReport::may_be_deleted`].
    async fn check(&self, control: &CheckControl) -> Result<CheckReport, Error>;
}

/// Build the service from only what it needs. It isn't part of `CoreServices`,
/// because building those opens the search index, which a running server is
/// using.
///
/// `cipher_service` must have the same secret as that of
/// `storage_check_service`.
#[must_use]
pub fn create_archive_check_service(
    repository_service: Arc<RepositoryService>,
    storage_check_service: Arc<dyn StorageCheckService>,
    cipher_service: Arc<dyn CipherService>,
) -> Arc<dyn ArchiveCheckService> {
    Arc::new(ArchiveCheckServiceImpl {
        repository_service,
        storage_check_service,
        cipher_service,
    })
}

struct ArchiveCheckServiceImpl {
    repository_service: Arc<RepositoryService>,
    storage_check_service: Arc<dyn StorageCheckService>,
    cipher_service: Arc<dyn CipherService>,
}

type Accounts = BTreeMap<AccountId, AccountCheck>;

/// Apart, because one table may be damaged and the other not.
#[derive(Default)]
struct LookupPatience {
    messages: Patience,
    attachments: Patience,
}

/// The state of one check.
struct Run<'a> {
    control: &'a CheckControl,
    progress: CheckProgress,
    /// Whether anything was left out because of a stop.
    stopped: bool,
}

impl Run<'_> {
    /// Ask this only if there is more to do.
    fn must_stop(&mut self) -> bool {
        self.stopped |= self.control.is_stopped();
        self.stopped
    }

    fn count_checked(&mut self, file: &StoredFile, outcome: &mut Outcome) {
        outcome.checked.add_file(file);
        self.progress.checked.add_file(file);
        self.publish();
    }

    fn publish(&self) {
        self.control.set_progress(self.progress);
    }
}

#[async_trait::async_trait]
impl ArchiveCheckService for ArchiveCheckServiceImpl {
    async fn check(&self, control: &CheckControl) -> Result<CheckReport, Error> {
        let known = self.list_accounts().await?;
        let passwords = self.test_secret(&known)?;

        let mut run = Run {
            control,
            progress: CheckProgress::default(),
            stopped: false,
        };
        let unreadable_accounts = known.unreadable;
        let with_passwords = known.accounts.into_iter().zip(passwords);
        let mut accounts: Accounts = with_passwords
            .map(|(account, password)| (account.id, AccountCheck::new(account, password)))
            .collect();

        // The database first: a file is always stored before the database
        // expects it, so mail that arrives meanwhile can't look missing.
        let unreadable_rows = self.read_expected(&mut accounts, &mut run).await?;
        let unknown_folders = self.list_files(&mut accounts, &mut run).await?;

        // Looking for missing files is quick, so they are found even if the
        // check is stopped early.
        for account in accounts.values_mut() {
            self.check_files(account.id, &account.files.unlisted, &mut account.outcome, &mut run).await?;
        }
        for account in accounts.values_mut() {
            self.check_files(account.id, &account.files.listed, &mut account.outcome, &mut run).await?;
        }
        for account in accounts.values_mut() {
            self.look_again_at_folders(account, &mut run).await?;
        }
        // Only then, because those folders can take hours.
        for account in accounts.values_mut() {
            self.look_again_at_files(account, run.stopped).await?;
        }

        // From here on, a database error must not lose what was found.
        let mut patience = LookupPatience::default();
        let mut reports = BTreeMap::new();
        for (account_id, account) in accounts {
            let report = self.describe(account, &mut patience, &mut run).await?;
            if report.problem_count() > 0 {
                reports.insert(account_id, report);
            }
        }
        // Last of all: the files of a deleted account go after its row, so what
        // was missing while the row was still there is missing indeed.
        self.drop_deleted_accounts(&mut reports).await;

        Ok(CheckReport {
            progress: run.progress,
            stopped: run.stopped,
            accounts: reports.into_values().collect(),
            unreadable_accounts,
            unreadable_rows,
            unknown_folders,
        })
    }
}

impl ArchiveCheckServiceImpl {
    async fn list_accounts(&self) -> Result<ExpectedAccounts, Error> {
        with_read_only_transaction!(self, expected_file_repository, |tx| expected_file_repository.list_accounts(tx).await)
    }

    /// The saved passwords are encrypted with the same key as the files. One
    /// that opens is enough, because others may be damaged or older. Returns
    /// the result for each account, in their order.
    fn test_secret(&self, known: &ExpectedAccounts) -> Result<Vec<SavedPassword>, Error> {
        if known.accounts.is_empty() && known.unreadable == 0 {
            return Err(Error::NoAccountsToCheck);
        }
        let test = |account: &ExpectedAccount| match &account.credentials {
            None => SavedPassword::Unreadable,
            Some(password) if self.cipher_service.decrypt(account.id, password).is_ok() => SavedPassword::Opened,
            Some(_) => SavedPassword::NotOpened,
        };
        let results: Vec<_> = known.accounts.iter().map(test).collect();
        if results.contains(&SavedPassword::Opened) {
            Ok(results)
        } else if results.contains(&SavedPassword::NotOpened) {
            Err(Error::WrongEncryptionSecret)
        } else {
            Err(Error::EncryptionSecretUntested)
        }
    }

    /// Read which files each account should have. Returns the number of entries
    /// that can't be read and don't tell their account.
    async fn read_expected(&self, accounts: &mut Accounts, run: &mut Run<'_>) -> Result<u64, Error> {
        for account in accounts.values_mut() {
            for kind in KINDS {
                self.read_recorded(account, kind, run).await?;
            }
        }

        let mut unassigned = 0;
        let mut after = None;
        while !run.must_stop() {
            let page = with_read_only_transaction!(self, expected_file_repository, |tx| {
                expected_file_repository.list_queued(tx, after, PAGE_SIZE).await
            })?;
            // Jobs outlive their account, so it may not be there.
            for message in page.messages {
                if let Some(account) = accounts.get_mut(&message.account_id)
                    && !account.recorded.contains(&(StoredFileKind::Message, message.hash))
                {
                    account.queued.entry(message.hash).or_default().push(message.job_id);
                }
            }
            for account_id in page.unreadable {
                match account_id {
                    Some(account_id) => {
                        if let Some(account) = accounts.get_mut(&account_id) {
                            account.unreadable_rows += 1;
                        }
                    }
                    None => unassigned += 1,
                }
            }
            after = page.next;
            if after.is_none() {
                break;
            }
        }
        Ok(unassigned)
    }

    async fn read_recorded(&self, account: &mut AccountCheck, kind: StoredFileKind, run: &mut Run<'_>) -> Result<(), Error> {
        let account_id = account.id;
        let mut position = HashPosition::default();
        while !run.must_stop() {
            let page = with_read_only_transaction!(self, expected_file_repository, |tx| {
                expected_file_repository.list_hashes(tx, account_id, kind, position, PAGE_SIZE).await
            })?;
            account.recorded.extend(page.hashes.into_iter().map(|hash| (kind, hash)));
            account.unreadable_rows += page.unreadable;
            match page.next {
                Some(next) => position = next,
                None => break,
            }
        }
        Ok(())
    }

    /// Find the files of each account, and remove accounts that were deleted
    /// meanwhile. Returns the number of folders of all other accounts.
    async fn list_files(&self, accounts: &mut Accounts, run: &mut Run<'_>) -> Result<u64, Error> {
        let folders = self.storage_check_service.accounts().await?;
        // Read again, because an account may have been added since. It is saved
        // before its first mail is stored, so it's in the database by now.
        let current: BTreeSet<AccountId> = self.list_accounts().await?.accounts.iter().map(|account| account.id).collect();
        accounts.retain(|account_id, _| current.contains(account_id));

        for account in accounts.values_mut() {
            if run.must_stop() {
                break;
            }
            let found = self.storage_check_service.files(account.id).await?;
            account.set_found(found, &*self.storage_check_service);
            run.progress.total = run.progress.total.plus(account.files.counts());
        }
        run.publish();
        Ok(folders.difference(&current).count() as u64)
    }

    async fn check_files(&self, account_id: AccountId, files: &[StoredFile], outcome: &mut Outcome, run: &mut Run<'_>) -> Result<(), Error> {
        for (index, file) in files.iter().enumerate() {
            if run.must_stop() {
                outcome.left_out.extend(files[index..].iter().map(|file| ((file.kind, file.hash), *file)));
                break;
            }
            let check = self.storage_check_service.check(account_id, file.kind, &file.hash).await?;
            if let Some(failure) = Failure::of(check) {
                outcome.failures.push(FailedFile {
                    kind: file.kind,
                    hash: file.hash,
                    failure,
                });
            }
            run.count_checked(file, outcome);
        }
        Ok(())
    }

    /// Check the files in folders that couldn't be read before, but can now.
    async fn look_again_at_folders(&self, account: &mut AccountCheck, run: &mut Run<'_>) -> Result<(), Error> {
        if account.folders.is_empty() {
            return Ok(());
        }
        let found = self.storage_check_service.files(account.id).await?;
        let mut files = account.set_found_again(found, &*self.storage_check_service);
        run.progress.total = run.progress.total.plus(files.counts());
        run.publish();
        for files in [&files.unlisted, &files.listed] {
            self.check_files(account.id, files, &mut account.outcome, run).await?;
        }
        account.files.unlisted.append(&mut files.unlisted);
        account.files.listed.append(&mut files.listed);
        Ok(())
    }

    /// Look again at the files that failed, and drop those that the server has
    /// replaced meanwhile. Not ended by a stop, so that none of them is
    /// reported. Returns what most of the files are.
    ///
    /// Files that can't be decrypted like most are left alone. If the second
    /// look at the others shows that it isn't most of them, those follow.
    async fn look_again_at_files(&self, account: &mut AccountCheck, was_stopped: bool) -> Result<Vec<MassFailure>, Error> {
        loop {
            let mass_failures = account.mass_failures(was_stopped);
            let unsure = account.take_unsure(&mass_failures);
            if unsure.is_empty() {
                return Ok(mass_failures);
            }
            for FailedFile { kind, hash, .. } in unsure {
                let check = self.storage_check_service.check(account.id, kind, &hash).await?;
                account.outcome.last_look.insert((kind, hash), check.clone());
                if let Some(failure) = Failure::of(check) {
                    let path = self.storage_check_service.relative_path(account.id, kind, &hash);
                    account.add_failure(kind, hash, failure, &path);
                }
            }
        }
    }

    /// Add what the database knows about the files that failed.
    async fn describe(&self, mut account: AccountCheck, patience: &mut LookupPatience, run: &mut Run<'_>) -> Result<AccountReport, Error> {
        let messages = account.outcome.failures.iter().filter(|file| file.kind == StoredFileKind::Message);
        let message_files: HashMap<ContentHash, FileCheck> = messages.map(|file| (file.hash, file.failure.clone().into())).collect();

        // Attachments first, because that can find more damaged messages, and
        // those can change what most of the files are.
        let mut attachments = HashMap::new();
        let mass_failures = loop {
            let mass_failures = self.look_again_at_files(&mut account, run.stopped).await?;
            let listed = account.outcome.failures.iter().filter(|file| !is_covered(file, &mass_failures));
            let new = listed.filter(|file| file.kind == StoredFileKind::Attachment && !attachments.contains_key(&file.hash));
            let new: Vec<ContentHash> = new.map(|file| file.hash).collect();
            if new.is_empty() {
                break mass_failures;
            }
            for hash in new {
                let found = self.find_attachment(&mut account, hash, &message_files, &mut patience.attachments, run).await?;
                attachments.insert(hash, found);
            }
        };

        // Some messages may have been looked at again since.
        for attachment in attachments.values_mut() {
            if let Lookup::Found(AttachmentUse { details, message_file }) = attachment
                && let Some(hash) = details.message_hash
                && let Some(check) = account.outcome.last_look.get(&(StoredFileKind::Message, hash))
            {
                *message_file = Some(check.clone());
            }
        }

        let mut files = vec![];
        for file in mem::take(&mut account.outcome.failures) {
            if is_covered(&file, &mass_failures) {
                continue;
            }
            let known = match file.kind {
                StoredFileKind::Message => {
                    let job_ids = account.queued.get(&file.hash).map_or(&[][..], Vec::as_slice);
                    ProblemFile::Message(self.find_message(account.id, file.hash, job_ids, &mut patience.messages).await)
                }
                StoredFileKind::Attachment => ProblemFile::Attachment(attachments.remove(&file.hash).unwrap_or(Lookup::Failed)),
            };
            // The database no longer expects it. Without an answer, it stays.
            //
            // For a message that was never processed, this relies on its jobs
            // not being deleted while the account exists. Nothing calls
            // `delete_old_jobs` today. If something did, a missing message
            // could be dropped here.
            if file.failure == Failure::Missing && matches!(known, ProblemFile::Message(Lookup::NotFound) | ProblemFile::Attachment(Lookup::NotFound)) {
                continue;
            }
            files.push(FileProblem {
                path: self.storage_check_service.relative_path(account.id, file.kind, &file.hash),
                failure: file.failure,
                file: known,
            });
        }
        files.sort_by_cached_key(sort_key);

        Ok(AccountReport {
            folders: account.folder_problems(),
            token: account.token,
            display_name: account.display_name,
            email_address: account.email_address,
            may_be_deleted: false,
            password: account.password,
            mass_failures,
            files,
            unreadable_rows: account.unreadable_rows,
        })
    }

    async fn find_message(&self, account_id: AccountId, hash: ContentHash, job_ids: &[JobId], patience: &mut Patience) -> Lookup<MessageDetails> {
        let question = || async {
            let job_ids = job_ids.to_vec();
            with_read_only_transaction!(self, expected_file_repository, |tx| {
                expected_file_repository.find_message(tx, account_id, &hash, &job_ids).await
            })
        };
        match patience.ask(question).await {
            Some(Some(details)) => Lookup::Found(without_placeholder(details)),
            Some(None) => Lookup::NotFound,
            None => Lookup::Failed,
        }
    }

    /// `message_files` are the messages that had failed already. Fails
    /// only if storage does.
    async fn find_attachment(
        &self,
        account: &mut AccountCheck,
        hash: ContentHash,
        message_files: &HashMap<ContentHash, FileCheck>,
        patience: &mut Patience,
        run: &mut Run<'_>,
    ) -> Result<Lookup<AttachmentUse>, Error> {
        let account_id = account.id;
        let question = || async {
            with_read_only_transaction!(self, expected_file_repository, |tx| {
                expected_file_repository.find_attachment(tx, account_id, &hash).await
            })
        };
        let mut details = match patience.ask(question).await {
            Some(Some(details)) => details,
            Some(None) => return Ok(Lookup::NotFound),
            None => return Ok(Lookup::Failed),
        };
        details.message = without_placeholder(details.message);
        let message_file = match details.message_hash {
            Some(message) => Some(self.message_file(account, message, message_files, run).await?),
            None => None,
        };
        Ok(Lookup::Found(AttachmentUse { details, message_file }))
    }

    /// The state of a message's own file. If that wasn't checked before, after
    /// a stop or in a folder that couldn't be read, it now counts as checked,
    /// and is added to the failures if it's one.
    async fn message_file(
        &self,
        account: &mut AccountCheck,
        hash: ContentHash,
        failed: &HashMap<ContentHash, FileCheck>,
        run: &mut Run<'_>,
    ) -> Result<FileCheck, Error> {
        let kind = StoredFileKind::Message;
        if let Some(check) = account.outcome.last_look.get(&(kind, hash)).or_else(|| failed.get(&hash)) {
            return Ok(check.clone());
        }
        let check = self.storage_check_service.check(account.id, kind, &hash).await?;
        account.outcome.last_look.insert((kind, hash), check.clone());

        let path = self.storage_check_service.relative_path(account.id, kind, &hash);
        if let Some(file) = account.outcome.left_out.remove(&(kind, hash)) {
            run.count_checked(&file, &mut account.outcome);
        } else if !matches!(check, FileCheck::Unreadable(_)) && account.folders.take_unchecked((kind, hash), &path) {
            let file = StoredFile { kind, hash, bytes: None };
            account.files.unlisted.push(file);
            run.progress.total.add_file(&file);
            run.count_checked(&file, &mut account.outcome);
        }
        if let Some(failure) = Failure::of(check.clone()) {
            account.add_failure(kind, hash, failure, &path);
        }
        Ok(check)
    }

    /// Accounts for which there is no answer stay, and are marked.
    async fn drop_deleted_accounts(&self, reports: &mut BTreeMap<AccountId, AccountReport>) {
        let mut patience = Patience::default();
        let mut deleted = vec![];
        for (&account_id, report) in reports.iter_mut() {
            let question = || async { with_read_only_transaction!(self, account_repository, |tx| account_repository.exists(tx, account_id).await) };
            match patience.ask(question).await {
                Some(true) => {}
                Some(false) => deleted.push(account_id),
                None => report.may_be_deleted = true,
            }
        }
        for account_id in deleted {
            reports.remove(&account_id);
        }
    }
}

fn is_covered(file: &FailedFile, mass_failures: &[MassFailure]) -> bool {
    mass_failures.iter().any(|mass_failure| mass_failure.covers(file))
}

/// Mail without a sender is recorded with one that means nothing to a person.
fn without_placeholder(mut message: MessageDetails) -> MessageDetails {
    message.sender = message.sender.filter(|sender| sender != SENTINEL_FROM);
    message
}

/// The order described at [`AccountReport::files`]. The path only keeps it the
/// same each time.
fn sort_key(problem: &FileProblem) -> impl Ord + use<> {
    let failure = match problem.failure {
        Failure::Damaged => 0,
        Failure::Missing => 1,
        Failure::Unreadable(_) => 2,
    };
    let (is_attachment, message) = match &problem.file {
        ProblemFile::Message(message) => (false, message.found()),
        ProblemFile::Attachment(attachment) => (true, attachment.found().map(|attachment| &attachment.details.message)),
    };
    let received = message.and_then(|message| message.received);
    (is_attachment, failure, Reverse(received), problem.path.clone())
}

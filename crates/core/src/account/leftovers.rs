//! Mail left in storage by deleted accounts: which accounts were deleted, and
//! which of them may have their mail deleted.
//!
//! An account that is missing from the database isn't enough: the database may
//! be an older copy, or the wrong one. Every message stored also gets a
//! `parse_message` job, and those outlive the account. So an account counts as
//! deleted only if it's missing and such a job names it. Any other account
//! that is missing is unrecognized, and its mail is never deleted.
//!
//! Nothing here can delete mail. It is left to the `cleanup_account` job, which
//! checks again that the account is gone.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;

use crate::{
    Error, LeftoverRefusal,
    account::{AccountId, AccountRepository, AccountToken, CleanupAccountJob},
    ingest::ParseMessageJob,
    jobs::{Enqueueable, JobId, JobRecord, JobRepository, JobRepositoryExt, JobStatus},
    repository::{RepositoryService, Transaction},
    storage::{AccountFiles, StorageScan, StorageScanService, UnexpectedItem},
    with_read_only_transaction, with_transaction,
};

/// How many jobs to read at a time.
const PAGE_SIZE: u32 = 1000;

/// Finds mail left behind by deleted accounts and queues its deletion.
#[async_trait::async_trait]
pub trait LeftoverService: Send + Sync {
    /// Compare storage with the database. Changes nothing.
    async fn list(&self) -> Result<Leftovers, Error>;

    /// Queue one cleanup for each account in `selection`, or none at all if any
    /// of them may no longer be deleted, which is an
    /// [`Error::LeftoverRefusal`].
    ///
    /// Nothing was queued after any error but [`Error::OutcomeUnknown`].
    async fn queue_cleanup(&self, selection: LeftoverSelection) -> Result<(), Error>;
}

/// Build the service from only what it needs. It isn't part of `CoreServices`,
/// because building those opens the search index, which a running server is
/// using.
#[must_use]
pub fn create_leftover_service(repository_service: Arc<RepositoryService>, storage_scan_service: Arc<dyn StorageScanService>) -> Arc<dyn LeftoverService> {
    Arc::new(LeftoverServiceImpl {
        repository_service,
        storage_scan_service,
    })
}

/// How the cleanup of a deleted account went.
///
/// The errors aren't safe to print as they are: they can hold line breaks and
/// control characters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CleanupStatus {
    Never,
    /// Also when it waits for its second pass.
    Waiting {
        /// Set if it failed and waits to be tried again.
        last_error: Option<String>,
    },
    Running,
    Failed {
        at: DateTime<Utc>,
        error: Option<String>,
    },
    Finished {
        at: DateTime<Utc>,
    },
}

impl CleanupStatus {
    fn ended_since(&self, time: DateTime<Utc>) -> bool {
        match self {
            Self::Failed { at, .. } | Self::Finished { at } => *at >= time,
            Self::Never | Self::Waiting { .. } | Self::Running => false,
        }
    }
}

/// A deleted account that still has files in storage.
///
/// The fields are private so that one can only come from
/// [`LeftoverService::list`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedAccount {
    account_id: AccountId,
    files: AccountFiles,
    last_cleanup: CleanupStatus,
    /// The `parse_message` job that shows the account was in the database.
    proof: JobId,
}

impl DeletedAccount {
    #[must_use]
    pub fn account_id(&self) -> AccountId {
        self.account_id
    }

    #[must_use]
    pub fn files(&self) -> &AccountFiles {
        &self.files
    }

    #[must_use]
    pub fn last_cleanup(&self) -> &CleanupStatus {
        &self.last_cleanup
    }
}

/// What [`LeftoverService::list`] found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leftovers {
    deleted: Vec<DeletedAccount>,
    unrecognized: BTreeMap<AccountId, AccountFiles>,
    unexpected: Vec<UnexpectedItem>,
    /// Links and files in the place of an account's folder, except for accounts
    /// that still exist.
    not_folders: BTreeMap<AccountId, String>,
    database_has_accounts: bool,
    storage_has_accounts: bool,
}

impl Leftovers {
    /// Deleted accounts that still have files, by ascending ID.
    #[must_use]
    pub fn deleted(&self) -> &[DeletedAccount] {
        &self.deleted
    }

    /// Accounts with files that this database has no record of.
    #[must_use]
    pub fn unrecognized(&self) -> &BTreeMap<AccountId, AccountFiles> {
        &self.unrecognized
    }

    /// Items in storage that aren't account folders.
    #[must_use]
    pub fn unexpected(&self) -> &[UnexpectedItem] {
        &self.unexpected
    }

    /// Whether storage has no account folders although the database has
    /// accounts, as when it isn't mounted.
    #[must_use]
    pub fn storage_looks_unmounted(&self) -> bool {
        self.database_has_accounts && !self.storage_has_accounts
    }

    /// Without any, it may be new or incomplete, and nothing can be deleted.
    #[must_use]
    pub fn database_has_accounts(&self) -> bool {
        self.database_has_accounts
    }

    /// Choose the accounts whose mail to delete. An ID given twice counts once.
    /// Without any ID the selection is empty, and queuing it does nothing.
    ///
    /// Fails with the first reason found if any of them may not be deleted.
    pub fn select(&self, account_ids: &[AccountId]) -> Result<LeftoverSelection, LeftoverRefusal> {
        if !self.database_has_accounts {
            return Err(LeftoverRefusal::NoAccounts);
        }
        let mut accounts: Vec<DeletedAccount> = Vec::new();
        for &account_id in account_ids {
            if !accounts.iter().any(|account| account.account_id == account_id) {
                accounts.push(self.deletable(account_id)?.clone());
            }
        }
        Ok(LeftoverSelection { accounts })
    }

    fn deletable(&self, account_id: AccountId) -> Result<&DeletedAccount, LeftoverRefusal> {
        let token = AccountToken::new(account_id);
        if self.unrecognized.contains_key(&account_id) {
            return Err(LeftoverRefusal::Unrecognized(token));
        }
        if let Some(item) = self.not_folders.get(&account_id) {
            return Err(LeftoverRefusal::NotAFolder {
                account: token,
                item: item.clone(),
            });
        }
        // An account that still exists isn't in any of the lists.
        let account = self.deleted.iter().find(|account| account.account_id == account_id);
        let account = account.ok_or(LeftoverRefusal::NoLeftoverMail(token))?;
        match account.last_cleanup {
            CleanupStatus::Waiting { .. } | CleanupStatus::Running => Err(LeftoverRefusal::CleanupWaiting(token)),
            CleanupStatus::Never | CleanupStatus::Failed { .. } | CleanupStatus::Finished { .. } => Ok(account),
        }
    }
}

/// Deleted accounts chosen with [`Leftovers::select`], the only way to make
/// one. Show these to the person confirming, then pass this on to
/// [`LeftoverService::queue_cleanup`]: exactly what was shown gets queued.
#[derive(Debug, PartialEq, Eq)]
pub struct LeftoverSelection {
    accounts: Vec<DeletedAccount>,
}

impl LeftoverSelection {
    /// The accounts in the order they were named.
    #[must_use]
    pub fn accounts(&self) -> &[DeletedAccount] {
        &self.accounts
    }
}

struct LeftoverServiceImpl {
    repository_service: Arc<RepositoryService>,
    storage_scan_service: Arc<dyn StorageScanService>,
}

impl LeftoverServiceImpl {
    /// Compare storage with the database once.
    async fn compare(&self) -> Result<Leftovers, Error> {
        // Storage first: an account is saved before its first mail is stored.
        // So one that is added meanwhile is in the database if it's in the
        // scan, and isn't taken for deleted.
        let scan = self.storage_scan_service.scan().await?;
        with_read_only_transaction!(self, account_repository, job_repository, |tx| {
            sort_accounts(scan, tx, &*account_repository, &*job_repository).await
        })
    }
}

#[async_trait::async_trait]
impl LeftoverService for LeftoverServiceImpl {
    async fn list(&self) -> Result<Leftovers, Error> {
        let started = Utc::now();
        let found = self.compare().await?;
        // A cleanup that ended during the scan may have removed files that were
        // counted, and would be shown as having left them. Only once more:
        // should it happen again, the counts are a few seconds old at worst.
        if found.deleted.iter().any(|account| account.last_cleanup.ended_since(started)) {
            return self.compare().await;
        }
        Ok(found)
    }

    async fn queue_cleanup(&self, selection: LeftoverSelection) -> Result<(), Error> {
        // The server's writes wait while this transaction is open, so it reads
        // only the few jobs it needs.
        let committing = Arc::new(AtomicBool::new(false));
        let is_ready = committing.clone();
        let result = with_transaction!(self, account_repository, job_repository, |tx| {
            let current = account_repository.list_all_ids(tx).await?;
            if current.is_empty() {
                return Err(LeftoverRefusal::NoAccounts.into());
            }
            let mut being_cleaned = BTreeSet::new();
            for job in job_repository.list_unfinished_by_type(tx, CleanupAccountJob::JOB_TYPE).await? {
                being_cleaned.insert(decode::<CleanupAccountJob>(&job)?.account_id);
            }

            for account in &selection.accounts {
                let token = AccountToken::new(account.account_id);
                if current.contains(&account.account_id) {
                    return Err(LeftoverRefusal::NoLeftoverMail(token).into());
                }
                if being_cleaned.contains(&account.account_id) {
                    return Err(LeftoverRefusal::CleanupWaiting(token).into());
                }
                if !still_proven(tx, &*job_repository, account).await? {
                    return Err(LeftoverRefusal::Unrecognized(token).into());
                }
            }

            // One job each, unlike when an account is deleted: a second pass
            // is for syncs that are still writing, and these have none.
            for account in &selection.accounts {
                let job = CleanupAccountJob {
                    account_id: account.account_id,
                };
                job_repository.enqueue(tx, &job).await?;
            }
            // From here on only the commit is left to fail.
            is_ready.store(true, Ordering::Relaxed);
            Ok(())
        });
        result.map_err(|e| {
            if committing.load(Ordering::Relaxed) {
                Error::OutcomeUnknown(Box::new(e))
            } else {
                e
            }
        })
    }
}

/// Sort the accounts found in storage by what the database knows of them.
async fn sort_accounts(
    scan: StorageScan,
    transaction: &dyn Transaction,
    account_repository: &dyn AccountRepository,
    job_repository: &dyn JobRepository,
) -> Result<Leftovers, Error> {
    let current: BTreeSet<AccountId> = account_repository.list_all_ids(transaction).await?.into_iter().collect();
    let storage_has_accounts = !scan.accounts.is_empty();

    let mut missing = scan.accounts;
    missing.retain(|account_id, _| !current.contains(account_id));
    let proofs = find_proofs(transaction, job_repository, missing.keys().copied().collect()).await?;
    let mut cleanups = read_cleanups(transaction, job_repository, &proofs).await?;

    let mut deleted = Vec::new();
    let mut unrecognized = BTreeMap::new();
    for (account_id, files) in missing {
        match proofs.get(&account_id) {
            Some(&proof) => deleted.push(DeletedAccount {
                account_id,
                files,
                last_cleanup: cleanup_status(cleanups.remove(&account_id).unwrap_or_default()),
                proof,
            }),
            None => {
                unrecognized.insert(account_id, files);
            }
        }
    }

    let mut not_folders = BTreeMap::new();
    for item in &scan.unexpected {
        if let Some(account_id) = item.account_id
            && !current.contains(&account_id)
        {
            not_folders.entry(account_id).or_insert_with(|| item.name.clone());
        }
    }

    Ok(Leftovers {
        deleted,
        unrecognized,
        unexpected: scan.unexpected,
        not_folders,
        database_has_accounts: !current.is_empty(),
        storage_has_accounts,
    })
}

/// Find a `parse_message` job for each account in `wanted`, whatever its
/// status. Accounts without one are missing from the result.
async fn find_proofs(
    transaction: &dyn Transaction,
    job_repository: &dyn JobRepository,
    mut wanted: BTreeSet<AccountId>,
) -> Result<BTreeMap<AccountId, JobId>, Error> {
    let mut proofs = BTreeMap::new();
    let mut after = 0;
    while !wanted.is_empty() {
        let page = job_repository.list_by_type(transaction, ParseMessageJob::JOB_TYPE, after, PAGE_SIZE).await?;
        for job in &page {
            let account_id = decode::<ParseMessageJob>(job)?.account_id;
            if wanted.remove(&account_id) {
                proofs.insert(account_id, job.id);
            }
        }
        match page.last() {
            Some(last) if page.len() == PAGE_SIZE as usize => after = last.id,
            _ => break,
        }
    }
    Ok(proofs)
}

/// Whether a job still shows that the account was in the database. Looks only
/// at the one that did before, because reading them all would take too long
/// here.
async fn still_proven(transaction: &dyn Transaction, job_repository: &dyn JobRepository, account: &DeletedAccount) -> Result<bool, Error> {
    // If that job is gone, this returns the next one, which is proof only if it
    // names the account too.
    let jobs = job_repository
        .list_by_type(transaction, ParseMessageJob::JOB_TYPE, account.proof - 1, 1)
        .await?;
    match jobs.first() {
        Some(job) => Ok(decode::<ParseMessageJob>(job)?.account_id == account.account_id),
        None => Ok(false),
    }
}

/// All cleanup jobs of the accounts in `proofs`.
async fn read_cleanups(
    transaction: &dyn Transaction,
    job_repository: &dyn JobRepository,
    proofs: &BTreeMap<AccountId, JobId>,
) -> Result<BTreeMap<AccountId, Vec<JobRecord>>, Error> {
    let mut cleanups: BTreeMap<AccountId, Vec<JobRecord>> = BTreeMap::new();
    if proofs.is_empty() {
        return Ok(cleanups);
    }
    let mut after = 0;
    loop {
        let page = job_repository.list_by_type(transaction, CleanupAccountJob::JOB_TYPE, after, PAGE_SIZE).await?;
        let is_last = page.len() < PAGE_SIZE as usize;
        for job in page {
            after = job.id;
            let account_id = decode::<CleanupAccountJob>(&job)?.account_id;
            if proofs.contains_key(&account_id) {
                cleanups.entry(account_id).or_default().push(job);
            }
        }
        if is_last {
            return Ok(cleanups);
        }
    }
}

/// What to show for an account with these cleanup jobs. One that is still to
/// come matters more than one that is done: deleting an account queues two, 10
/// minutes apart.
fn cleanup_status(jobs: Vec<JobRecord>) -> CleanupStatus {
    if jobs.iter().any(|job| job.status == JobStatus::Running) {
        return CleanupStatus::Running;
    }
    if jobs.iter().any(|job| job.status == JobStatus::Pending) {
        // A job has an error only once it has failed. If both have one, show
        // that of the last to be tried.
        let failed = jobs.into_iter().filter(|job| job.status == JobStatus::Pending && job.error_message.is_some());
        return CleanupStatus::Waiting {
            last_error: failed.max_by_key(|job| (job.started_at, job.id)).and_then(|job| job.error_message),
        };
    }
    // By time, because retries can make the older job finish last. The worker
    // always sets it.
    let finished_at = |job: &JobRecord| job.completed_at.unwrap_or(job.scheduled_at);
    match jobs.into_iter().max_by_key(|job| (finished_at(job), job.id)) {
        None => CleanupStatus::Never,
        Some(job) if job.status == JobStatus::Failed => CleanupStatus::Failed {
            at: finished_at(&job),
            error: job.error_message,
        },
        Some(job) => CleanupStatus::Finished { at: finished_at(&job) },
    }
}

/// Read a job's payload. One that can't be read is an error, because it may
/// name any account. The cause is left out, because it can quote the payload.
fn decode<P: Enqueueable + DeserializeOwned>(job: &JobRecord) -> Result<P, Error> {
    P::deserialize(&job.payload).map_err(|_| Error::Infrastructure(format!("can't tell which account {} job {} is for", P::JOB_TYPE, job.id)))
}

#[cfg(test)]
mod tests {
    use std::{any::Any, sync::Mutex};

    use super::*;
    use crate::{
        RepositoryError,
        account::{repository::MockAccountRepository, testing::recorded_job},
        jobs::{PRIORITY_USER, repository::MockJobRepository},
        message::MessageFlags,
        repository::{MockRepository, testing::default_repository_service_builder},
        storage::MockStorageScanService,
        types::ContentHash,
    };

    const PARSE: &str = "parse_message";
    const CLEANUP: &str = "cleanup_account";

    /// A database and storage held in memory. Any call that isn't set up in
    /// [`service`] panics.
    #[derive(Default)]
    struct World {
        accounts: Vec<AccountId>,
        /// The accounts when the last transaction began, which is what it sees.
        accounts_seen: Vec<AccountId>,
        /// Job type and job, by ascending ID.
        jobs: Vec<(&'static str, JobRecord)>,
        scan: StorageScan,
        /// Runs at the end of the storage scan.
        after_scan: Option<fn(&mut Self)>,
        /// What fails with an error of the database: "begin" or "commit".
        fails: Option<&'static str>,
        /// Every call made, in order.
        calls: Vec<String>,
    }

    type Shared = Arc<Mutex<World>>;

    impl World {
        fn with_folders(folders: &[AccountId]) -> Self {
            let mut world = Self::default();
            for &id in folders {
                world.scan.accounts.insert(id, files(id));
            }
            world
        }

        fn add_job(&mut self, job_type: &'static str, payload: serde_json::Value, status: JobStatus) -> &mut JobRecord {
            let id = self.jobs.last().map_or(1, |(_, job)| job.id + 1);
            let finished = matches!(status, JobStatus::Completed | JobStatus::Failed);
            let job = JobRecord {
                id,
                payload,
                status,
                scheduled_at: day(1),
                started_at: None,
                completed_at: finished.then(|| day(1)),
                error_message: None,
            };
            self.jobs.push((job_type, job));
            &mut self.jobs.last_mut().unwrap().1
        }

        /// Records that a message was once stored for the account.
        fn stored_mail(&mut self, account_id: AccountId) -> &mut JobRecord {
            self.add_job(PARSE, parse_payload(account_id), JobStatus::Completed)
        }

        fn cleanup(&mut self, account_id: AccountId, status: JobStatus) -> &mut JobRecord {
            self.add_job(CLEANUP, serde_json::json!({ "account_id": account_id }), status)
        }

        /// The accounts of all cleanup jobs.
        fn cleanups(&self) -> Vec<AccountId> {
            let cleanups = self.jobs.iter().filter(|(job_type, _)| *job_type == CLEANUP);
            cleanups.map(|(_, job)| job.payload["account_id"].as_u64().unwrap()).collect()
        }

        fn fail(&self, call: &str) -> Result<(), Error> {
            if self.fails == Some(call) {
                return Err(RepositoryError::Busy("database is locked".into()).into());
            }
            Ok(())
        }

        fn share(self) -> Shared {
            Arc::new(Mutex::new(self))
        }
    }

    fn day(day: u32) -> DateTime<Utc> {
        format!("2026-12-{day:02}T10:00:00Z").parse().unwrap()
    }

    fn files(messages: u64) -> AccountFiles {
        AccountFiles {
            messages,
            ..AccountFiles::default()
        }
    }

    fn parse_payload(account_id: AccountId) -> serde_json::Value {
        serde_json::to_value(ParseMessageJob {
            account_id,
            folder_id: 1,
            uid: 1,
            uidvalidity: 1,
            content_hash: ContentHash::compute(b"mail"),
            internal_date: day(1),
            flags: MessageFlags::default(),
        })
        .unwrap()
    }

    fn token(account_id: AccountId) -> AccountToken {
        AccountToken::new(account_id)
    }

    fn not_a_folder(name: &str, account_id: AccountId) -> UnexpectedItem {
        UnexpectedItem {
            name: name.into(),
            is_link: true,
            account_id: Some(account_id),
        }
    }

    fn begin(world: &Shared, call: &str) -> Box<dyn Transaction> {
        let mut w = world.lock().unwrap();
        w.calls.push(call.into());
        w.accounts_seen = w.accounts.clone();
        Box::new(LoggedTransaction(world.clone()))
    }

    struct LoggedTransaction(Shared);

    #[async_trait::async_trait]
    impl Transaction for LoggedTransaction {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn commit(self: Box<Self>) -> Result<(), Error> {
            let mut world = self.0.lock().unwrap();
            world.calls.push("commit".into());
            world.fail("commit")
        }

        async fn rollback(self: Box<Self>) -> Result<(), Error> {
            self.0.lock().unwrap().calls.push("rollback".into());
            Ok(())
        }
    }

    fn service(world: &Shared) -> Arc<dyn LeftoverService> {
        let mut repository = MockRepository::new();
        let w = world.clone();
        repository.expect_begin().returning(move || {
            let result = w.lock().unwrap().fail("begin");
            let tx = begin(&w, "begin");
            Box::pin(async move { result.map(|()| tx) })
        });
        let w = world.clone();
        repository.expect_begin_read_only().returning(move || {
            let tx = begin(&w, "begin read-only");
            Box::pin(async move { Ok(tx) })
        });

        let mut accounts = MockAccountRepository::new();
        let w = world.clone();
        accounts.expect_list_all_ids().returning(move |_| {
            let mut world = w.lock().unwrap();
            world.calls.push("accounts".into());
            let ids = world.accounts_seen.clone();
            Box::pin(async move { Ok(ids) })
        });

        let mut jobs = MockJobRepository::new();
        let w = world.clone();
        jobs.expect_list_by_type().returning(move |_, job_type, after, limit| {
            let mut world = w.lock().unwrap();
            world.calls.push(format!("{job_type} after {after}, at most {limit}"));
            let found = world.jobs.iter().filter(|(t, job)| *t == job_type && job.id > after);
            let page: Vec<_> = found.take(limit as usize).map(|(_, job)| job.clone()).collect();
            Box::pin(async move { Ok(page) })
        });
        let w = world.clone();
        jobs.expect_list_unfinished_by_type().returning(move |_, job_type| {
            let mut world = w.lock().unwrap();
            world.calls.push(format!("unfinished {job_type}"));
            let unfinished = |job: &JobRecord| matches!(job.status, JobStatus::Pending | JobStatus::Running);
            let found = world.jobs.iter().filter(|(t, job)| *t == job_type && unfinished(job));
            let found: Vec<_> = found.map(|(_, job)| job.clone()).collect();
            Box::pin(async move { Ok(found) })
        });
        let w = world.clone();
        jobs.expect_enqueue_raw().returning(move |_, job_type, payload, priority| {
            assert_eq!((job_type, priority), (CLEANUP, PRIORITY_USER));
            let mut world = w.lock().unwrap();
            world.calls.push(format!("queue {payload}"));
            world.add_job(CLEANUP, payload.clone(), JobStatus::Pending);
            let job = recorded_job(job_type, payload, priority);
            Box::pin(async move { Ok(job) })
        });

        let mut storage = MockStorageScanService::new();
        let w = world.clone();
        storage.expect_scan().returning(move || {
            let mut world = w.lock().unwrap();
            world.calls.push("scan".into());
            let scan = world.scan.clone();
            if let Some(change) = world.after_scan {
                change(&mut world);
            }
            Box::pin(async move { Ok(scan) })
        });

        let repository_service = default_repository_service_builder()
            .repository(Arc::new(repository))
            .account_repository(Arc::new(accounts))
            .job_repository(Arc::new(jobs))
            .build()
            .unwrap();
        create_leftover_service(Arc::new(repository_service), Arc::new(storage))
    }

    async fn list(world: World) -> Leftovers {
        service(&world.share()).list().await.unwrap()
    }

    fn deleted_ids(leftovers: &Leftovers) -> Vec<AccountId> {
        leftovers.deleted().iter().map(DeletedAccount::account_id).collect()
    }

    fn unrecognized_ids(leftovers: &Leftovers) -> Vec<AccountId> {
        leftovers.unrecognized().keys().copied().collect()
    }

    /// Accounts 7 and 8 were deleted; 1 still exists.
    fn two_deleted() -> World {
        let mut world = World::with_folders(&[1, 7, 8]);
        world.accounts = vec![1];
        for id in [1, 7, 8] {
            world.stored_mail(id);
        }
        world
    }

    /// Selects accounts 7 and 8, applies `change`, and queues them.
    async fn queue_after(change: impl FnOnce(&mut World)) -> (Result<(), Error>, Shared) {
        let world = two_deleted().share();
        let service = service(&world);
        let selection = service.list().await.unwrap().select(&[7, 8]).unwrap();
        change(&mut world.lock().unwrap());
        world.lock().unwrap().calls.clear();
        (service.queue_cleanup(selection).await, world)
    }

    async fn assert_refused_when_queuing(change: impl FnOnce(&mut World), expected: LeftoverRefusal) {
        let mut cleanups = vec![];
        let (result, world) = queue_after(|world| {
            change(world);
            cleanups = world.cleanups();
        })
        .await;

        match result {
            Err(Error::LeftoverRefusal(refusal)) => assert_eq!(refusal, expected),
            other => panic!("expected {expected:?}, got {other:?}"),
        }
        let world = world.lock().unwrap();
        assert_eq!(world.cleanups(), cleanups, "nothing may be queued");
        assert_eq!(world.calls.last().unwrap(), "rollback");
    }

    // ─── Listing ─────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn accounts_are_current_deleted_or_unrecognized() {
        // The database lists disabled accounts like any other.
        let mut world = World::with_folders(&[1, 2, 7, 9]);
        world.accounts = vec![1, 2, 3];
        for id in [1, 7, 3] {
            world.stored_mail(id);
        }

        let leftovers = list(world).await;

        assert_eq!(deleted_ids(&leftovers), [7]);
        assert_eq!(*leftovers.deleted()[0].files(), files(7));
        assert_eq!(*leftovers.unrecognized(), BTreeMap::from([(9, files(9))]));
    }

    #[tokio::test]
    async fn a_parse_job_in_any_status_shows_that_the_account_was_deleted() {
        for status in [JobStatus::Pending, JobStatus::Running, JobStatus::Completed, JobStatus::Failed] {
            let mut world = World::with_folders(&[7]);
            world.accounts = vec![1];
            world.stored_mail(7).status = status.clone();
            assert_eq!(deleted_ids(&list(world).await), [7], "{status:?}");
        }
    }

    #[tokio::test]
    async fn only_parse_jobs_show_that_an_account_was_deleted() {
        let mut world = World::with_folders(&[7]);
        world.accounts = vec![1];
        world.cleanup(7, JobStatus::Failed);

        let leftovers = list(world).await;

        assert_eq!(unrecognized_ids(&leftovers), [7]);
        assert_eq!(deleted_ids(&leftovers), [] as [AccountId; 0]);
    }

    #[tokio::test]
    async fn storage_is_read_before_one_look_at_the_database() {
        let world = two_deleted().share();
        service(&world).list().await.unwrap();
        assert_eq!(
            world.lock().unwrap().calls,
            [
                "scan",
                "begin read-only",
                "accounts",
                "parse_message after 0, at most 1000",
                "cleanup_account after 0, at most 1000"
            ]
        );
    }

    #[tokio::test]
    async fn an_account_added_during_the_scan_is_not_listed() {
        let mut world = World::with_folders(&[1, 5]);
        world.accounts = vec![1];
        world.after_scan = Some(|world| {
            world.accounts.push(5);
            world.stored_mail(5);
        });

        let leftovers = list(world).await;

        assert_eq!(deleted_ids(&leftovers), [] as [AccountId; 0]);
        assert_eq!(unrecognized_ids(&leftovers), [] as [AccountId; 0]);
    }

    #[tokio::test]
    async fn jobs_are_not_read_without_leftovers() {
        let mut world = World::with_folders(&[1]);
        world.accounts = vec![1];
        world.stored_mail(1);
        let world = world.share();

        service(&world).list().await.unwrap();

        assert_eq!(world.lock().unwrap().calls, ["scan", "begin read-only", "accounts"]);
    }

    #[tokio::test]
    async fn jobs_are_read_until_every_account_is_recognized() {
        // Two full pages, then one more job.
        for (proof_at, pages) in [(999, 1), (1000, 2), (1999, 2), (2000, 3)] {
            let mut world = World::with_folders(&[7]);
            world.accounts = vec![1];
            for i in 0..2001 {
                world.stored_mail(if i == proof_at { 7 } else { 1 });
            }
            let world = world.share();

            let leftovers = service(&world).list().await.unwrap();

            assert_eq!(deleted_ids(&leftovers), [7]);
            let world = world.lock().unwrap();
            let read = world.calls.iter().filter(|call| call.starts_with(PARSE)).count();
            assert_eq!(read, pages, "proof in job {}", proof_at + 1);
        }
    }

    #[tokio::test]
    async fn an_unrecognized_account_ends_the_search_at_the_last_job() {
        for jobs in [0, 999, 1000, 1001] {
            let mut world = World::with_folders(&[7]);
            world.accounts = vec![1];
            for _ in 0..jobs {
                world.stored_mail(1);
            }
            assert_eq!(unrecognized_ids(&list(world).await), [7], "{jobs} jobs");
        }
    }

    #[tokio::test]
    async fn a_job_that_cannot_be_decoded_is_an_error() {
        let mut only_the_account = parse_payload(7);
        only_the_account.as_object_mut().unwrap().remove("content_hash");
        let mut text_id = parse_payload(7);
        text_id["account_id"] = "7".into();
        for (job_type, payload) in [
            (PARSE, only_the_account),
            (PARSE, text_id),
            (PARSE, serde_json::json!(null)),
            (CLEANUP, serde_json::json!({ "account": 7 })),
        ] {
            let mut world = World::with_folders(&[7]);
            world.accounts = vec![1];
            let id = world.add_job(job_type, payload, JobStatus::Completed).id;
            world.stored_mail(7);

            let error = service(&world.share()).list().await.unwrap_err().to_string();

            assert!(error.contains(&format!("{job_type} job {id}")), "{error}");
        }
    }

    #[tokio::test]
    async fn a_failed_scan_is_an_error() {
        let mut storage = MockStorageScanService::new();
        storage
            .expect_scan()
            .returning(|| Box::pin(async { Err(Error::StorageUnavailable("gone".into())) }));
        let repositories = default_repository_service_builder().build().unwrap();

        let result = create_leftover_service(Arc::new(repositories), Arc::new(storage)).list().await;

        assert!(matches!(result, Err(Error::StorageUnavailable(_))));
    }

    #[tokio::test]
    async fn storage_without_account_folders_looks_unmounted_only_if_there_are_accounts() {
        for (accounts, folders, expected) in [
            (vec![1], vec![], true),
            (vec![1], vec![1], false),
            (vec![1], vec![7], false),
            (vec![], vec![], false),
        ] {
            let mut world = World::with_folders(&folders);
            world.accounts = accounts.clone();
            assert_eq!(list(world).await.storage_looks_unmounted(), expected, "{accounts:?} {folders:?}");
        }
    }

    // ─── Last cleanup ────────────────────────────────────────────────────────

    #[tokio::test]
    async fn the_last_cleanup_is_the_unfinished_one_or_the_latest_by_time() {
        use JobStatus::{Completed, Failed, Pending, Running};
        let failed = |at| CleanupStatus::Failed {
            at: day(at),
            error: Some("no\u{1b}[2J\npermission".into()),
        };
        let finished = |at| CleanupStatus::Finished { at: day(at) };
        let waiting = || CleanupStatus::Waiting { last_error: None };
        // Each job is its status and the day it finished.
        let cases = [
            (vec![], CleanupStatus::Never),
            (vec![(Pending, 0)], waiting()),
            (vec![(Running, 0)], CleanupStatus::Running),
            (vec![(Completed, 3)], finished(3)),
            (vec![(Failed, 3)], failed(3)),
            // MK-37 queues two: the second is waiting, then done as well.
            (vec![(Completed, 3), (Pending, 0)], waiting()),
            (vec![(Failed, 3), (Pending, 0)], waiting()),
            (vec![(Running, 0), (Pending, 0)], CleanupStatus::Running),
            (vec![(Pending, 0), (Running, 0)], CleanupStatus::Running),
            (vec![(Completed, 3), (Failed, 4)], failed(4)),
            // The first was retried until after the second had finished.
            (vec![(Failed, 5), (Completed, 4)], failed(5)),
            (vec![(Completed, 5), (Failed, 4)], finished(5)),
            // At the same time: the later job.
            (vec![(Completed, 3), (Failed, 3)], failed(3)),
            (vec![(Failed, 3), (Completed, 3)], finished(3)),
            // Without a time, which the worker never leaves: when it was due.
            (vec![(Completed, 0)], finished(1)),
            (vec![(Failed, 0)], failed(1)),
        ];
        for (jobs, expected) in cases {
            let mut world = two_deleted();
            // Another account's cleanup must not matter.
            world.cleanup(8, Failed).completed_at = Some(day(20));
            for (status, at) in jobs.clone() {
                let job = world.cleanup(7, status.clone());
                job.completed_at = (at > 0).then(|| day(at));
                // The text is also kept when a retry succeeds.
                job.error_message = (status != Pending).then(|| "no\u{1b}[2J\npermission".into());
            }

            let leftovers = list(world).await;

            assert_eq!(*leftovers.deleted()[0].last_cleanup(), expected, "{jobs:?}");
        }
    }

    #[tokio::test]
    async fn a_cleanup_waiting_to_be_tried_again_has_its_last_error() {
        // The first cleanup and the second pass: the day each was last tried,
        // and its error.
        let cases = [
            ([(None, None), (None, None)], None),
            ([(Some(3), Some("disk")), (None, None)], Some("disk")),
            ([(Some(3), Some("disk")), (Some(4), Some("network"))], Some("network")),
            ([(Some(5), Some("disk")), (Some(4), Some("network"))], Some("disk")),
        ];
        for (jobs, expected) in cases {
            let mut world = two_deleted();
            world.cleanup(8, JobStatus::Pending).error_message = Some("not this one".into());
            for (tried, error) in jobs {
                let job = world.cleanup(7, JobStatus::Pending);
                job.started_at = tried.map(day);
                job.error_message = error.map(str::to_owned);
            }

            let leftovers = list(world).await;

            let last_error = expected.map(str::to_owned);
            assert_eq!(*leftovers.deleted()[0].last_cleanup(), CleanupStatus::Waiting { last_error }, "{jobs:?}");
            assert_eq!(leftovers.select(&[7]), Err(LeftoverRefusal::CleanupWaiting(token(7))));
        }
    }

    /// Its files were still there when storage was read.
    #[tokio::test]
    async fn a_cleanup_that_ends_during_the_scan_makes_it_scan_again() {
        let mut world = two_deleted();
        world.after_scan = Some(|world| {
            world.after_scan = None;
            world.scan.accounts.remove(&7);
            world.cleanup(7, JobStatus::Completed).completed_at = Some(Utc::now());
        });
        let world = world.share();

        let leftovers = service(&world).list().await.unwrap();

        assert_eq!(deleted_ids(&leftovers), [8]);
        assert_eq!(scans(&world), 2);
    }

    /// The second result stands, even if yet another cleanup has ended.
    #[tokio::test]
    async fn storage_is_scanned_twice_at_most() {
        let mut world = two_deleted();
        world.after_scan = Some(|world| world.cleanup(7, JobStatus::Failed).completed_at = Some(Utc::now()));
        let world = world.share();

        let leftovers = service(&world).list().await.unwrap();

        assert_eq!(deleted_ids(&leftovers), [7, 8]);
        assert_eq!(scans(&world), 2);
    }

    #[tokio::test]
    async fn a_cleanup_that_ended_before_the_scan_needs_no_other() {
        let mut world = two_deleted();
        world.cleanup(7, JobStatus::Completed).completed_at = Some(Utc::now() - chrono::Duration::seconds(1));
        let world = world.share();

        service(&world).list().await.unwrap();

        assert_eq!(scans(&world), 1);
    }

    fn scans(world: &Shared) -> usize {
        world.lock().unwrap().calls.iter().filter(|call| *call == "scan").count()
    }

    #[tokio::test]
    async fn every_page_of_cleanups_is_read() {
        let mut world = two_deleted();
        for _ in 0..1000 {
            world.cleanup(8, JobStatus::Completed);
        }
        world.cleanup(7, JobStatus::Pending);
        let waiting = CleanupStatus::Waiting { last_error: None };
        assert_eq!(*list(world).await.deleted()[0].last_cleanup(), waiting);
    }

    // ─── Selecting ───────────────────────────────────────────────────────────

    #[tokio::test]
    async fn deleted_accounts_can_be_selected_once_each_in_the_order_named() {
        let leftovers = list(two_deleted()).await;
        let selection = leftovers.select(&[8, 7, 8]).unwrap();
        let ids: Vec<_> = selection.accounts().iter().map(DeletedAccount::account_id).collect();
        assert_eq!(ids, [8, 7]);
        assert_eq!(*selection.accounts()[0].files(), files(8));
    }

    #[tokio::test]
    async fn only_deleted_accounts_can_be_selected() {
        let mut world = two_deleted();
        for id in [9, 10, 11, 12, 13] {
            world.scan.accounts.insert(id, files(id));
        }
        for id in [10, 11, 12, 13] {
            world.stored_mail(id);
        }
        world.cleanup(10, JobStatus::Pending);
        world.cleanup(11, JobStatus::Running);
        world.scan.unexpected = vec![
            not_a_folder("attachments/12", 12),
            not_a_folder("raw/1", 1),
            not_a_folder("raw/12", 12),
            not_a_folder("raw/14", 14),
        ];
        let leftovers = list(world).await;
        let blocked = |account_id, item: &str| LeftoverRefusal::NotAFolder {
            account: token(account_id),
            item: item.into(),
        };

        let cases = [
            // Still exists, also with a link in the place of a folder.
            (1, LeftoverRefusal::NoLeftoverMail(token(1))),
            // Never seen, and not even possible.
            (99, LeftoverRefusal::NoLeftoverMail(token(99))),
            (0, LeftoverRefusal::NoLeftoverMail(token(0))),
            (u64::MAX, LeftoverRefusal::NoLeftoverMail(token(u64::MAX))),
            (9, LeftoverRefusal::Unrecognized(token(9))),
            (10, LeftoverRefusal::CleanupWaiting(token(10))),
            (11, LeftoverRefusal::CleanupWaiting(token(11))),
            (12, blocked(12, "attachments/12")),
            // A link is all there is.
            (14, blocked(14, "raw/14")),
        ];
        for (id, expected) in cases {
            assert_eq!(leftovers.select(&[id]), Err(expected.clone()), "alone");
            assert_eq!(leftovers.select(&[7, id, 8]), Err(expected), "among good ones");
        }
        assert_eq!(leftovers.unexpected().len(), 4, "all are still listed");
        assert!(deleted_ids(&leftovers).contains(&12), "still listed");
    }

    #[tokio::test]
    async fn without_accounts_leftovers_are_listed_but_not_selectable() {
        let mut world = World::with_folders(&[7, 9]);
        world.stored_mail(7);

        let leftovers = list(world).await;

        assert_eq!(deleted_ids(&leftovers), [7]);
        assert_eq!(unrecognized_ids(&leftovers), [9]);
        for id in [7, 9, 99] {
            assert_eq!(leftovers.select(&[id]), Err(LeftoverRefusal::NoAccounts));
        }
    }

    #[tokio::test]
    async fn a_failed_or_finished_cleanup_can_be_queued_again() {
        for status in [JobStatus::Failed, JobStatus::Completed] {
            let mut world = two_deleted();
            world.cleanup(7, status);
            let world = world.share();
            let service = service(&world);

            let selection = service.list().await.unwrap().select(&[7]).unwrap();
            service.queue_cleanup(selection).await.unwrap();

            assert_eq!(world.lock().unwrap().cleanups(), [7, 7]);
        }
    }

    // ─── Queuing ─────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn queuing_checks_everything_and_then_adds_one_job_per_account() {
        let (result, world) = queue_after(|_| {}).await;
        result.unwrap();
        assert_eq!(
            world.lock().unwrap().calls,
            [
                "begin",
                "accounts",
                "unfinished cleanup_account",
                // Only the jobs that proved it: numbers 2 and 3.
                "parse_message after 1, at most 1",
                "parse_message after 2, at most 1",
                r#"queue {"account_id":7}"#,
                r#"queue {"account_id":8}"#,
                "commit"
            ]
        );
    }

    #[tokio::test]
    async fn an_account_that_exists_again_is_refused() {
        assert_refused_when_queuing(|world| world.accounts.push(8), LeftoverRefusal::NoLeftoverMail(token(8))).await;
    }

    #[tokio::test]
    async fn proof_that_is_gone_is_refused() {
        // Job 3 is the proof for account 8.
        assert_refused_when_queuing(|world| world.jobs.retain(|(_, job)| job.id != 3), LeftoverRefusal::Unrecognized(token(8))).await;
        // Also if other jobs follow it.
        assert_refused_when_queuing(
            |world| {
                world.stored_mail(1);
                world.jobs.retain(|(_, job)| job.id != 3);
            },
            LeftoverRefusal::Unrecognized(token(8)),
        )
        .await;
        // Or if it now names another account.
        assert_refused_when_queuing(|world| world.jobs[2].1.payload = parse_payload(1), LeftoverRefusal::Unrecognized(token(8))).await;
    }

    #[tokio::test]
    async fn a_cleanup_queued_meanwhile_is_refused() {
        for status in [JobStatus::Pending, JobStatus::Running] {
            assert_refused_when_queuing(
                |world| {
                    world.cleanup(8, status);
                },
                LeftoverRefusal::CleanupWaiting(token(8)),
            )
            .await;
        }
    }

    #[tokio::test]
    async fn a_database_that_lost_its_accounts_is_refused() {
        assert_refused_when_queuing(|world| world.accounts.clear(), LeftoverRefusal::NoAccounts).await;
    }

    #[tokio::test]
    async fn other_accounts_and_finished_cleanups_do_not_matter_when_queuing() {
        let (result, _) = queue_after(|world| {
            world.accounts.push(5);
            world.cleanup(5, JobStatus::Pending);
            world.cleanup(7, JobStatus::Failed);
        })
        .await;
        result.unwrap();
    }

    #[tokio::test]
    async fn a_job_that_cannot_be_decoded_when_queuing_is_an_error() {
        let changes: [fn(&mut World); 2] = [
            |world| world.jobs[2].1.payload = serde_json::json!({ "account_id": 8 }),
            |world| {
                world.add_job(CLEANUP, serde_json::json!({}), JobStatus::Pending);
            },
        ];
        for change in changes {
            let (result, world) = queue_after(change).await;
            assert!(matches!(result, Err(Error::Infrastructure(_))), "{result:?}");
            let world = world.lock().unwrap();
            assert!(!world.calls.iter().any(|call| call.starts_with("queue")));
            assert_eq!(world.calls.last().unwrap(), "rollback");
        }
    }

    /// Only a failed commit leaves open whether anything was queued.
    #[tokio::test]
    async fn an_error_tells_whether_the_outcome_is_known() {
        let busy = |e: &Error| matches!(e, Error::RepositoryError(RepositoryError::Busy(_)));

        let (result, world) = queue_after(|world| world.fails = Some("begin")).await;
        assert!(busy(&result.unwrap_err()));
        assert_eq!(world.lock().unwrap().cleanups(), [0; 0]);

        let (result, world) = queue_after(|world| world.fails = Some("commit")).await;
        match result {
            Err(Error::OutcomeUnknown(cause)) => assert!(busy(&cause), "{cause:?}"),
            other => panic!("{other:?}"),
        }
        assert_eq!(world.lock().unwrap().calls.last().unwrap(), "commit");
    }
}

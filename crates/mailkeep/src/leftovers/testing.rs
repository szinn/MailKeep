//! A database and storage held in memory, with the real rules on top.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use mk_core::{
    Error,
    account::{
        AccountId, CleanupAccountJob, DeletedAccount, LeftoverSelection, LeftoverService, Leftovers, create_leftover_service, repository::MockAccountRepository,
    },
    ingest::ParseMessageJob,
    jobs::{Enqueueable, JobRecord, JobStatus, repository::MockJobRepository},
    message::MessageFlags,
    repository::testing::default_repository_service_builder,
    storage::{AccountFiles, MockStorageScanService, StorageScan, UnexpectedItem},
    types::ContentHash,
};

/// The accounts in the approved samples.
pub(super) const FIRST: AccountId = 3_482_910_577_120_948_213; // A_KYW2RCUH7U6FW
pub(super) const SECOND: AccountId = 7_719_035_562_148_830_127; // A_8CAENZ33AH8UV
pub(super) const UNRECOGNIZED: AccountId = 1_204_775_310_986_641_902; // A_4424DDJ2DGYV2

pub(super) fn time(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

/// `saved` holds the first and last date.
pub(super) fn files(messages: u64, attachments: u64, bytes: u64, saved: (&str, &str)) -> AccountFiles {
    AccountFiles {
        messages,
        attachments,
        bytes,
        first_saved_at: Some(time(&format!("{}T00:00:00Z", saved.0))),
        last_saved_at: Some(time(&format!("{}T23:59:59Z", saved.1))),
        other_items: 0,
    }
}

pub(super) struct World {
    accounts: Vec<AccountId>,
    jobs: Vec<(&'static str, JobRecord)>,
    scan: StorageScan,
}

impl World {
    /// Account 1 exists and nothing is stored but its mail.
    pub(super) fn new() -> Self {
        let mut world = Self::without_accounts();
        world.accounts.push(1);
        world.scan.accounts.insert(1, files(5, 0, 5_000, ("2026-07-04", "2026-07-04")));
        world
    }

    pub(super) fn without_accounts() -> Self {
        Self {
            accounts: vec![],
            jobs: vec![],
            scan: StorageScan::default(),
        }
    }

    /// Everything in the approved samples.
    pub(super) fn sample() -> Self {
        Self::new()
            .deleted(FIRST, files(12_408, 3_117, 4_200_000_000, ("2026-07-04", "2026-11-30")))
            .deleted(SECOND, files(96, 0, 11_300_000, ("2026-12-01", "2026-12-20")))
            .cleanup(
                SECOND,
                JobStatus::Failed,
                Some(&format!(
                    "Infrastructure error: cleanup of account {SECOND} failed: remove raw mail: Infrastructure error: Permission denied (os error 13)"
                )),
            )
            .unrecognized(UNRECOGNIZED, files(5_310, 802, 1_100_000_000, ("2026-08-02", "2026-12-22")))
    }

    pub(super) fn deleted(mut self, account_id: AccountId, files: AccountFiles) -> Self {
        let job = ParseMessageJob {
            account_id,
            folder_id: 1,
            uid: 1,
            uidvalidity: 1,
            content_hash: ContentHash::compute(b"mail"),
            internal_date: time("2026-07-04T00:00:00Z"),
            flags: MessageFlags::default(),
        };
        self.add_job(ParseMessageJob::JOB_TYPE, serde_json::to_value(job).unwrap(), JobStatus::Completed, None);
        self.unrecognized(account_id, files)
    }

    pub(super) fn unrecognized(mut self, account_id: AccountId, files: AccountFiles) -> Self {
        self.scan.accounts.insert(account_id, files);
        self
    }

    pub(super) fn unexpected(mut self, name: &str, is_link: bool, account_id: Option<AccountId>) -> Self {
        self.scan.unexpected.push(UnexpectedItem {
            name: name.into(),
            is_link,
            account_id,
        });
        self
    }

    /// A cleanup that ended, if it has, on 2026-12-21.
    pub(super) fn cleanup(mut self, account_id: AccountId, status: JobStatus, error: Option<&str>) -> Self {
        let payload = serde_json::to_value(CleanupAccountJob { account_id }).unwrap();
        self.add_job(CleanupAccountJob::JOB_TYPE, payload, status, error);
        self
    }

    pub(super) fn storage_is_empty(mut self) -> Self {
        self.scan.accounts.clear();
        self
    }

    fn add_job(&mut self, job_type: &'static str, payload: serde_json::Value, status: JobStatus, error: Option<&str>) {
        let at = time("2026-12-21T10:00:00Z");
        let ended = matches!(status, JobStatus::Completed | JobStatus::Failed);
        let job = JobRecord {
            id: i64::try_from(self.jobs.len()).unwrap() + 1,
            payload,
            status,
            scheduled_at: at,
            started_at: None,
            completed_at: ended.then_some(at),
            error_message: error.map(Into::into),
        };
        self.jobs.push((job_type, job));
    }

    pub(super) fn service(self) -> Recorder {
        let Self { accounts, jobs, scan } = self;
        let mut account_repository = MockAccountRepository::new();
        account_repository.expect_list_all_ids().returning(move |_| {
            let accounts = accounts.clone();
            Box::pin(async move { Ok(accounts) })
        });
        let mut job_repository = MockJobRepository::new();
        job_repository.expect_list_by_type().returning(move |_, job_type, after, _| {
            let found = jobs.iter().filter(|(t, job)| *t == job_type && job.id > after);
            let found: Vec<_> = found.map(|(_, job)| job.clone()).collect();
            Box::pin(async move { Ok(found) })
        });
        let mut storage = MockStorageScanService::new();
        storage.expect_scan().returning(move || {
            let scan = scan.clone();
            Box::pin(async move { Ok(scan) })
        });
        let repositories = default_repository_service_builder()
            .account_repository(Arc::new(account_repository))
            .job_repository(Arc::new(job_repository))
            .build()
            .unwrap();
        Recorder {
            rules: create_leftover_service(Arc::new(repositories), Arc::new(storage)),
            error: None,
            queued: Mutex::default(),
        }
    }

    pub(super) async fn list(self) -> Leftovers {
        self.service().list().await.unwrap()
    }
}

/// Lists by the real rules, but only records what is to be queued.
pub(super) struct Recorder {
    rules: Arc<dyn LeftoverService>,
    /// Returned instead of queuing.
    pub(super) error: Option<Error>,
    pub(super) queued: Mutex<Vec<AccountId>>,
}

#[async_trait::async_trait]
impl LeftoverService for Recorder {
    async fn list(&self) -> Result<Leftovers, Error> {
        self.rules.list().await
    }

    async fn queue_cleanup(&self, selection: LeftoverSelection) -> Result<(), Error> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        self.queued.lock().unwrap().extend(selection.accounts().iter().map(DeletedAccount::account_id));
        Ok(())
    }
}

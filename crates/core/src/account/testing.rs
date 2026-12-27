//! Helpers shared by the tests that delete accounts.

use std::sync::{Arc, Mutex};

use crate::{
    account::{Account, AccountBuilder, AccountId, AccountToken, CleanupAccountJob},
    crypto::Ciphertext,
    imap::{ImapServerConfig, TlsMode},
    jobs::{Enqueueable, Job, JobStatus, repository::MockJobRepository},
    types::EmailAddress,
    user::UserId,
};

pub(crate) fn fake_existing_account(id: AccountId, user_id: UserId) -> Account {
    AccountBuilder::default()
        .id(id)
        .version(0)
        .token(AccountToken::new(id))
        .user_id(user_id)
        .display_name("Existing".into())
        .email_address(EmailAddress::new("a@b.com").unwrap())
        .server(ImapServerConfig {
            host: "imap.example.com".into(),
            port: 993,
            tls: TlsMode::Tls,
        })
        .username("a@b.com".into())
        .credentials(Ciphertext::from_raw(vec![0u8; 28]))
        .build()
        .unwrap()
}

pub(crate) fn recorded_job(job_type: &str, payload: serde_json::Value, priority: i16) -> Job {
    let now = chrono::Utc::now();
    Job {
        id: 1,
        job_type: job_type.to_owned(),
        payload,
        status: JobStatus::Pending,
        priority,
        attempt: 0,
        max_attempts: Some(3),
        version: 1,
        scheduled_at: now,
        started_at: None,
        completed_at: None,
        error_message: None,
        created_at: now,
        updated_at: now,
    }
}

/// The cleanup jobs recorded so far: account and delay in minutes.
pub(crate) type RecordedCleanups = Arc<Mutex<Vec<(AccountId, i64)>>>;

/// A job repository that accepts only cleanup jobs and notes them in
/// `recorded`.
pub(crate) fn cleanup_job_repository(recorded: &RecordedCleanups) -> MockJobRepository {
    fn record(recorded: &RecordedCleanups, job_type: &str, payload: serde_json::Value, priority: i16, delay_minutes: i64) -> Job {
        assert_eq!(job_type, CleanupAccountJob::JOB_TYPE);
        let job: CleanupAccountJob = serde_json::from_value(payload.clone()).unwrap();
        recorded.lock().unwrap().push((job.account_id, delay_minutes));
        recorded_job(job_type, payload, priority)
    }

    let mut jobs = MockJobRepository::new();
    let log = recorded.clone();
    jobs.expect_enqueue_raw().returning(move |_, job_type, payload, priority| {
        let job = record(&log, job_type, payload, priority, 0);
        Box::pin(async move { Ok(job) })
    });
    let log = recorded.clone();
    jobs.expect_enqueue_delayed().returning(move |_, job_type, payload, priority, delay| {
        let job = record(&log, job_type, payload, priority, delay.num_minutes());
        Box::pin(async move { Ok(job) })
    });
    jobs
}

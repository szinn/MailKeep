use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::{
    Error,
    jobs::model::{Job, JobId, JobRecord},
    repository::Transaction,
};

#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait JobRepository: Send + Sync {
    async fn enqueue_raw(&self, transaction: &dyn Transaction, job_type: &str, payload: serde_json::Value, priority: i16) -> Result<Job, Error>;

    /// Enqueue a job with a future `scheduled_at = now + delay`.
    ///
    /// The worker already filters `scheduled_at <= now` in `claim_next`, so
    /// delayed jobs are invisible until their scheduled time arrives.
    async fn enqueue_delayed(
        &self,
        transaction: &dyn Transaction,
        job_type: &str,
        payload: serde_json::Value,
        priority: i16,
        delay: chrono::Duration,
    ) -> Result<Job, Error>;

    /// Claim the next pending job. The version-based optimistic locking loop
    /// lives in the adapter; this returns a claimed job or `None` if the queue
    /// is empty. Raises `attempt` by one, up to the largest `i16`.
    async fn claim_next(&self, transaction: &dyn Transaction) -> Result<Option<Job>, Error>;

    /// Mark a job as completed.
    ///
    /// This, [`Self::fail`] and [`Self::fail_terminal`] return
    /// `Error::RepositoryError(RepositoryError::Conflict)` if the job was
    /// changed or deleted since `job` was read, and only then. Any other error
    /// is worth another try.
    async fn complete(&self, transaction: &dyn Transaction, job: Job) -> Result<Job, Error>;

    /// Mark a job as failed. If [`Job::has_attempts_left`], reschedules with
    /// exponential backoff (`30s * 2^attempt`, at most 24 hours) and resets
    /// status to pending. Otherwise sets status to failed. Keeps the error
    /// message either way.
    async fn fail(&self, transaction: &dyn Transaction, job: Job, error: String) -> Result<Job, Error>;

    /// Mark a job as permanently failed without rescheduling, regardless of
    /// remaining attempts. Used when the job type doesn't retry this error.
    async fn fail_terminal(&self, transaction: &dyn Transaction, job: Job, error: String) -> Result<Job, Error>;

    /// Reset any jobs left in `running` state back to `pending`. Called on
    /// startup to recover from a previous crash. Returns the number of jobs
    /// reset.
    async fn reset_running_to_pending(&self, transaction: &dyn Transaction) -> Result<u64, Error>;

    /// Make jobs of the given types due now that have failed before and wait
    /// for their next attempt. Attempts and errors stay. Jobs that are due
    /// already are left alone. Returns the number of jobs changed.
    async fn make_failed_due(&self, transaction: &dyn Transaction, job_types: &[String]) -> Result<u64, Error>;

    /// Count jobs of the given type that are currently pending or running.
    async fn count_pending_by_type(&self, transaction: &dyn Transaction, job_type: &str) -> Result<u64, Error>;

    /// Count all jobs that are currently pending or running, regardless of
    /// type.
    async fn count_all_pending(&self, transaction: &dyn Transaction) -> Result<u64, Error>;

    /// Jobs of the given type, whatever their status, whose ID is greater than
    /// `after`, capped at `limit`, in ascending ID order. Pass 0 to start, then
    /// the last ID of each result to walk all of them once. A result shorter
    /// than `limit` is the last. A `limit` of 0 is an error.
    ///
    /// A job never changes its ID, so one that is updated between calls is
    /// neither skipped nor repeated. To also see all jobs as they were at one
    /// moment, make every call in the same transaction.
    ///
    /// Fails, naming the job, if one can't be read. It is never left out.
    async fn list_by_type(&self, transaction: &dyn Transaction, job_type: &str, after: JobId, limit: u32) -> Result<Vec<JobRecord>, Error>;

    /// The jobs of the given type that are waiting or running, in ascending ID
    /// order. Fails, naming the job, if one can't be read.
    async fn list_unfinished_by_type(&self, transaction: &dyn Transaction, job_type: &str) -> Result<Vec<JobRecord>, Error>;

    /// Like [`Self::list_unfinished_by_type`], but only the jobs whose ID is
    /// greater than `after`, capped at `limit`. Pass 0 to start, then the last
    /// ID of each result.
    ///
    /// A payload that isn't valid JSON is returned as null, so that one bad job
    /// doesn't hide the others.
    async fn list_unfinished_after(&self, transaction: &dyn Transaction, job_type: &str, after: JobId, limit: u32) -> Result<Vec<JobRecord>, Error>;

    /// Delete completed or failed jobs older than the given cutoff.
    /// Returns the number of jobs deleted.
    ///
    /// Nothing calls this yet. Before using it, note that `parse_message` jobs
    /// are the only record that a deleted account once existed. `mailkeep
    /// leftovers` needs them to show that stored mail belonged to a deleted
    /// account. Without them it lists that mail as unrecognized and refuses to
    /// delete it.
    async fn delete_old_jobs(&self, transaction: &dyn Transaction, cutoff: DateTime<Utc>) -> Result<u64, Error>;
}

/// Marker trait for typed job payloads. Implement this on your payload struct
/// alongside `JobHandler` in your handler crate.
pub trait Enqueueable: Serialize {
    const JOB_TYPE: &'static str;
    const DEFAULT_PRIORITY: i16;
}

/// Extension methods on any `JobRepository` for typed enqueueing.
///
/// Blanket-implemented for all `JobRepository` impls — no manual work per job
/// type.
#[async_trait::async_trait]
pub trait JobRepositoryExt: JobRepository {
    async fn enqueue<P: Enqueueable + Send + Sync>(&self, transaction: &dyn Transaction, payload: &P) -> Result<Job, Error> {
        let value = serde_json::to_value(payload).map_err(|e| Error::Infrastructure(format!("failed to serialize job payload: {e}")))?;
        self.enqueue_raw(transaction, P::JOB_TYPE, value, P::DEFAULT_PRIORITY).await
    }

    /// Enqueue a typed job that won't run until `now + delay`.
    async fn enqueue_after<P: Enqueueable + Send + Sync>(&self, transaction: &dyn Transaction, payload: &P, delay: chrono::Duration) -> Result<Job, Error> {
        let value = serde_json::to_value(payload).map_err(|e| Error::Infrastructure(format!("failed to serialize job payload: {e}")))?;
        self.enqueue_delayed(transaction, P::JOB_TYPE, value, P::DEFAULT_PRIORITY, delay).await
    }
}

impl<R: JobRepository + ?Sized> JobRepositoryExt for R {}

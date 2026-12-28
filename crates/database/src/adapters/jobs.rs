use chrono::{DateTime, Utc};
use mk_core::{
    Error, RepositoryError,
    jobs::{Job, JobId, JobRecord, JobRepository, JobStatus},
    repository::Transaction,
};
use sea_orm::{
    ActiveModelBehavior, ActiveModelTrait, ColumnTrait, DbErr, EntityTrait, ExprTrait, FromQueryResult, PaginatorTrait, QueryFilter, QueryOrder, QueryResult,
    QuerySelect, prelude::DateTimeWithTimeZone, sea_query::Expr,
};

use crate::{
    entities::{jobs, prelude},
    error::handle_dberr,
    transaction::TransactionImpl,
};

/// A [`JobRecord`] read without panicking on bad data, unlike a [`Job`].
struct JobRow(JobRecord);

impl JobRow {
    const COLUMNS: [jobs::Column; 7] = [
        jobs::Column::Id,
        jobs::Column::Payload,
        jobs::Column::Status,
        jobs::Column::ScheduledAt,
        jobs::Column::StartedAt,
        jobs::Column::CompletedAt,
        jobs::Column::ErrorMessage,
    ];

    fn read(res: &QueryResult, pre: &str, payload: Result<serde_json::Value, DbErr>) -> Result<JobRecord, DbErr> {
        let id = res.try_get(pre, "id")?;
        let read = || {
            let status: String = res.try_get(pre, "status")?;
            let time = |column| Ok::<_, DbErr>(res.try_get::<Option<DateTimeWithTimeZone>>(pre, column)?.map(|t| t.with_timezone(&Utc)));
            Ok(JobRecord {
                id,
                payload: payload?,
                status: jobs::str_to_job_status(&status).ok_or_else(|| DbErr::Type(format!("unknown status '{status}'")))?,
                scheduled_at: res.try_get::<DateTimeWithTimeZone>(pre, "scheduled_at")?.with_timezone(&Utc),
                started_at: time("started_at")?,
                completed_at: time("completed_at")?,
                error_message: res.try_get(pre, "error_message")?,
            })
        };
        read().map_err(|e: DbErr| DbErr::Type(format!("can't read job {id}: {e}")))
    }
}

impl FromQueryResult for JobRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        Self::read(res, pre, res.try_get(pre, "payload")).map(Self)
    }
}

/// Like [`JobRow`], but a payload that isn't valid JSON is null.
struct AnyPayloadJobRow(JobRecord);

impl FromQueryResult for AnyPayloadJobRow {
    fn from_query_result(res: &QueryResult, pre: &str) -> Result<Self, DbErr> {
        JobRow::read(res, pre, Ok(res.try_get(pre, "payload").unwrap_or_default())).map(Self)
    }
}

/// The longest pause before a failed job runs again.
const MAX_RETRY_PAUSE_SECS: i64 = 24 * 60 * 60;

/// How long a job waits after this failed attempt.
fn retry_pause(attempt: i16) -> chrono::Duration {
    // From 12 doublings on, the maximum applies. More could overflow.
    let doublings = attempt.clamp(0, 12);
    chrono::Duration::seconds(std::cmp::min(30_i64 << doublings, MAX_RETRY_PAUSE_SECS))
}

pub(crate) struct JobRepositoryAdapter;

impl JobRepositoryAdapter {
    pub(crate) fn new() -> Self {
        Self
    }
}

#[async_trait::async_trait]
impl JobRepository for JobRepositoryAdapter {
    async fn enqueue_raw(&self, transaction: &dyn Transaction, job_type: &str, payload: serde_json::Value, priority: i16) -> Result<Job, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        let model = jobs::ActiveModel {
            job_type: sea_orm::ActiveValue::Set(job_type.to_owned()),
            payload: sea_orm::ActiveValue::Set(payload),
            priority: sea_orm::ActiveValue::Set(priority),
            ..jobs::ActiveModel::new()
        };

        let inserted = model.insert(db_tx).await.map_err(handle_dberr)?;
        Ok(inserted.into())
    }

    async fn enqueue_delayed(
        &self,
        transaction: &dyn Transaction,
        job_type: &str,
        payload: serde_json::Value,
        priority: i16,
        delay: chrono::Duration,
    ) -> Result<Job, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        let model = jobs::ActiveModel {
            job_type: sea_orm::ActiveValue::Set(job_type.to_owned()),
            payload: sea_orm::ActiveValue::Set(payload),
            priority: sea_orm::ActiveValue::Set(priority),
            scheduled_at: sea_orm::ActiveValue::Set((Utc::now() + delay).into()),
            ..jobs::ActiveModel::new()
        };

        let inserted = model.insert(db_tx).await.map_err(handle_dberr)?;
        Ok(inserted.into())
    }

    async fn claim_next(&self, transaction: &dyn Transaction) -> Result<Option<Job>, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();

        const MAX_CLAIM_ATTEMPTS: u32 = 5;

        for _ in 0..MAX_CLAIM_ATTEMPTS {
            // SELECT the highest-priority pending job that is ready to run.
            let candidate = prelude::Jobs::find()
                .filter(jobs::Column::Status.eq(jobs::job_status_to_str(&JobStatus::Pending)))
                .filter(jobs::Column::ScheduledAt.lte(now.fixed_offset()))
                .order_by_desc(jobs::Column::Priority)
                .order_by_asc(jobs::Column::ScheduledAt)
                .order_by_asc(jobs::Column::Id)
                .one(db_tx)
                .await
                .map_err(handle_dberr)?;

            let Some(candidate) = candidate else {
                return Ok(None);
            };

            let candidate_id = candidate.id;
            let candidate_version = candidate.version;

            // Stays at the maximum, since a larger number couldn't be read back
            // and would block the queue. Not outdated: the UPDATE checks the
            // version.
            let attempt = candidate.attempt.saturating_add(1);

            // Attempt to claim it with an optimistic-locking UPDATE.
            let result = prelude::Jobs::update_many()
                .col_expr(jobs::Column::Status, Expr::value(jobs::job_status_to_str(&JobStatus::Running)))
                .col_expr(jobs::Column::Attempt, Expr::value(attempt))
                .col_expr(jobs::Column::StartedAt, Expr::value(now.fixed_offset()))
                .col_expr(jobs::Column::Version, Expr::col(jobs::Column::Version).add(1))
                .col_expr(jobs::Column::UpdatedAt, Expr::value(now.fixed_offset()))
                .filter(jobs::Column::Id.eq(candidate_id))
                .filter(jobs::Column::Version.eq(candidate_version))
                .filter(jobs::Column::Status.eq(jobs::job_status_to_str(&JobStatus::Pending)))
                .exec(db_tx)
                .await
                .map_err(handle_dberr)?;

            if result.rows_affected == 1 {
                // Fetch the updated model to return accurate field values.
                let claimed = prelude::Jobs::find_by_id(candidate_id)
                    .one(db_tx)
                    .await
                    .map_err(handle_dberr)?
                    .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
                return Ok(Some(claimed.into()));
            }
            // Another worker claimed it — try the next candidate immediately.
        }

        Ok(None)
    }

    async fn complete(&self, transaction: &dyn Transaction, job: Job) -> Result<Job, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();

        let result = prelude::Jobs::update_many()
            .col_expr(jobs::Column::Status, Expr::value(jobs::job_status_to_str(&JobStatus::Completed)))
            .col_expr(jobs::Column::CompletedAt, Expr::value(now.fixed_offset()))
            .col_expr(jobs::Column::Version, Expr::col(jobs::Column::Version).add(1))
            .col_expr(jobs::Column::UpdatedAt, Expr::value(now.fixed_offset()))
            .filter(jobs::Column::Id.eq(job.id))
            .filter(jobs::Column::Version.eq(job.version))
            .exec(db_tx)
            .await
            .map_err(handle_dberr)?;

        if result.rows_affected != 1 {
            return Err(Error::RepositoryError(RepositoryError::Conflict));
        }

        let updated = prelude::Jobs::find_by_id(job.id)
            .one(db_tx)
            .await
            .map_err(handle_dberr)?
            .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;

        Ok(updated.into())
    }

    async fn fail(&self, transaction: &dyn Transaction, job: Job, error: String) -> Result<Job, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();

        if job.has_attempts_left() {
            let scheduled_at = now + retry_pause(job.attempt);

            let result = prelude::Jobs::update_many()
                .col_expr(jobs::Column::Status, Expr::value(jobs::job_status_to_str(&JobStatus::Pending)))
                .col_expr(jobs::Column::ScheduledAt, Expr::value(scheduled_at.fixed_offset()))
                .col_expr(jobs::Column::ErrorMessage, Expr::value(error))
                .col_expr(jobs::Column::Version, Expr::col(jobs::Column::Version).add(1))
                .col_expr(jobs::Column::UpdatedAt, Expr::value(now.fixed_offset()))
                .filter(jobs::Column::Id.eq(job.id))
                .filter(jobs::Column::Version.eq(job.version))
                .exec(db_tx)
                .await
                .map_err(handle_dberr)?;

            if result.rows_affected != 1 {
                return Err(Error::RepositoryError(RepositoryError::Conflict));
            }
        } else {
            let result = prelude::Jobs::update_many()
                .col_expr(jobs::Column::Status, Expr::value(jobs::job_status_to_str(&JobStatus::Failed)))
                .col_expr(jobs::Column::CompletedAt, Expr::value(now.fixed_offset()))
                .col_expr(jobs::Column::ErrorMessage, Expr::value(error))
                .col_expr(jobs::Column::Version, Expr::col(jobs::Column::Version).add(1))
                .col_expr(jobs::Column::UpdatedAt, Expr::value(now.fixed_offset()))
                .filter(jobs::Column::Id.eq(job.id))
                .filter(jobs::Column::Version.eq(job.version))
                .exec(db_tx)
                .await
                .map_err(handle_dberr)?;

            if result.rows_affected != 1 {
                return Err(Error::RepositoryError(RepositoryError::Conflict));
            }
        }

        let updated = prelude::Jobs::find_by_id(job.id)
            .one(db_tx)
            .await
            .map_err(handle_dberr)?
            .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;

        Ok(updated.into())
    }

    async fn fail_terminal(&self, transaction: &dyn Transaction, job: Job, error: String) -> Result<Job, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();

        let result = prelude::Jobs::update_many()
            .col_expr(jobs::Column::Status, Expr::value(jobs::job_status_to_str(&JobStatus::Failed)))
            .col_expr(jobs::Column::CompletedAt, Expr::value(now.fixed_offset()))
            .col_expr(jobs::Column::ErrorMessage, Expr::value(error))
            .col_expr(jobs::Column::Version, Expr::col(jobs::Column::Version).add(1))
            .col_expr(jobs::Column::UpdatedAt, Expr::value(now.fixed_offset()))
            .filter(jobs::Column::Id.eq(job.id))
            .filter(jobs::Column::Version.eq(job.version))
            .exec(db_tx)
            .await
            .map_err(handle_dberr)?;

        if result.rows_affected != 1 {
            return Err(Error::RepositoryError(RepositoryError::Conflict));
        }

        let updated = prelude::Jobs::find_by_id(job.id)
            .one(db_tx)
            .await
            .map_err(handle_dberr)?
            .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;

        Ok(updated.into())
    }

    async fn reset_running_to_pending(&self, transaction: &dyn Transaction) -> Result<u64, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();

        let result = prelude::Jobs::update_many()
            .col_expr(jobs::Column::Status, Expr::value(jobs::job_status_to_str(&JobStatus::Pending)))
            .col_expr(jobs::Column::Version, Expr::col(jobs::Column::Version).add(1))
            .col_expr(jobs::Column::UpdatedAt, Expr::value(now.fixed_offset()))
            .filter(jobs::Column::Status.eq(jobs::job_status_to_str(&JobStatus::Running)))
            .exec(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(result.rows_affected)
    }

    async fn make_failed_due(&self, transaction: &dyn Transaction, job_types: &[String]) -> Result<u64, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();

        // A job that was cut off, not failed, has an attempt too, but its
        // scheduled time had passed when it was claimed, so it is due already.
        let result = prelude::Jobs::update_many()
            .col_expr(jobs::Column::ScheduledAt, Expr::value(now.fixed_offset()))
            .col_expr(jobs::Column::Version, Expr::col(jobs::Column::Version).add(1))
            .col_expr(jobs::Column::UpdatedAt, Expr::value(now.fixed_offset()))
            .filter(jobs::Column::Status.eq(jobs::job_status_to_str(&JobStatus::Pending)))
            .filter(jobs::Column::JobType.is_in(job_types))
            .filter(jobs::Column::Attempt.gt(0))
            .filter(jobs::Column::ScheduledAt.gt(now.fixed_offset()))
            .exec(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(result.rows_affected)
    }

    async fn count_pending_by_type(&self, transaction: &dyn Transaction, job_type: &str) -> Result<u64, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        let count = prelude::Jobs::find()
            .filter(jobs::Column::JobType.eq(job_type))
            .filter(jobs::Column::Status.is_in([jobs::job_status_to_str(&JobStatus::Pending), jobs::job_status_to_str(&JobStatus::Running)]))
            .count(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(count)
    }

    async fn count_all_pending(&self, transaction: &dyn Transaction) -> Result<u64, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        let count = prelude::Jobs::find()
            .filter(jobs::Column::Status.is_in([jobs::job_status_to_str(&JobStatus::Pending), jobs::job_status_to_str(&JobStatus::Running)]))
            .count(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(count)
    }

    async fn list_by_type(&self, transaction: &dyn Transaction, job_type: &str, after: JobId, limit: u32) -> Result<Vec<JobRecord>, Error> {
        if limit == 0 {
            return Err(Error::InvalidPageSize(0));
        }
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        // No index has the job type. Continuing from an ID uses the primary
        // key, so walking all pages reads the table once, not once per page.
        let rows = prelude::Jobs::find()
            .select_only()
            .columns(JobRow::COLUMNS)
            .filter(jobs::Column::JobType.eq(job_type))
            .filter(jobs::Column::Id.gt(after))
            .order_by_asc(jobs::Column::Id)
            .limit(u64::from(limit))
            .into_model::<JobRow>()
            .all(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(rows.into_iter().map(|row| row.0).collect())
    }

    async fn list_unfinished_by_type(&self, transaction: &dyn Transaction, job_type: &str) -> Result<Vec<JobRecord>, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        let rows = prelude::Jobs::find()
            .select_only()
            .columns(JobRow::COLUMNS)
            .filter(jobs::Column::JobType.eq(job_type))
            .filter(jobs::Column::Status.is_in([jobs::job_status_to_str(&JobStatus::Pending), jobs::job_status_to_str(&JobStatus::Running)]))
            .order_by_asc(jobs::Column::Id)
            .into_model::<JobRow>()
            .all(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(rows.into_iter().map(|row| row.0).collect())
    }

    async fn list_unfinished_after(&self, transaction: &dyn Transaction, job_type: &str, after: JobId, limit: u32) -> Result<Vec<JobRecord>, Error> {
        if limit == 0 {
            return Err(Error::InvalidPageSize(0));
        }
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        // "Neither completed nor failed", because for "pending or running"
        // SQLite uses an index on the status, and then sorts all of those jobs
        // for every page. This way it walks the primary key.
        let rows = prelude::Jobs::find()
            .select_only()
            .columns(JobRow::COLUMNS)
            .filter(jobs::Column::JobType.eq(job_type))
            .filter(jobs::Column::Status.is_not_in([jobs::job_status_to_str(&JobStatus::Completed), jobs::job_status_to_str(&JobStatus::Failed)]))
            .filter(jobs::Column::Id.gt(after))
            .order_by_asc(jobs::Column::Id)
            .limit(u64::from(limit))
            .into_model::<AnyPayloadJobRow>()
            .all(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(rows.into_iter().map(|row| row.0).collect())
    }

    async fn delete_old_jobs(&self, transaction: &dyn Transaction, cutoff: DateTime<Utc>) -> Result<u64, Error> {
        let db_tx = TransactionImpl::get_db_transaction(transaction)?;

        let result = prelude::Jobs::delete_many()
            .filter(jobs::Column::Status.is_in([jobs::job_status_to_str(&JobStatus::Completed), jobs::job_status_to_str(&JobStatus::Failed)]))
            .filter(jobs::Column::CompletedAt.lt(cutoff.fixed_offset()))
            .exec(db_tx)
            .await
            .map_err(handle_dberr)?;

        Ok(result.rows_affected)
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chrono::Utc;
    use mk_core::{
        Error, RepositoryError,
        jobs::{Job, JobStatus},
        repository::{RepositoryService, Transaction},
    };
    use sea_orm::{ColumnTrait, ConnectionTrait, Database, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder, sea_query::Expr};

    use crate::{create_repository_service, entities::jobs, transaction::TransactionImpl};

    async fn setup() -> Arc<RepositoryService> {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        create_repository_service(db).await.unwrap()
    }

    // ─── enqueue_raw
    // ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_enqueue_creates_pending_job() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let payload = serde_json::json!({ "import_job_id": 42 });
        let job = svc.job_repository().enqueue_raw(&*tx, "process_import", payload.clone(), 1).await.unwrap();

        assert!(job.id > 0);
        assert_eq!(job.job_type, "process_import");
        assert_eq!(job.payload, payload);
        assert_eq!(job.status, JobStatus::Pending);
        assert_eq!(job.priority, 1);
        assert_eq!(job.attempt, 0);
        assert_eq!(job.max_attempts, Some(3));
    }

    // ─── enqueue_delayed ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_enqueue_delayed_not_visible_until_scheduled() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Enqueue with a 1-hour delay
        svc.job_repository()
            .enqueue_delayed(&*tx, "delayed.job", serde_json::json!({}), 0, chrono::Duration::hours(1))
            .await
            .unwrap();

        // Claim should return None — not yet scheduled
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap();
        assert!(claimed.is_none(), "delayed job should not be claimable until its scheduled_at");
    }

    // ─── claim_next
    // ───────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_claim_next_returns_none_when_empty() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let result = svc.job_repository().claim_next(&*tx).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_claim_next_claims_pending_job() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();

        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        assert_eq!(claimed.status, JobStatus::Running);
        assert_eq!(claimed.attempt, 1);
        assert!(claimed.started_at.is_some());
    }

    #[tokio::test]
    async fn priority_ordered_claim() {
        use mk_core::jobs::{PRIORITY_NORMAL, PRIORITY_USER};

        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Enqueue normal-priority FIRST so insertion order can't accidentally
        // satisfy the assertion via FIFO behavior.
        let normal = svc
            .job_repository()
            .enqueue_raw(&*tx, "normal.job", serde_json::json!({}), PRIORITY_NORMAL)
            .await
            .unwrap();
        let user = svc
            .job_repository()
            .enqueue_raw(&*tx, "user.job", serde_json::json!({}), PRIORITY_USER)
            .await
            .unwrap();

        let first = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        assert_eq!(
            first.id, user.id,
            "PRIORITY_USER ({PRIORITY_USER}) job should be claimed before PRIORITY_NORMAL ({PRIORITY_NORMAL})"
        );

        let second = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        assert_eq!(second.id, normal.id, "PRIORITY_NORMAL job should be claimed second");
    }

    #[tokio::test]
    async fn test_claim_next_skips_already_running() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Enqueue and claim one job — it becomes Running.
        let job = svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        let _claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        // Queue is now empty (job is running, not pending).
        let second = svc.job_repository().claim_next(&*tx).await.unwrap();
        assert!(second.is_none());

        let _ = job;
    }

    // ─── complete
    // ─────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn version_bumps_at_each_step() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let enqueued = svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        assert_eq!(enqueued.version, 0, "freshly enqueued job should have version 0");

        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        assert_eq!(claimed.id, enqueued.id);
        assert_eq!(claimed.version, 1, "claim_next should bump version to 1");

        let completed = svc.job_repository().complete(&*tx, claimed).await.unwrap();
        assert_eq!(completed.version, 2, "complete should bump version to 2");
    }

    #[tokio::test]
    async fn test_complete_sets_status_and_timestamp() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        let completed = svc.job_repository().complete(&*tx, claimed).await.unwrap();
        assert_eq!(completed.status, JobStatus::Completed);
        assert!(completed.completed_at.is_some());
    }

    // ─── fail ─────────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_fail_reschedules_when_retries_remain() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        // attempt=1, max_attempts=3 → should reschedule
        let failed = svc.job_repository().fail(&*tx, claimed, "transient error".to_owned()).await.unwrap();
        assert_eq!(failed.status, JobStatus::Pending);
        assert_eq!(failed.error_message.as_deref(), Some("transient error"));
        // The backoff is 30s * 2^attempt — for attempt=1 (after one claim),
        // that's exactly 60s (both timestamps share a single Utc::now() in
        // the adapter, so there is no execution-time drift). Window of
        // [55s, 65s] defends against future refactors that split the now
        // variable while still pinning the spec value tightly.
        let backoff = failed.scheduled_at - failed.updated_at;
        assert!(
            backoff >= chrono::Duration::seconds(55) && backoff <= chrono::Duration::seconds(65),
            "expected backoff in [55s, 65s] for attempt=1 (spec: 60s), got {}s",
            backoff.num_seconds()
        );
    }

    /// Claims the only job as its `attempt`th, and has it fail with this limit.
    async fn fail_at(svc: &RepositoryService, attempt: i16, max_attempts: Option<i16>) -> Job {
        let tx = svc.repository().begin().await.unwrap();
        jobs::Entity::update_many()
            .col_expr(jobs::Column::Attempt, Expr::value(attempt - 1))
            .col_expr(jobs::Column::ScheduledAt, Expr::col(jobs::Column::CreatedAt))
            .exec(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap();
        let mut job = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        assert_eq!(job.attempt, attempt);
        job.max_attempts = max_attempts;
        let failed = svc.job_repository().fail(&*tx, job, "boom".into()).await.unwrap();
        tx.commit().await.unwrap();
        failed
    }

    async fn setup_with_job() -> Arc<RepositoryService> {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        tx.commit().await.unwrap();
        svc
    }

    #[tokio::test]
    async fn the_pause_doubles_and_stays_at_a_day() {
        const DAY: i64 = 24 * 60 * 60;
        let svc = setup_with_job().await;
        let pauses = [
            (1, 60),
            (2, 120),
            (9, 15_360),
            (10, 30_720),
            (11, 61_440),
            (12, DAY),
            (13, DAY),
            (63, DAY),
            (64, DAY),
            (i16::MAX - 1, DAY),
            (i16::MAX, DAY),
        ];
        for (attempt, seconds) in pauses {
            let job = fail_at(&svc, attempt, None).await;
            assert_eq!(job.status, JobStatus::Pending, "attempt {attempt}");
            assert_eq!((job.scheduled_at - job.updated_at).num_seconds(), seconds, "attempt {attempt}");
        }
    }

    #[tokio::test]
    async fn a_job_type_with_ten_attempts_keeps_its_pauses_and_limit() {
        let svc = setup_with_job().await;
        for attempt in 1..10 {
            let job = fail_at(&svc, attempt, Some(10)).await;
            assert_eq!(job.status, JobStatus::Pending, "attempt {attempt}");
            assert_eq!((job.scheduled_at - job.updated_at).num_seconds(), 30 << attempt, "attempt {attempt}");
        }
        assert_eq!(fail_at(&svc, 10, Some(10)).await.status, JobStatus::Failed);
    }

    #[tokio::test]
    async fn the_attempt_counter_stops_at_its_maximum() {
        let svc = setup_with_job().await;
        let failed = fail_at(&svc, i16::MAX, None).await;

        let tx = svc.repository().begin().await.unwrap();
        jobs::Entity::update_many()
            .col_expr(jobs::Column::ScheduledAt, Expr::col(jobs::Column::CreatedAt))
            .exec(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap();
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        assert_eq!((claimed.status, claimed.attempt), (JobStatus::Running, i16::MAX));
        assert_eq!(claimed.version, failed.version + 1);
    }

    #[tokio::test]
    async fn fail_terminal_marks_failed_even_with_attempts_remaining() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        // attempt=1, max_attempts=3 — retries remain, but fail_terminal marks
        // Failed anyway
        assert!(claimed.has_attempts_left(), "precondition: retries should remain");

        let failed = svc
            .job_repository()
            .fail_terminal(&*tx, claimed, "deterministic parse failure".to_owned())
            .await
            .unwrap();

        assert_eq!(failed.status, JobStatus::Failed);
        assert_eq!(failed.error_message.as_deref(), Some("deterministic parse failure"));
        assert!(failed.completed_at.is_some(), "fail_terminal must set completed_at");
    }

    #[tokio::test]
    async fn test_fail_marks_terminal_when_exhausted() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.job_repository().enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        let mut claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        // Simulate attempt == max_attempts.
        claimed.attempt = claimed.max_attempts.unwrap();

        let failed = svc.job_repository().fail(&*tx, claimed, "fatal error".to_owned()).await.unwrap();
        assert_eq!(failed.status, JobStatus::Failed);
        assert_eq!(failed.error_message.as_deref(), Some("fatal error"));
    }

    #[tokio::test]
    async fn saving_the_result_of_a_changed_or_missing_job_is_a_conflict() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        repo.enqueue_raw(&*tx, "test_job", serde_json::json!({}), 0).await.unwrap();
        let outdated = repo.claim_next(&*tx).await.unwrap().unwrap();
        let mut exhausted = outdated.clone();
        exhausted.attempt = exhausted.max_attempts.unwrap();
        repo.reset_running_to_pending(&*tx).await.unwrap();
        let changed = repo.claim_next(&*tx).await.unwrap().unwrap();

        for missing in [false, true] {
            if missing {
                let db_tx = TransactionImpl::get_db_transaction(&*tx).unwrap();
                jobs::Entity::delete_by_id(changed.id).exec(db_tx).await.unwrap();
            }
            let results = [
                repo.complete(&*tx, outdated.clone()).await,
                repo.fail(&*tx, outdated.clone(), "boom".into()).await,
                repo.fail(&*tx, exhausted.clone(), "boom".into()).await,
                repo.fail_terminal(&*tx, outdated.clone(), "boom".into()).await,
            ];
            for result in results {
                assert!(matches!(result, Err(Error::RepositoryError(RepositoryError::Conflict))), "{result:?}");
            }
            if !missing {
                let job = jobs::Entity::find_by_id(changed.id)
                    .one(TransactionImpl::get_db_transaction(&*tx).unwrap())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!((job.version, job.error_message), (changed.version, None));
            }
        }
    }

    // ─── reset_running_to_pending
    // ─────────────────────────────────────────────

    #[tokio::test]
    async fn test_reset_running_to_pending_returns_count() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.job_repository().enqueue_raw(&*tx, "job_a", serde_json::json!({}), 0).await.unwrap();
        svc.job_repository().enqueue_raw(&*tx, "job_b", serde_json::json!({}), 0).await.unwrap();

        // Claim both to put them in running state.
        svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        let reset = svc.job_repository().reset_running_to_pending(&*tx).await.unwrap();
        assert_eq!(reset, 2);

        // Both should be claimable again.
        let reclaimed = svc.job_repository().claim_next(&*tx).await.unwrap();
        assert!(reclaimed.is_some());
    }

    // ─── make_failed_due
    // ──────────────────────────────────────────────────────

    async fn all_jobs(tx: &dyn Transaction) -> Vec<Job> {
        let db_tx = TransactionImpl::get_db_transaction(tx).unwrap();
        let jobs = jobs::Entity::find().order_by_asc(jobs::Column::Id).all(db_tx).await.unwrap();
        jobs.into_iter().map(Job::from).collect()
    }

    #[tokio::test]
    async fn make_failed_due_changes_only_waiting_jobs_of_the_types_that_failed_before() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        let payload = || serde_json::json!({});
        let claim = async |job_type: &str| {
            repo.enqueue_raw(&*tx, job_type, payload(), 0).await.unwrap();
            repo.claim_next(&*tx).await.unwrap().unwrap()
        };
        // Cut off by a shutdown.
        claim("wanted").await;
        repo.reset_running_to_pending(&*tx).await.unwrap();
        let cut_off = repo.claim_next(&*tx).await.unwrap().unwrap().id;
        let waiting = repo.fail(&*tx, claim("wanted").await, "boom".into()).await.unwrap();
        let also_waiting = repo.fail(&*tx, claim("also wanted").await, "boom".into()).await.unwrap();
        repo.fail(&*tx, claim("other").await, "boom".into()).await.unwrap();
        repo.fail_terminal(&*tx, claim("wanted").await, "boom".into()).await.unwrap();
        repo.complete(&*tx, claim("wanted").await).await.unwrap();
        claim("wanted").await;
        repo.enqueue_raw(&*tx, "wanted", payload(), 0).await.unwrap();
        repo.enqueue_delayed(&*tx, "wanted", payload(), 0, chrono::Duration::hours(1)).await.unwrap();
        jobs::Entity::update_many()
            .col_expr(jobs::Column::Status, Expr::value("Pending"))
            .filter(jobs::Column::Id.eq(cut_off))
            .exec(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap();
        let before = all_jobs(&*tx).await;
        let types = ["wanted".to_owned(), "also wanted".to_owned()];

        assert_eq!(repo.make_failed_due(&*tx, &types).await.unwrap(), 2);

        let after = all_jobs(&*tx).await;
        assert_eq!(after.len(), before.len());
        for (before, after) in before.iter().zip(&after) {
            if [waiting.id, also_waiting.id].contains(&after.id) {
                assert!(after.scheduled_at <= Utc::now() && after.scheduled_at < before.scheduled_at);
                assert_eq!(after.scheduled_at, after.updated_at);
                assert_eq!((&after.status, after.attempt, after.version), (&JobStatus::Pending, 1, before.version + 1));
                assert_eq!(after.error_message.as_deref(), Some("boom"));
            } else {
                assert_eq!(format!("{after:?}"), format!("{before:?}"));
            }
        }

        assert_eq!(repo.make_failed_due(&*tx, &types).await.unwrap(), 0, "they are due already");
        assert_eq!(repo.make_failed_due(&*tx, &[]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn make_failed_due_handles_many_jobs_and_keeps_their_order() {
        const JOBS: u64 = 50_000;
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        // The first ones wait longest.
        let sql = format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {JOBS})
             INSERT INTO jobs (id, job_type, payload, status, priority, attempt, max_attempts, version, scheduled_at, created_at, updated_at)
             SELECT i, 'wanted', '{{}}', 'Pending', 0, 12, 3, 24, strftime('%Y-%m-%dT%H:%M:%S+00:00', 'now', (100000 - i) || ' seconds'),
             '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00' FROM n"
        );
        let db_tx = TransactionImpl::get_db_transaction(&*tx).unwrap();
        db_tx.execute_unprepared(&sql).await.unwrap();
        let new = repo.enqueue_raw(&*tx, "wanted", serde_json::json!({}), 0).await.unwrap();

        assert_eq!(repo.make_failed_due(&*tx, &["wanted".to_owned()]).await.unwrap(), JOBS);
        let later = repo.enqueue_raw(&*tx, "wanted", serde_json::json!({}), 0).await.unwrap();

        let raised = jobs::Entity::find().filter(jobs::Column::Version.eq(25)).count(db_tx).await.unwrap();
        assert_eq!(raised, JOBS);
        // What was due before, then these in the order they were queued.
        for expected in [new.id, 1, 2, 3] {
            let job = repo.claim_next(&*tx).await.unwrap().unwrap();
            assert_eq!(job.id, expected);
        }
        jobs::Entity::delete_many().filter(jobs::Column::Id.lte(50_000)).exec(db_tx).await.unwrap();
        assert_eq!(repo.claim_next(&*tx).await.unwrap().unwrap().id, later.id, "new mail comes after them");
    }

    // ─── count_pending_by_type
    // ────────────────────────────────────────────────

    #[tokio::test]
    async fn test_count_pending_by_type_counts_pending_and_running() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Two jobs of type "type_a", one of type "type_b".
        svc.job_repository().enqueue_raw(&*tx, "type_a", serde_json::json!({}), 0).await.unwrap();
        svc.job_repository().enqueue_raw(&*tx, "type_a", serde_json::json!({}), 0).await.unwrap();
        svc.job_repository().enqueue_raw(&*tx, "type_b", serde_json::json!({}), 0).await.unwrap();

        // Claim one type_a job (moves it to Running — should still be counted).
        svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        let count_a = svc.job_repository().count_pending_by_type(&*tx, "type_a").await.unwrap();
        let count_b = svc.job_repository().count_pending_by_type(&*tx, "type_b").await.unwrap();

        assert_eq!(count_a, 2); // 1 running + 1 pending
        assert_eq!(count_b, 1); // 1 pending
    }

    // ─── count_all_pending
    // ────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_count_all_pending_counts_pending_and_running() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Pending job.
        svc.job_repository().enqueue_raw(&*tx, "job_a", serde_json::json!({}), 0).await.unwrap();
        // Running job (claim it).
        svc.job_repository().enqueue_raw(&*tx, "job_b", serde_json::json!({}), 0).await.unwrap();
        svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        // Completed job.
        svc.job_repository().enqueue_raw(&*tx, "job_c", serde_json::json!({}), 0).await.unwrap();
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        svc.job_repository().complete(&*tx, claimed).await.unwrap();

        let count = svc.job_repository().count_all_pending(&*tx).await.unwrap();
        assert_eq!(count, 2); // pending + running, not completed
    }

    // ─── list_by_type
    // ─────────────────────────────────────────────────────────

    #[tokio::test]
    async fn list_by_type_walks_every_job_of_the_type_once() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        let mut expected = vec![];
        for n in 0..5 {
            repo.enqueue_raw(&*tx, "other", serde_json::json!({}), 0).await.unwrap();
            expected.push(repo.enqueue_raw(&*tx, "wanted", serde_json::json!({ "n": n }), 0).await.unwrap().id);
        }

        let mut seen = vec![];
        let mut after = 0;
        loop {
            let page = repo.list_by_type(&*tx, "wanted", after, 2).await.unwrap();
            assert!(page.len() <= 2);
            seen.extend(page.iter().map(|job| job.id));
            let Some(last) = page.last() else { break };
            after = last.id;
            // A server working meanwhile: one job changes, another is added.
            repo.claim_next(&*tx).await.unwrap();
            if seen.len() == 2 {
                expected.push(repo.enqueue_raw(&*tx, "wanted", serde_json::json!({ "n": 5 }), 0).await.unwrap().id);
            }
        }
        assert_eq!(seen, expected);
        assert_eq!(repo.list_by_type(&*tx, "missing", 0, 2).await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn list_by_type_returns_what_the_worker_recorded() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        for n in 0..4 {
            repo.enqueue_raw(&*tx, "test", serde_json::json!({ "n": n }), 0).await.unwrap();
        }
        let job = repo.claim_next(&*tx).await.unwrap().unwrap();
        let completed = repo.complete(&*tx, job).await.unwrap();
        let job = repo.claim_next(&*tx).await.unwrap().unwrap();
        let failed = repo.fail_terminal(&*tx, job, "boom".into()).await.unwrap();
        let running = repo.claim_next(&*tx).await.unwrap().unwrap();

        let jobs = repo.list_by_type(&*tx, "test", 0, 10).await.unwrap();

        let statuses: Vec<_> = jobs.iter().map(|job| job.status.clone()).collect();
        assert_eq!(statuses, [JobStatus::Completed, JobStatus::Failed, JobStatus::Running, JobStatus::Pending]);
        assert_eq!(jobs[0].completed_at, completed.completed_at);
        assert_eq!(jobs[1].id, failed.id);
        assert_eq!(jobs[1].payload, serde_json::json!({ "n": 1 }));
        assert_eq!(jobs[1].scheduled_at, failed.scheduled_at);
        assert_eq!(jobs[1].started_at, failed.started_at);
        assert_eq!(jobs[1].completed_at, failed.completed_at);
        assert_eq!(jobs[1].error_message.as_deref(), Some("boom"));
        assert_eq!(jobs[2].started_at, running.started_at);
        assert_eq!((jobs[3].started_at, jobs[3].completed_at, &jobs[3].error_message), (None, None, &None));
    }

    #[tokio::test]
    async fn list_by_type_fails_on_a_job_it_cannot_read() {
        let damages = [
            (jobs::Column::Status, Expr::value("Paused")),
            (jobs::Column::Payload, Expr::value("{not json")),
            (jobs::Column::CompletedAt, Expr::value("yesterday")),
        ];
        for (column, value) in damages {
            let svc = setup().await;
            let tx = svc.repository().begin().await.unwrap();
            let repo = svc.job_repository();
            repo.enqueue_raw(&*tx, "test", serde_json::json!({}), 0).await.unwrap();
            let broken_id = repo.enqueue_raw(&*tx, "test", serde_json::json!({}), 0).await.unwrap().id;
            jobs::Entity::update_many()
                .col_expr(column, value)
                .filter(jobs::Column::Id.eq(broken_id))
                .exec(TransactionImpl::get_db_transaction(&*tx).unwrap())
                .await
                .unwrap();

            let error = repo.list_by_type(&*tx, "test", 0, 10).await.unwrap_err();
            assert!(error.to_string().contains(&format!("job {broken_id}")), "{column:?}: {error}");
        }
    }

    #[tokio::test]
    async fn list_by_type_rejects_a_limit_of_zero() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let result = svc.job_repository().list_by_type(&*tx, "test", 0, 0).await;
        assert!(matches!(result, Err(Error::InvalidPageSize(0))));
    }

    // ─── list_unfinished_by_type
    // ──────────────────────────────────────────────

    #[tokio::test]
    async fn list_unfinished_by_type_returns_waiting_and_running_jobs() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        let mut ids = vec![];
        for _ in 0..4 {
            ids.push(repo.enqueue_raw(&*tx, "test", serde_json::json!({}), 0).await.unwrap().id);
        }
        let delayed = repo
            .enqueue_delayed(&*tx, "test", serde_json::json!({ "n": 1 }), 0, chrono::Duration::hours(1))
            .await
            .unwrap();
        repo.enqueue_raw(&*tx, "other", serde_json::json!({}), 0).await.unwrap();
        let job = repo.claim_next(&*tx).await.unwrap().unwrap();
        repo.complete(&*tx, job).await.unwrap();
        let job = repo.claim_next(&*tx).await.unwrap().unwrap();
        repo.fail_terminal(&*tx, job, "boom".into()).await.unwrap();
        repo.claim_next(&*tx).await.unwrap().unwrap();

        let jobs = repo.list_unfinished_by_type(&*tx, "test").await.unwrap();

        let found: Vec<_> = jobs.iter().map(|job| (job.id, job.status.clone())).collect();
        assert_eq!(
            found,
            [(ids[2], JobStatus::Running), (ids[3], JobStatus::Pending), (delayed.id, JobStatus::Pending)]
        );
        assert_eq!(jobs[2].payload, serde_json::json!({ "n": 1 }));

        let mut pages = vec![];
        let mut after = 0;
        loop {
            let page = repo.list_unfinished_after(&*tx, "test", after, 2).await.unwrap();
            let Some(last) = page.last() else { break };
            after = last.id;
            pages.extend(page);
        }
        assert_eq!(pages, jobs, "the same, page by page");
        let result = repo.list_unfinished_after(&*tx, "test", 0, 0).await;
        assert!(matches!(result, Err(Error::InvalidPageSize(0))));
    }

    #[tokio::test]
    async fn list_unfinished_by_type_fails_on_a_job_it_cannot_read() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        let id = repo.enqueue_raw(&*tx, "test", serde_json::json!({}), 0).await.unwrap().id;
        jobs::Entity::update_many()
            .col_expr(jobs::Column::Payload, Expr::value("{not json"))
            .exec(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap();

        let error = repo.list_unfinished_by_type(&*tx, "test").await.unwrap_err();

        assert!(error.to_string().contains(&format!("job {id}")), "{error}");
    }

    #[tokio::test]
    async fn list_unfinished_after_returns_null_for_a_payload_that_is_not_json() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        let repo = svc.job_repository();
        let bad = repo.enqueue_raw(&*tx, "test", serde_json::json!({}), 0).await.unwrap().id;
        jobs::Entity::update_many()
            .col_expr(jobs::Column::Payload, Expr::value("{not json"))
            .exec(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap();
        let good = repo.enqueue_raw(&*tx, "test", serde_json::json!({ "n": 1 }), 0).await.unwrap().id;

        let jobs = repo.list_unfinished_after(&*tx, "test", 0, 10).await.unwrap();

        let found: Vec<_> = jobs.into_iter().map(|job| (job.id, job.payload)).collect();
        assert_eq!(found, [(bad, serde_json::Value::Null), (good, serde_json::json!({ "n": 1 }))]);
    }

    // ─── delete_old_jobs
    // ──────────────────────────────────────────────────────

    #[tokio::test]
    async fn test_delete_old_jobs_deletes_completed_before_cutoff() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Enqueue and complete a job.
        svc.job_repository().enqueue_raw(&*tx, "old_job", serde_json::json!({}), 0).await.unwrap();
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        svc.job_repository().complete(&*tx, claimed).await.unwrap();

        // Use a cutoff in the future — everything is "old".
        let cutoff = chrono::Utc::now() + chrono::Duration::hours(1);
        let deleted = svc.job_repository().delete_old_jobs(&*tx, cutoff).await.unwrap();

        assert_eq!(deleted, 1);
    }

    #[tokio::test]
    async fn test_delete_old_jobs_does_not_delete_pending_or_running() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Pending job.
        svc.job_repository().enqueue_raw(&*tx, "pending_job", serde_json::json!({}), 0).await.unwrap();
        // Running job.
        svc.job_repository().enqueue_raw(&*tx, "running_job", serde_json::json!({}), 0).await.unwrap();
        svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();

        let cutoff = chrono::Utc::now() + chrono::Duration::hours(1);
        let deleted = svc.job_repository().delete_old_jobs(&*tx, cutoff).await.unwrap();

        assert_eq!(deleted, 0);
    }

    #[tokio::test]
    async fn test_delete_old_jobs_does_not_delete_recent() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Enqueue and complete a job.
        svc.job_repository().enqueue_raw(&*tx, "recent_job", serde_json::json!({}), 0).await.unwrap();
        let claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        svc.job_repository().complete(&*tx, claimed).await.unwrap();

        // Cutoff in the past — nothing is old enough.
        let cutoff = chrono::Utc::now() - chrono::Duration::hours(1);
        let deleted = svc.job_repository().delete_old_jobs(&*tx, cutoff).await.unwrap();

        assert_eq!(deleted, 0);
    }

    #[tokio::test]
    async fn test_delete_old_jobs_deletes_failed_before_cutoff() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Enqueue, claim, then exhaust retries to make it Failed.
        svc.job_repository().enqueue_raw(&*tx, "failed_job", serde_json::json!({}), 0).await.unwrap();
        let mut claimed = svc.job_repository().claim_next(&*tx).await.unwrap().unwrap();
        claimed.attempt = claimed.max_attempts.unwrap(); // simulate exhausted retries
        svc.job_repository().fail(&*tx, claimed, "fatal".to_owned()).await.unwrap();

        let cutoff = chrono::Utc::now() + chrono::Duration::hours(1);
        let deleted = svc.job_repository().delete_old_jobs(&*tx, cutoff).await.unwrap();

        assert_eq!(deleted, 1);
    }
}

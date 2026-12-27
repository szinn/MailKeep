use std::{sync::Arc, time::Duration};

use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle};

use crate::{
    CoreServices, Error,
    jobs::{Job, JobRepository, JobService},
    repository::{Repository, transaction},
};

/// What becomes of a failed job.
#[derive(Debug, PartialEq, Eq)]
struct RetryDecision {
    /// The error may be retried, subject to the job's attempt limit.
    retryable: bool,
    /// This failure is final: not retryable, or the last attempt is used up.
    terminal: bool,
}

/// Applies the job type's retry policy to a failed job, putting the type's
/// attempt limit (if it has one) on `job` for [`JobRepository::fail`] to use.
fn apply_retry_policy(job_service: &dyn JobService, job: &mut Job, error: &Error) -> RetryDecision {
    if let Some(max_attempts) = job_service.handler_max_attempts(&job.job_type) {
        job.max_attempts = max_attempts;
    }
    let retryable = job_service.handler_should_retry(&job.job_type, error);
    RetryDecision {
        retryable,
        terminal: !retryable || job.attempt >= job.max_attempts,
    }
}

pub(crate) struct JobWorker {
    job_service: Arc<dyn JobService>,
    repository: Arc<dyn Repository>,
    job_repo: Arc<dyn JobRepository>,
    poll_interval: Duration,
    notify: Arc<tokio::sync::Notify>,
}

impl JobWorker {
    pub(crate) fn new(
        job_service: Arc<dyn JobService>,
        repository: Arc<dyn Repository>,
        job_repo: Arc<dyn JobRepository>,
        poll_interval: Duration,
        notify: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            job_service,
            repository,
            job_repo,
            poll_interval,
            notify,
        }
    }
}

impl IntoSubsystem<Error> for JobWorker {
    async fn run(self, subsys: &mut SubsystemHandle) -> Result<(), Error> {
        let job_repo = self.job_repo;
        let repository = self.repository;
        let job_service = self.job_service;
        let poll_interval = self.poll_interval;
        let notify = self.notify;

        loop {
            // Top-of-loop shutdown check — covers shutdown firing while
            // no work is happening between claim attempts.
            if subsys.is_shutdown_requested() {
                tracing::info!("JobWorker shutting down...");
                break;
            }

            // Subscribe to wake notifications BEFORE checking the queue.
            // Any notify_waiters() fired between enable() and the await
            // in the None-branch below is delivered to this pinned future,
            // closing the edge-trigger race window of notify_waiters().
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            // Try to claim a job.
            let claimed = {
                let job_repo = job_repo.clone();
                match transaction(&*repository, |tx| Box::pin(async move { job_repo.claim_next(tx).await })).await {
                    Ok(j) => j,
                    Err(e) if e.is_transient() => {
                        tracing::warn!("DB unavailable in worker (claim_next), pausing 10s: {e}");
                        tokio::select! {
                            () = subsys.on_shutdown_requested() => {
                                tracing::info!("JobWorker shutting down...");
                                break;
                            }
                            () = tokio::time::sleep(Duration::from_secs(10)) => {}
                        }
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            };

            let Some(job) = claimed else {
                // No work right now — wait for shutdown, OR an enqueue wake
                // (possibly already delivered to `notified` above), OR the
                // fallback poll heartbeat.
                tokio::select! {
                    () = subsys.on_shutdown_requested() => {
                        tracing::info!("JobWorker shutting down...");
                        break;
                    }
                    () = notified => {}
                    () = tokio::time::sleep(poll_interval) => {}
                }
                continue;
            };

            // Dispatch the job's handler, then commit success/failure.
            let job_type = job.job_type.clone();
            let payload = job.payload.clone();
            let job_id = job.id;
            let started = std::time::Instant::now();

            match job_service.dispatch(&job_type, payload).await {
                Ok(()) => {
                    let job_repo = job_repo.clone();
                    match transaction(&*repository, |tx| {
                        let job = job.clone();
                        Box::pin(async move { job_repo.complete(tx, job).await })
                    })
                    .await
                    {
                        Ok(_) => {
                            let elapsed_ms = started.elapsed().as_millis() as u64;
                            if job_service.handler_quiet(&job_type) {
                                tracing::debug!(job_type, job_id, elapsed_ms, "job completed");
                            } else {
                                tracing::info!(job_type, job_id, elapsed_ms, "job completed");
                            }
                        }
                        Err(e) if e.is_transient() => {
                            tracing::warn!("DB unavailable in worker (complete), pausing 10s: {e}");
                            tokio::select! {
                                () = subsys.on_shutdown_requested() => {
                                    tracing::info!("JobWorker shutting down...");
                                    break;
                                }
                                () = tokio::time::sleep(Duration::from_secs(10)) => {}
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }
                Err(e) => {
                    let mut job = job;
                    let RetryDecision { retryable, terminal } = apply_retry_policy(&*job_service, &mut job, &e);
                    tracing::error!(job_type, job_id, error = %e, terminal, "job handler failed");
                    let msg = e.to_string();
                    let job_repo = job_repo.clone();
                    match transaction(&*repository, |tx| {
                        let job = job.clone();
                        let msg = msg.clone();
                        Box::pin(async move {
                            if retryable {
                                job_repo.fail(tx, job, msg).await
                            } else {
                                job_repo.fail_terminal(tx, job, msg).await
                            }
                        })
                    })
                    .await
                    {
                        Ok(_) => {}
                        Err(e) if e.is_transient() => {
                            tracing::warn!("DB unavailable in worker (fail), pausing 10s: {e}");
                            tokio::select! {
                                () = subsys.on_shutdown_requested() => {
                                    tracing::info!("JobWorker shutting down...");
                                    break;
                                }
                                () = tokio::time::sleep(Duration::from_secs(10)) => {}
                            }
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            // Loop back immediately — no inter-job sleep.
        }

        Ok(())
    }
}

pub(crate) struct JobWorkerSubsystem {
    concurrency: usize,
    job_service: Arc<dyn JobService>,
    job_repo: Arc<dyn JobRepository>,
    repository: Arc<dyn Repository>,
    notify: Arc<tokio::sync::Notify>,
}

impl IntoSubsystem<Error> for JobWorkerSubsystem {
    async fn run(self, subsys: &mut SubsystemHandle) -> Result<(), Error> {
        tracing::info!("JobWorkerSubsystem starting {} workers...", self.concurrency);

        // Crash recovery: reset any jobs left running from a previous crash.
        let job_repo = self.job_repo.clone();
        let repository = self.repository.clone();

        let reset = transaction(&*repository, |tx| {
            let job_repo = job_repo.clone();
            Box::pin(async move { job_repo.reset_running_to_pending(tx).await })
        })
        .await?;

        if reset > 0 {
            tracing::warn!("reset {} running jobs to pending after startup", reset);
        }

        for i in 0..self.concurrency {
            let worker = JobWorker::new(
                self.job_service.clone(),
                self.repository.clone(),
                self.job_repo.clone(),
                Duration::from_secs(5),
                self.notify.clone(),
            );
            subsys.start(SubsystemBuilder::new(format!("job-worker-{i}"), worker.into_subsystem()));
        }

        tracing::info!("JobWorkerSubsystem started");

        subsys.on_shutdown_requested().await;
        Ok(())
    }
}

pub(crate) fn create_job_worker_subsystem(core: &Arc<CoreServices>) -> JobWorkerSubsystem {
    let concurrency = core.job_concurrency.max(1);
    JobWorkerSubsystem {
        concurrency,
        job_service: core.job_service.clone(),
        job_repo: core.repository_service.job_repository().clone(),
        repository: core.repository_service.repository().clone(),
        notify: core.wake_notify.clone(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{RetryDecision, apply_retry_policy};
    use crate::{
        Error, RepositoryError,
        jobs::{Job, JobHandler, JobService, JobServiceExt, JobStatus, create_job_service},
    };

    struct DefaultPolicyHandler;

    impl JobHandler for DefaultPolicyHandler {
        const JOB_TYPE: &'static str = "test.default_policy";
        const DISPLAY_NAME: &'static str = "Default Policy";
        type Payload = serde_json::Value;

        async fn handle(&self, _payload: serde_json::Value) -> Result<(), Error> {
            Ok(())
        }
    }

    struct PersistentHandler;

    impl JobHandler for PersistentHandler {
        const JOB_TYPE: &'static str = "test.persistent";
        const DISPLAY_NAME: &'static str = "Persistent";
        const MAX_ATTEMPTS: Option<i16> = Some(10);
        type Payload = serde_json::Value;

        fn should_retry(&self, _error: &Error) -> bool {
            true
        }

        async fn handle(&self, _payload: serde_json::Value) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Retries one permanent error and refuses everything else, transient
    /// errors included.
    struct SelectiveHandler;

    impl JobHandler for SelectiveHandler {
        const JOB_TYPE: &'static str = "test.selective";
        const DISPLAY_NAME: &'static str = "Selective";
        type Payload = serde_json::Value;

        fn should_retry(&self, error: &Error) -> bool {
            matches!(error, Error::Infrastructure(_))
        }

        async fn handle(&self, _payload: serde_json::Value) -> Result<(), Error> {
            Ok(())
        }
    }

    fn job_service() -> Arc<dyn JobService> {
        let repository_service = Arc::new(
            crate::repository::testing::default_repository_service_builder()
                .build()
                .expect("all fields provided"),
        );
        let (service, _notify) = create_job_service(repository_service);
        service.register(DefaultPolicyHandler);
        service.register(PersistentHandler);
        service.register(SelectiveHandler);
        service
    }

    /// A claimed job as the adapter returns it: `max_attempts` is the stored 3.
    fn claimed_job(job_type: &str, attempt: i16) -> Job {
        let now = chrono::Utc::now();
        Job {
            id: 1,
            job_type: job_type.to_owned(),
            payload: serde_json::json!({}),
            status: JobStatus::Running,
            priority: 0,
            attempt,
            max_attempts: 3,
            version: 1,
            scheduled_at: now,
            started_at: Some(now),
            completed_at: None,
            error_message: None,
            created_at: now,
            updated_at: now,
        }
    }

    fn permanent() -> Error {
        Error::Infrastructure("permanent".into())
    }

    fn transient() -> Error {
        Error::StorageUnavailable("transient".into())
    }

    /// Returns the decision and the attempt limit left on the job.
    fn decide(job_type: &str, attempt: i16, error: &Error) -> (RetryDecision, i16) {
        let mut job = claimed_job(job_type, attempt);
        let decision = apply_retry_policy(&*job_service(), &mut job, error);
        (decision, job.max_attempts)
    }

    const RETRY: RetryDecision = RetryDecision {
        retryable: true,
        terminal: false,
    };
    const EXHAUSTED: RetryDecision = RetryDecision {
        retryable: true,
        terminal: true,
    };
    const REJECTED: RetryDecision = RetryDecision {
        retryable: false,
        terminal: true,
    };

    #[test]
    fn default_policy_rejects_permanent_error_on_first_attempt() {
        assert_eq!(decide("test.default_policy", 1, &permanent()), (REJECTED, 3));
    }

    #[test]
    fn default_policy_gives_transient_error_three_attempts() {
        assert_eq!(decide("test.default_policy", 2, &transient()), (RETRY, 3));
        assert_eq!(decide("test.default_policy", 3, &transient()), (EXHAUSTED, 3));
    }

    #[test]
    fn own_policy_retries_permanent_error_up_to_own_limit() {
        assert_eq!(decide("test.persistent", 1, &permanent()), (RETRY, 10));
        assert_eq!(decide("test.persistent", 9, &permanent()), (RETRY, 10));
        assert_eq!(decide("test.persistent", 10, &permanent()), (EXHAUSTED, 10));
    }

    #[test]
    fn own_limit_applies_to_transient_errors_too() {
        assert_eq!(decide("test.persistent", 3, &transient()), (RETRY, 10));
    }

    #[test]
    fn own_policy_can_retry_one_error_and_refuse_another() {
        assert_eq!(decide("test.selective", 1, &permanent()), (RETRY, 3));
        assert_eq!(decide("test.selective", 3, &permanent()), (EXHAUSTED, 3));
        assert_eq!(decide("test.selective", 1, &Error::Validation("bad".into())), (REJECTED, 3));
        assert_eq!(decide("test.selective", 1, &transient()), (REJECTED, 3));
    }

    #[test]
    fn unregistered_type_keeps_default_policy() {
        assert_eq!(decide("test.unknown", 1, &permanent()), (REJECTED, 3));
        assert_eq!(decide("test.unknown", 1, &transient()), (RETRY, 3));
    }

    #[test]
    fn transient_connection_error_is_transient() {
        let e = Error::RepositoryError(RepositoryError::Connection("gone".into()));
        assert!(e.is_transient(), "connection error must be transient");
    }

    #[test]
    fn infrastructure_error_is_not_transient() {
        let e = Error::Infrastructure("bad query".into());
        assert!(!e.is_transient(), "infrastructure error must not be transient");
    }
}

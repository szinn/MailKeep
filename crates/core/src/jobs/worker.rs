use std::{cmp::Ordering, panic::AssertUnwindSafe, sync::Arc, time::Duration};

use futures::FutureExt;
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle};
use tracing::Level;

use crate::{
    CoreServices, Error, RepositoryError,
    crash::crash_text,
    jobs::{AttemptLimit, Job, JobRepository, JobService},
    repository::{Repository, transaction},
};

/// How long a worker waits after a database error before it tries again.
pub(crate) const RETRY_PAUSE: Duration = Duration::from_secs(10);

/// The attempt of a job without a limit whose failure is logged as an error,
/// although the job goes on. Later ones are logged at DEBUG.
const REPORTED_ATTEMPT: i16 = 10;

/// What becomes of a failed job.
#[derive(Debug, PartialEq, Eq)]
struct RetryDecision {
    /// The error may be retried, subject to the job's attempt limit.
    retryable: bool,
    /// This failure is final: not retryable, or the last attempt is used up.
    terminal: bool,
}

/// Applies the job type's retry policy to a failed job. If the type sets an
/// attempt limit, `job` gets it for [`JobRepository::fail`] to use;
/// [`AttemptLimit::Unlimited`] removes the stored one.
fn apply_retry_policy(job_service: &dyn JobService, job: &mut Job, error: &Error) -> RetryDecision {
    match job_service.handler_max_attempts(&job.job_type) {
        Some(AttemptLimit::Attempts(max_attempts)) => job.max_attempts = Some(max_attempts),
        Some(AttemptLimit::Unlimited) => job.max_attempts = None,
        None => {}
    }
    let retryable = job_service.handler_should_retry(&job.job_type, error);
    RetryDecision {
        retryable,
        terminal: !retryable || !job.has_attempts_left(),
    }
}

/// The log level for a failed attempt, after [`apply_retry_policy`].
fn failure_level(job: &Job, terminal: bool) -> Level {
    if terminal {
        return Level::ERROR;
    }
    if job.max_attempts.is_some() {
        return Level::WARN;
    }
    match job.attempt.cmp(&REPORTED_ATTEMPT) {
        Ordering::Less => Level::WARN,
        Ordering::Equal => Level::ERROR,
        Ordering::Greater => Level::DEBUG,
    }
}

/// Runs the job's handler, and turns a panic in it into an error. Otherwise it
/// would stop the server, and again at every start, which resets the job.
///
/// A transaction the job had open is rolled back when dropped. State that a
/// handler shares with other code must survive a panic, such as the search
/// index writer.
async fn run_handler(job_service: &dyn JobService, job: &Job) -> Result<(), Error> {
    let run = async { job_service.dispatch(&job.job_type, job.payload.clone()).await };
    let result = AssertUnwindSafe(run).catch_unwind().await;
    result.unwrap_or_else(|panic| Err(Error::JobCrashed(crash_text(&*panic))))
}

/// Waits before a database action is tried again. Ends at once when shutdown is
/// requested.
async fn pause_after_error(subsys: &SubsystemHandle, pause: Duration, action: &str, error: &Error) {
    tracing::warn!("DB unavailable in worker ({action}), pausing {pause:?}: {error}");
    tokio::select! {
        () = subsys.on_shutdown_requested() => {}
        () = tokio::time::sleep(pause) => {}
    }
}

pub(crate) struct JobWorker {
    job_service: Arc<dyn JobService>,
    repository: Arc<dyn Repository>,
    job_repo: Arc<dyn JobRepository>,
    poll_interval: Duration,
    retry_pause: Duration,
    notify: Arc<tokio::sync::Notify>,
}

impl JobWorker {
    pub(crate) fn new(
        job_service: Arc<dyn JobService>,
        repository: Arc<dyn Repository>,
        job_repo: Arc<dyn JobRepository>,
        poll_interval: Duration,
        retry_pause: Duration,
        notify: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            job_service,
            repository,
            job_repo,
            poll_interval,
            retry_pause,
            notify,
        }
    }
}

/// How a job ended, as it is saved.
#[derive(Clone)]
enum JobResult {
    Completed,
    Failed { message: String, retryable: bool },
}

impl JobWorker {
    /// Saves a job's result. Tries at least once, and after any error waits and
    /// tries again until shutdown is requested. Returns whether it was saved.
    async fn save_result(&self, subsys: &SubsystemHandle, job: &Job, result: &JobResult) -> bool {
        let action = match result {
            JobResult::Completed => "complete",
            JobResult::Failed { .. } => "fail",
        };
        loop {
            match self.try_save_result(job.clone(), result.clone()).await {
                Ok(_) => return true,
                // Or an earlier try worked although it reported an error.
                Err(Error::RepositoryError(RepositoryError::Conflict)) => {
                    tracing::warn!(job_type = job.job_type, job_id = job.id, "job was changed elsewhere; its result was dropped");
                    return false;
                }
                Err(e) => pause_after_error(subsys, self.retry_pause, action, &e).await,
            }
            if subsys.is_shutdown_requested() {
                return false;
            }
        }
    }

    async fn try_save_result(&self, job: Job, result: JobResult) -> Result<Job, Error> {
        let job_repo = self.job_repo.clone();
        transaction(&*self.repository, |tx| {
            Box::pin(async move {
                match result {
                    JobResult::Completed => job_repo.complete(tx, job).await,
                    JobResult::Failed { message, retryable: true } => job_repo.fail(tx, job, message).await,
                    JobResult::Failed { message, retryable: false } => job_repo.fail_terminal(tx, job, message).await,
                }
            })
        })
        .await
    }
}

impl IntoSubsystem<Error> for JobWorker {
    async fn run(self, subsys: &mut SubsystemHandle) -> Result<(), Error> {
        loop {
            // Top-of-loop shutdown check — covers shutdown firing while
            // no work is happening between claim attempts, or during a pause.
            if subsys.is_shutdown_requested() {
                tracing::info!("JobWorker shutting down...");
                break;
            }

            // Subscribe to wake notifications BEFORE checking the queue.
            // Any notify_waiters() fired between enable() and the await
            // in the None-branch below is delivered to this pinned future,
            // closing the edge-trigger race window of notify_waiters().
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            // Try to claim a job.
            let claimed = {
                let job_repo = self.job_repo.clone();
                match transaction(&*self.repository, |tx| Box::pin(async move { job_repo.claim_next(tx).await })).await {
                    Ok(j) => j,
                    Err(e) => {
                        pause_after_error(subsys, self.retry_pause, "claim_next", &e).await;
                        continue;
                    }
                }
            };

            let Some(mut job) = claimed else {
                // No work right now — wait for shutdown, OR an enqueue wake
                // (possibly already delivered to `notified` above), OR the
                // fallback poll heartbeat.
                tokio::select! {
                    () = subsys.on_shutdown_requested() => {
                        tracing::info!("JobWorker shutting down...");
                        break;
                    }
                    () = notified => {}
                    () = tokio::time::sleep(self.poll_interval) => {}
                }
                continue;
            };

            // Dispatch the job's handler, then save success/failure.
            let job_type = job.job_type.clone();
            let job_id = job.id;
            let started = std::time::Instant::now();

            match run_handler(&*self.job_service, &job).await {
                Ok(()) => {
                    // Without the time it takes to save, which can be hours.
                    let elapsed_ms = started.elapsed().as_millis() as u64;
                    if self.save_result(subsys, &job, &JobResult::Completed).await {
                        if self.job_service.handler_quiet(&job_type) {
                            tracing::debug!(job_type, job_id, elapsed_ms, "job completed");
                        } else {
                            tracing::info!(job_type, job_id, elapsed_ms, "job completed");
                        }
                    }
                }
                Err(e) => {
                    let RetryDecision { retryable, terminal } = apply_retry_policy(&*self.job_service, &mut job, &e);
                    match failure_level(&job, terminal) {
                        Level::ERROR => tracing::error!(job_type, job_id, error = %e, terminal, "job handler failed"),
                        Level::WARN => tracing::warn!(job_type, job_id, error = %e, terminal, "job handler failed"),
                        _ => tracing::debug!(job_type, job_id, error = %e, terminal, "job handler failed"),
                    }
                    let result = JobResult::Failed {
                        message: e.to_string(),
                        retryable,
                    };
                    self.save_result(subsys, &job, &result).await;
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
    retry_pause: Duration,
    notify: Arc<tokio::sync::Notify>,
}

impl JobWorkerSubsystem {
    /// Makes jobs without an attempt limit due now if they wait after a
    /// failure, because a restart often follows a repair.
    async fn try_waiting_jobs(&self) -> Result<(), Error> {
        let job_types = self.job_service.unlimited_job_types();
        if job_types.is_empty() {
            return Ok(());
        }
        let job_repo = self.job_repo.clone();
        let count = transaction(&*self.repository, |tx| Box::pin(async move { job_repo.make_failed_due(tx, &job_types).await })).await?;
        if count > 0 {
            tracing::info!(count, "trying again to process stored messages");
        }
        Ok(())
    }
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

        // First without the workers, so that no job fails and is made due again
        // in the same start.
        let mut waiting_jobs = self.try_waiting_jobs().await;

        for i in 0..self.concurrency {
            let worker = JobWorker::new(
                self.job_service.clone(),
                self.repository.clone(),
                self.job_repo.clone(),
                Duration::from_secs(5),
                self.retry_pause,
                self.notify.clone(),
            );
            subsys.start(SubsystemBuilder::new(format!("job-worker-{i}"), worker.into_subsystem()));
        }

        tracing::info!("JobWorkerSubsystem started");

        // The workers don't wait for this.
        while let Err(e) = waiting_jobs {
            pause_after_error(subsys, self.retry_pause, "make_failed_due", &e).await;
            if subsys.is_shutdown_requested() {
                return Ok(());
            }
            waiting_jobs = self.try_waiting_jobs().await;
        }

        subsys.on_shutdown_requested().await;
        Ok(())
    }
}

pub(crate) fn create_job_worker_subsystem(core: &Arc<CoreServices>, retry_pause: Duration) -> JobWorkerSubsystem {
    let concurrency = core.job_concurrency.max(1);
    JobWorkerSubsystem {
        concurrency,
        job_service: core.job_service.clone(),
        job_repo: core.repository_service.job_repository().clone(),
        repository: core.repository_service.repository().clone(),
        retry_pause,
        notify: core.wake_notify.clone(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use tokio::sync::Notify;
    use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle, Toplevel};
    use tracing::Level;

    use super::{JobWorker, JobWorkerSubsystem, RetryDecision, apply_retry_policy, run_handler};
    use crate::{
        Error, RepositoryError,
        jobs::{AttemptLimit, Job, JobHandler, JobService, JobServiceExt, JobStatus, create_job_service, repository::MockJobRepository},
        repository::testing::make_mock_repo,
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
        const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Attempts(10));
        type Payload = serde_json::Value;

        fn should_retry(&self, _error: &Error) -> bool {
            true
        }

        async fn handle(&self, _payload: serde_json::Value) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Refuses only a validation error.
    struct UnlimitedHandler;

    impl JobHandler for UnlimitedHandler {
        const JOB_TYPE: &'static str = "test.unlimited";
        const DISPLAY_NAME: &'static str = "Unlimited";
        const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Unlimited);
        type Payload = String;

        fn should_retry(&self, error: &Error) -> bool {
            !matches!(error, Error::Validation(_))
        }

        async fn handle(&self, payload: String) -> Result<(), Error> {
            fail_as(&payload)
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
        service.register(UnlimitedHandler);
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
            max_attempts: Some(3),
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
    fn decide(job_type: &str, attempt: i16, error: &Error) -> (RetryDecision, Option<i16>) {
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
        assert_eq!(decide("test.default_policy", 1, &permanent()), (REJECTED, Some(3)));
    }

    #[test]
    fn default_policy_gives_transient_error_three_attempts() {
        assert_eq!(decide("test.default_policy", 2, &transient()), (RETRY, Some(3)));
        assert_eq!(decide("test.default_policy", 3, &transient()), (EXHAUSTED, Some(3)));
    }

    #[test]
    fn own_policy_retries_permanent_error_up_to_own_limit() {
        assert_eq!(decide("test.persistent", 1, &permanent()), (RETRY, Some(10)));
        assert_eq!(decide("test.persistent", 9, &permanent()), (RETRY, Some(10)));
        assert_eq!(decide("test.persistent", 10, &permanent()), (EXHAUSTED, Some(10)));
    }

    #[test]
    fn a_job_type_without_a_limit_ends_only_with_an_error_it_refuses() {
        for attempt in [1, 3, 10, 11, i16::MAX] {
            assert_eq!(decide("test.unlimited", attempt, &permanent()), (RETRY, None));
            assert_eq!(decide("test.unlimited", attempt, &transient()), (RETRY, None));
            assert_eq!(decide("test.unlimited", attempt, &Error::Validation("bad".into())), (REJECTED, None));
        }
    }

    #[test]
    fn own_limit_applies_to_transient_errors_too() {
        assert_eq!(decide("test.persistent", 3, &transient()), (RETRY, Some(10)));
    }

    #[test]
    fn own_policy_can_retry_one_error_and_refuse_another() {
        assert_eq!(decide("test.selective", 1, &permanent()), (RETRY, Some(3)));
        assert_eq!(decide("test.selective", 3, &permanent()), (EXHAUSTED, Some(3)));
        assert_eq!(decide("test.selective", 1, &Error::Validation("bad".into())), (REJECTED, Some(3)));
        assert_eq!(decide("test.selective", 1, &transient()), (REJECTED, Some(3)));
    }

    #[test]
    fn unregistered_type_keeps_default_policy() {
        assert_eq!(decide("test.unknown", 1, &permanent()), (REJECTED, Some(3)));
        assert_eq!(decide("test.unknown", 1, &transient()), (RETRY, Some(3)));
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

    // ─── Crashes ─────────────────────────────────────────────────────────────

    /// Panics where its payload says.
    struct CrashingHandler;

    struct CrashingPayload(String);

    impl<'de> serde::Deserialize<'de> for CrashingPayload {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            let place = String::deserialize(deserializer)?;
            assert!(place != "decoding", "simulated");
            Ok(Self(place))
        }
    }

    impl JobHandler for CrashingHandler {
        const JOB_TYPE: &'static str = "test.crashing";
        const DISPLAY_NAME: &'static str = "Crashing";
        type Payload = CrashingPayload;

        // Not an async fn, which can't panic before its future exists.
        fn handle(&self, CrashingPayload(place): CrashingPayload) -> impl Future<Output = Result<(), Error>> + Send {
            assert!(place != "before the future", "simulated");
            async move {
                assert!(place != "before the first await", "simulated");
                tokio::task::yield_now().await;
                assert!(place != "after an await", "simulated");
                assert!(place != "with mail in the text", "can't parse {place}");
                Ok(())
            }
        }
    }

    #[tokio::test]
    async fn a_crash_anywhere_in_a_job_is_an_error_without_private_text() {
        const SIMULATED: &str = "the job crashed: simulated";
        let service = job_service();
        service.register(CrashingHandler);
        for (place, expected) in [
            ("decoding", SIMULATED),
            ("before the future", SIMULATED),
            ("before the first await", SIMULATED),
            ("after an await", SIMULATED),
            ("with mail in the text", "the job crashed: (left out, since it may be private)"),
        ] {
            let mut job = claimed_job("test.crashing", 1);
            job.payload = place.into();

            let error = run_handler(&*service, &job).await.unwrap_err();

            assert!(matches!(error, Error::JobCrashed(_)), "{place}: {error:?}");
            assert_eq!(error.to_string(), expected, "{place}");
        }
    }

    #[test]
    fn a_crash_is_retried_only_if_the_job_type_retries_permanent_errors() {
        let crash = Error::JobCrashed("simulated");
        assert_eq!(decide("test.default_policy", 1, &crash), (REJECTED, Some(3)));
        assert_eq!(decide("test.persistent", 9, &crash), (RETRY, Some(10)));
        assert_eq!(decide("test.persistent", 10, &crash), (EXHAUSTED, Some(10)));
    }

    // ─── Database errors ─────────────────────────────────────────────────────

    /// The log lines of this module, each with its fields.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<(Level, String)>>>);

    impl Logs {
        /// Takes the lines about failed attempts.
        fn take_failures(&self) -> Vec<(Level, String)> {
            self.0
                .lock()
                .unwrap()
                .extract_if(.., |(_, line)| line.starts_with("job handler failed"))
                .collect()
        }

        /// Takes the lines above INFO, which must be warnings.
        fn take_warnings(&self) -> Vec<String> {
            let lines: Vec<_> = self.0.lock().unwrap().extract_if(.., |(level, _)| *level <= Level::WARN).collect();
            assert!(lines.iter().all(|(level, _)| *level == Level::WARN), "{lines:?}");
            lines.into_iter().map(|(_, line)| line).collect()
        }
    }

    struct Line(String);

    impl tracing::field::Visit for Line {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0.insert_str(0, &format!("{value:?}"));
            } else {
                self.0 = format!("{} {field}={value:?}", self.0);
            }
        }
    }

    impl tracing::Subscriber for Logs {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.target().starts_with("mk_core::jobs::worker") && *metadata.level() <= Level::DEBUG
        }

        fn event(&self, event: &tracing::Event<'_>) {
            let mut line = Line(String::new());
            event.record(&mut line);
            self.0.lock().unwrap().push((*event.metadata().level(), line.0));
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn start_worker(worker: JobWorker) -> impl FnOnce(&mut SubsystemHandle) + Send + 'static {
        |s| {
            s.start(SubsystemBuilder::new("worker", worker.into_subsystem()));
        }
    }

    async fn run_until(start: impl FnOnce(&mut SubsystemHandle) + Send + 'static, done: Arc<Notify>) {
        let server = Toplevel::new(async move |s: &mut SubsystemHandle| {
            start(s);
            tokio::select! {
                () = done.notified() => s.request_shutdown(),
                () = s.on_shutdown_requested() => {}
            }
        })
        .handle_shutdown_requests(Duration::from_secs(1));
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("the worker must go on")
            .expect("the worker must not stop the server");
    }

    /// Runs `job` until the worker looks for the next one. Saving returns each
    /// of `errors` in turn, then works. Returns the save function called each
    /// time with the job it got, and the log.
    async fn run_job(service: Arc<dyn JobService>, job: Job, errors: Vec<RepositoryError>) -> (Vec<(&'static str, Job)>, Logs) {
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        let calls = Arc::new(Mutex::new(vec![]));
        let errors = Arc::new(Mutex::new(VecDeque::from(errors)));
        let save = |name: &'static str| {
            let (calls, errors) = (calls.clone(), errors.clone());
            move |job: Job| {
                calls.lock().unwrap().push((name, job.clone()));
                let error = errors.lock().unwrap().pop_front();
                Box::pin(std::future::ready(error.map_or(Ok(job), |e| Err(e.into()))))
            }
        };
        let (complete, fail, fail_terminal) = (save("complete"), save("fail"), save("fail_terminal"));

        let next_claim = Arc::new(Notify::new());
        let mut jobs = MockJobRepository::new();
        let mut job = Some(job);
        let claimed_again = next_claim.clone();
        jobs.expect_claim_next().returning(move |_| {
            let job = job.take();
            if job.is_none() {
                claimed_again.notify_one();
            }
            Box::pin(std::future::ready(Ok(job)))
        });
        jobs.expect_complete().returning(move |_, job| complete(job));
        jobs.expect_fail().returning(move |_, job, _| fail(job));
        jobs.expect_fail_terminal().returning(move |_, job, _| fail_terminal(job));

        let worker = JobWorker::new(
            service,
            Arc::new(make_mock_repo()),
            Arc::new(jobs),
            Duration::from_secs(60),
            Duration::from_millis(1),
            Arc::new(Notify::new()),
        );
        run_until(start_worker(worker), next_claim).await;

        let calls = calls.lock().unwrap().clone();
        (calls, logs)
    }

    /// Runs one job whose handler returns `result`. Returns the save function
    /// called each time, and the warnings about saving.
    async fn save_with_errors(result: Result<(), Error>, errors: Vec<RepositoryError>) -> (Vec<&'static str>, Vec<String>) {
        let mut service = crate::jobs::service::MockJobService::new();
        service
            .expect_dispatch()
            .times(1)
            .returning(move |_, _| Box::pin(std::future::ready(result.clone())));
        service.expect_handler_quiet().return_const(false);
        service.expect_handler_max_attempts().return_const(None);
        service.expect_handler_should_retry().returning(|_, error| error.is_transient());

        let (calls, logs) = run_job(Arc::new(service), claimed_job("test.default_policy", 1), errors).await;
        logs.take_failures();
        (calls.into_iter().map(|(function, _)| function).collect(), logs.take_warnings())
    }

    /// Each way a job can end, with the function that saves it and the name
    /// that function has in the log.
    fn results() -> [(Result<(), Error>, &'static str, &'static str); 3] {
        [
            (Ok(()), "complete", "complete"),
            (Err(transient()), "fail", "fail"),
            (Err(permanent()), "fail_terminal", "fail"),
        ]
    }

    #[tokio::test]
    async fn a_result_is_saved_again_after_any_error() {
        let errors = vec![
            RepositoryError::Busy("locked".into()),
            RepositoryError::Connection("gone".into()),
            RepositoryError::Database("disk full".into()),
            RepositoryError::ReadOnly,
            RepositoryError::Constraint("broken".into()),
            RepositoryError::NotFound,
            RepositoryError::QueryCanceled,
        ];
        for (result, function, logged) in results() {
            let expected: Vec<_> = errors
                .iter()
                .map(|e| format!("DB unavailable in worker ({logged}), pausing 1ms: {e}"))
                .collect();

            let (calls, warnings) = save_with_errors(result, errors.clone()).await;

            assert_eq!(calls, vec![function; errors.len() + 1]);
            assert_eq!(warnings, expected);
        }
    }

    /// Also when the first try worked although it reported an error.
    #[tokio::test]
    async fn the_result_of_a_job_changed_elsewhere_is_dropped() {
        const DROPPED: &str = "job was changed elsewhere; its result was dropped job_type=\"test.default_policy\" job_id=1";
        for (result, function, logged) in results() {
            let (calls, warnings) = save_with_errors(result.clone(), vec![RepositoryError::Conflict]).await;
            assert_eq!((calls, warnings), (vec![function], vec![DROPPED.to_owned()]));

            let errors = vec![RepositoryError::Database("no reply".into()), RepositoryError::Conflict];
            let (calls, warnings) = save_with_errors(result, errors).await;
            let paused = format!("DB unavailable in worker ({logged}), pausing 1ms: Database error: no reply");
            assert_eq!((calls, warnings), (vec![function; 2], vec![paused, DROPPED.to_owned()]));
        }
    }

    #[tokio::test]
    async fn claiming_is_tried_again_after_any_error() {
        let errors: Vec<Error> = vec![
            RepositoryError::Busy("locked".into()).into(),
            RepositoryError::Connection("gone".into()).into(),
            RepositoryError::Database("disk full".into()).into(),
            RepositoryError::ReadOnly.into(),
            RepositoryError::Constraint("broken".into()).into(),
            RepositoryError::NotFound.into(),
            RepositoryError::Conflict.into(),
            RepositoryError::QueryCanceled.into(),
            permanent(),
        ];
        let expected: Vec<_> = errors
            .iter()
            .map(|e| format!("DB unavailable in worker (claim_next), pausing 1ms: {e}"))
            .collect();
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        let done = Arc::new(Notify::new());
        let claimed = done.clone();
        let mut errors = VecDeque::from(errors);
        let mut jobs = MockJobRepository::new();
        jobs.expect_claim_next().returning(move |_| {
            let result = errors.pop_front().map_or(Ok(None), Err);
            if result.is_ok() {
                claimed.notify_one();
            }
            Box::pin(std::future::ready(result))
        });
        let worker = JobWorker::new(
            job_service(),
            Arc::new(make_mock_repo()),
            Arc::new(jobs),
            Duration::from_secs(60),
            Duration::from_millis(1),
            Arc::new(Notify::new()),
        );
        run_until(start_worker(worker), done).await;

        assert_eq!(logs.take_warnings(), expected);
    }

    // ─── Waiting jobs at start ───────────────────────────────────────────────

    /// Starts the server with four workers and two interrupted jobs. Making
    /// jobs due returns each of `results` in turn. Returns the database calls
    /// up to the first claim after the last result, and the log above DEBUG.
    async fn start_server(service: Arc<dyn JobService>, results: Vec<Result<u64, Error>>) -> (Vec<&'static str>, Vec<(Level, String)>) {
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());
        let calls = Arc::new(Mutex::new(vec![]));
        let note = |name: &'static str| {
            let calls = calls.clone();
            move || calls.lock().unwrap().push(name)
        };
        let (reset, make_due, claim) = (note("reset"), note("make due"), note("claim"));
        let results = Arc::new(Mutex::new(VecDeque::from(results)));
        let done = Arc::new(Notify::new());

        let mut jobs = MockJobRepository::new();
        jobs.expect_reset_running_to_pending().returning(move |_| {
            reset();
            Box::pin(std::future::ready(Ok(2)))
        });
        let left = results.clone();
        jobs.expect_make_failed_due().returning(move |_, job_types| {
            assert_eq!(job_types, ["test.unlimited"]);
            make_due();
            let result = left.lock().unwrap().pop_front().expect("only once per start");
            Box::pin(std::future::ready(result))
        });
        let claimed = done.clone();
        jobs.expect_claim_next().returning(move |_| {
            claim();
            if results.lock().unwrap().is_empty() {
                claimed.notify_one();
            }
            Box::pin(std::future::ready(Ok(None)))
        });

        let notify = Arc::new(Notify::new());
        let server = JobWorkerSubsystem {
            concurrency: 4,
            job_service: service,
            job_repo: Arc::new(jobs),
            repository: Arc::new(make_mock_repo()),
            retry_pause: Duration::from_millis(1),
            notify: notify.clone(),
        };
        // Lets the workers look for jobs often.
        let wake = async {
            loop {
                tokio::time::sleep(Duration::from_millis(1)).await;
                notify.notify_waiters();
            }
        };
        tokio::select! {
            () = run_until(|s| { s.start(SubsystemBuilder::new("workers", server.into_subsystem())); }, done) => {}
            () = wake => {}
        }

        let calls = calls.lock().unwrap().clone();
        let logs = logs.0.lock().unwrap().extract_if(.., |(level, _)| *level < Level::DEBUG).collect();
        (calls, logs)
    }

    fn trying_again(logs: &[(Level, String)]) -> Vec<(Level, &str)> {
        let lines = logs.iter().map(|(level, line)| (*level, line.as_str()));
        lines.filter(|(_, line)| line.contains("trying again")).collect()
    }

    #[tokio::test]
    async fn waiting_jobs_are_made_due_once_before_the_workers_start() {
        let (calls, logs) = start_server(job_service(), vec![Ok(3)]).await;

        assert_eq!(calls[..3], ["reset", "make due", "claim"]);
        assert_eq!(calls.iter().filter(|call| **call == "make due").count(), 1);
        assert_eq!(trying_again(&logs), [(Level::INFO, "trying again to process stored messages count=3")]);
    }

    #[tokio::test]
    async fn nothing_is_logged_at_start_if_no_job_was_waiting() {
        let (calls, logs) = start_server(job_service(), vec![Ok(0)]).await;

        assert_eq!(calls[..3], ["reset", "make due", "claim"]);
        assert_eq!(trying_again(&logs), []);
    }

    #[tokio::test]
    async fn without_a_job_type_that_has_no_limit_nothing_is_made_due() {
        let mut service = crate::jobs::service::MockJobService::new();
        service.expect_unlimited_job_types().return_const(vec![]);

        let (calls, _) = start_server(Arc::new(service), vec![]).await;

        assert_eq!(calls[..2], ["reset", "claim"]);
        assert!(!calls.contains(&"make due"));
    }

    #[tokio::test]
    async fn making_jobs_due_is_tried_again_while_the_workers_run() {
        let locked = || Err(RepositoryError::Busy("locked".into()).into());
        let (calls, logs) = start_server(job_service(), vec![locked(), locked(), Ok(3)]).await;

        assert_eq!(calls[..3], ["reset", "make due", "claim"]);
        assert_eq!(calls.iter().filter(|call| **call == "make due").count(), 3);
        let paused = format!(
            "DB unavailable in worker (make_failed_due), pausing 1ms: {}",
            RepositoryError::Busy("locked".into())
        );
        let warnings: Vec<_> = logs.iter().filter(|(_, line)| line.starts_with("DB unavailable")).cloned().collect();
        assert_eq!(warnings, [(Level::WARN, paused.clone()), (Level::WARN, paused)]);
        assert_eq!(trying_again(&logs), [(Level::INFO, "trying again to process stored messages count=3")]);
    }

    // ─── The log line of a failed attempt ────────────────────────────────────

    fn fail_as(payload: &str) -> Result<(), Error> {
        match payload {
            "crash" => panic!("simulated"),
            "refused" => Err(Error::Validation("simulated".into())),
            _ => Err(permanent()),
        }
    }

    /// Fails as its payload says, and refuses to retry a validation error.
    struct FailingHandler;

    impl JobHandler for FailingHandler {
        const JOB_TYPE: &'static str = "test.failing";
        const DISPLAY_NAME: &'static str = "Failing";
        // Not the stored limit, which is 3.
        const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Attempts(4));
        type Payload = String;

        fn should_retry(&self, error: &Error) -> bool {
            !matches!(error, Error::Validation(_))
        }

        async fn handle(&self, payload: String) -> Result<(), Error> {
            fail_as(&payload)
        }
    }

    struct PatientHandler;

    impl JobHandler for PatientHandler {
        const JOB_TYPE: &'static str = "test.patient";
        const DISPLAY_NAME: &'static str = "Patient";
        const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Attempts(12));
        type Payload = String;

        fn should_retry(&self, _error: &Error) -> bool {
            true
        }

        async fn handle(&self, payload: String) -> Result<(), Error> {
            fail_as(&payload)
        }
    }

    #[tokio::test]
    async fn a_failed_attempt_is_a_warning_if_the_job_runs_again_and_an_error_if_not() {
        let cases = [
            ("error", 1, Level::WARN),
            ("error", 2, Level::WARN),
            ("error", 3, Level::WARN),
            ("error", 4, Level::ERROR),
            ("crash", 1, Level::WARN),
            ("crash", 3, Level::WARN),
            ("crash", 4, Level::ERROR),
            ("refused", 1, Level::ERROR),
        ];
        for (failure, attempt, level) in cases {
            check_failure("test.failing", failure, attempt, level, level == Level::ERROR).await;
        }
    }

    /// The tenth is an error so that alerts notice, but the job goes on.
    #[tokio::test]
    async fn a_job_without_a_limit_logs_its_tenth_failure_as_an_error_and_later_ones_quietly() {
        for failure in ["error", "crash"] {
            for (attempt, level) in [
                (1, Level::WARN),
                (9, Level::WARN),
                (10, Level::ERROR),
                (11, Level::DEBUG),
                (i16::MAX, Level::DEBUG),
            ] {
                check_failure("test.unlimited", failure, attempt, level, false).await;
            }
        }
        for attempt in [1, 10, 11] {
            check_failure("test.unlimited", "refused", attempt, Level::ERROR, true).await;
        }
    }

    /// A job with a limit above ten still warns until that is used up.
    #[tokio::test]
    async fn a_job_with_a_higher_limit_warns_until_its_last_attempt() {
        for (attempt, level) in [(10, Level::WARN), (11, Level::WARN), (12, Level::ERROR)] {
            check_failure("test.patient", "error", attempt, level, level == Level::ERROR).await;
        }
    }

    /// Runs a job that fails, and checks its log line and what is saved.
    async fn check_failure(job_type: &str, failure: &str, attempt: i16, level: Level, terminal: bool) {
        let service = job_service();
        service.register(FailingHandler);
        service.register(PatientHandler);
        let mut job = claimed_job(job_type, attempt);
        job.payload = failure.into();

        let (calls, logs) = run_job(service.clone(), job.clone(), vec![]).await;

        let error = run_handler(&*service, &job).await.unwrap_err();
        let line = format!("job handler failed job_type=\"{job_type}\" job_id=1 error={error} terminal={terminal}");
        assert_eq!(logs.take_failures(), [(level, line)], "{failure}, attempt {attempt}");

        // What is saved, by the rule of `JobRepository::fail`.
        let [(function, saved)] = &*calls else {
            panic!("saved {} times", calls.len());
        };
        let runs_again = *function == "fail" && saved.has_attempts_left();
        assert_eq!(runs_again, !terminal, "{failure}, attempt {attempt}");
    }
}

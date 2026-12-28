//! What the job worker does if the database fails while it claims a job or
//! saves its result, or if a job crashes.

use std::{
    any::Any,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use mk_core::{
    CoreServices, Error, RepositoryError, create_core_subsystem, create_services,
    jobs::{AttemptLimit, JobHandler, JobServiceExt},
    repository::{Repository, RepositoryService, RepositoryServiceBuilder, Transaction, transaction},
    test_support::default_external_services_builder,
};
use mk_database::{create_repository_service, open_database};
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement};
use tokio::{
    sync::{Barrier, Notify, Semaphore},
    task::JoinHandle,
    time::timeout,
};
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle, Toplevel};

const JOB_TYPE: &str = "integration.result";
const SHORT: Duration = Duration::from_millis(10);

/// Each way a job can end, with the status it then has.
fn results() -> [(Result<(), Error>, &'static str); 3] {
    [
        (Ok(()), "Completed"),
        (Err(RepositoryError::Connection("boom".into()).into()), "Pending"),
        (Err(Error::Validation("boom".into())), "Failed"),
    ]
}

/// Does `interfere` during the first run, then returns `result`. Later runs
/// just succeed.
struct Handler<F> {
    runs: Arc<AtomicUsize>,
    result: Result<(), Error>,
    interfere: F,
}

impl<F: Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static> JobHandler for Handler<F> {
    const JOB_TYPE: &'static str = JOB_TYPE;
    const DISPLAY_NAME: &'static str = "Result Handler (integration test)";
    type Payload = serde_json::Value;

    async fn handle(&self, _payload: serde_json::Value) -> Result<(), Error> {
        if self.runs.fetch_add(1, Ordering::SeqCst) > 0 {
            return Ok(());
        }
        (self.interfere)().await;
        self.result.clone()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct JobState {
    status: String,
    attempt: i16,
    version: i64,
    error: Option<String>,
}

/// A server and another program on one database file. The server doesn't wait
/// for a lock.
struct Fixture {
    db: DatabaseConnection,
    services: Arc<CoreServices>,
    other: Arc<RepositoryService>,
    other_db: DatabaseConnection,
    runs: Arc<AtomicUsize>,
    commit_reply_is_lost: Arc<AtomicBool>,
    failures: Arc<Semaphore>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_workers(1).await
    }

    async fn with_workers(workers: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
        let db = open_database(&url).await.unwrap();
        db.execute_unprepared("PRAGMA busy_timeout = 0").await.unwrap();
        let commit_reply_is_lost = Arc::new(AtomicBool::new(false));
        let repos = create_repository_service(db.clone()).await.unwrap();
        let failures = Arc::new(Semaphore::new(0));
        let repos = with_test_repository(&repos, commit_reply_is_lost.clone(), failures.clone());
        let external = default_external_services_builder().repository_service(repos).job_concurrency(workers);
        let services = create_services(external.build().unwrap()).unwrap();
        let other_db = open_database(&url).await.unwrap();
        Self {
            db,
            services,
            other: create_repository_service(other_db.clone()).await.unwrap(),
            other_db,
            runs: Arc::default(),
            commit_reply_is_lost,
            failures,
            _dir: dir,
        }
    }

    fn register<F>(&self, result: Result<(), Error>, interfere: F)
    where
        F: Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
    {
        self.services.job_service.register(Handler {
            runs: self.runs.clone(),
            result,
            interfere,
        });
    }

    /// Registers a handler during whose first run the other program locks the
    /// database, until what this returns is emptied.
    fn register_locking(&self, result: Result<(), Error>) -> Arc<Mutex<Option<Box<dyn Transaction>>>> {
        let lock = Arc::new(Mutex::new(None));
        let (other, held) = (self.other.clone(), lock.clone());
        self.register(result, move || {
            let (other, held) = (other.clone(), held.clone());
            Box::pin(async move {
                let tx = other.repository().begin().await.unwrap();
                *held.lock().unwrap() = Some(tx);
            })
        });
        lock
    }

    /// Registers a handler during whose first run the other program runs `sql`.
    fn register_executing(&self, result: Result<(), Error>, sql: &'static str) {
        let other = self.other_db.clone();
        self.register(result, move || {
            let other = other.clone();
            Box::pin(async move {
                other.execute_unprepared(sql).await.unwrap();
            })
        });
    }

    async fn enqueue(&self) {
        self.services.job_service.enqueue_raw(JOB_TYPE, serde_json::json!({}), 0).await.unwrap();
    }

    async fn jobs(&self) -> Vec<JobState> {
        let sql = "SELECT status, attempt, version, error_message FROM jobs ORDER BY id";
        let rows = self.db.query_all_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap();
        rows.iter()
            .map(|row| JobState {
                status: row.try_get("", "status").unwrap(),
                attempt: row.try_get("", "attempt").unwrap(),
                version: row.try_get("", "version").unwrap(),
                error: row.try_get("", "error_message").unwrap(),
            })
            .collect()
    }

    async fn wait_for(&self, what: &str, expected: impl Fn(&[JobState]) -> bool) {
        let mut jobs = vec![];
        for _ in 0..500 {
            jobs = self.jobs().await;
            if expected(&jobs) {
                return;
            }
            tokio::time::sleep(SHORT).await;
        }
        panic!("{what}: {jobs:?}");
    }

    /// Waits until one more of the server's transactions has failed.
    async fn wait_for_failure(&self) {
        let failure = timeout(Duration::from_secs(5), self.failures.acquire()).await;
        failure.expect("a transaction must fail").unwrap().forget();
    }

    fn start(&self, retry_pause: Duration) -> Server {
        let core = create_core_subsystem(&self.services).with_job_retry_pause(retry_pause);
        let stop = Arc::new(Notify::new());
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            Toplevel::new(async move |s: &mut SubsystemHandle| {
                s.start(SubsystemBuilder::new("Core", core.into_subsystem()));
                tokio::select! {
                    () = stopped.notified() => s.request_shutdown(),
                    () = s.on_shutdown_requested() => {}
                }
            })
            .handle_shutdown_requests(Duration::from_secs(5))
            .await
            .map_err(|e| e.to_string())
        });
        Server { stop, task }
    }
}

struct Server {
    stop: Arc<Notify>,
    task: JoinHandle<Result<(), String>>,
}

impl Server {
    /// Fails if the server had already stopped with an error, or takes long.
    async fn stop(self) {
        self.stop.notify_one();
        timeout(Duration::from_secs(2), self.task).await.expect("must stop at once").unwrap().unwrap();
    }
}

/// Adds a permit to `failures` for each read-write transaction that fails. Once
/// `lost` is set, the next commit works but reports an error.
struct TestRepository {
    inner: Arc<dyn Repository>,
    lost: Arc<AtomicBool>,
    failures: Arc<Semaphore>,
}

struct TestTransaction {
    inner: Box<dyn Transaction>,
    lost: Arc<AtomicBool>,
    failures: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl Repository for TestRepository {
    async fn begin(&self) -> Result<Box<dyn Transaction>, Error> {
        let inner = self.inner.begin().await.inspect_err(|_| self.failures.add_permits(1))?;
        Ok(Box::new(TestTransaction {
            inner,
            lost: self.lost.clone(),
            failures: self.failures.clone(),
        }))
    }

    async fn begin_read_only(&self) -> Result<Box<dyn Transaction>, Error> {
        self.inner.begin_read_only().await
    }

    async fn close(&self) -> Result<(), Error> {
        self.inner.close().await
    }

    async fn ping(&self) -> Result<(), Error> {
        self.inner.ping().await
    }
}

#[async_trait::async_trait]
impl Transaction for TestTransaction {
    fn as_any(&self) -> &dyn Any {
        self.inner.as_any()
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.inner.commit().await.inspect_err(|_| self.failures.add_permits(1))?;
        if self.lost.swap(false, Ordering::SeqCst) {
            return Err(RepositoryError::Database("no reply".into()).into());
        }
        Ok(())
    }

    async fn rollback(self: Box<Self>) -> Result<(), Error> {
        let result = self.inner.rollback().await;
        self.failures.add_permits(1);
        result
    }
}

fn with_test_repository(repos: &RepositoryService, lost: Arc<AtomicBool>, failures: Arc<Semaphore>) -> Arc<RepositoryService> {
    let repository = TestRepository {
        inner: repos.repository().clone(),
        lost,
        failures,
    };
    let repos = RepositoryServiceBuilder::default()
        .repository(Arc::new(repository))
        .account_repository(repos.account_repository().clone())
        .session_repository(repos.session_repository().clone())
        .user_repository(repos.user_repository().clone())
        .user_setting_repository(repos.user_setting_repository().clone())
        .job_repository(repos.job_repository().clone())
        .folder_repository(repos.folder_repository().clone())
        .message_repository(repos.message_repository().clone())
        .message_location_repository(repos.message_location_repository().clone())
        .message_attachment_repository(repos.message_attachment_repository().clone())
        .stats_repository(repos.stats_repository().clone())
        .unreadable_message_repository(repos.unreadable_message_repository().clone())
        .build()
        .unwrap();
    Arc::new(repos)
}

/// The job after its result was saved once: claimed is version 1, saved 2.
fn saved(status: &str, result: &Result<(), Error>) -> JobState {
    JobState {
        status: status.into(),
        attempt: 1,
        version: 2,
        error: result.as_ref().err().map(ToString::to_string),
    }
}

#[tokio::test]
async fn a_result_is_saved_once_the_database_is_unlocked() {
    for (result, status) in results() {
        let fixture = Fixture::new().await;
        let lock = fixture.register_locking(result.clone());
        fixture.enqueue().await;
        let server = fixture.start(SHORT);
        fixture.wait_for_failure().await;
        assert_eq!(fixture.jobs().await[0].status, "Running");

        let tx = lock.lock().unwrap().take().unwrap();
        tx.rollback().await.unwrap();

        fixture.wait_for(status, |jobs| jobs == [saved(status, &result)]).await;
        server.stop().await;
        assert_eq!(fixture.runs.load(Ordering::SeqCst), 1, "{status}");
    }
}

/// A statement that fails, and a commit that does. Neither error is transient.
#[tokio::test]
async fn a_result_is_saved_once_another_database_error_is_gone() {
    let obstacles = [
        "CREATE TRIGGER obstacle BEFORE UPDATE ON jobs BEGIN SELECT RAISE(ABORT, 'broken'); END",
        "CREATE TABLE parents (id INTEGER PRIMARY KEY);
         CREATE TABLE children (parent INTEGER REFERENCES parents (id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER obstacle AFTER UPDATE ON jobs BEGIN INSERT INTO children VALUES (1); END",
    ];
    for obstacle in obstacles {
        for (result, status) in results() {
            let fixture = Fixture::new().await;
            fixture.register_executing(result.clone(), obstacle);
            fixture.enqueue().await;
            let server = fixture.start(SHORT);
            fixture.wait_for_failure().await;
            assert_eq!(fixture.jobs().await[0].status, "Running");

            // The server doesn't wait for this lock, but tries again.
            fixture.other_db.execute_unprepared("DROP TRIGGER obstacle").await.unwrap();

            fixture.wait_for(status, |jobs| jobs == [saved(status, &result)]).await;
            server.stop().await;
            assert_eq!(fixture.runs.load(Ordering::SeqCst), 1, "{status}");
        }
    }
}

#[tokio::test]
async fn a_job_changed_elsewhere_is_left_alone_and_the_next_one_runs() {
    const CHANGE: &str = "UPDATE jobs SET status = 'Failed', error_message = 'elsewhere', version = version + 1 WHERE status = 'Running'";
    for (result, _) in results() {
        let fixture = Fixture::new().await;
        fixture.register_executing(result, CHANGE);
        fixture.enqueue().await;
        fixture.enqueue().await;
        let server = fixture.start(SHORT);

        fixture.wait_for("the next job must run", |jobs| jobs[1].status == "Completed").await;

        server.stop().await;
        let elsewhere = JobState {
            status: "Failed".into(),
            attempt: 1,
            version: 2,
            error: Some("elsewhere".into()),
        };
        assert_eq!(fixture.jobs().await, [elsewhere, saved("Completed", &Ok(()))]);
    }
}

#[tokio::test]
async fn a_result_that_was_saved_despite_an_error_stays_as_it_is() {
    for (result, status) in results() {
        let fixture = Fixture::new().await;
        let lost = fixture.commit_reply_is_lost.clone();
        fixture.register(result.clone(), move || {
            lost.store(true, Ordering::SeqCst);
            Box::pin(std::future::ready(()))
        });
        fixture.enqueue().await;
        fixture.enqueue().await;
        let server = fixture.start(SHORT);

        fixture.wait_for("the next job must run", |jobs| jobs[1].status == "Completed").await;

        server.stop().await;
        assert!(!fixture.commit_reply_is_lost.load(Ordering::SeqCst));
        assert_eq!(fixture.jobs().await, [saved(status, &result), saved("Completed", &Ok(()))]);
    }
}

#[tokio::test]
async fn shutdown_ends_the_wait_and_the_next_start_runs_the_job_again() {
    let fixture = Fixture::new().await;
    let lock = fixture.register_locking(Ok(()));
    fixture.enqueue().await;
    let server = fixture.start(Duration::from_secs(3600));
    fixture.wait_for_failure().await;

    server.stop().await;
    assert_eq!(fixture.jobs().await[0].status, "Running");

    let tx = lock.lock().unwrap().take().unwrap();
    tx.rollback().await.unwrap();
    let server = fixture.start(SHORT);
    fixture
        .wait_for("the next start must run it", |jobs| jobs[0].status == "Completed" && jobs[0].attempt == 2)
        .await;
    server.stop().await;
    assert_eq!(fixture.runs.load(Ordering::SeqCst), 2);
}

/// Each makes the server fail to claim a job, with an error that isn't
/// transient, until [`CLEAR`] is run. Run on the server's connection.
const CLAIM_OBSTACLES: [(&str, &str); 5] = [
    (
        "the update fails",
        "CREATE TRIGGER obstacle BEFORE UPDATE ON jobs BEGIN SELECT RAISE(ABORT, 'broken'); END",
    ),
    (
        "SQLite ends the transaction itself",
        "CREATE TRIGGER obstacle BEFORE UPDATE ON jobs BEGIN SELECT RAISE(ROLLBACK, 'broken'); END",
    ),
    (
        "the disk is full",
        "CREATE TABLE filler (content BLOB);
         CREATE TRIGGER obstacle AFTER UPDATE ON jobs BEGIN INSERT INTO filler VALUES (zeroblob(1000000)); END;
         PRAGMA max_page_count = 1",
    ),
    (
        "the updated job can't be read",
        "CREATE TRIGGER obstacle AFTER UPDATE ON jobs BEGIN UPDATE jobs SET created_at = 'broken' WHERE id = NEW.id; END",
    ),
    (
        "the commit fails",
        "CREATE TABLE parents (id INTEGER PRIMARY KEY);
         CREATE TABLE children (parent INTEGER REFERENCES parents (id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER obstacle AFTER UPDATE ON jobs BEGIN INSERT INTO children VALUES (1); END",
    ),
];
const CLEAR: &str = "PRAGMA max_page_count = 1000000; DROP TRIGGER obstacle";

/// Ends once as many jobs run at the same time as there are workers.
struct MeetingHandler(Barrier);

impl JobHandler for MeetingHandler {
    const JOB_TYPE: &'static str = JOB_TYPE;
    const DISPLAY_NAME: &'static str = "Meeting Handler (integration test)";
    type Payload = serde_json::Value;

    async fn handle(&self, _payload: serde_json::Value) -> Result<(), Error> {
        self.0.wait().await;
        Ok(())
    }
}

#[tokio::test]
async fn every_worker_goes_on_once_a_database_error_while_claiming_is_gone() {
    for (name, obstacle) in CLAIM_OBSTACLES {
        for workers in [1, 3] {
            let fixture = Fixture::with_workers(workers).await;
            fixture.services.job_service.register(MeetingHandler(Barrier::new(workers)));
            for _ in 0..workers {
                fixture.enqueue().await;
            }
            fixture.db.execute_unprepared(obstacle).await.unwrap();
            let server = fixture.start(SHORT);
            for _ in 0..workers * 3 {
                fixture.wait_for_failure().await;
            }

            fixture.db.execute_unprepared(CLEAR).await.unwrap();

            let done: Vec<_> = (0..workers).map(|_| saved("Completed", &Ok(()))).collect();
            fixture.wait_for(name, |jobs| jobs == done).await;
            server.stop().await;
        }
    }
}

#[tokio::test]
async fn a_failed_claim_changes_nothing_and_leaves_no_transaction_open() {
    for (name, obstacle) in CLAIM_OBSTACLES {
        let fixture = Fixture::new().await;
        fixture.register(Ok(()), || Box::pin(std::future::ready(())));
        fixture.enqueue().await;
        fixture.db.execute_unprepared(obstacle).await.unwrap();
        let server = fixture.start(Duration::from_secs(3600));
        fixture.wait_for_failure().await;

        let unclaimed = JobState {
            status: "Pending".into(),
            attempt: 0,
            version: 0,
            error: None,
        };
        assert_eq!(fixture.jobs().await, [unclaimed], "{name}");
        // Fails if the server's only connection is still in a transaction.
        fixture.db.execute_unprepared("BEGIN IMMEDIATE; ROLLBACK").await.expect(name);
        // Shutdown ends the wait.
        server.stop().await;

        fixture.db.execute_unprepared(CLEAR).await.unwrap();
        let server = fixture.start(SHORT);
        fixture.wait_for(name, |jobs| jobs == [saved("Completed", &Ok(()))]).await;
        server.stop().await;
    }
}

#[tokio::test]
async fn a_database_error_at_startup_still_stops_the_server() {
    let fixture = Fixture::new().await;
    fixture.enqueue().await;
    let obstacle = format!("UPDATE jobs SET status = 'Running'; {}", CLAIM_OBSTACLES[0].1);
    fixture.db.execute_unprepared(&obstacle).await.unwrap();

    let server = fixture.start(SHORT);

    let stopped = timeout(Duration::from_secs(5), server.task).await.expect("must stop").unwrap();
    assert!(stopped.is_err());
    assert_eq!(fixture.jobs().await[0].status, "Running", "the reset must have failed");
}

/// Always works. Its jobs have no attempt limit.
struct UnlimitedHandler;

impl JobHandler for UnlimitedHandler {
    const JOB_TYPE: &'static str = "integration.unlimited";
    const DISPLAY_NAME: &'static str = "Unlimited Handler (integration test)";
    const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Unlimited);
    type Payload = serde_json::Value;

    async fn handle(&self, _payload: serde_json::Value) -> Result<(), Error> {
        Ok(())
    }
}

#[tokio::test]
async fn other_jobs_run_while_waiting_ones_cannot_be_made_due() {
    let fixture = Fixture::new().await;
    fixture.register(Ok(()), || Box::pin(std::future::ready(())));
    let jobs = &fixture.services.job_service;
    jobs.register(UnlimitedHandler);
    jobs.enqueue_raw("integration.unlimited", serde_json::json!({}), 0).await.unwrap();
    fixture.enqueue().await;
    let obstacle = "UPDATE jobs SET attempt = 3, scheduled_at = '2999-01-01T00:00:00+00:00' WHERE id = 1;
                    CREATE TRIGGER obstacle BEFORE UPDATE OF scheduled_at ON jobs BEGIN SELECT RAISE(ABORT, 'broken'); END";
    fixture.db.execute_unprepared(obstacle).await.unwrap();

    // Shutdown ends the wait for the next try.
    let server = fixture.start(Duration::from_secs(3600));
    fixture.wait_for_failure().await;
    fixture.wait_for("the other job must run", |jobs| jobs[1].status == "Completed").await;
    server.stop().await;
    let waiting = &fixture.jobs().await[0];
    assert_eq!((waiting.status.as_str(), waiting.attempt, waiting.version), ("Pending", 3, 0));

    let server = fixture.start(SHORT);
    fixture.wait_for_failure().await;
    fixture.db.execute_unprepared("DROP TRIGGER obstacle").await.unwrap();
    // The worker looks for jobs only every five seconds.
    fixture.wait_for("it must be due", |jobs| jobs[0].version == 1).await;
    server.stop().await;
}

/// Panics if its payload is `true`, during a transaction that has just queued
/// another job.
struct CrashingHandler {
    runs: Arc<AtomicUsize>,
    repos: Arc<RepositoryService>,
}

impl JobHandler for CrashingHandler {
    const JOB_TYPE: &'static str = JOB_TYPE;
    const DISPLAY_NAME: &'static str = "Crashing Handler (integration test)";
    const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Attempts(4));
    type Payload = bool;

    fn should_retry(&self, _error: &Error) -> bool {
        true
    }

    async fn handle(&self, payload: bool) -> Result<(), Error> {
        if !payload {
            return Ok(());
        }
        self.runs.fetch_add(1, Ordering::SeqCst);
        let jobs = self.repos.job_repository().clone();
        transaction(&**self.repos.repository(), |tx| {
            Box::pin(async move {
                jobs.enqueue_raw(tx, JOB_TYPE, false.into(), 0).await?;
                panic!("simulated")
            })
        })
        .await
    }
}

#[tokio::test]
async fn a_job_that_crashes_fails_at_its_limit_and_other_jobs_run() {
    const LIMIT: i16 = 4;
    let fixture = Fixture::new().await;
    fixture.services.job_service.register(CrashingHandler {
        runs: fixture.runs.clone(),
        repos: fixture.services.repository_service.clone(),
    });
    let enqueue = async |crash: bool| fixture.services.job_service.enqueue_raw(JOB_TYPE, crash.into(), 0).await.unwrap();
    enqueue(true).await;

    // The last start must not run the crashed job again.
    for start in 1..=LIMIT + 1 {
        // Each retry is due at once.
        let due = "UPDATE jobs SET scheduled_at = created_at, version = version + 1 WHERE status = 'Pending'";
        fixture.db.execute_unprepared(due).await.unwrap();
        // Runs after the crash.
        enqueue(false).await;

        let server = fixture.start(SHORT);
        let next = usize::try_from(start).unwrap();
        fixture
            .wait_for("the next job must run", |jobs| jobs[next..].iter().all(|job| job.status == "Completed"))
            .await;
        server.stop().await;

        let jobs = fixture.jobs().await;
        let attempts = start.min(LIMIT);
        let status = if attempts == LIMIT { "Failed" } else { "Pending" };
        assert_eq!((jobs[0].status.as_str(), jobs[0].attempt), (status, attempts));
        assert_eq!(jobs[0].error.as_deref(), Some("the job crashed: simulated"));
        assert_eq!(fixture.runs.load(Ordering::SeqCst), usize::try_from(attempts).unwrap());
        // What the crashed job had written is gone.
        assert_eq!(jobs.len(), next + 1);
    }
}

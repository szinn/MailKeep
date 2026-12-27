//! What becomes of a job's result if the database doesn't take it at once.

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
    jobs::{JobHandler, JobServiceExt},
    repository::{Repository, RepositoryService, RepositoryServiceBuilder, Transaction},
    test_support::default_external_services_builder,
};
use mk_database::{create_repository_service, open_database};
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement};
use tokio::{sync::Notify, task::JoinHandle, time::timeout};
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
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
        let db = open_database(&url).await.unwrap();
        db.execute_unprepared("PRAGMA busy_timeout = 0").await.unwrap();
        let commit_reply_is_lost = Arc::new(AtomicBool::new(false));
        let repos = create_repository_service(db.clone()).await.unwrap();
        let repos = with_lost_replies(&repos, commit_reply_is_lost.clone());
        let services = create_services(default_external_services_builder().repository_service(repos).build().unwrap()).unwrap();
        let other_db = open_database(&url).await.unwrap();
        Self {
            db,
            services,
            other: create_repository_service(other_db.clone()).await.unwrap(),
            other_db,
            runs: Arc::default(),
            commit_reply_is_lost,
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

    async fn wait_for_run(&self) {
        for _ in 0..500 {
            if self.runs.load(Ordering::SeqCst) > 0 {
                // Lets the worker try to save the result.
                tokio::time::sleep(SHORT * 10).await;
                return;
            }
            tokio::time::sleep(SHORT).await;
        }
        panic!("the job must run");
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

/// Once `lost` is set, the next commit works but reports an error.
struct LossyRepository {
    inner: Arc<dyn Repository>,
    lost: Arc<AtomicBool>,
}

struct LossyTransaction {
    inner: Box<dyn Transaction>,
    lost: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Repository for LossyRepository {
    async fn begin(&self) -> Result<Box<dyn Transaction>, Error> {
        Ok(Box::new(LossyTransaction {
            inner: self.inner.begin().await?,
            lost: self.lost.clone(),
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
impl Transaction for LossyTransaction {
    fn as_any(&self) -> &dyn Any {
        self.inner.as_any()
    }

    async fn commit(self: Box<Self>) -> Result<(), Error> {
        self.inner.commit().await?;
        if self.lost.swap(false, Ordering::SeqCst) {
            return Err(RepositoryError::Database("no reply".into()).into());
        }
        Ok(())
    }

    async fn rollback(self: Box<Self>) -> Result<(), Error> {
        self.inner.rollback().await
    }
}

fn with_lost_replies(repos: &RepositoryService, lost: Arc<AtomicBool>) -> Arc<RepositoryService> {
    let repository = LossyRepository {
        inner: repos.repository().clone(),
        lost,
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
        fixture.wait_for_run().await;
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
            fixture.wait_for_run().await;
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
    fixture.wait_for_run().await;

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

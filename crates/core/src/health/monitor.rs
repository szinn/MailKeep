//! Repeats the checks while the server runs, and keeps the result.

use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures::FutureExt;
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    time::{Instant, Interval, MissedTickBehavior, interval, sleep_until, timeout},
};
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemHandle};

use crate::{
    Error,
    crash::crash_text,
    health::{DatabaseHealthService, StorageHealthService},
};

const CHECK_INTERVAL: Duration = Duration::from_secs(60);

/// A check that takes longer counts as failed.
const TIME_LIMIT: Duration = Duration::from_secs(30);

/// How long a problem must last before it is reported. Not a multiple of
/// [`CHECK_INTERVAL`]: at 2 minutes, a good third check would come at the same
/// moment as the limit, and a problem could be reported that is just over.
const REPORTED_AFTER: Duration = Duration::from_secs(125);

/// What works. A problem shows only once it has lasted a while, and until the
/// first result everything counts as working.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthStatus {
    /// Without this, no page works.
    pub database_readable: bool,
    /// Reading and writing, and the disk that the database is on.
    pub database_works: bool,
    pub storage_works: bool,
}

#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait HealthService: Send + Sync {
    /// The last known state. Checks nothing, so it answers at once.
    fn status(&self) -> HealthStatus;
}

pub(crate) struct HealthServiceImpl {
    database: Arc<dyn DatabaseHealthService>,
    storage: Arc<dyn StorageHealthService>,
    database_unreadable: AtomicBool,
    database_broken: AtomicBool,
    storage_broken: AtomicBool,
}

impl HealthServiceImpl {
    pub(crate) fn new(database: Arc<dyn DatabaseHealthService>, storage: Arc<dyn StorageHealthService>) -> Self {
        Self {
            database,
            storage,
            database_unreadable: AtomicBool::new(false),
            database_broken: AtomicBool::new(false),
            storage_broken: AtomicBool::new(false),
        }
    }
}

impl HealthService for HealthServiceImpl {
    fn status(&self) -> HealthStatus {
        HealthStatus {
            database_readable: !self.database_unreadable.load(Ordering::Relaxed),
            database_works: !self.database_broken.load(Ordering::Relaxed),
            storage_works: !self.storage_broken.load(Ordering::Relaxed),
        }
    }
}

impl HealthServiceImpl {
    /// Checks everything now and then every minute, for ever. The checks run
    /// inside this future, so dropping it drops them too.
    async fn monitor(&self) {
        let (results, received) = unbounded_channel();
        tokio::select! {
            () = self.check_all(&results) => {}
            () = self.keep_status(received) => {}
        }
    }

    /// Each kind of check goes on if another one hangs. Reading and writing
    /// take turns, because the database has only one connection.
    async fn check_all(&self, results: &UnboundedSender<CheckResult>) {
        let connection = async {
            let mut minutes = every_minute();
            loop {
                minutes.tick().await;
                if run_check(Check::Read, self.database.check_read(), results).await {
                    run_check(Check::Write, self.database.check_write(), results).await;
                }
            }
        };
        let folder = async {
            let mut minutes = every_minute();
            loop {
                minutes.tick().await;
                run_check(Check::Folder, self.database.check_folder(), results).await;
            }
        };
        let storage = async {
            let mut minutes = every_minute();
            loop {
                minutes.tick().await;
                run_check(Check::Storage, self.storage.check(), results).await;
            }
        };
        tokio::join!(connection, folder, storage);
    }

    async fn keep_status(&self, mut results: UnboundedReceiver<CheckResult>) {
        let mut reading = Problem::default();
        let mut database = Problem::default();
        let mut storage = Problem::default();
        loop {
            let next = [&reading, &database, &storage].into_iter().filter_map(Problem::reported_at).min();
            let result = tokio::select! {
                result = results.recv() => result,
                () = sleep_until(next.unwrap_or_else(Instant::now)), if next.is_some() => None,
            };
            match result {
                Some((Check::Read, result)) => {
                    // If it's good, writing is checked next. Until then the
                    // database doesn't count as working again.
                    if result.is_err() {
                        database.update(Part::Connection, result.clone());
                    }
                    reading.update(Part::Connection, result);
                }
                Some((Check::Write, result)) => database.update(Part::Connection, result),
                Some((Check::Folder, result)) => database.update(Part::Folder, result),
                Some((Check::Storage, result)) => storage.update(Part::Folder, result),
                None => {}
            }

            if reading.change().is_some() {
                self.database_unreadable.store(reading.is_reported, Ordering::Relaxed);
            }
            if let Some(change) = database.change() {
                self.database_broken.store(database.is_reported, Ordering::Relaxed);
                match change {
                    Change::Reported(error) => {
                        tracing::error!(%error, folder = self.database.location(), "health check: the database hasn't worked for 2 minutes");
                    }
                    Change::Over => tracing::info!("health check: the database works again"),
                }
            }
            if let Some(change) = storage.change() {
                self.storage_broken.store(storage.is_reported, Ordering::Relaxed);
                match change {
                    Change::Reported(error) => {
                        tracing::error!(%error, folder = self.storage.location(), "health check: the mail storage hasn't worked for 2 minutes");
                    }
                    Change::Over => tracing::info!("health check: the mail storage works again"),
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Check {
    Read,
    Write,
    Folder,
    Storage,
}

/// Holds the error as text.
type CheckResult = (Check, Result<(), String>);

/// Runs a check to its end, however long it takes: a second one mustn't start
/// before that. Once it has taken too long it is reported as failed, and at the
/// end its result is reported. Returns whether that was good.
async fn run_check(check: Check, run: impl Future<Output = Result<(), Error>>, results: &UnboundedSender<CheckResult>) -> bool {
    // The receiver lives as long as the checks.
    let report = |result| {
        let _ = results.send((check, result));
    };
    // A crash would stop the server.
    let mut run = pin!(AssertUnwindSafe(run).catch_unwind());
    let result = if let Ok(result) = timeout(TIME_LIMIT, &mut run).await {
        result
    } else {
        report(Err(format!("no result after {} seconds", TIME_LIMIT.as_secs())));
        run.await
    };
    let result = match result {
        Ok(result) => result.map_err(|e| e.to_string()),
        Err(panic) => Err(crash_text(&*panic).to_owned()),
    };
    let is_good = result.is_ok();
    report(result);
    is_good
}

fn every_minute() -> Interval {
    let mut minutes = interval(CHECK_INTERVAL);
    // After a check that hung, one is enough to catch up.
    minutes.set_missed_tick_behavior(MissedTickBehavior::Skip);
    minutes
}

/// What can fail by itself. If both fail, the error of the first is logged.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Part {
    Connection,
    Folder,
}

/// Something that fails while any part of it does.
#[derive(Default)]
struct Problem {
    /// The last error of each part that fails.
    errors: BTreeMap<Part, String>,
    since: Option<Instant>,
    is_reported: bool,
}

impl Problem {
    fn update(&mut self, part: Part, result: Result<(), String>) {
        match result {
            Ok(()) => self.errors.remove(&part),
            Err(error) => self.errors.insert(part, error),
        };
        if self.errors.is_empty() {
            self.since = None;
        } else {
            self.since.get_or_insert_with(Instant::now);
        }
    }

    /// When it has lasted long enough, unless it is reported already.
    fn reported_at(&self) -> Option<Instant> {
        let since = self.since.filter(|_| !self.is_reported)?;
        Some(since + REPORTED_AFTER)
    }

    /// What is new since the last call, given the time that has passed.
    fn change(&mut self) -> Option<Change> {
        let is_reported = self.since.is_some_and(|since| since.elapsed() >= REPORTED_AFTER);
        if is_reported == self.is_reported {
            return None;
        }
        self.is_reported = is_reported;
        let error = self.errors.values().next().cloned();
        Some(error.map_or(Change::Over, Change::Reported))
    }
}

enum Change {
    /// It has now lasted long enough. Holds the error.
    Reported(String),
    Over,
}

pub(crate) struct HealthSubsystem {
    health: Arc<HealthServiceImpl>,
}

impl HealthSubsystem {
    pub(crate) fn new(health: Arc<HealthServiceImpl>) -> Self {
        Self { health }
    }
}

impl IntoSubsystem<Error> for HealthSubsystem {
    async fn run(self, subsys: &mut SubsystemHandle) -> Result<(), Error> {
        // Doesn't wait for checks. Those that use the database end here, before
        // it is closed.
        tokio::select! {
            () = subsys.on_shutdown_requested() => {}
            () = self.health.monitor() => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fmt::Write,
        sync::{Mutex, atomic::AtomicUsize},
    };

    use async_trait::async_trait;
    use tokio::{sync::watch, task::JoinHandle};
    use tokio_graceful_shutdown::{SubsystemBuilder, Toplevel};
    use tracing::{Event, Metadata, Subscriber, field, span, subscriber::DefaultGuard};

    use super::*;

    #[derive(Clone, Copy)]
    enum Answer {
        Good,
        Bad(&'static str),
        Crash,
        /// Waits until the answer is another one.
        Hang,
    }
    use Answer::{Bad, Crash, Good, Hang};

    struct FakeCheck {
        answer: watch::Sender<Answer>,
        started: AtomicUsize,
        running: AtomicUsize,
    }

    impl Default for FakeCheck {
        fn default() -> Self {
            Self {
                answer: watch::Sender::new(Good),
                started: AtomicUsize::new(0),
                running: AtomicUsize::new(0),
            }
        }
    }

    impl FakeCheck {
        async fn run(&self) -> Result<(), Error> {
            struct Running<'a>(&'a AtomicUsize);
            impl Drop for Running<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::Relaxed);
                }
            }
            self.started.fetch_add(1, Ordering::Relaxed);
            assert_eq!(self.running.fetch_add(1, Ordering::Relaxed), 0, "started twice");
            let _running = Running(&self.running);

            let answer = *self.answer.subscribe().wait_for(|answer| !matches!(answer, Hang)).await.unwrap();
            match answer {
                Bad(error) => Err(Error::Infrastructure(error.into())),
                Crash => panic!("simulated"),
                Good | Hang => Ok(()),
            }
        }

        fn set(&self, answer: Answer) {
            self.answer.send_replace(answer);
        }

        fn started(&self) -> usize {
            self.started.load(Ordering::Relaxed)
        }
    }

    #[derive(Default)]
    struct Checks {
        read: FakeCheck,
        write: FakeCheck,
        folder: FakeCheck,
        storage: FakeCheck,
    }

    #[async_trait]
    impl DatabaseHealthService for Checks {
        fn location(&self) -> Option<String> {
            Some("/data".into())
        }

        async fn check_read(&self) -> Result<(), Error> {
            self.read.run().await
        }

        async fn check_write(&self) -> Result<(), Error> {
            assert_eq!(self.read.running.load(Ordering::Relaxed), 0, "they share one connection");
            self.write.run().await
        }

        async fn check_folder(&self) -> Result<(), Error> {
            self.folder.run().await
        }
    }

    #[async_trait]
    impl StorageHealthService for Checks {
        fn location(&self) -> String {
            "/mail".into()
        }

        async fn check(&self) -> Result<(), Error> {
            self.storage.run().await
        }
    }

    const ALL_WORKS: HealthStatus = HealthStatus {
        database_readable: true,
        database_works: true,
        storage_works: true,
    };
    const UNREADABLE: HealthStatus = HealthStatus {
        database_readable: false,
        database_works: false,
        ..ALL_WORKS
    };
    const DATABASE_BROKEN: HealthStatus = HealthStatus {
        database_works: false,
        ..ALL_WORKS
    };
    const STORAGE_BROKEN: HealthStatus = HealthStatus {
        storage_works: false,
        ..ALL_WORKS
    };

    const DATABASE_OVER: &str = "INFO health check: the database works again";
    const STORAGE_OVER: &str = "INFO health check: the mail storage works again";

    fn database_line(error: &str) -> String {
        format!("ERROR health check: the database hasn't worked for 2 minutes error={error} folder=\"/data\"")
    }

    fn storage_line(error: &str) -> String {
        format!("ERROR health check: the mail storage hasn't worked for 2 minutes error={error} folder=\"/mail\"")
    }

    /// Each check, with the status and the log lines if only that one fails.
    type Case = (fn(&Checks) -> &FakeCheck, HealthStatus, fn(&str) -> String, &'static str);
    const CASES: [Case; 4] = [
        (|c| &c.read, UNREADABLE, database_line, DATABASE_OVER),
        (|c| &c.write, DATABASE_BROKEN, database_line, DATABASE_OVER),
        (|c| &c.folder, DATABASE_BROKEN, database_line, DATABASE_OVER),
        (|c| &c.storage, STORAGE_BROKEN, storage_line, STORAGE_OVER),
    ];

    /// Checks that run every minute, from second 0.
    struct Monitor {
        checks: Arc<Checks>,
        health: Arc<HealthServiceImpl>,
        logs: Logs,
        started: Instant,
        task: JoinHandle<()>,
        _guard: DefaultGuard,
    }

    impl Monitor {
        fn start(set_up: impl FnOnce(&Checks)) -> Self {
            let checks = Arc::new(Checks::default());
            set_up(&checks);
            let logs = Logs::default();
            let guard = tracing::subscriber::set_default(logs.clone());
            let health = Arc::new(HealthServiceImpl::new(checks.clone(), checks.clone()));
            let monitored = health.clone();
            Self {
                checks,
                health,
                logs,
                started: Instant::now(),
                task: tokio::spawn(async move { monitored.monitor().await }),
                _guard: guard,
            }
        }

        /// The status at that second. Never ask for one at which something else
        /// is due.
        async fn status_at(&self, second: u64) -> HealthStatus {
            let time = self.started + Duration::from_secs(second);
            assert!(time > Instant::now(), "{second} is over");
            sleep_until(time).await;
            assert!(!self.task.is_finished());
            self.health.status()
        }

        fn take_logs(&self) -> Vec<String> {
            std::mem::take(&mut *self.logs.0.lock().unwrap())
        }
    }

    impl Drop for Monitor {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn everything_is_checked_at_start_and_every_minute_and_success_is_silent() {
        let monitor = Monitor::start(|_| {});
        assert_eq!(monitor.health.status(), ALL_WORKS);

        for (second, times) in [(1, 1), (59, 1), (61, 2), (119, 2), (121, 3), (3601, 61)] {
            assert_eq!(monitor.status_at(second).await, ALL_WORKS);
            for (check, ..) in CASES {
                assert_eq!(check(&monitor.checks).started(), times, "at {second}");
            }
        }
        assert_eq!(monitor.take_logs(), [""; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_problem_shows_after_the_limit_and_is_over_at_the_first_good_check() {
        for (check, broken, line, over) in CASES {
            let monitor = Monitor::start(|checks| check(checks).set(Bad("first")));
            assert_eq!(monitor.status_at(30).await, ALL_WORKS);
            check(&monitor.checks).set(Bad("second"));
            assert_eq!(monitor.status_at(124).await, ALL_WORKS);
            assert_eq!(monitor.take_logs(), [""; 0]);

            assert_eq!(monitor.status_at(126).await, broken);
            assert_eq!(monitor.status_at(1000).await, broken);
            assert_eq!(monitor.take_logs(), [line("Infrastructure error: second")]);

            check(&monitor.checks).set(Good);
            assert_eq!(monitor.status_at(1019).await, broken);
            assert_eq!(monitor.status_at(1021).await, ALL_WORKS);
            assert_eq!(monitor.status_at(2000).await, ALL_WORKS);
            assert_eq!(monitor.take_logs(), [over]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn short_failures_never_show_and_do_not_add_up() {
        for (check, broken, ..) in CASES {
            let monitor = Monitor::start(|checks| check(checks).set(Bad("short")));
            for start in [0, 120, 240] {
                // Fails once, then works once.
                assert_eq!(monitor.status_at(start + 10).await, ALL_WORKS);
                check(&monitor.checks).set(Good);
                assert_eq!(monitor.status_at(start + 70).await, ALL_WORKS);
                check(&monitor.checks).set(Bad("short"));
            }
            assert_eq!(monitor.status_at(484).await, ALL_WORKS);
            assert_eq!(monitor.take_logs(), [""; 0]);
            assert_eq!(monitor.status_at(486).await, broken);
        }
    }

    /// The third check starts 2 minutes after the first failure. It may take
    /// longer than the failure did.
    #[tokio::test(start_paused = true)]
    async fn two_failures_never_show_if_the_third_check_is_good() {
        for (check, ..) in CASES {
            for seconds in 1..=4 {
                let monitor = Monitor::start(|checks| check(checks).set(Bad("short")));
                assert_eq!(monitor.status_at(70).await, ALL_WORKS);
                check(&monitor.checks).set(Hang);
                assert_eq!(monitor.status_at(120 + seconds).await, ALL_WORKS);
                check(&monitor.checks).set(Good);
                assert_eq!(monitor.status_at(170).await, ALL_WORKS);
                assert_eq!(monitor.take_logs(), [""; 0]);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_check_fails_and_no_second_one_starts() {
        for (check, broken, line, over) in CASES {
            let monitor = Monitor::start(|checks| check(checks).set(Hang));
            assert_eq!(monitor.status_at(154).await, ALL_WORKS);
            assert_eq!(monitor.take_logs(), [""; 0]);
            assert_eq!(monitor.status_at(156).await, broken);
            assert_eq!(monitor.status_at(1000).await, broken);
            assert_eq!(monitor.take_logs(), [line("no result after 30 seconds")]);
            assert_eq!(check(&monitor.checks).started(), 1);

            // Its late answer counts. The next check follows at once, and then
            // one every minute again.
            check(&monitor.checks).set(Good);
            assert_eq!(monitor.status_at(1001).await, ALL_WORKS);
            assert_eq!(monitor.take_logs(), [over]);
            assert_eq!(check(&monitor.checks).started(), 2);
            monitor.status_at(1081).await;
            assert_eq!(check(&monitor.checks).started(), 4);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_check_that_fails_in_the_end_goes_on_counting() {
        for (check, broken, line, _) in CASES {
            let monitor = Monitor::start(|checks| check(checks).set(Hang));
            assert_eq!(monitor.status_at(100).await, ALL_WORKS);
            check(&monitor.checks).set(Bad("at last"));
            assert_eq!(monitor.status_at(154).await, ALL_WORKS);
            assert_eq!(monitor.status_at(156).await, broken);
            assert_eq!(monitor.take_logs(), [line("Infrastructure error: at last")]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_hanging_check_does_not_hold_up_the_others() {
        // Writing waits for reading, because they share a connection.
        let others: [&[usize]; 4] = [&[2, 3], &[2, 3], &[0, 1, 3], &[0, 1, 2]];
        for ((hanging, ..), others) in CASES.into_iter().zip(others) {
            let monitor = Monitor::start(|checks| hanging(checks).set(Hang));
            monitor.status_at(601).await;
            for other in others {
                assert_eq!(CASES[*other].0(&monitor.checks).started(), 11);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_crash_counts_as_a_failure() {
        for (check, broken, line, over) in CASES {
            let monitor = Monitor::start(|checks| check(checks).set(Crash));
            assert_eq!(monitor.status_at(124).await, ALL_WORKS);
            assert_eq!(monitor.status_at(126).await, broken);
            check(&monitor.checks).set(Good);
            assert_eq!(monitor.status_at(181).await, ALL_WORKS);
            assert_eq!(monitor.take_logs(), [line("simulated"), over.to_owned()]);
        }
    }

    /// The three database checks share one problem, but reading has its own
    /// time limit.
    #[tokio::test(start_paused = true)]
    async fn a_database_problem_goes_on_until_every_check_is_good() {
        let monitor = Monitor::start(|checks| checks.read.set(Bad("read")));
        monitor.status_at(30).await;
        monitor.checks.read.set(Good);
        monitor.checks.write.set(Bad("write"));
        assert_eq!(monitor.status_at(124).await, ALL_WORKS);
        assert_eq!(monitor.status_at(126).await, DATABASE_BROKEN);
        assert_eq!(monitor.take_logs(), [database_line("Infrastructure error: write")]);

        monitor.checks.folder.set(Bad("folder"));
        assert_eq!(monitor.status_at(181).await, DATABASE_BROKEN);
        monitor.checks.write.set(Good);
        assert_eq!(monitor.status_at(241).await, DATABASE_BROKEN);

        // Only from here on can't it be read.
        monitor.checks.read.set(Bad("read"));
        assert_eq!(monitor.status_at(424).await, DATABASE_BROKEN);
        assert_eq!(monitor.status_at(426).await, UNREADABLE);

        // Pages work at once, even if the rest takes longer.
        monitor.checks.read.set(Good);
        monitor.checks.write.set(Hang);
        assert_eq!(monitor.status_at(481).await, DATABASE_BROKEN);
        monitor.checks.write.set(Good);
        assert_eq!(monitor.status_at(541).await, DATABASE_BROKEN);
        assert_eq!(monitor.take_logs(), [""; 0]);

        monitor.checks.folder.set(Good);
        assert_eq!(monitor.status_at(601).await, ALL_WORKS);
        assert_eq!(monitor.take_logs(), [DATABASE_OVER]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_database_and_the_storage_are_reported_separately() {
        let monitor = Monitor::start(|checks| {
            checks.write.set(Bad("write"));
            checks.storage.set(Bad("storage"));
        });
        let both = HealthStatus {
            storage_works: false,
            ..DATABASE_BROKEN
        };
        assert_eq!(monitor.status_at(126).await, both);
        monitor.checks.write.set(Good);
        assert_eq!(monitor.status_at(181).await, STORAGE_BROKEN);
        monitor.checks.storage.set(Good);
        assert_eq!(monitor.status_at(241).await, ALL_WORKS);

        let mut logs = monitor.take_logs();
        logs[..2].sort();
        let expected = [
            database_line("Infrastructure error: write"),
            storage_line("Infrastructure error: storage"),
            DATABASE_OVER.into(),
            STORAGE_OVER.into(),
        ];
        assert_eq!(logs, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_drops_hanging_checks_and_starts_no_more() {
        let checks = Arc::new(Checks::default());
        for (check, ..) in CASES {
            check(&checks).set(Hang);
        }
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());
        let subsystem = HealthSubsystem::new(Arc::new(HealthServiceImpl::new(checks.clone(), checks.clone())));

        let started = Instant::now();
        Toplevel::new(async |s: &mut SubsystemHandle| {
            s.start(SubsystemBuilder::new("Health", subsystem.into_subsystem()));
            tokio::time::sleep(Duration::from_secs(10)).await;
            s.request_shutdown();
        })
        .handle_shutdown_requests(Duration::from_secs(5))
        .await
        .unwrap();

        assert!(started.elapsed() < Duration::from_secs(11), "{:?}", started.elapsed());
        for (check, started) in [(&checks.read, 1), (&checks.write, 0), (&checks.folder, 1), (&checks.storage, 1)] {
            assert_eq!((check.started(), check.running.load(Ordering::Relaxed)), (started, 0));
        }
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(checks.folder.started(), 1);
        assert_eq!(*logs.0.lock().unwrap(), [""; 0]);
    }

    /// The log lines of this module, each with its fields.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<String>>>);

    struct Line {
        message: String,
        fields: String,
    }

    impl field::Visit for Line {
        fn record_debug(&mut self, field: &field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.message = format!("{value:?}");
            } else {
                write!(self.fields, " {field}={value:?}").unwrap();
            }
        }
    }

    impl Subscriber for Logs {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target().starts_with("mk_core::health")
        }

        fn event(&self, event: &Event<'_>) {
            let mut line = Line {
                message: String::new(),
                fields: String::new(),
            };
            event.record(&mut line);
            let line = format!("{} {}{}", event.metadata().level(), line.message, line.fields);
            self.0.lock().unwrap().push(line);
        }

        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }

        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

        fn enter(&self, _: &span::Id) {}

        fn exit(&self, _: &span::Id) {}
    }
}

//! `mailkeep check` — find damaged and missing files in storage.
//!
//! What is checked, and how, is decided in `mk_core::archive_check`. This is
//! only the wiring, Ctrl+C and the output. It runs beside the server, so it
//! builds no `CoreServices`: those would open the search index.

mod progress;
mod text;

#[cfg(test)]
mod testing;

use std::{
    future::pending,
    io::{self, IsTerminal, Write},
    pin::pin,
    process::ExitCode,
    sync::{Arc, OnceLock},
    time::Duration,
};

use anyhow::Context;
use mk_core::{
    archive_check::{CheckControl, CheckReport, create_archive_check_service},
    crypto::create_cipher_service,
    repository::RepositoryService,
};
use mk_database::open_existing_database;
use mk_storage::open_filesystem_storage_check;
use progress::ProgressLine;
use rustix::termios::tcgetwinsize;
use secrecy::ExposeSecret;
use tokio::{
    signal::unix::{SignalKind, signal},
    time::{MissedTickBehavior, interval, timeout},
};

use crate::{
    config::{ArchiveSettings, database_url},
    error::Error,
    opening::{database_error, storage_error},
    runtime::exit_code,
};

/// Where the command writes to.
pub struct Console<'a> {
    pub output: &'a mut dyn Write,
    pub errors: &'a mut dyn Write,
    /// How many characters fit on a line of `errors`, or `None` if that is no
    /// terminal. Then no progress is shown.
    pub columns: &'a dyn Fn() -> Option<usize>,
}

pub async fn run() -> ExitCode {
    // Without this, Ctrl+C ends the command as usual.
    let mut ctrl_c = signal(SignalKind::interrupt()).ok();
    let interrupted = async || match &mut ctrl_c {
        Some(ctrl_c) => {
            ctrl_c.recv().await;
        }
        None => pending().await,
    };
    let stderr = io::stderr();
    let mut console = Console {
        output: &mut io::stdout(),
        errors: &mut io::stderr(),
        columns: &|| {
            if !stderr.is_terminal() {
                return None;
            }
            // A terminal may not tell, or say 0.
            let columns = tcgetwinsize(&stderr).map_or(0, |size| usize::from(size.ws_col));
            Some(if columns == 0 { 80 } else { columns })
        },
    };
    match ArchiveSettings::load() {
        Ok(settings) => run_in(&settings, &mut console, interrupted).await,
        Err(e) => exit_code(Err(settings_error(e)), console.errors),
    }
}

/// [`run`] with the given settings and console. Each call of `interrupted`
/// waits for the next Ctrl+C.
pub async fn run_in(settings: &ArchiveSettings, console: &mut Console<'_>, interrupted: impl AsyncFnMut()) -> ExitCode {
    let control = CheckControl::default();
    let database = OnceLock::new();
    let code = follow(check(settings, &control, &database), &control, console, interrupted).await;
    // After the second Ctrl+C, the check didn't get to it. Otherwise this does
    // nothing.
    if let Some(repositories) = database.get() {
        let _ = timeout(CLOSE_LIMIT, repositories.repository().close()).await;
    }
    code
}

/// How long closing the database may hold up the exit after the second Ctrl+C.
/// If it isn't closed, SQLite leaves its extra files behind, which is harmless.
const CLOSE_LIMIT: Duration = Duration::from_millis(500);

/// Puts the open database into `database`, so that it can be closed if this is
/// dropped.
async fn check(settings: &ArchiveSettings, control: &CheckControl, database: &OnceLock<Arc<RepositoryService>>) -> anyhow::Result<CheckReport> {
    let ArchiveSettings { paths, encryption_secret } = settings;
    let cipher = create_cipher_service(encryption_secret.expose_secret());
    // Storage first, because it needs no closing if the other fails.
    let storage = open_filesystem_storage_check(&paths.storage_path, cipher.clone())
        .await
        .map_err(|e| storage_error(&e))?;
    let repositories = open_existing_database(&database_url(&paths.metadata_path))
        .await
        .map_err(|e| database_error(&e))?;
    let _ = database.set(repositories.clone());

    let result = create_archive_check_service(repositories.clone(), storage, cipher).check(control).await;

    // What was found stands, even if this fails.
    let _ = repositories.repository().close().await;
    Ok(result?)
}

/// Shows the result of `check`, which `control` belongs to, and its progress
/// until then.
///
/// The first Ctrl+C stops the check, and the second one doesn't wait for it.
/// That can be dropped at any time, because it only reads.
async fn follow(
    check: impl Future<Output = anyhow::Result<CheckReport>>,
    control: &CheckControl,
    console: &mut Console<'_>,
    mut interrupted: impl AsyncFnMut(),
) -> ExitCode {
    let mut check = pin!(check);
    let mut line = ProgressLine::default();
    let mut is_stopping = false;
    let mut updates = interval(UPDATE_INTERVAL);
    updates.set_missed_tick_behavior(MissedTickBehavior::Delay);

    // The check goes on, whether or not its progress can be shown.
    let result = loop {
        tokio::select! {
            biased;
            () = interrupted() => {
                if is_stopping {
                    break None;
                }
                is_stopping = true;
                control.stop();
            }
            result = &mut check => break Some(result),
            _ = updates.tick() => {}
        }
        if let Some(columns) = (console.columns)() {
            let _ = line.show(console.errors, columns, &control.progress(), is_stopping);
        }
    };
    let _ = line.clear(console.errors);

    match result {
        Some(result) => {
            let shown = result.and_then(|report| console.show(&report));
            exit_code(shown, console.errors)
        }
        None => ExitCode::FAILURE,
    }
}

const UPDATE_INTERVAL: Duration = Duration::from_millis(500);

/// As in the help.
const PROBLEMS_FOUND: u8 = 3;

impl Console<'_> {
    fn show(&mut self, report: &CheckReport) -> anyhow::Result<ExitCode> {
        let written = self.output.write_all(text::report(report).as_bytes()).and_then(|()| self.output.flush());
        match written {
            // Whoever reads this, such as `head`, has seen enough.
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => {}
            written => written.context("Couldn't write the output")?,
        }
        Ok(if report.stopped {
            ExitCode::FAILURE
        } else if report.problem_count() > 0 {
            ExitCode::from(PROBLEMS_FOUND)
        } else {
            ExitCode::SUCCESS
        })
    }
}

/// Those about the secret say it all.
fn settings_error(error: Error) -> anyhow::Error {
    match error {
        Error::EncryptionSecretNotSet | Error::EncryptionSecretNotText => error.into(),
        _ => anyhow::Error::new(error).context("Cannot load configuration"),
    }
}

#[cfg(test)]
mod tests {
    use anyhow::anyhow;
    use mk_core::storage::FileCheck;
    use tokio::sync::mpsc;

    use super::{testing::World, *};

    /// Fails each write if there is an error.
    struct Output {
        written: Vec<u8>,
        error: Option<io::ErrorKind>,
    }

    impl Write for Output {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            match self.error {
                Some(error) => Err(error.into()),
                None => self.written.write(buf),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct Outcome {
        code: ExitCode,
        output: String,
        errors: String,
    }

    struct Setup {
        columns: Option<usize>,
        output_fails: Option<io::ErrorKind>,
    }

    const PIPED: Setup = Setup {
        columns: None,
        output_fails: None,
    };
    const TERMINAL: Setup = Setup {
        columns: Some(80),
        output_fails: None,
    };

    impl Setup {
        async fn follow(
            self,
            check: impl Future<Output = anyhow::Result<CheckReport>>,
            control: &CheckControl,
            mut interrupts: mpsc::UnboundedReceiver<()>,
        ) -> Outcome {
            let mut output = Output {
                written: vec![],
                error: self.output_fails,
            };
            let mut errors = vec![];
            let mut console = Console {
                output: &mut output,
                errors: &mut errors,
                columns: &|| self.columns,
            };
            let interrupted = async || {
                if interrupts.recv().await.is_none() {
                    pending::<()>().await;
                }
            };
            let code = follow(check, control, &mut console, interrupted).await;
            Outcome {
                code,
                output: String::from_utf8(output.written).unwrap(),
                errors: String::from_utf8(errors).unwrap(),
            }
        }

        async fn run(self, mut world: World) -> Outcome {
            let interrupts = world.interrupts();
            let control = CheckControl::default();
            let service = world.service();
            let check = async { Ok(service.check(&control).await?) };
            self.follow(check, &control, interrupts).await
        }

        async fn show(self, result: anyhow::Result<CheckReport>) -> Outcome {
            self.follow(async { result }, &CheckControl::default(), mpsc::unbounded_channel().1).await
        }
    }

    const FAILURE: u8 = 1;
    const PROBLEMS: u8 = 3;

    #[tokio::test]
    async fn the_exit_code_tells_the_result() {
        let report = |stopped, unreadable_rows, unknown_folders| {
            Ok(CheckReport {
                stopped,
                unreadable_rows,
                unknown_folders,
                ..CheckReport::default()
            })
        };
        for (result, code) in [
            (report(false, 0, 0), 0),
            (report(false, 0, 2), 0),
            (report(false, 1, 0), PROBLEMS),
            (report(true, 0, 0), FAILURE),
            (report(true, 1, 0), FAILURE),
            (Err(anyhow!("failed")), FAILURE),
        ] {
            let text = format!("{result:?}");
            assert_eq!(PIPED.show(result).await.code, ExitCode::from(code), "{text}");
        }
    }

    #[tokio::test]
    async fn results_go_to_the_output_and_errors_do_not() {
        let good = PIPED.run(World::new(3)).await;
        assert_eq!(good.code, ExitCode::SUCCESS);
        assert_eq!(good.output, "Checked 3 messages and 0 attachments (3.0 MB). No problems found.\n");
        assert_eq!(good.errors, "");

        let damaged = PIPED.run(World::new(3).failing(1, FileCheck::Damaged)).await;
        assert_eq!(damaged.code, ExitCode::from(PROBLEMS));
        assert!(damaged.output.contains("1 problem found.\n\nWork, anna@example.com  (A_"), "{}", damaged.output);
        assert_eq!(damaged.errors, "");

        let failed = PIPED.show(Err(mk_core::Error::StorageLost("/library/\nraw".into()).into())).await;
        assert_eq!(failed.code, ExitCode::FAILURE);
        assert_eq!(failed.output, "");
        assert_eq!(
            failed.errors,
            "Error: Storage became unavailable during the check: storage directory /library/\\nraw is missing\n"
        );
    }

    #[tokio::test]
    async fn the_first_ctrl_c_finishes_the_file_and_shows_what_was_found() {
        // The second file is the current one then.
        let world = || World::new(5).failing(1, FileCheck::Damaged).interrupted_at(2, 1);

        let outcome = PIPED.run(world()).await;

        assert_eq!(outcome.code, ExitCode::from(FAILURE));
        assert!(
            outcome
                .output
                .starts_with("Stopped after 2 of 5 files (2.0 of 5.0 MB). 1 problem found so far.\n"),
            "{}",
            outcome.output
        );
        assert!(outcome.output.contains("\n  Damaged message\n"), "{}", outcome.output);
        assert_eq!(outcome.errors, "");
    }

    /// At once, and not only with the next update.
    #[tokio::test(start_paused = true)]
    async fn the_first_ctrl_c_says_that_a_second_one_quits() {
        let world = || World::new(5).interrupted_at(2, 1);

        let outcome = TERMINAL.run(world()).await;

        let stopping = "\rStopping. Press Ctrl+C again to quit without results.\x1b[K\r\x1b[K";
        assert!(outcome.errors.ends_with(stopping), "{:?}", outcome.errors);
        assert_eq!(PIPED.run(world()).await.errors, "");
    }

    /// Nothing was left out then.
    #[tokio::test]
    async fn ctrl_c_during_the_last_file_changes_nothing() {
        let outcome = PIPED.run(World::new(2).interrupted_at(2, 1)).await;
        assert_eq!(outcome.code, ExitCode::SUCCESS);
        assert_eq!(outcome.output, "Checked 2 messages and 0 attachments (2.0 MB). No problems found.\n");
    }

    #[tokio::test(start_paused = true)]
    async fn the_second_ctrl_c_quits_at_once() {
        let mut world = World::new(5).failing(1, FileCheck::Damaged).interrupted_at(2, 2);
        world.seconds_per_file = 3_600;
        let started = tokio::time::Instant::now();

        let outcome = TERMINAL.run(world).await;

        assert_eq!(outcome.code, ExitCode::from(FAILURE));
        assert_eq!(outcome.output, "");
        assert!(outcome.errors.ends_with("\r\x1b[K"), "{:?}", outcome.errors);
        assert!(started.elapsed() < Duration::from_secs(3_601), "{:?}", started.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn progress_is_shown_only_at_a_terminal_and_is_gone_at_the_end() {
        let world = || {
            let mut world = World::new(200);
            world.seconds_per_file = 2;
            world
        };

        let outcome = TERMINAL.run(world()).await;

        assert_eq!(outcome.output, "Checked 200 messages and 0 attachments (200.0 MB). No problems found.\n");
        assert!(outcome.errors.ends_with("\r\x1b[K") && !outcome.errors.contains('\n'), "{:?}", outcome.errors);
        let lines: Vec<_> = outcome.errors.split(['\r']).map(|line| line.trim_end_matches("\x1b[K")).collect();
        for line in [
            "Checked 0 of 200 files (0.0 of 200.0 MB)",
            "Checked 50 of 200 files (50.0 of 200.0 MB), about 5 minutes left",
        ] {
            assert!(lines.contains(&line), "{line}: {lines:?}");
        }

        assert_eq!(PIPED.run(world()).await.errors, "");
    }

    #[test]
    fn errors_in_the_settings_have_the_approved_wording() {
        let missing_path = config::ConfigError::NotFound("storage_path".into()).into();
        let mut lines = vec![];
        for error in [Error::EncryptionSecretNotSet, Error::EncryptionSecretNotText, missing_path] {
            assert_eq!(exit_code(Err(settings_error(error)), &mut lines), ExitCode::FAILURE);
        }
        insta::assert_snapshot!(String::from_utf8(lines).unwrap(), @r#"
        Error: MAILKEEP__ENCRYPTION_SECRET is not set. Use the same secret as the server. Nothing was checked.
        Error: MAILKEEP__ENCRYPTION_SECRET is not valid text. Use the same secret as the server. Nothing was checked.
        Error: Cannot load configuration: missing configuration field "storage_path"
        "#);
    }

    #[tokio::test]
    async fn a_closed_pipe_is_no_error() {
        let closed = || Setup {
            output_fails: Some(io::ErrorKind::BrokenPipe),
            ..PIPED
        };
        for (world, code) in [
            (World::new(2), 0),
            (World::new(2).failing(1, FileCheck::Damaged), PROBLEMS),
            (World::new(2).interrupted_at(1, 1), FAILURE),
        ] {
            let outcome = closed().run(world).await;
            assert_eq!((outcome.code, outcome.errors.as_str()), (ExitCode::from(code), ""));
        }
    }

    #[tokio::test]
    async fn a_result_that_cannot_be_written_is_an_error() {
        let setup = Setup {
            output_fails: Some(io::ErrorKind::StorageFull),
            ..PIPED
        };
        let outcome = setup.run(World::new(1)).await;
        assert_eq!(outcome.code, ExitCode::FAILURE);
        assert_eq!(outcome.errors, "Error: Couldn't write the output: no storage space\n");
    }
}

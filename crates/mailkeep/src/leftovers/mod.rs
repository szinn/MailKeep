//! `mailkeep leftovers` — list mail left in storage by deleted accounts, and
//! have the server delete it for the accounts named.
//!
//! What may be deleted is decided in `mk_core::account::leftovers`. This is
//! only the wiring, the question and the output. It runs beside the server, so
//! it builds no `CoreServices`: those would open the search index.

mod text;

#[cfg(test)]
mod testing;

use std::{
    io::{self, BufRead, IsTerminal, StdinLock, Write},
    process::ExitCode,
};

use anyhow::{Context, anyhow, bail};
use mk_core::{
    Error, RepositoryError,
    account::{LeftoverService, create_leftover_service},
};
use mk_database::{DatabaseOpenError, open_existing_database};
use mk_storage::{StorageOpenError, open_filesystem_storage_scan};
use rustix::termios::{QueueSelector, tcflush};

use crate::{
    commands::LeftoversArgs,
    config::{DataPaths, database_url},
};

/// Where the answer to the question comes from.
pub trait Input {
    /// Throws away what was typed before the question was asked.
    fn discard_waiting(&mut self) -> io::Result<()>;

    /// Waits for a line, and returns it with its end. Without one, the input
    /// has ended.
    fn read_line(&mut self) -> io::Result<Vec<u8>>;
}

impl Input for StdinLock<'_> {
    fn discard_waiting(&mut self) -> io::Result<()> {
        // Also a line that hasn't been ended with Enter, which can't be read
        // yet.
        Ok(tcflush(self, QueueSelector::IFlush)?)
    }

    fn read_line(&mut self) -> io::Result<Vec<u8>> {
        // Bytes, because an answer that isn't UTF-8 is a no and not an error.
        let mut line = Vec::new();
        self.read_until(b'\n', &mut line)?;
        Ok(line)
    }
}

/// Where the command reads the answer to its question and writes to.
pub struct Console<'a> {
    pub input: &'a mut dyn Input,
    pub output: &'a mut dyn Write,
    pub errors: &'a mut dyn Write,
    /// Whether a person can see the question in `output` and answer it in
    /// `input`.
    pub is_terminal: bool,
}

impl Console<'_> {
    fn print(&mut self, text: &str) -> io::Result<()> {
        self.output.write_all(text.as_bytes())?;
        self.output.flush()
    }

    /// Asks whether to delete. Only `y` or `yes` followed by Enter means yes.
    fn confirm(&mut self) -> io::Result<bool> {
        // The scan can take long, and what was typed during it is no answer.
        self.input.discard_waiting()?;
        self.print(text::QUESTION)?;
        let answer = self.input.read_line()?;
        let Some(answer) = answer.strip_suffix(b"\n") else {
            // The input ended, so nobody pressed Enter.
            self.print("\n")?;
            return Ok(false);
        };
        let answer = answer.strip_suffix(b"\r").unwrap_or(answer);
        Ok([&b"y"[..], b"yes"].iter().any(|yes| answer.eq_ignore_ascii_case(yes)))
    }

    /// The exit code for `result`. Reports the error if it is one.
    fn exit_code(&mut self, result: anyhow::Result<ExitCode>) -> ExitCode {
        result.unwrap_or_else(|error| {
            // If this can't be written either, only the exit code is left.
            let _ = writeln!(self.errors, "Error: {}", text::printable(&format!("{error:#}"), usize::MAX));
            ExitCode::FAILURE
        })
    }
}

pub async fn run(args: LeftoversArgs) -> ExitCode {
    let (stdin, mut stdout) = (io::stdin(), io::stdout());
    let mut console = Console {
        // Errors may go elsewhere: the question isn't one.
        is_terminal: stdin.is_terminal() && stdout.is_terminal(),
        input: &mut stdin.lock(),
        output: &mut stdout,
        errors: &mut io::stderr(),
    };
    match DataPaths::load().context("Cannot load configuration") {
        Ok(paths) => run_in(&args, &paths, &mut console).await,
        Err(e) => console.exit_code(Err(e)),
    }
}

/// [`run`] with the given folders and console.
pub async fn run_in(args: &LeftoversArgs, paths: &DataPaths, console: &mut Console<'_>) -> ExitCode {
    let result = list_or_delete(args, paths, console).await;
    console.exit_code(result)
}

async fn list_or_delete(args: &LeftoversArgs, paths: &DataPaths, console: &mut Console<'_>) -> anyhow::Result<ExitCode> {
    // Storage first, because it needs no closing if the other fails.
    let storage = open_filesystem_storage_scan(&paths.storage_path).await.map_err(|e| storage_error(&e))?;
    let repositories = open_existing_database(&database_url(&paths.metadata_path))
        .await
        .map_err(|e| database_error(&e))?;
    let service = create_leftover_service(repositories.clone(), storage);

    let result = answer(&*service, args, console).await;

    // What was listed or queued stands, even if this fails.
    let _ = repositories.repository().close().await;
    result
}

async fn answer(service: &dyn LeftoverService, args: &LeftoversArgs, console: &mut Console<'_>) -> anyhow::Result<ExitCode> {
    const CANNOT_WRITE: &str = "Couldn't write the output";

    let leftovers = service.list().await?;
    if args.delete.is_empty() {
        return match console.print(&text::list(&leftovers)) {
            // Whoever reads this, such as `head`, has seen enough.
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(ExitCode::SUCCESS),
            result => result.map(|()| ExitCode::SUCCESS).context(CANNOT_WRITE),
        };
    }

    let selection = leftovers.select(&args.delete)?;
    if !args.yes && !console.is_terminal {
        bail!("Not running in a terminal. Add --yes to delete without confirmation.");
    }
    // Nothing is deleted that couldn't be shown.
    console.print(&text::to_delete(&selection)).context(CANNOT_WRITE)?;
    if !args.yes && !console.confirm().context("Couldn't ask for confirmation, nothing was changed")? {
        console.print(text::DECLINED).context(CANNOT_WRITE)?;
        return Ok(ExitCode::FAILURE);
    }

    service.queue_cleanup(selection).await.map_err(|e| queue_error(&e))?;
    // Queued, whether or not anyone gets to read it.
    let _ = console.print(text::QUEUED);
    Ok(ExitCode::SUCCESS)
}

/// Says whether anything was queued. A refusal says so itself.
fn queue_error(error: &Error) -> anyhow::Error {
    match error {
        Error::LeftoverRefusal(refusal) => anyhow!("{refusal}"),
        Error::OutcomeUnknown(cause) => {
            anyhow!("The cleanup may or may not have been queued: {cause}. Run \"mailkeep leftovers\" to check.")
        }
        Error::RepositoryError(RepositoryError::ReadOnly) => anyhow!("Couldn't queue the cleanup, nothing was changed: {READ_ONLY}"),
        _ => anyhow!("Couldn't queue the cleanup, nothing was changed: {error}"),
    }
}

const READ_ONLY: &str = "The database is read-only. Run this as the same user as the server.";

/// The adapters don't know what their settings are called.
fn storage_error(error: &StorageOpenError) -> anyhow::Error {
    match error {
        StorageOpenError::NotFound { .. } => anyhow!("{error}. Check MAILKEEP__STORAGE_PATH and that it's mounted."),
        StorageOpenError::Unreadable { .. } => anyhow!("Storage unavailable: {error}"),
    }
}

fn database_error(error: &DatabaseOpenError) -> anyhow::Error {
    match error {
        DatabaseOpenError::NotFound { .. } | DatabaseOpenError::Empty { .. } | DatabaseOpenError::NotADatabase { .. } => {
            anyhow!("{error}. Check MAILKEEP__METADATA_PATH.")
        }
        DatabaseOpenError::Unusable(RepositoryError::ReadOnly) => anyhow!("Couldn't open the database: {READ_ONLY}"),
        DatabaseOpenError::DifferentVersion | DatabaseOpenError::Unusable(_) => anyhow!("{error}"),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use mk_core::{LeftoverRefusal, account::AccountToken};

    use super::{
        testing::{FIRST, Recorder, SECOND, World},
        *,
    };
    use crate::commands::{CommandLine, Commands};

    /// Accepts so many writes, then fails like a full disk or a closed pipe.
    struct FailingOutput {
        written: Vec<u8>,
        writes_left: usize,
        error: io::ErrorKind,
    }

    impl Write for FailingOutput {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.writes_left == 0 {
                return Err(self.error.into());
            }
            self.writes_left -= 1;
            self.written.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A terminal's input. Throwing away what is waiting may fail.
    struct Typed {
        early: &'static str,
        late: &'static str,
        discard_fails: bool,
    }

    impl Input for Typed {
        fn discard_waiting(&mut self) -> io::Result<()> {
            if self.discard_fails {
                return Err(io::Error::other("no terminal"));
            }
            self.early = "";
            Ok(())
        }

        fn read_line(&mut self) -> io::Result<Vec<u8>> {
            let typed = if self.early.is_empty() { &mut self.late } else { &mut self.early };
            let (line, rest) = typed.split_at(typed.find('\n').map_or(typed.len(), |end| end + 1));
            *typed = rest;
            Ok(line.into())
        }
    }

    struct Outcome {
        code: ExitCode,
        output: String,
        errors: String,
        queued: Vec<u64>,
        /// What was typed but not read.
        unread: String,
    }

    struct Setup {
        service: Recorder,
        input: Typed,
        is_terminal: bool,
        /// How many writes succeed, and how the next one fails.
        output_fails: Option<(usize, io::ErrorKind)>,
    }

    /// The approved sample, at a terminal where `input` is typed.
    fn at_terminal(input: &'static str) -> Setup {
        Setup {
            service: World::sample().service(),
            input: Typed {
                early: "",
                late: input,
                discard_fails: false,
            },
            is_terminal: true,
            output_fails: None,
        }
    }

    impl Setup {
        /// Runs `mailkeep leftovers` with these arguments.
        async fn run(self, args: &str) -> Outcome {
            let command_line = clap::Parser::try_parse_from(format!("mailkeep leftovers {args}").split_whitespace()).unwrap();
            let CommandLine {
                command: Commands::Leftovers(args),
            } = command_line
            else {
                panic!("{command_line:?}");
            };
            let (writes_left, error) = self.output_fails.unwrap_or((usize::MAX, io::ErrorKind::Other));
            let mut output = FailingOutput {
                written: vec![],
                writes_left,
                error,
            };
            let (mut input, mut errors) = (self.input, vec![]);
            let mut console = Console {
                input: &mut input,
                output: &mut output,
                errors: &mut errors,
                is_terminal: self.is_terminal,
            };

            let result = answer(&self.service, &args, &mut console).await;
            let code = console.exit_code(result);

            Outcome {
                code,
                output: String::from_utf8(output.written).unwrap(),
                errors: String::from_utf8(errors).unwrap(),
                queued: self.service.queued.into_inner().unwrap(),
                unread: input.early.to_owned() + input.late,
            }
        }
    }

    const DELETE_FIRST: &str = "--delete A_KYW2RCUH7U6FW";

    /// Up to and including the question.
    const QUESTION: &str = "\
This permanently deletes the mail of 1 deleted account:

  A_KYW2RCUH7U6FW  12,408 messages, 3,117 attachments, 4.2 GB

It can't be undone. Delete? [y/N] ";

    const QUEUED: &str = "
Queued. The server removes the files in the background, or at its next start
if it isn't running. Run \"mailkeep leftovers\" again to check.
";

    #[tokio::test]
    async fn listing_asks_nothing_and_queues_nothing() {
        for is_terminal in [true, false] {
            let outcome = Setup {
                is_terminal,
                ..at_terminal("y\n")
            }
            .run("")
            .await;

            assert_eq!(outcome.code, ExitCode::SUCCESS);
            assert!(outcome.output.starts_with("2 deleted accounts still have mail"), "{}", outcome.output);
            assert_eq!(outcome.errors, "");
            assert_eq!(outcome.queued, [0; 0]);
            assert_eq!(outcome.unread, "y\n");
        }
    }

    #[tokio::test]
    async fn yes_queues_the_named_account() {
        for answer in ["y\n", "Y\n", "yes\n", "YES\n", "yEs\r\n"] {
            let outcome = at_terminal(answer).run(DELETE_FIRST).await;

            assert_eq!(outcome.code, ExitCode::SUCCESS, "{answer:?}");
            assert_eq!(outcome.output, format!("{QUESTION}{QUEUED}"), "{answer:?}");
            assert_eq!(outcome.errors, "");
            assert_eq!(outcome.queued, [FIRST]);
        }
    }

    #[tokio::test]
    async fn anything_else_means_no() {
        for answer in [
            "\n",
            "n\n",
            "no\n",
            " \n",
            "yy\n",
            "ye\n",
            "y n\n",
            "yes please\n",
            "j\n",
            "\u{ff59}\n",
            "\ny\n",
            "n\ny\n",
        ] {
            let outcome = at_terminal(answer).run(DELETE_FIRST).await;

            assert_eq!(outcome.code, ExitCode::FAILURE, "{answer:?}");
            assert_eq!(outcome.output, format!("{QUESTION}\nNothing was changed.\n"), "{answer:?}");
            assert_eq!(outcome.errors, "");
            assert_eq!(outcome.queued, [0; 0], "{answer:?}");
        }
    }

    /// Without Enter the terminal hasn't started a new line either.
    #[tokio::test]
    async fn the_end_of_the_input_means_no() {
        for answer in ["", "y", "yes"] {
            let outcome = at_terminal(answer).run(DELETE_FIRST).await;

            assert_eq!(outcome.code, ExitCode::FAILURE, "{answer:?}");
            assert_eq!(outcome.output, format!("{QUESTION}\n\nNothing was changed.\n"), "{answer:?}");
            assert_eq!(outcome.queued, [0; 0], "{answer:?}");
        }
    }

    #[tokio::test]
    async fn several_accounts_are_shown_and_queued_in_the_order_named() {
        let outcome = at_terminal("y\n")
            .run("--delete 7719035562148830127 A_KYW2RCUH7U6FW --delete A_8CAENZ33AH8UV")
            .await;

        assert_eq!(outcome.queued, [SECOND, FIRST]);
        insta::assert_snapshot!(outcome.output, @r#"
        This permanently deletes the mail of 2 deleted accounts:

          A_8CAENZ33AH8UV  96 messages, 0 attachments, 11.3 MB
          A_KYW2RCUH7U6FW  12,408 messages, 3,117 attachments, 4.2 GB

        It can't be undone. Delete? [y/N] 
        Queued. The server removes the files in the background, or at its next start
        if it isn't running. Run "mailkeep leftovers" again to check.
        "#);
    }

    #[tokio::test]
    async fn with_yes_it_shows_what_is_deleted_but_does_not_ask() {
        for is_terminal in [true, false] {
            let outcome = Setup {
                is_terminal,
                ..at_terminal("n\n")
            }
            .run("--yes --delete A_KYW2RCUH7U6FW")
            .await;

            assert_eq!(outcome.code, ExitCode::SUCCESS);
            assert_eq!(outcome.queued, [FIRST]);
            assert_eq!(outcome.unread, "n\n");
            insta::allow_duplicates! {
                insta::assert_snapshot!(outcome.output, @r#"
                This permanently deletes the mail of 1 deleted account:

                  A_KYW2RCUH7U6FW  12,408 messages, 3,117 attachments, 4.2 GB

                Queued. The server removes the files in the background, or at its next start
                if it isn't running. Run "mailkeep leftovers" again to check.
                "#);
            }
        }
    }

    #[tokio::test]
    async fn without_a_terminal_deleting_needs_yes() {
        let outcome = Setup {
            is_terminal: false,
            ..at_terminal("y\n")
        }
        .run(DELETE_FIRST)
        .await;

        assert_eq!(outcome.code, ExitCode::FAILURE);
        assert_eq!(outcome.output, "");
        assert_eq!(outcome.errors, "Error: Not running in a terminal. Add --yes to delete without confirmation.\n");
        assert_eq!(outcome.queued, [0; 0]);
        assert_eq!(outcome.unread, "y\n");
    }

    /// Nothing may be asked about, or shown as being deleted, if one of the
    /// accounts can't be.
    #[tokio::test]
    async fn refusals_known_from_the_list_come_before_everything_else() {
        let cases = [
            (
                "--delete A_KYW2RCUH7U6FW A_4424DDJ2DGYV2",
                World::sample(),
                "A_4424DDJ2DGYV2 is unrecognized and can't be deleted here.",
            ),
            (DELETE_FIRST, World::new(), "A_KYW2RCUH7U6FW has no leftover mail."),
            (
                DELETE_FIRST,
                World::sample().cleanup(FIRST, mk_core::jobs::JobStatus::Pending, None),
                "A_KYW2RCUH7U6FW already has a cleanup waiting.",
            ),
            (
                DELETE_FIRST,
                World::sample().unexpected("raw/3482910577120948213", true, Some(FIRST)),
                "A_KYW2RCUH7U6FW can't be deleted here, because raw/3482910577120948213 is not a folder.",
            ),
            (
                DELETE_FIRST,
                World::without_accounts().deleted(FIRST, testing::files(1, 0, 1, ("2026-07-04", "2026-07-04"))),
                "The database has no accounts, so it may be new or incomplete.",
            ),
        ];
        for (args, world, refusal) in cases {
            let service = world.service();
            let outcome = Setup {
                service,
                is_terminal: false,
                ..at_terminal("y\n")
            }
            .run(args)
            .await;

            assert_eq!(outcome.code, ExitCode::FAILURE);
            assert_eq!(outcome.errors, format!("Error: {refusal} Nothing was changed.\n"));
            assert_eq!(outcome.output, "");
            assert_eq!(outcome.queued, [0; 0]);
        }
    }

    #[tokio::test]
    async fn a_refusal_after_the_answer_is_an_error_too() {
        let mut setup = at_terminal("y\n");
        setup.service.error = Some(LeftoverRefusal::CleanupWaiting(AccountToken::new(FIRST)).into());

        let outcome = setup.run(DELETE_FIRST).await;

        assert_eq!(outcome.code, ExitCode::FAILURE);
        assert_eq!(outcome.output, QUESTION);
        assert_eq!(outcome.errors, "Error: A_KYW2RCUH7U6FW already has a cleanup waiting. Nothing was changed.\n");
    }

    #[tokio::test]
    async fn an_error_while_queuing_says_whether_anything_changed() {
        let locked = || Error::from(RepositoryError::Busy("database is locked".into()));
        let mut lines = vec![];
        for error in [locked(), Error::OutcomeUnknown(Box::new(locked())), RepositoryError::ReadOnly.into()] {
            let mut setup = at_terminal("y\n");
            setup.service.error = Some(error);
            let outcome = setup.run(DELETE_FIRST).await;
            assert_eq!((outcome.code, outcome.output.as_str()), (ExitCode::FAILURE, QUESTION));
            lines.push(outcome.errors);
        }
        insta::assert_snapshot!(lines.concat(), @r#"
        Error: Couldn't queue the cleanup, nothing was changed: Database busy: database is locked
        Error: The cleanup may or may not have been queued: Database busy: database is locked. Run "mailkeep leftovers" to check.
        Error: Couldn't queue the cleanup, nothing was changed: The database is read-only. Run this as the same user as the server.
        "#);
    }

    #[tokio::test]
    async fn what_was_typed_before_the_question_is_no_answer() {
        let mut setup = at_terminal("n\n");
        setup.input.early = "y\ny\n";
        let outcome = setup.run(DELETE_FIRST).await;
        assert_eq!((outcome.code, outcome.unread.as_str()), (ExitCode::FAILURE, ""));
        assert_eq!(outcome.queued, [0; 0]);

        let mut setup = at_terminal("y\n");
        setup.input.discard_fails = true;
        let outcome = setup.run(DELETE_FIRST).await;
        assert_eq!(outcome.code, ExitCode::FAILURE);
        // Thrown away as late as possible: after the text, before the question.
        assert_eq!(outcome.output, QUESTION.strip_suffix(text::QUESTION).unwrap());
        assert_eq!(outcome.errors, "Error: Couldn't ask for confirmation, nothing was changed: no terminal\n");
        assert_eq!(outcome.queued, [0; 0]);
    }

    #[tokio::test]
    async fn listing_into_a_closed_pipe_is_no_error() {
        for writes in [0, 1] {
            let outcome = Setup {
                output_fails: Some((writes, io::ErrorKind::BrokenPipe)),
                ..at_terminal("")
            }
            .run("")
            .await;

            assert_eq!(outcome.errors, "");
            assert_eq!(outcome.code, ExitCode::SUCCESS);
        }
    }

    #[tokio::test]
    async fn listing_that_cannot_be_written_is_an_error() {
        let outcome = Setup {
            output_fails: Some((0, io::ErrorKind::StorageFull)),
            ..at_terminal("")
        }
        .run("")
        .await;

        assert_eq!(outcome.code, ExitCode::FAILURE);
        assert_eq!(outcome.errors, "Error: Couldn't write the output: no storage space\n");
    }

    #[tokio::test]
    async fn nothing_is_deleted_that_could_not_be_shown() {
        for args in [DELETE_FIRST, "--yes --delete A_KYW2RCUH7U6FW"] {
            let outcome = Setup {
                output_fails: Some((0, io::ErrorKind::BrokenPipe)),
                ..at_terminal("y\n")
            }
            .run(args)
            .await;

            assert_eq!(outcome.code, ExitCode::FAILURE);
            assert_eq!(outcome.errors, "Error: Couldn't write the output: broken pipe\n");
            assert_eq!(outcome.queued, [0; 0]);
        }
    }

    /// It is queued, whether or not anyone reads so.
    #[tokio::test]
    async fn a_pipe_closed_after_queuing_is_no_error() {
        let outcome = Setup {
            output_fails: Some((1, io::ErrorKind::BrokenPipe)),
            ..at_terminal("")
        }
        .run("--yes --delete A_KYW2RCUH7U6FW")
        .await;

        assert_eq!((outcome.code, outcome.errors.as_str()), (ExitCode::SUCCESS, ""));
        assert_eq!(outcome.queued, [FIRST]);
    }

    #[test]
    fn errors_say_which_setting_to_check() {
        let path = || PathBuf::from("/config/mailkeep.db");
        let denied = || io::Error::from_raw_os_error(13);
        let errors = [
            database_error(&DatabaseOpenError::NotFound { path: path() }),
            database_error(&DatabaseOpenError::Empty { path: path() }),
            database_error(&DatabaseOpenError::NotADatabase { path: path() }),
            database_error(&DatabaseOpenError::DifferentVersion),
            database_error(&DatabaseOpenError::Unusable(RepositoryError::Busy("database is locked".into()))),
            database_error(&DatabaseOpenError::Unusable(RepositoryError::ReadOnly)),
            storage_error(&StorageOpenError::NotFound { path: "/library".into() }),
            storage_error(&StorageOpenError::Unreadable {
                path: "/library/raw".into(),
                source: denied(),
            }),
        ];
        let lines: Vec<_> = errors.iter().map(ToString::to_string).collect();
        insta::assert_snapshot!(lines.join("\n"), @"
        No database found at /config/mailkeep.db. Check MAILKEEP__METADATA_PATH.
        The database at /config/mailkeep.db is empty. Check MAILKEEP__METADATA_PATH.
        /config/mailkeep.db is not a database. Check MAILKEEP__METADATA_PATH.
        The database is from a different version of MailKeep. Run the same version as the server.
        Couldn't open the database: Database busy: database is locked
        Couldn't open the database: The database is read-only. Run this as the same user as the server.
        Storage not found at /library. Check MAILKEEP__STORAGE_PATH and that it's mounted.
        Storage unavailable: checking storage directory /library/raw: Permission denied (os error 13)
        ");
    }

    #[test]
    fn an_error_is_one_line_without_control_characters() {
        let mut errors = vec![];
        let mut console = Console {
            input: &mut Typed {
                early: "",
                late: "",
                discard_fails: false,
            },
            output: &mut io::sink(),
            errors: &mut errors,
            is_terminal: false,
        };

        let code = console.exit_code(Err(anyhow!("bad\nfile \u{1b}[2J").context("Couldn't read")));

        assert_eq!(code, ExitCode::FAILURE);
        assert_eq!(String::from_utf8(errors).unwrap(), "Error: Couldn't read: bad\\nfile \\u{1b}[2J\n");
    }
}

//! The tokio runtime that a command runs on, and how it ends.

use std::{
    io::Write,
    process::{ExitCode, Termination},
    time::Duration,
};

use crate::text::printable;

/// How long threads that are still busy when a command has returned may hold up
/// the exit.
///
/// Usually none are. But nothing can interrupt the lookup of a server's name,
/// and that may take minutes if no DNS server answers. Whatever has to be
/// finished, such as saving a message or closing the database, must be awaited
/// by the command itself.
pub const EXIT_LIMIT: Duration = Duration::from_secs(2);

/// Runs `command` to its end like `#[tokio::main]`, and reports its result like
/// `main` does: an error is printed. Only then does the runtime end, which
/// waits for busy threads, but for at most `limit`.
///
/// # Panics
///
/// If the runtime can't be started.
pub fn run<T: Termination>(command: impl Future<Output = T>, limit: Duration) -> ExitCode {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed building the Runtime");
    let exit_code = runtime.block_on(command).report();
    runtime.shutdown_timeout(limit);
    exit_code
}

/// The exit code for a command's `result`. Reports the error if it is one.
pub(crate) fn exit_code(result: anyhow::Result<ExitCode>, errors: &mut dyn Write) -> ExitCode {
    result.unwrap_or_else(|error| {
        // If this can't be written either, only the exit code is left.
        let _ = writeln!(errors, "Error: {}", printable(&format!("{error:#}"), usize::MAX));
        ExitCode::FAILURE
    })
}

#[cfg(test)]
mod tests {
    use std::{
        sync::mpsc::{Receiver, Sender, channel},
        time::Instant,
    };

    use anyhow::anyhow;

    use super::*;

    #[test]
    fn an_error_is_one_line_without_control_characters() {
        let mut errors = vec![];

        let code = exit_code(Err(anyhow!("bad\nfile \u{1b}[2J").context("Couldn't read")), &mut errors);

        assert_eq!(code, ExitCode::FAILURE);
        assert_eq!(String::from_utf8(errors).unwrap(), "Error: Couldn't read: bad\\nfile \\u{1b}[2J\n");
    }

    /// How long a stalled thread stays busy unless it is released. Reached only
    /// if a test fails.
    const STALL: Duration = Duration::from_secs(5);

    /// Makes a thread busy as a name lookup does, until something is sent.
    async fn stall(released: Receiver<()>) {
        let (started, starts) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = released.recv_timeout(STALL);
        });
        starts.await.unwrap();
    }

    #[test]
    fn a_busy_thread_holds_up_the_exit_only_for_the_limit() {
        for (fails, exit_code) in [(false, ExitCode::SUCCESS), (true, ExitCode::FAILURE)] {
            let (_release, released) = channel();
            let started = Instant::now();

            let code = run(
                async {
                    stall(released).await;
                    if fails { Err("failed") } else { Ok(()) }
                },
                Duration::from_millis(50),
            );

            assert_eq!(code, exit_code);
            assert!(started.elapsed() < STALL, "{:?}", started.elapsed());
        }
    }

    /// Releases the busy thread when it is reported.
    struct Report(Sender<()>);

    impl Termination for Report {
        fn report(self) -> ExitCode {
            self.0.send(()).unwrap();
            ExitCode::from(7)
        }
    }

    /// An error shows at once. A thread that ends by itself is waited for no
    /// longer than that takes.
    #[test]
    fn the_result_is_reported_before_the_wait() {
        let (release, released) = channel();
        let started = Instant::now();

        let code = run(
            async {
                stall(released).await;
                Report(release)
            },
            STALL,
        );

        assert_eq!(code, ExitCode::from(7));
        assert!(started.elapsed() < STALL, "{:?}", started.elapsed());
    }
}

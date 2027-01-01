use std::time::Duration;

use crate::Error;

/// How often to try a question that gets no answer.
const ATTEMPTS: u32 = 4;
const PAUSE: Duration = Duration::from_millis(250);
/// After this many questions in a row without an answer, don't ask any more.
/// Each can take seconds, and there can be thousands.
const ENOUGH: u32 = 20;

/// Asks the database one kind of question after files were read, when an error
/// must not lose the result.
#[derive(Default)]
pub(super) struct Patience {
    /// Questions in a row without an answer.
    unanswered: u32,
    warned: bool,
}

impl Patience {
    /// The answer, or `None` if there is none.
    ///
    /// A server can hold a lock for a moment, so an error is tried again. Not
    /// if the question before got no answer either: then it isn't for a moment.
    pub(super) async fn ask<T, F>(&mut self, question: impl Fn() -> F) -> Option<T>
    where
        F: Future<Output = Result<T, Error>>,
    {
        let attempts = match self.unanswered {
            0 => ATTEMPTS,
            1..ENOUGH => 1,
            _ => return None,
        };
        for attempt in 1..=attempts {
            match question().await {
                Ok(answer) => {
                    self.unanswered = 0;
                    return Some(answer);
                }
                Err(_) if attempt < attempts => tokio::time::sleep(PAUSE).await,
                Err(error) => {
                    // Once is enough: the others probably have the same cause.
                    // It's seen only if the program has set up logging, which
                    // `mailkeep check` doesn't.
                    if !self.warned {
                        self.warned = true;
                        tracing::warn!(%error, "the database gave no answer after the files were checked; going on without it");
                    }
                }
            }
        }
        self.unanswered += 1;
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    };

    use tracing::{Event, Metadata, Subscriber, span};

    use super::*;

    /// Counts the log lines of this module.
    #[derive(Clone, Default)]
    struct Lines(Arc<AtomicU32>);

    impl Subscriber for Lines {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target() == "mk_core::archive_check::patience"
        }

        fn event(&self, _: &Event<'_>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }

        fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
            span::Id::from_u64(1)
        }

        fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

        fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

        fn enter(&self, _: &span::Id) {}

        fn exit(&self, _: &span::Id) {}
    }

    #[tokio::test(start_paused = true)]
    async fn the_cause_is_logged_once_even_if_answers_come_in_between() {
        let lines = Lines::default();
        let _guard = tracing::subscriber::set_default(lines.clone());
        let mut patience = Patience::default();

        for _ in 0..3 {
            assert_eq!(patience.ask(|| async { Err::<(), _>(Error::Cancelled) }).await, None);
            assert_eq!(patience.ask(|| async { Ok(5) }).await, Some(5));
        }

        assert_eq!(lines.0.load(Ordering::Relaxed), 1);
    }
}

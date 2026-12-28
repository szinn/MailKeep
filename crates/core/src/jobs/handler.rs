use std::pin::Pin;

use serde::de::DeserializeOwned;

use crate::Error;

/// How often jobs of a type are attempted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptLimit {
    /// A job fails for good at this attempt.
    Attempts(i16),
    /// A job is tried until it works or fails with an error that isn't retried.
    /// If it waits after a failure, it is also tried when the server starts.
    Unlimited,
}

/// Implement this trait on your handler struct. `JOB_TYPE` must match the
/// corresponding `Enqueueable::JOB_TYPE` on the payload.
pub trait JobHandler: Send + Sync + 'static {
    const JOB_TYPE: &'static str;
    const DISPLAY_NAME: &'static str;
    /// High-volume per-record jobs set this `true` so their completion logs at
    /// DEBUG instead of INFO. Defaults to `false` (control jobs log at INFO).
    const QUIET: bool = false;
    /// The attempt limit of this job type. `None` keeps the limit stored with
    /// the job. For no limit at all, use [`AttemptLimit::Unlimited`].
    const MAX_ATTEMPTS: Option<AttemptLimit> = None;
    type Payload: DeserializeOwned + Send;

    /// Whether a job that failed with `error` is tried again, up to its attempt
    /// limit if it has one. By default only transient errors are, so a crash
    /// isn't. An override replaces that rule, so it must return `true` for
    /// transient errors too.
    fn should_retry(&self, error: &Error) -> bool {
        error.is_transient()
    }

    fn handle(&self, payload: Self::Payload) -> impl Future<Output = Result<(), Error>> + Send;
}

/// Object-safe erased version of `JobHandler` used for dynamic dispatch.
///
/// Handler authors implement [`JobHandler`] — this trait exists for type-erased
/// storage in the job registry. The blanket impl below bridges the two.
pub trait ErasedJobHandler: Send + Sync {
    /// The job type string this handler is registered for.
    fn job_type(&self) -> &str;
    /// Human-readable display name for this handler.
    fn display_name(&self) -> &str;
    /// Whether this handler is high-volume and should log completion at DEBUG.
    fn quiet(&self) -> bool;
    /// Whether a job that failed with `error` is tried again.
    fn should_retry(&self, error: &Error) -> bool;
    /// This handler's own attempt limit, if it has one.
    fn max_attempts(&self) -> Option<AttemptLimit>;
    fn handle<'a>(&'a self, payload: serde_json::Value) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
}

impl<H: JobHandler> ErasedJobHandler for H {
    fn job_type(&self) -> &str {
        H::JOB_TYPE
    }

    fn display_name(&self) -> &str {
        H::DISPLAY_NAME
    }

    fn quiet(&self) -> bool {
        H::QUIET
    }

    fn should_retry(&self, error: &Error) -> bool {
        JobHandler::should_retry(self, error)
    }

    fn max_attempts(&self) -> Option<AttemptLimit> {
        H::MAX_ATTEMPTS
    }

    fn handle<'a>(&'a self, payload: serde_json::Value) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            // Not `Infrastructure`: that can pass, but this fails the same way
            // every time.
            let typed: H::Payload = serde_json::from_value(payload).map_err(|e| Error::Validation(format!("job payload deserialize failed: {e}")))?;
            JobHandler::handle(self, typed).await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use serde::Deserialize;

    use super::*;

    #[derive(Deserialize)]
    struct TestPayload {
        value: i32,
    }

    struct TestHandler {
        observed: Arc<Mutex<Vec<i32>>>,
    }

    impl JobHandler for TestHandler {
        const JOB_TYPE: &'static str = "test.handler";
        const DISPLAY_NAME: &'static str = "Test Handler";
        type Payload = TestPayload;

        async fn handle(&self, payload: TestPayload) -> Result<(), Error> {
            self.observed.lock().unwrap().push(payload.value);
            Ok(())
        }
    }

    #[tokio::test]
    async fn erased_handler_deserialises_and_forwards() {
        let observed = Arc::new(Mutex::new(vec![]));
        let handler = TestHandler { observed: observed.clone() };
        let erased: &dyn ErasedJobHandler = &handler;

        erased.handle(serde_json::json!({ "value": 7 })).await.unwrap();

        assert_eq!(*observed.lock().unwrap(), vec![7]);
        assert_eq!(erased.job_type(), "test.handler");
        assert_eq!(erased.display_name(), "Test Handler");
    }

    #[tokio::test]
    async fn erased_handler_deserialise_failure_surfaces_as_validation() {
        let observed = Arc::new(Mutex::new(vec![]));
        let handler = TestHandler { observed };
        let erased: &dyn ErasedJobHandler = &handler;

        let result = erased.handle(serde_json::json!({})).await;

        assert!(matches!(result, Err(Error::Validation(_))), "{result:?}");
    }

    struct QuietHandler;

    impl JobHandler for QuietHandler {
        const JOB_TYPE: &'static str = "test.quiet";
        const DISPLAY_NAME: &'static str = "Quiet Handler";
        const QUIET: bool = true;
        type Payload = TestPayload;

        async fn handle(&self, _payload: TestPayload) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test]
    fn quiet_flag_reflects_const() {
        let loud = TestHandler {
            observed: Arc::new(Mutex::new(vec![])),
        };
        let quiet = QuietHandler;
        let loud_erased: &dyn ErasedJobHandler = &loud;
        let quiet_erased: &dyn ErasedJobHandler = &quiet;
        assert!(!loud_erased.quiet());
        assert!(quiet_erased.quiet());
    }

    struct PersistentHandler;

    impl JobHandler for PersistentHandler {
        const JOB_TYPE: &'static str = "test.persistent";
        const DISPLAY_NAME: &'static str = "Persistent Handler";
        const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Attempts(10));
        type Payload = TestPayload;

        fn should_retry(&self, _error: &Error) -> bool {
            true
        }

        async fn handle(&self, _payload: TestPayload) -> Result<(), Error> {
            Ok(())
        }
    }

    #[test]
    fn erased_handler_forwards_retry_policy() {
        let default = TestHandler {
            observed: Arc::new(Mutex::new(vec![])),
        };
        let default_erased: &dyn ErasedJobHandler = &default;
        let persistent_erased: &dyn ErasedJobHandler = &PersistentHandler;
        let permanent = Error::Infrastructure("permanent".into());
        let transient = Error::StorageUnavailable("transient".into());
        assert!(!default_erased.should_retry(&permanent));
        assert!(default_erased.should_retry(&transient));
        assert_eq!(default_erased.max_attempts(), None);
        assert!(persistent_erased.should_retry(&permanent));
        assert_eq!(persistent_erased.max_attempts(), Some(AttemptLimit::Attempts(10)));
    }
}

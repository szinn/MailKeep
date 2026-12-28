//! Background removal of a deleted account's stored mail, attachments and
//! search entries.
//!
//! [`record_account_cleanup`] records the jobs in the transaction that deletes
//! the account. [`CleanupAccountHandler`] runs them once that has committed.

use std::{sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{
    Error,
    account::AccountId,
    imap::ImapAccountService,
    jobs::{AttemptLimit, Enqueueable, JobHandler, JobRepository, JobRepositoryExt, PRIORITY_USER},
    repository::{RepositoryService, Transaction},
    search::SearchService,
    storage::{AttachmentStorageService, RawStorageService},
    with_read_only_transaction,
};

/// Longest a cleanup waits for the account's sync to stop before removing its
/// data anyway.
const STOP_TIMEOUT: Duration = Duration::from_mins(1);

/// How long after the first cleanup the second one runs.
const SECOND_PASS_DELAY: chrono::Duration = chrono::Duration::minutes(10);

/// Background job payload: remove everything stored for a deleted account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanupAccountJob {
    pub account_id: AccountId,
}

impl Enqueueable for CleanupAccountJob {
    const JOB_TYPE: &'static str = "cleanup_account";
    const DEFAULT_PRIORITY: i16 = PRIORITY_USER;
}

/// Record the cleanup of `account_id` in the caller's transaction, which must
/// be the one that deletes the account.
///
/// Two jobs are recorded: one to run as soon as possible, and one 10 minutes
/// later to remove anything still being written during the first.
pub async fn record_account_cleanup(transaction: &dyn Transaction, job_repository: &dyn JobRepository, account_id: AccountId) -> Result<(), Error> {
    let job = CleanupAccountJob { account_id };
    job_repository.enqueue(transaction, &job).await?;
    job_repository.enqueue_after(transaction, &job, SECOND_PASS_DELAY).await?;
    Ok(())
}

/// Removes a deleted account's raw mail, attachments and search entries. Safe
/// to run more than once.
pub(crate) struct CleanupAccountHandler {
    repository_service: Arc<RepositoryService>,
    imap_account_service: Arc<dyn ImapAccountService>,
    raw_storage_service: Arc<dyn RawStorageService>,
    attachment_storage_service: Arc<dyn AttachmentStorageService>,
    search_service: Arc<dyn SearchService>,
    stop_timeout: Duration,
}

impl CleanupAccountHandler {
    pub(crate) fn new(
        repository_service: Arc<RepositoryService>,
        imap_account_service: Arc<dyn ImapAccountService>,
        raw_storage_service: Arc<dyn RawStorageService>,
        attachment_storage_service: Arc<dyn AttachmentStorageService>,
        search_service: Arc<dyn SearchService>,
    ) -> Self {
        Self {
            repository_service,
            imap_account_service,
            raw_storage_service,
            attachment_storage_service,
            search_service,
            stop_timeout: STOP_TIMEOUT,
        }
    }
}

/// Names the account, because the worker logs only the job's ID and error.
fn cleanup_error(account_id: AccountId, failures: &[String]) -> Error {
    Error::Infrastructure(format!("cleanup of account {account_id} failed: {}", failures.join("; ")))
}

impl JobHandler for CleanupAccountHandler {
    const JOB_TYPE: &'static str = CleanupAccountJob::JOB_TYPE;
    const DISPLAY_NAME: &'static str = "Clean up deleted account";
    const MAX_ATTEMPTS: Option<AttemptLimit> = Some(AttemptLimit::Unlimited);
    type Payload = CleanupAccountJob;

    fn should_retry(&self, _error: &Error) -> bool {
        true
    }

    async fn handle(&self, payload: CleanupAccountJob) -> Result<(), Error> {
        let account_id = payload.account_id;

        // Removal can't be undone, so go no further unless the account is
        // known to be gone.
        let exists = with_read_only_transaction!(self, account_repository, |tx| account_repository.exists(tx, account_id).await)
            .map_err(|e| cleanup_error(account_id, &[format!("check that the account is gone: {e}")]))?;
        if exists {
            tracing::error!(account_id, "account still exists; its data was not removed");
            return Ok(());
        }

        let mut failures = Vec::new();

        // The timeout must wrap the call directly: giving up then aborts the
        // sync's tasks, also if another call began the stop. In a spawned task
        // the stop would outlive the timeout, and the sync with it.
        match tokio::time::timeout(self.stop_timeout, self.imap_account_service.stop_account(account_id)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => failures.push(format!("stop sync: {e}")),
            Err(_) => tracing::warn!(account_id, "sync did not stop in time; removing the account's data anyway"),
        }

        if let Err(e) = self.raw_storage_service.delete_account(account_id).await {
            failures.push(format!("remove raw mail: {e}"));
        }
        if let Err(e) = self.attachment_storage_service.delete_account(account_id).await {
            failures.push(format!("remove attachments: {e}"));
        }
        if let Err(e) = self.search_service.delete_account(account_id).await {
            failures.push(format!("remove search entries: {e}"));
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(cleanup_error(account_id, &failures))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use mockall::predicate::eq;

    use super::*;
    use crate::{
        CoreServices, ExternalServicesBuilder, RepositoryError,
        account::{repository::MockAccountRepository, testing::recorded_job},
        health::{MockDatabaseHealthService, MockStorageHealthService},
        imap::{ImapCredentials, ImapPort, ImapServerConfig, MockImapPort, RemoteFolder, SyncStatus},
        jobs::repository::MockJobRepository,
        repository::testing::{MockTransaction, default_repository_service_builder},
        search::MockSearchService,
        storage::{MockAttachmentStorageService, MockRawStorageService},
    };

    const ACCOUNT: AccountId = 7;
    const JOB: CleanupAccountJob = CleanupAccountJob { account_id: ACCOUNT };

    /// The steps a cleanup took, in order.
    type Steps = Arc<Mutex<Vec<&'static str>>>;

    /// Records a step when dropped.
    struct RecordOnDrop(Steps);

    impl Drop for RecordOnDrop {
        fn drop(&mut self) {
            self.0.lock().unwrap().push("stop abandoned");
        }
    }

    #[derive(Clone, Copy)]
    enum Stop {
        Succeeds,
        Fails,
        Hangs,
    }

    /// Hand-rolled because a mockall mock can't return a future that hangs.
    struct FakeImap {
        stop: Stop,
        steps: Steps,
    }

    #[async_trait::async_trait]
    impl ImapAccountService for FakeImap {
        async fn stop_account(&self, account_id: AccountId) -> Result<(), Error> {
            assert_eq!(account_id, ACCOUNT);
            self.steps.lock().unwrap().push("stop");
            match self.stop {
                Stop::Succeeds => Ok(()),
                Stop::Fails => Err(Error::Infrastructure("stop broke".into())),
                Stop::Hangs => {
                    let _guard = RecordOnDrop(self.steps.clone());
                    std::future::pending().await
                }
            }
        }

        async fn test_connection(&self, _server: ImapServerConfig, _creds: ImapCredentials) -> Result<(), Error> {
            unimplemented!("not needed in this test")
        }

        async fn list_remote_folders(&self, _server: ImapServerConfig, _creds: ImapCredentials) -> Result<Vec<RemoteFolder>, Error> {
            unimplemented!("not needed in this test")
        }

        async fn start_account(&self, _account_id: AccountId) -> Result<(), Error> {
            unimplemented!("not needed in this test")
        }

        async fn status(&self, _account_id: AccountId) -> Result<SyncStatus, Error> {
            unimplemented!("not needed in this test")
        }

        async fn start_all_enabled(&self) -> Result<(), Error> {
            unimplemented!("not needed in this test")
        }

        async fn stop_all(&self) -> Result<(), Error> {
            unimplemented!("not needed in this test")
        }

        async fn reconcile_statuses(&self) -> Result<(), Error> {
            unimplemented!("not needed in this test")
        }
    }

    /// What each step of a cleanup does. The default is a deleted account whose
    /// steps all succeed.
    struct Setup {
        exists: Result<bool, Error>,
        stop: Stop,
        raw: Result<(), Error>,
        attachments: Result<(), Error>,
        search: Result<(), Error>,
    }

    impl Default for Setup {
        fn default() -> Self {
            Self {
                exists: Ok(false),
                stop: Stop::Succeeds,
                raw: Ok(()),
                attachments: Ok(()),
                search: Ok(()),
            }
        }
    }

    impl Setup {
        fn handler(self) -> (CleanupAccountHandler, Steps) {
            let steps = Steps::default();

            let mut accounts = MockAccountRepository::new();
            let (log, exists) = (steps.clone(), self.exists);
            accounts.expect_exists().withf(|_, id| *id == ACCOUNT).returning(move |_, _| {
                log.lock().unwrap().push("check");
                let exists = exists.clone();
                Box::pin(async move { exists })
            });

            let mut raw = MockRawStorageService::new();
            let (log, result) = (steps.clone(), self.raw);
            raw.expect_delete_account().with(eq(ACCOUNT)).returning(move |_| {
                log.lock().unwrap().push("raw");
                let result = result.clone();
                Box::pin(async move { result })
            });

            let mut attachments = MockAttachmentStorageService::new();
            let (log, result) = (steps.clone(), self.attachments);
            attachments.expect_delete_account().with(eq(ACCOUNT)).returning(move |_| {
                log.lock().unwrap().push("attachments");
                let result = result.clone();
                Box::pin(async move { result })
            });

            let mut search = MockSearchService::new();
            let (log, result) = (steps.clone(), self.search);
            search.expect_delete_account().with(eq(ACCOUNT)).returning(move |_| {
                log.lock().unwrap().push("search");
                result.clone()
            });

            let repository_service = default_repository_service_builder().account_repository(Arc::new(accounts)).build().unwrap();
            let mut handler = CleanupAccountHandler::new(
                Arc::new(repository_service),
                Arc::new(FakeImap {
                    stop: self.stop,
                    steps: steps.clone(),
                }),
                Arc::new(raw),
                Arc::new(attachments),
                Arc::new(search),
            );
            assert_eq!(handler.stop_timeout, Duration::from_secs(60));
            handler.stop_timeout = Duration::from_millis(20);
            (handler, steps)
        }
    }

    fn broken(what: &str) -> Error {
        Error::Infrastructure(format!("{what} broke"))
    }

    fn taken(steps: &Steps) -> Vec<&'static str> {
        steps.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn stops_sync_then_removes_everything() {
        let (handler, steps) = Setup::default().handler();

        handler.handle(JOB).await.unwrap();

        assert_eq!(taken(&steps), ["check", "stop", "raw", "attachments", "search"]);
    }

    #[tokio::test]
    async fn existing_account_loses_nothing_and_is_not_retried() {
        let (handler, steps) = Setup {
            exists: Ok(true),
            ..Setup::default()
        }
        .handler();

        handler.handle(JOB).await.unwrap();

        assert_eq!(taken(&steps), ["check"]);
    }

    #[tokio::test]
    async fn failed_existence_check_removes_nothing_and_is_retried() {
        let (handler, steps) = Setup {
            exists: Err(Error::RepositoryError(RepositoryError::Database("db broke".into()))),
            ..Setup::default()
        }
        .handler();

        let message = handler.handle(JOB).await.unwrap_err().to_string();

        assert_eq!(taken(&steps), ["check"]);
        assert!(message.contains("account 7"), "{message}");
        assert!(message.contains("db broke"), "{message}");
    }

    #[tokio::test]
    async fn one_failed_step_does_not_stop_the_others() {
        let all = ["check", "stop", "raw", "attachments", "search"];
        let cases = [
            (
                "stop",
                Setup {
                    stop: Stop::Fails,
                    ..Setup::default()
                },
            ),
            (
                "raw",
                Setup {
                    raw: Err(broken("raw")),
                    ..Setup::default()
                },
            ),
            (
                "attachments",
                Setup {
                    attachments: Err(broken("attachments")),
                    ..Setup::default()
                },
            ),
            (
                "search",
                Setup {
                    search: Err(broken("search")),
                    ..Setup::default()
                },
            ),
        ];

        for (failing, setup) in cases {
            let (handler, steps) = setup.handler();

            let message = handler.handle(JOB).await.unwrap_err().to_string();

            assert_eq!(taken(&steps), all, "{failing} failing must not skip a step");
            assert!(message.contains("account 7"), "{message}");
            assert_eq!(message.matches("broke").count(), 1, "{message}");
            assert!(message.contains(&format!("{failing} broke")), "{message}");
        }
    }

    #[tokio::test]
    async fn error_names_every_failed_step() {
        let (handler, _) = Setup {
            stop: Stop::Fails,
            raw: Err(broken("raw")),
            attachments: Err(broken("attachments")),
            search: Err(broken("search")),
            ..Setup::default()
        }
        .handler();

        let message = handler.handle(JOB).await.unwrap_err().to_string();

        assert_eq!(
            message,
            "Infrastructure error: cleanup of account 7 failed: stop sync: Infrastructure error: stop broke; remove raw mail: Infrastructure error: raw \
             broke; remove attachments: Infrastructure error: attachments broke; remove search entries: Infrastructure error: search broke"
        );
    }

    #[tokio::test]
    async fn sync_that_will_not_stop_is_abandoned_before_the_removals() {
        let (handler, steps) = Setup {
            stop: Stop::Hangs,
            ..Setup::default()
        }
        .handler();

        tokio::time::timeout(Duration::from_secs(5), handler.handle(JOB))
            .await
            .expect("the cleanup must not wait for the sync")
            .expect("a timeout alone is not a failure");

        assert_eq!(taken(&steps), ["check", "stop", "stop abandoned", "raw", "attachments", "search"]);
    }

    #[tokio::test]
    async fn running_twice_repeats_every_step() {
        let (handler, steps) = Setup::default().handler();

        handler.handle(JOB).await.unwrap();
        handler.handle(JOB).await.unwrap();

        assert_eq!(
            taken(&steps),
            ["check", "stop", "raw", "attachments", "search", "check", "stop", "raw", "attachments", "search"]
        );
    }

    #[tokio::test]
    async fn records_one_job_now_and_one_ten_minutes_later() {
        let mut jobs = MockJobRepository::new();
        jobs.expect_enqueue_raw()
            .withf(|_, job_type, payload, priority| {
                job_type == "cleanup_account" && *payload == serde_json::json!({ "account_id": 7 }) && *priority == PRIORITY_USER
            })
            .times(1)
            .returning(|_, job_type, payload, priority| {
                let job = recorded_job(job_type, payload, priority);
                Box::pin(async move { Ok(job) })
            });
        jobs.expect_enqueue_delayed()
            .withf(|_, job_type, payload, priority, delay| {
                job_type == "cleanup_account"
                    && *payload == serde_json::json!({ "account_id": 7 })
                    && *priority == PRIORITY_USER
                    && *delay == chrono::Duration::minutes(10)
            })
            .times(1)
            .returning(|_, job_type, payload, priority, _| {
                let job = recorded_job(job_type, payload, priority);
                Box::pin(async move { Ok(job) })
            });

        record_account_cleanup(&MockTransaction, &jobs, ACCOUNT).await.unwrap();
    }

    #[tokio::test]
    async fn recording_fails_if_either_job_cannot_be_recorded() {
        let mut first_fails = MockJobRepository::new();
        first_fails
            .expect_enqueue_raw()
            .returning(|_, _, _, _| Box::pin(async { Err(Error::Infrastructure("insert broke".into())) }));
        assert!(record_account_cleanup(&MockTransaction, &first_fails, ACCOUNT).await.is_err());

        let mut second_fails = MockJobRepository::new();
        second_fails.expect_enqueue_raw().returning(|_, job_type, payload, priority| {
            let job = recorded_job(job_type, payload, priority);
            Box::pin(async move { Ok(job) })
        });
        second_fails
            .expect_enqueue_delayed()
            .returning(|_, _, _, _, _| Box::pin(async { Err(Error::Infrastructure("insert broke".into())) }));
        assert!(record_account_cleanup(&MockTransaction, &second_fails, ACCOUNT).await.is_err());
    }

    /// Runs a recorded payload through the job service the way the worker does.
    #[tokio::test]
    async fn registered_handler_runs_the_job_and_retries_any_error_without_a_limit() {
        let mut accounts = MockAccountRepository::new();
        accounts.expect_exists().times(1).returning(|_, _| Box::pin(async { Ok(false) }));
        let mut raw = MockRawStorageService::new();
        raw.expect_delete_account().with(eq(ACCOUNT)).times(1).returning(|_| Box::pin(async { Ok(()) }));
        let mut attachments = MockAttachmentStorageService::new();
        attachments
            .expect_delete_account()
            .with(eq(ACCOUNT))
            .times(1)
            .returning(|_| Box::pin(async { Ok(()) }));
        let mut search = MockSearchService::new();
        search.expect_delete_account().with(eq(ACCOUNT)).times(1).returning(|_| Ok(()));
        let mut port = MockImapPort::new();
        port.expect_stop_account().with(eq(ACCOUNT)).times(1).returning(|_| Ok(true));

        let external = ExternalServicesBuilder::default()
            .repository_service(Arc::new(
                default_repository_service_builder().account_repository(Arc::new(accounts)).build().unwrap(),
            ))
            .cipher_service(crate::crypto::create_cipher_service("cleanup-test-secret"))
            .raw_storage_service(Arc::new(raw))
            .attachment_storage_service(Arc::new(attachments))
            .database_health_service(Arc::new(MockDatabaseHealthService::new()))
            .storage_health_service(Arc::new(MockStorageHealthService::new()))
            .search_service(Arc::new(search))
            .job_concurrency(1)
            .imap_port_factory(Box::new(move |_, _, _, _| Arc::new(port) as Arc<dyn ImapPort>))
            .build()
            .unwrap();
        let core = Arc::new(CoreServices::new(external));
        crate::register_handlers(&core);

        core.job_service
            .dispatch(CleanupAccountJob::JOB_TYPE, serde_json::to_value(JOB).unwrap())
            .await
            .unwrap();

        for error in [
            broken("anything"),
            Error::Validation("bad".into()),
            Error::RepositoryError(RepositoryError::Constraint("gone".into())),
            Error::StorageUnavailable("away".into()),
        ] {
            assert!(core.job_service.handler_should_retry(CleanupAccountJob::JOB_TYPE, &error), "{error}");
        }
        assert_eq!(
            core.job_service.handler_max_attempts(CleanupAccountJob::JOB_TYPE),
            Some(AttemptLimit::Unlimited)
        );
    }
}

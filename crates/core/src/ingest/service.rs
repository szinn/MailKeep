use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Notify;

use crate::{
    Error,
    ingest::model::{IngestRequest, IngestResult, ParseMessageJob},
    jobs::JobRepositoryExt,
    repository::RepositoryService,
    storage::RawStorageService,
    with_transaction,
};

/// Synchronous front door for the ingest pipeline.
#[async_trait]
pub trait IngestService: Send + Sync {
    /// Store the raw bytes (idempotent, encrypted) then enqueue a parse job.
    ///
    /// Fails with [`Error::AccountRowNotFound`], without a job, if the account
    /// isn't in the database. The bytes may have been stored by then.
    async fn ingest_raw(&self, request: IngestRequest) -> Result<IngestResult, Error>;
}

pub(crate) struct IngestServiceImpl {
    raw_storage_service: Arc<dyn RawStorageService>,
    repository_service: Arc<RepositoryService>,
    wake_notify: Arc<Notify>,
}

impl IngestServiceImpl {
    pub(crate) fn new(raw_storage_service: Arc<dyn RawStorageService>, repository_service: Arc<RepositoryService>, wake_notify: Arc<Notify>) -> Self {
        Self {
            raw_storage_service,
            repository_service,
            wake_notify,
        }
    }
}

#[async_trait]
impl IngestService for IngestServiceImpl {
    async fn ingest_raw(&self, request: IngestRequest) -> Result<IngestResult, Error> {
        let account_id = request.account_id;
        // Not looking for the account before this: it could be deleted in
        // between all the same. Its cleanup removes the file.
        let content_hash = self.raw_storage_service.put_if_absent(account_id, &request.raw_bytes).await?;

        let job = ParseMessageJob {
            account_id,
            folder_id: request.folder_id,
            uid: request.uid,
            uidvalidity: request.uidvalidity,
            content_hash,
            internal_date: request.internal_date,
            flags: request.flags,
        };
        // A parse job is taken as proof that its account was in this database,
        // so that mail left behind by a deleted account may be deleted. One for
        // an account that never was would put live mail at risk, as when an
        // older copy of the database is restored while the account is syncing.
        let job = with_transaction!(self, account_repository, job_repository, |tx| {
            if !account_repository.exists(tx, account_id).await? {
                return Err(Error::AccountRowNotFound);
            }
            job_repository.enqueue(tx, &job).await
        })?;
        self.wake_notify.notify_waiters();

        Ok(IngestResult { content_hash, job_id: job.id })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, atomic::Ordering};

    use bytes::Bytes;
    use chrono::Utc;
    use futures::FutureExt;

    use super::*;
    use crate::{
        account::{repository::MockAccountRepository, testing::recorded_job},
        jobs::repository::MockJobRepository,
        message::MessageFlags,
        repository::testing::{TxLog, default_repository_service_builder, recording_repository},
        storage::MockRawStorageService,
        types::ContentHash,
    };

    /// The steps taken, in order.
    type Steps = Arc<Mutex<Vec<&'static str>>>;

    fn service(account_exists: bool, tx_log: &Arc<TxLog>, wake_notify: &Arc<Notify>) -> (IngestServiceImpl, Steps) {
        let steps = Steps::default();

        let mut raw = MockRawStorageService::new();
        let log = steps.clone();
        raw.expect_put_if_absent()
            .withf(|account_id, plaintext| *account_id == 7 && plaintext == b"raw message bytes")
            .returning(move |_, plaintext| {
                log.lock().unwrap().push("store");
                let hash = ContentHash::compute(plaintext);
                Box::pin(async move { Ok(hash) })
            });

        let mut accounts = MockAccountRepository::new();
        let log = steps.clone();
        accounts.expect_exists().withf(|_, id| *id == 7).returning(move |_, _| {
            log.lock().unwrap().push("look for the account");
            Box::pin(async move { Ok(account_exists) })
        });

        let mut jobs = MockJobRepository::new();
        let log = steps.clone();
        jobs.expect_enqueue_raw().returning(move |_, job_type, payload, priority| {
            assert_eq!((job_type, priority), ("parse_message", crate::jobs::PRIORITY_INGEST));
            assert_eq!(payload["content_hash"], ContentHash::compute(b"raw message bytes").as_hex());
            assert_eq!((&payload["account_id"], &payload["folder_id"]), (&7.into(), &3.into()));
            log.lock().unwrap().push("queue");
            let mut job = recorded_job(job_type, payload, priority);
            job.id = 99;
            Box::pin(async move { Ok(job) })
        });

        let repository_service = default_repository_service_builder()
            .repository(Arc::new(recording_repository(tx_log)))
            .account_repository(Arc::new(accounts))
            .job_repository(Arc::new(jobs))
            .build()
            .unwrap();
        (IngestServiceImpl::new(Arc::new(raw), Arc::new(repository_service), wake_notify.clone()), steps)
    }

    fn request() -> IngestRequest {
        IngestRequest {
            account_id: 7,
            folder_id: 3,
            uid: 100,
            uidvalidity: 1000,
            internal_date: Utc::now(),
            flags: MessageFlags::default(),
            raw_bytes: Bytes::from_static(b"raw message bytes"),
        }
    }

    #[tokio::test]
    async fn ingest_raw_stores_then_queues_and_wakes_the_worker() {
        let (tx_log, wake) = (Arc::default(), Arc::default());
        let (service, steps) = service(true, &tx_log, &wake);
        let woken = wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();

        let result = service.ingest_raw(request()).await.unwrap();

        assert_eq!(result.content_hash, ContentHash::compute(b"raw message bytes"));
        assert_eq!(result.job_id, 99);
        assert_eq!(*steps.lock().unwrap(), ["store", "look for the account", "queue"]);
        assert_eq!(tx_log.commits.load(Ordering::SeqCst), 1);
        assert!(woken.now_or_never().is_some());
    }

    #[tokio::test]
    async fn mail_for_an_account_that_is_gone_is_not_queued() {
        let (tx_log, wake) = (Arc::default(), Arc::default());
        let (service, steps) = service(false, &tx_log, &wake);

        let error = service.ingest_raw(request()).await.unwrap_err();

        assert!(matches!(error, Error::AccountRowNotFound), "{error:?}");
        assert_eq!(*steps.lock().unwrap(), ["store", "look for the account"]);
        assert_eq!(tx_log.commits.load(Ordering::SeqCst), 0);
    }
}

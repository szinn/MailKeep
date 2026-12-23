mod model;
mod service;

use std::sync::Arc;

pub use model::{IngestRequest, IngestResult, ParseMessageJob};
pub use service::IngestService;
pub(crate) use service::IngestServiceImpl;
use tokio::sync::Notify;

use crate::{repository::RepositoryService, storage::RawStorageService};

/// Construct the ingest service. `wake_notify` wakes the job worker.
#[must_use]
pub(crate) fn create_ingest_service(
    raw_storage_service: Arc<dyn RawStorageService>,
    repository_service: Arc<RepositoryService>,
    wake_notify: Arc<Notify>,
) -> Arc<dyn IngestService> {
    Arc::new(IngestServiceImpl::new(raw_storage_service, repository_service, wake_notify))
}

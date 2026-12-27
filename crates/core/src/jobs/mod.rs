pub mod handler;
pub mod model;
pub mod repository;
pub mod service;
pub(crate) mod worker;

pub use handler::{AttemptLimit, ErasedJobHandler, JobHandler};
pub use model::{Job, JobId, JobRecord, JobStatus};
pub use priority::{PRIORITY_HEALTH, PRIORITY_INGEST, PRIORITY_NORMAL, PRIORITY_USER};
pub use repository::{Enqueueable, JobRepository, JobRepositoryExt};
pub use service::{JobService, JobServiceExt, create_job_service};
pub(crate) use worker::{RETRY_PAUSE, create_job_worker_subsystem};

pub mod priority {
    /// Periodic health checks.
    pub const PRIORITY_HEALTH: i16 = 5;
    /// Ingest pipeline work (raw → parse). Same lane as normal pipeline work.
    pub const PRIORITY_INGEST: i16 = 10;
    /// Standard pipeline work.
    pub const PRIORITY_NORMAL: i16 = 10;
    /// User-initiated actions.
    pub const PRIORITY_USER: i16 = 20;
}

#[cfg(test)]
mod tests {
    #[test]
    fn priority_ingest_is_ten() {
        assert_eq!(super::PRIORITY_INGEST, 10);
    }
}

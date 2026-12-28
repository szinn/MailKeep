//! Checks that what the server depends on still works.
//!
//! Each adapter checks its own part. A check can take as long as the disk or
//! the lock it waits for, so the caller decides how long to wait. The errors
//! can hold paths of the server, so they are for the log only.
//!
//! `CoreSubsystem` repeats the checks, and [`HealthService`] has the result.

mod monitor;
mod service;

#[cfg(any(test, feature = "test-support"))]
pub use monitor::MockHealthService;
pub use monitor::{HealthService, HealthStatus};
pub(crate) use monitor::{HealthServiceImpl, HealthSubsystem};
pub use service::{DatabaseHealthService, StorageHealthService};
#[cfg(any(test, feature = "test-support"))]
pub use service::{MockDatabaseHealthService, MockStorageHealthService};

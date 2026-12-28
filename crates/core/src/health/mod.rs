//! Checks that what the server depends on still works.
//!
//! Each adapter checks its own part. A check can take as long as the disk or
//! the lock it waits for, so the caller decides how long to wait. The errors
//! can hold paths of the server, so they are for the log only.

mod service;

pub use service::{DatabaseHealthService, StorageHealthService};
#[cfg(any(test, feature = "test-support"))]
pub use service::{MockDatabaseHealthService, MockStorageHealthService};

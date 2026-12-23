//! How long to wait for a mail server.

use std::time::Duration;

/// Constants, except in tests.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Leaving IDLE and logging out, in total, when a sync is stopped.
    pub goodbye: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            goodbye: Duration::from_secs(3),
        }
    }
}

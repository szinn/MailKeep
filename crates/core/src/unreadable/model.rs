use chrono::{DateTime, Duration, Utc};

use crate::folder::FolderId;

/// A message that couldn't be downloaded. Unique for its folder, UIDVALIDITY
/// and UID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadableMessage {
    pub id: i64,
    pub version: i64,
    pub folder_id: FolderId,
    pub uidvalidity: u32,
    pub uid: u32,
    /// Failures so far, including the one that recorded it.
    pub attempts: u32,
    pub next_try_at: DateTime<Utc>,
    pub last_error: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// How long to wait after the n-th failure: an hour after the first, doubling
/// up to a day.
#[must_use]
pub fn retry_delay(attempts: u32) -> Duration {
    // 2^5 hours is already more than a day.
    let doublings = attempts.saturating_sub(1).min(5);
    Duration::hours((1 << doublings).min(24))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_delay_doubles_from_an_hour_up_to_a_day() {
        let hours: Vec<i64> = [1, 2, 3, 4, 5, 6, 7, u32::MAX].map(|n| retry_delay(n).num_hours()).to_vec();
        assert_eq!(hours, [1, 2, 4, 8, 16, 24, 24, 24]);
    }
}

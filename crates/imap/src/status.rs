//! What an account's sync tasks report about themselves, and what that says
//! about the account.

use std::sync::Arc;

use chrono::Utc;
use mk_core::{
    Error,
    imap::{SyncState, SyncStatus},
};
use tokio::sync::Mutex;

/// Number of consecutive failures after which a task reports
/// `SyncState::Error`. Retries continue regardless; this only surfaces
/// sustained trouble to the status reconciliation tick (and, via it, to
/// `AccountStatus`).
const FAILURE_ERROR_THRESHOLD: u32 = 5;

/// The status of one sync task. Each task has its own, so that one that works
/// can't hide that another doesn't. Clones share it.
#[derive(Debug, Clone)]
pub(crate) struct TaskStatus(Arc<Mutex<SyncStatus>>);

impl TaskStatus {
    /// A task begins life connecting.
    pub(crate) fn new() -> Self {
        Self(Arc::new(Mutex::new(status_in(SyncState::Connecting))))
    }

    /// A pass begins.
    pub(crate) async fn connecting(&self) {
        let mut status = self.0.lock().await;
        set_working(&mut status, SyncState::Connecting);
        status.last_sync_started_at = Some(Utc::now());
    }

    /// A folder has been selected.
    pub(crate) async fn syncing(&self) {
        set_working(&mut *self.0.lock().await, SyncState::Syncing);
    }

    pub(crate) async fn message_stored(&self) {
        self.0.lock().await.messages_ingested_session += 1;
    }

    /// A pass is complete. Only this ends an `Error`.
    pub(crate) async fn completed(&self) {
        let mut status = self.0.lock().await;
        status.state = SyncState::Idle;
        status.last_sync_finished_at = Some(Utc::now());
    }

    /// A pass failed, as the last of `failures` in a row.
    pub(crate) async fn failed(&self, error: &Error, failures: u32) {
        let mut status = self.0.lock().await;
        if failures >= FAILURE_ERROR_THRESHOLD {
            status.state = SyncState::Error;
        }
        status.last_error = Some(error.to_string());
    }
}

/// A retry says nothing yet about whether the problem is gone, so it doesn't
/// replace an `Error`.
fn set_working(status: &mut SyncStatus, state: SyncState) {
    if status.state != SyncState::Error {
        status.state = state;
    }
}

/// The status reported for an account that is not tracked / not running.
pub(crate) fn not_running_status() -> SyncStatus {
    status_in(SyncState::NotRunning)
}

fn status_in(state: SyncState) -> SyncStatus {
    SyncStatus {
        state,
        last_sync_started_at: None,
        last_sync_finished_at: None,
        last_error: None,
        messages_ingested_session: 0,
    }
}

/// The status of an account with these tasks: the state that needs the most
/// attention, with that task's error text. The first task wins a tie, so the
/// text doesn't alternate between two that fail.
pub(crate) async fn account_status(tasks: &[TaskStatus]) -> SyncStatus {
    let mut statuses = vec![];
    for task in tasks {
        statuses.push(task.0.lock().await.clone());
    }
    let Some(shown) = statuses.iter().min_by_key(|status| rank(status.state)) else {
        return status_in(SyncState::Connecting);
    };
    SyncStatus {
        state: shown.state,
        last_sync_started_at: statuses.iter().filter_map(|status| status.last_sync_started_at).max(),
        last_sync_finished_at: statuses.iter().filter_map(|status| status.last_sync_finished_at).max(),
        // The first few failures show only here, before the state is `Error`.
        last_error: std::iter::once(shown).chain(&statuses).find_map(|status| status.last_error.clone()),
        messages_ingested_session: statuses.iter().map(|status| status.messages_ingested_session).sum(),
    }
}

/// The lowest is shown.
fn rank(state: SyncState) -> u8 {
    match state {
        SyncState::Error => 0,
        SyncState::Syncing => 1,
        SyncState::Connecting => 2,
        SyncState::Idle => 3,
        _ => 4,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(text: &str) -> Error {
        Error::Infrastructure(text.into())
    }

    /// Fails as often as it takes to report `Error`.
    async fn fail(task: &TaskStatus, text: &str) {
        for failures in 1..=FAILURE_ERROR_THRESHOLD {
            task.connecting().await;
            task.failed(&error(text), failures).await;
        }
    }

    async fn state(tasks: &[TaskStatus]) -> (SyncState, Option<String>) {
        let status = account_status(tasks).await;
        (status.state, status.last_error)
    }

    fn failed_with(text: &str) -> (SyncState, Option<String>) {
        (SyncState::Error, Some(format!("Infrastructure error: {text}")))
    }

    #[tokio::test]
    async fn a_task_that_works_does_not_hide_one_that_fails() {
        for failing in [0, 1] {
            let tasks = [TaskStatus::new(), TaskStatus::new()];
            let (bad, good) = (&tasks[failing], &tasks[1 - failing]);
            fail(bad, "refused").await;
            // It also had a problem of its own once.
            good.failed(&error("lost"), 1).await;

            for _ in 0..2 {
                good.connecting().await;
                assert_eq!(state(&tasks).await, failed_with("refused"));
                good.syncing().await;
                assert_eq!(state(&tasks).await, failed_with("refused"));
                good.completed().await;
                assert_eq!(state(&tasks).await, failed_with("refused"));
            }
        }
    }

    #[tokio::test]
    async fn an_error_stays_until_a_pass_is_complete() {
        let tasks = [TaskStatus::new()];
        fail(&tasks[0], "refused").await;

        // A retry gets as far as another folder's mail, and fails again.
        tasks[0].connecting().await;
        assert_eq!(state(&tasks).await, failed_with("refused"));
        tasks[0].syncing().await;
        tasks[0].message_stored().await;
        assert_eq!(state(&tasks).await, failed_with("refused"));
        tasks[0].failed(&error("closed"), FAILURE_ERROR_THRESHOLD + 1).await;
        assert_eq!(state(&tasks).await, failed_with("closed"));

        tasks[0].completed().await;
        assert_eq!(state(&tasks).await.0, SyncState::Idle);
        tasks[0].connecting().await;
        assert_eq!(state(&tasks).await.0, SyncState::Connecting);
        tasks[0].syncing().await;
        assert_eq!(state(&tasks).await.0, SyncState::Syncing);
    }

    #[tokio::test]
    async fn with_two_errors_the_first_task_is_shown_until_it_recovers() {
        for first_to_fail in [0, 1] {
            let tasks = [TaskStatus::new(), TaskStatus::new()];
            let texts = ["idle", "poll"];
            for task in [first_to_fail, 1 - first_to_fail] {
                fail(&tasks[task], texts[task]).await;
            }
            assert_eq!(state(&tasks).await, failed_with("idle"));
            tasks[1].failed(&error("poll"), 6).await;
            assert_eq!(state(&tasks).await, failed_with("idle"));

            tasks[0].completed().await;
            assert_eq!(state(&tasks).await, failed_with("poll"));
            tasks[1].completed().await;
            assert_eq!(state(&tasks).await.0, SyncState::Idle);
        }
    }

    #[tokio::test]
    async fn the_busiest_task_is_shown_without_an_error() {
        for busy in [0, 1] {
            let tasks = [TaskStatus::new(), TaskStatus::new()];
            assert_eq!(state(&tasks).await.0, SyncState::Connecting);
            let (busy, other) = (&tasks[busy], &tasks[1 - busy]);
            busy.syncing().await;
            assert_eq!(state(&tasks).await.0, SyncState::Syncing);
            other.completed().await;
            assert_eq!(state(&tasks).await.0, SyncState::Syncing);
            busy.connecting().await;
            assert_eq!(state(&tasks).await.0, SyncState::Connecting);
            busy.completed().await;
            assert_eq!(state(&tasks).await.0, SyncState::Idle);
        }
    }

    /// A few failures aren't an `Error` yet, but the text shows at once.
    #[tokio::test]
    async fn an_early_failure_shows_only_its_text() {
        for failing in [0, 1] {
            let tasks = [TaskStatus::new(), TaskStatus::new()];
            tasks[1 - failing].completed().await;
            tasks[failing].failed(&error("lost"), FAILURE_ERROR_THRESHOLD - 1).await;

            let lost = Some("Infrastructure error: lost".to_string());
            assert_eq!(state(&tasks).await, (SyncState::Connecting, lost.clone()));
            tasks[1 - failing].syncing().await;
            assert_eq!(state(&tasks).await, (SyncState::Syncing, lost));
        }
    }

    #[tokio::test]
    async fn times_and_counts_cover_both_tasks() {
        let tasks = [TaskStatus::new(), TaskStatus::new()];
        for (task, stored) in tasks.iter().zip([2, 3]) {
            task.connecting().await;
            for _ in 0..stored {
                task.message_stored().await;
            }
        }
        tasks[1].completed().await;
        tasks[0].completed().await;

        let (status, first, second) = (
            account_status(&tasks).await,
            account_status(&tasks[..1]).await,
            account_status(&tasks[1..]).await,
        );

        assert_eq!(status.messages_ingested_session, 5);
        assert_eq!(status.last_sync_started_at, first.last_sync_started_at.max(second.last_sync_started_at));
        assert_eq!(status.last_sync_finished_at, first.last_sync_finished_at.max(second.last_sync_finished_at));
        assert!(status.last_sync_finished_at.is_some());
    }

    /// As before an account's tasks have connected.
    #[tokio::test]
    async fn an_account_without_tasks_is_connecting() {
        assert_eq!(state(&[]).await, (SyncState::Connecting, None));
    }
}

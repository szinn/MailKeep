//! The running sync of one account.

use tokio::{sync::watch, task::AbortHandle};
use tokio_util::sync::CancellationToken;

use crate::status::TaskStatus;

/// One account's sync tasks. Any number of callers can wait for them to end.
/// Dropping it aborts them.
pub(crate) struct AccountHandle {
    cancel: CancellationToken,
    tasks: Vec<AbortHandle>,
    /// One for each task, in a fixed order.
    pub statuses: Vec<TaskStatus>,
    /// Each task holds a receiver until everything else it holds is dropped, so
    /// this is closed once all have ended.
    running: watch::Sender<()>,
}

impl AccountHandle {
    pub(crate) fn new() -> Self {
        Self {
            cancel: CancellationToken::new(),
            tasks: vec![],
            statuses: vec![],
            running: watch::Sender::new(()),
        }
    }

    /// Starts the task that `task` returns for this status and token.
    pub(crate) fn spawn<F: Future<Output = ()> + Send + 'static>(&mut self, task: impl FnOnce(TaskStatus, CancellationToken) -> F) {
        let status = TaskStatus::new();
        self.statuses.push(status.clone());
        let task = task(status, self.cancel.clone());
        let running = self.running.subscribe();
        let spawned = tokio::spawn(async move {
            // Dropped last, also if the task is aborted.
            let _running = running;
            task.await;
        });
        self.tasks.push(spawned.abort_handle());
    }

    /// Tells the tasks to stop. Returns whether this is the first time.
    pub(crate) fn stop(&self) -> bool {
        let first = !self.is_stopping();
        self.cancel.cancel();
        first
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Whether the tasks were told to stop and have all ended.
    pub(crate) fn has_stopped(&self) -> bool {
        self.is_stopping() && self.running.is_closed()
    }

    /// Waits until the tasks have ended. If the caller gives up, they are
    /// aborted, even if others are still waiting: the account cleanup job
    /// deletes the account's files next.
    pub(crate) async fn ended(&self) {
        let _abort = AbortOnDrop(self);
        self.running.closed().await;
    }

    /// Does nothing to tasks that have ended.
    fn abort(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Drop for AccountHandle {
    fn drop(&mut self) {
        self.abort();
    }
}

struct AbortOnDrop<'a>(&'a AccountHandle);

impl Drop for AbortOnDrop<'_> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

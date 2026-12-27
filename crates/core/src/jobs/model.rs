use chrono::{DateTime, Utc};

pub type JobId = i64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobStatus {
    Pending,
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone)]
pub struct Job {
    pub id: JobId,
    pub job_type: String,
    pub payload: serde_json::Value,
    pub status: JobStatus,
    pub priority: i16,
    pub attempt: i16,
    /// `None` if there is no limit.
    pub max_attempts: Option<i16>,
    pub version: i32,
    pub scheduled_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl Job {
    /// Whether the job may run again after the current attempt.
    #[must_use]
    pub fn has_attempts_left(&self) -> bool {
        self.max_attempts.is_none_or(|max_attempts| self.attempt < max_attempts)
    }
}

/// What a job was asked to do and how it went, without what only the worker
/// needs. Light enough to read every job of a type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRecord {
    pub id: JobId,
    pub payload: serde_json::Value,
    pub status: JobStatus,
    pub scheduled_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    /// When the job finished, whether it completed or failed for good.
    pub completed_at: Option<DateTime<Utc>>,
    /// The last error. Kept when the job is retried, and if it then completes.
    pub error_message: Option<String>,
}

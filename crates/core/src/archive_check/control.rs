use std::sync::{
    Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};

use crate::storage::{StoredFile, StoredFileKind};

/// Shared with a running check, to follow it and to stop it.
#[derive(Debug, Default)]
pub struct CheckControl {
    stop: AtomicBool,
    progress: Mutex<CheckProgress>,
}

impl CheckControl {
    /// Ask the check to end after the current file. It still looks again at the
    /// failures found so far, and then returns them.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    #[must_use]
    pub fn progress(&self) -> CheckProgress {
        *self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    pub(super) fn set_progress(&self, progress: CheckProgress) {
        *self.progress.lock().unwrap_or_else(PoisonError::into_inner) = progress;
    }
}

/// How far a check has come.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckProgress {
    pub checked: FileCounts,
    /// What there is to check. All zero until storage has been listed. Includes
    /// missing files, but none in folders that can't be read.
    pub total: FileCounts,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileCounts {
    pub messages: u64,
    pub attachments: u64,
    /// Their size in storage, as far as it's known.
    pub bytes: u64,
}

impl FileCounts {
    /// Messages and attachments together.
    #[must_use]
    pub fn files(&self) -> u64 {
        self.messages + self.attachments
    }

    #[must_use]
    pub fn of(&self, kind: StoredFileKind) -> u64 {
        match kind {
            StoredFileKind::Message => self.messages,
            StoredFileKind::Attachment => self.attachments,
        }
    }

    pub(super) fn add(&mut self, kind: StoredFileKind) {
        match kind {
            StoredFileKind::Message => self.messages += 1,
            StoredFileKind::Attachment => self.attachments += 1,
        }
    }

    pub(super) fn add_file(&mut self, file: &StoredFile) {
        self.add(file.kind);
        self.bytes += file.bytes.unwrap_or(0);
    }

    pub(super) fn plus(self, other: Self) -> Self {
        Self {
            messages: self.messages + other.messages,
            attachments: self.attachments + other.attachments,
            bytes: self.bytes + other.bytes,
        }
    }

    pub(super) fn minus(self, other: Self) -> Self {
        Self {
            messages: self.messages.saturating_sub(other.messages),
            attachments: self.attachments.saturating_sub(other.attachments),
            bytes: self.bytes.saturating_sub(other.bytes),
        }
    }
}

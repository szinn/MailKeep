//! Compares storage with the database: which messages and attachments of the
//! current accounts are damaged, missing or can't be read.
//!
//! Nothing here can change anything. The files of deleted and unknown accounts
//! are only counted, because they may belong to another MailKeep with another
//! secret.

mod account;
mod control;
mod patience;
mod report;
mod rules;
mod service;
#[cfg(test)]
mod tests;

pub use control::{CheckControl, CheckProgress, FileCounts};
pub use report::{
    AccountReport, AttachmentUse, CheckReport, Failure, FileProblem, FolderProblem, Lookup, MassFailure, MassFailureCause, ProblemFile, SavedPassword,
};
pub use service::{ArchiveCheckService, create_archive_check_service};

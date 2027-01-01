//! Encrypted-at-rest storage services.
//!
//! Two traits with identical shape (`RawStorageService` for raw .eml bytes,
//! `AttachmentStorageService` for extracted attachment bytes). Both accept
//! plaintext on `put_if_absent` / return plaintext from `get` — encryption
//! is structural to the trait contract. Implementations live in adapter
//! crates (`mk-storage` for the filesystem variant in M1).
//!
//! `prepare_storage` checks at start that storage is the right one, and
//! `StorageSetupService` is what it needs from the adapter for that.
//!
//! `StorageScanService` only reports what is stored, and needs no key.
//! `StorageCheckService` finds damaged and missing files. Neither can change
//! anything. `ExpectedFileRepository` tells which files the database expects.

mod check;
mod expected;
mod scan;
mod service;
mod startup;

#[cfg(any(test, feature = "test-support"))]
pub use check::MockStorageCheckService;
pub use check::{FileCheck, StorageCheckService, StoredFile, StoredFileKind, StoredFiles, UnreadableFolder};
#[cfg(any(test, feature = "test-support"))]
pub use expected::MockExpectedFileRepository;
pub use expected::{
    AttachmentDetails, ExpectedAccount, ExpectedAccounts, ExpectedFileRepository, HashPage, HashPosition, MessageDetails, QueuedMessage, QueuedPage,
};
#[cfg(any(test, feature = "test-support"))]
pub use scan::MockStorageScanService;
pub use scan::{AccountFiles, StorageScan, StorageScanService, UnexpectedItem};
pub use service::{AttachmentStorageService, RawStorageService};
#[cfg(any(test, feature = "test-support"))]
pub use service::{MockAttachmentStorageService, MockRawStorageService};
#[cfg(any(test, feature = "test-support"))]
pub use startup::MockStorageSetupService;
pub use startup::{ACCEPT_FILE, StorageSetupService, prepare_storage};

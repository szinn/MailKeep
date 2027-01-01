#[cfg(any(feature = "sqlite", feature = "greenmail"))]
mod context;

#[cfg(feature = "sqlite")]
mod sqlite;

#[cfg(feature = "sqlite")]
mod job_results;

#[cfg(feature = "sqlite")]
mod jobs;

#[cfg(feature = "sqlite")]
mod folder_message;

#[cfg(feature = "sqlite")]
mod account_cleanup;

#[cfg(feature = "sqlite")]
mod archive_check;

#[cfg(feature = "sqlite")]
mod health;

#[cfg(feature = "sqlite")]
mod ingest;

#[cfg(feature = "sqlite")]
mod leftovers;

#[cfg(feature = "sqlite")]
mod search;

#[cfg(feature = "sqlite")]
mod storage_check;

#[cfg(feature = "sqlite")]
mod user_delete;

#[cfg(feature = "sqlite")]
mod write_lock;

#[cfg(feature = "greenmail")]
mod greenmail;

#[cfg(feature = "greenmail")]
mod greenmail_support;

#[cfg(feature = "greenmail")]
mod imap_sync;

#[cfg(feature = "greenmail")]
mod account_add;

#[cfg(feature = "greenmail")]
mod account_lifecycle;

#[cfg(feature = "sqlite")]
pub(crate) use sqlite::setup;

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn test_setup() {
    let _ctx = setup().await;
}

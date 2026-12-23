//! The server beside another program that is writing to the same database.

use std::time::Duration;

use chrono::Utc;
use mk_core::{auth::NewSession, create_services, test_support::default_external_services_builder};
use mk_database::{create_repository_service, open_database};
use tokio::time::timeout;

/// axum_session treats a session it can't load as missing and saves an empty
/// one over it, which signs the user out for good.
#[tokio::test]
async fn sessions_can_be_read_while_another_program_writes() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
    let repos = create_repository_service(open_database(&url).await.unwrap()).await.unwrap();
    let services = create_services(default_external_services_builder().repository_service(repos).build().unwrap()).unwrap();
    let auth = &services.auth_service;
    let session = NewSession::new("phone", "{}", Utc::now() + chrono::Duration::hours(1)).unwrap();
    auth.store(session).await.unwrap();

    let other_program = create_repository_service(open_database(&url).await.unwrap()).await.unwrap();
    let tx = other_program.repository().begin().await.unwrap();
    other_program
        .job_repository()
        .enqueue_raw(&*tx, "test", serde_json::json!({}), 0)
        .await
        .unwrap();

    // Less than the 5 seconds that a write would wait.
    let reads = timeout(Duration::from_secs(2), async {
        let loaded = auth.load("phone").await.unwrap().map(|session| session.id);
        (
            loaded,
            auth.exists("phone").await.unwrap(),
            auth.count().await.unwrap(),
            auth.get_ids().await.unwrap(),
        )
    });
    let expected = (Some("phone".to_owned()), true, 1, vec!["phone".to_owned()]);
    assert_eq!(reads.await.expect("a read waited for the other program"), expected);
}

//! The core subsystem runs the health checks.

use std::{sync::Arc, time::Duration};

use mk_core::{
    Error, create_core_subsystem, create_services,
    health::{DatabaseHealthService, StorageHealthService},
    test_support::default_external_services_builder,
};
use mk_database::{create_database_health_service, create_repository_service, open_database};
use tokio::{sync::Notify, time::timeout};
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemBuilder, SubsystemHandle, Toplevel};

/// Storage on a server that doesn't answer.
struct HangingStorage {
    checked: Arc<Notify>,
}

#[async_trait::async_trait]
impl StorageHealthService for HangingStorage {
    fn location(&self) -> String {
        "/mail".into()
    }

    async fn check(&self) -> Result<(), Error> {
        self.checked.notify_one();
        std::future::pending().await
    }
}

/// The real database checks, which tell when they are done.
struct Database {
    inner: Arc<dyn DatabaseHealthService>,
    written: Arc<Notify>,
}

#[async_trait::async_trait]
impl DatabaseHealthService for Database {
    fn location(&self) -> Option<String> {
        self.inner.location()
    }

    async fn check_read(&self) -> Result<(), Error> {
        self.inner.check_read().await
    }

    async fn check_write(&self) -> Result<(), Error> {
        self.inner.check_write().await.inspect(|()| self.written.notify_one())
    }

    async fn check_folder(&self) -> Result<(), Error> {
        self.inner.check_folder().await
    }
}

#[tokio::test]
async fn the_server_checks_at_start_and_stops_although_a_check_hangs() {
    let dir = tempfile::tempdir().unwrap();
    let database = open_database(&format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display()))
        .await
        .unwrap();
    let (checked, written) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let database_health = Database {
        inner: create_database_health_service(&database).await.unwrap(),
        written: written.clone(),
    };
    let repositories = create_repository_service(database).await.unwrap();
    let external = default_external_services_builder()
        .repository_service(repositories.clone())
        .database_health_service(Arc::new(database_health))
        .storage_health_service(Arc::new(HangingStorage { checked: checked.clone() }));
    let services = create_services(external.build().unwrap()).unwrap();

    let core = create_core_subsystem(&services);
    let server = Toplevel::new(async move |s: &mut SubsystemHandle| {
        s.start(SubsystemBuilder::new("Core", core.into_subsystem()));
        checked.notified().await;
        written.notified().await;
        s.request_shutdown();
    })
    .handle_shutdown_requests(Duration::from_secs(5));
    timeout(Duration::from_secs(5), server).await.expect("must check, then stop").unwrap();

    let status = services.health_service.status();
    assert!(status.database_readable && status.database_works && status.storage_works, "{status:?}");
    // Waits for the connection.
    repositories.repository().close().await.unwrap();
}

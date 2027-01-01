// SeaORM uses i64 for all primary keys; domain types use u64. Auto-increment
// IDs are always positive and will not exceed i64::MAX in practice, so these
// casts are safe at this boundary. Page sizes/counts are similarly bounded.
#![allow(
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    reason = "SeaORM i64/u64 boundary — IDs and page values are always in range"
)]

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use mk_core::{
    Error, RepositoryError,
    account::AccountRepository,
    auth::SessionRepository,
    folder::FolderRepository,
    jobs::JobRepository,
    message::{MessageAttachmentRepository, MessageLocationRepository, MessageRepository},
    repository::{Repository, RepositoryService, RepositoryServiceBuilder},
    stats::StatsRepository,
    storage::ExpectedFileRepository,
    unreadable::UnreadableMessageRepository,
    user::{UserRepository, UserSettingRepository},
};
use sea_orm::{ConnectOptions, Database, DatabaseConnection, DbErr};
use sea_orm_migration::MigratorTrait;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqliteSynchronous};

pub mod error;

pub use error::*;
pub use health::create_database_health_service;

mod adapters;
mod entities;
mod health;
mod migrations;
mod repository;
mod transaction;

use crate::{
    adapters::{
        account::AccountRepositoryAdapter, expected_file::ExpectedFileRepositoryAdapter, folder::FolderRepositoryAdapter, jobs::JobRepositoryAdapter,
        message::MessageRepositoryAdapter, message_attachment::MessageAttachmentRepositoryAdapter, message_location::MessageLocationRepositoryAdapter,
        session::SessionRepositoryAdapter, stats::StatsRepositoryAdapter, unreadable_message::UnreadableMessageRepositoryAdapter, user::UserRepositoryAdapter,
        user_settings::UserSettingRepositoryAdapter,
    },
    migrations::Migrator,
    repository::RepositoryImpl,
};

/// Opens the server's database, creating it if the connection string allows it,
/// and puts it in WAL mode.
pub async fn open_database(database_path: &str) -> Result<DatabaseConnection, Error> {
    tracing::debug!("Connecting to database...");
    let options = connect_options(database_path, |o| o.journal_mode(SqliteJournalMode::Wal));
    Ok(Database::connect(options).await.map_err(handle_dberr)?)
}

/// Opens a database that a server has set up, for a command that may run beside
/// that server. Takes the same connection string as [`open_database`].
///
/// Never creates, migrates or converts anything, whatever the connection string
/// allows: a missing file or another version's database is an error. The result
/// can be written to. Close it with `repository().close()` when done.
///
/// SQLite still does its own housekeeping. It keeps `-wal` and `-shm` files
/// beside a database in WAL mode while that is open. If a crash left a `-wal`
/// file, closing moves its content into the database, as the server would at
/// its next start and stop.
pub async fn open_existing_database(database_path: &str) -> Result<Arc<RepositoryService>, DatabaseOpenError> {
    let database = connect_existing(database_path).await?;
    repository_service(database).map_err(|e| RepositoryError::Database(e.to_string()).into())
}

async fn connect_existing(database_path: &str) -> Result<DatabaseConnection, DatabaseOpenError> {
    let path = sqlite_file(database_path)?;
    if let Some(path) = &path {
        check_file(path)?;
    }
    let open_error = |error: DbErr| match &path {
        Some(path) if is_not_a_database(&error) => DatabaseOpenError::NotADatabase { path: path.clone() },
        _ => handle_dberr(error).into(),
    };

    let options = connect_options(database_path, |o| o.create_if_missing(false));
    let database = Database::connect(options).await.map_err(open_error)?;

    let checked = match Migrator::get_pending_migrations_read_only(&database).await {
        Ok(pending) if pending.is_empty() => Ok(()),
        // `Ok`: some are pending, or all if there is no migrations table.
        // `Custom`: how it reports applied migrations that this version doesn't
        // know. Errors from the database itself have other variants.
        Ok(_) | Err(DbErr::Custom(_)) => Err(DatabaseOpenError::DifferentVersion),
        Err(error) => Err(open_error(error)),
    };
    if let Err(error) = checked {
        // Closing removes SQLite's extra files. The refusal matters more than
        // a failure to do so.
        let _ = database.close().await;
        return Err(error);
    }
    Ok(database)
}

/// The file that a SQLite connection string names, or `None` for another kind
/// of database.
fn sqlite_file(database_path: &str) -> Result<Option<PathBuf>, RepositoryError> {
    if !is_sqlite(database_path) {
        return Ok(None);
    }
    let options: SqliteConnectOptions = database_path.parse().map_err(|e: sqlx::Error| RepositoryError::Connection(e.to_string()))?;
    // Collecting the components drops repeated slashes.
    Ok(Some(options.get_filename().components().collect()))
}

/// Finds a missing or empty file before SQLite sees it, because SQLite accepts
/// an empty one as a new database and deletes any `-wal` file beside it.
fn check_file(path: &Path) -> Result<(), DatabaseOpenError> {
    match std::fs::metadata(path) {
        Ok(metadata) if metadata.is_file() && metadata.len() == 0 => Err(DatabaseOpenError::Empty { path: path.to_path_buf() }),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Err(DatabaseOpenError::NotFound { path: path.to_path_buf() }),
        Err(e) => Err(RepositoryError::Connection(format!("{}: {e}", path.display())).into()),
    }
}

fn is_sqlite(database_path: &str) -> bool {
    database_path.starts_with("sqlite:")
}

/// The settings shared by everything that opens a database. `sqlite_options`
/// adds to those for SQLite.
fn connect_options(database_path: &str, sqlite_options: fn(SqliteConnectOptions) -> SqliteConnectOptions) -> ConnectOptions {
    let mut opt = ConnectOptions::new(database_path);
    opt.max_connections(9)
        .min_connections(5)
        .sqlx_logging(true)
        .sqlx_logging_level(tracing::log::LevelFilter::Info);

    // For SQLite, apply PRAGMAs that sqlx does not set by default.
    // We use map_sqlx_sqlite_opts rather than URL query parameters because
    // sqlx-sqlite's URL parser only recognises mode/cache/immutable/vfs —
    // pragma names are not valid query parameters and will cause a parse error.
    if is_sqlite(database_path) {
        // SQLite permits only one writer at a time. With a multi-connection
        // pool, the read→write transaction pattern (claim a job, then
        // write) hits SQLITE_BUSY/BUSY_SNAPSHOT deadlocks that
        // `busy_timeout` cannot resolve — a stale snapshot fails
        // immediately rather than waiting. Serialize all access through
        // a single connection: correct and ample for an embedded,
        // single-process archiver. A command in another process has its own
        // connection, so `RepositoryImpl::begin` avoids the pattern too.
        // (WAL + synchronous=NORMAL are still set for crash-safety and
        // durability.)
        opt.max_connections(1).min_connections(1);

        opt.map_sqlx_sqlite_opts(move |o| {
            sqlite_options(o)
                .busy_timeout(Duration::from_secs(5))
                .synchronous(SqliteSynchronous::Normal)
                .foreign_keys(true)
        });
    }
    opt
}

pub async fn create_repository_service(database: DatabaseConnection) -> Result<Arc<RepositoryService>, Error> {
    let span = tracing::span!(tracing::Level::TRACE, "Migrations").entered();
    Migrator::up(&database, None).await.map_err(handle_dberr)?;
    span.exit();

    repository_service(database)
}

fn repository_service(database: DatabaseConnection) -> Result<Arc<RepositoryService>, Error> {
    let repository_service = RepositoryServiceBuilder::default()
        .repository(Arc::new(RepositoryImpl::new(database)) as Arc<dyn Repository>)
        .account_repository(Arc::new(AccountRepositoryAdapter::new()) as Arc<dyn AccountRepository>)
        .session_repository(Arc::new(SessionRepositoryAdapter::new()) as Arc<dyn SessionRepository>)
        .user_repository(Arc::new(UserRepositoryAdapter::new()) as Arc<dyn UserRepository>)
        .user_setting_repository(Arc::new(UserSettingRepositoryAdapter::new()) as Arc<dyn UserSettingRepository>)
        .job_repository(Arc::new(JobRepositoryAdapter::new()) as Arc<dyn JobRepository>)
        .folder_repository(Arc::new(FolderRepositoryAdapter::new()) as Arc<dyn FolderRepository>)
        .message_repository(Arc::new(MessageRepositoryAdapter::new()) as Arc<dyn MessageRepository>)
        .message_location_repository(Arc::new(MessageLocationRepositoryAdapter::new()) as Arc<dyn MessageLocationRepository>)
        .message_attachment_repository(Arc::new(MessageAttachmentRepositoryAdapter::new()) as Arc<dyn MessageAttachmentRepository>)
        .stats_repository(Arc::new(StatsRepositoryAdapter::new()) as Arc<dyn StatsRepository>)
        .unreadable_message_repository(Arc::new(UnreadableMessageRepositoryAdapter::new()) as Arc<dyn UnreadableMessageRepository>)
        .expected_file_repository(Arc::new(ExpectedFileRepositoryAdapter::new()) as Arc<dyn ExpectedFileRepository>)
        .build()
        .map_err(|e| Error::Infrastructure(e.to_string()))?;

    Ok(Arc::new(repository_service))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use mk_core::{jobs::JobRecord, with_read_only_transaction, with_transaction};
    use sea_orm::{ActiveModelTrait, ActiveValue::Set, ConnectionTrait, Statement};
    use sea_orm_migration::{SchemaManager, prelude::Table, seaql_migrations};
    use tempfile::TempDir;

    use super::*;

    async fn pragma<T: sea_orm::TryGetable>(db: &DatabaseConnection, name: &str, column: &str) -> T {
        let statement = Statement::from_string(db.get_database_backend(), format!("PRAGMA {name}"));
        db.query_one_raw(statement).await.unwrap().unwrap().try_get("", column).unwrap()
    }

    /// The connection string the server uses for `mailkeep.db` in `dir`. It
    /// allows creating the file.
    fn server_url(dir: &Path) -> String {
        format!("sqlite:///{}/mailkeep.db?mode=rwc", dir.display())
    }

    /// The name and content of every file in `dir`.
    fn files(dir: &Path) -> BTreeMap<String, Vec<u8>> {
        let entry = |e: std::io::Result<std::fs::DirEntry>| {
            let e = e.unwrap();
            (e.file_name().into_string().unwrap(), std::fs::read(e.path()).unwrap())
        };
        std::fs::read_dir(dir).unwrap().map(entry).collect()
    }

    /// The database as a server that stopped cleanly leaves it, after `change`.
    async fn stopped_server(change: impl AsyncFnOnce(&DatabaseConnection)) -> TempDir {
        let dir = tempfile::tempdir().unwrap();
        let db = open_database(&server_url(dir.path())).await.unwrap();
        Migrator::up(&db, None).await.unwrap();
        change(&db).await;
        db.close().await.unwrap();
        assert_eq!(files(dir.path()).into_keys().collect::<Vec<_>>(), ["mailkeep.db"]);
        dir
    }

    struct Handle {
        repository_service: Arc<RepositoryService>,
    }

    impl Handle {
        async fn add_job(&self) {
            with_transaction!(self, job_repository, |tx| job_repository
                .enqueue_raw(tx, "test", serde_json::json!({}), 0)
                .await)
            .unwrap();
        }

        async fn jobs(&self) -> Vec<JobRecord> {
            with_read_only_transaction!(self, job_repository, |tx| job_repository.list_by_type(tx, "test", 0, 10).await).unwrap()
        }

        async fn close(&self) {
            self.repository_service.repository().close().await.unwrap();
        }
    }

    async fn running_server(dir: &Path) -> Handle {
        let db = open_database(&server_url(dir)).await.unwrap();
        Handle {
            repository_service: create_repository_service(db).await.unwrap(),
        }
    }

    async fn open_existing(dir: &Path) -> Handle {
        Handle {
            repository_service: open_existing_database(&server_url(dir)).await.unwrap(),
        }
    }

    /// Opening fails and leaves every file as it was.
    async fn refusal(dir: &Path) -> DatabaseOpenError {
        let before = files(dir);
        let Err(error) = open_existing_database(&server_url(dir)).await else {
            panic!("the database was opened");
        };
        assert!(files(dir) == before, "files were changed: {:?}", files(dir).keys());
        error
    }

    #[tokio::test]
    async fn opening_a_missing_database_creates_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let error = refusal(dir.path()).await;
        assert!(
            matches!(&error, DatabaseOpenError::NotFound { path } if *path == dir.path().join("mailkeep.db")),
            "{error:?}"
        );
        assert_eq!(error.to_string(), format!("No database found at {}/mailkeep.db", dir.path().display()));

        let missing_folder = dir.path().join("missing");
        let result = open_existing_database(&server_url(&missing_folder)).await;
        assert!(matches!(result, Err(DatabaseOpenError::NotFound { .. })));
        assert!(!missing_folder.exists());
    }

    #[tokio::test]
    async fn opening_an_empty_file_fails_and_keeps_the_files_beside_it() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("mailkeep.db"), "").unwrap();
        // SQLite would delete this one.
        std::fs::write(dir.path().join("mailkeep.db-wal"), "leftover").unwrap();
        let error = refusal(dir.path()).await;
        assert!(matches!(error, DatabaseOpenError::Empty { .. }), "{error:?}");
    }

    #[tokio::test]
    async fn opening_a_file_that_is_not_a_database_fails() {
        for content in ["short".to_owned(), "long enough to hold a header. ".repeat(500)] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("mailkeep.db"), content).unwrap();
            let error = refusal(dir.path()).await;
            assert!(matches!(error, DatabaseOpenError::NotADatabase { .. }), "{error:?}");
        }
    }

    #[tokio::test]
    async fn opening_a_folder_fails() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("mailkeep.db")).unwrap();
        let result = open_existing_database(&server_url(dir.path())).await;
        assert!(matches!(result, Err(DatabaseOpenError::Unusable(_))));
    }

    #[tokio::test]
    async fn opening_a_database_of_another_version_fails() {
        let no_migrations_table = stopped_server(async |db| {
            let table = Table::drop().table(seaql_migrations::Entity).to_owned();
            SchemaManager::new(db).drop_table(table).await.unwrap();
        })
        .await;
        let unknown_migration = stopped_server(async |db| {
            let migration = seaql_migrations::ActiveModel {
                version: Set("m29990101_999999_from_the_future".into()),
                applied_at: Set(0),
            };
            migration.insert(db).await.unwrap();
        })
        .await;
        let pending_migration = tempfile::tempdir().unwrap();
        let db = open_database(&server_url(pending_migration.path())).await.unwrap();
        let all_but_one = u32::try_from(Migrator::migrations().len()).unwrap() - 1;
        Migrator::up(&db, Some(all_but_one)).await.unwrap();
        db.close().await.unwrap();

        for dir in [no_migrations_table, unknown_migration, pending_migration] {
            let error = refusal(dir.path()).await;
            assert!(matches!(error, DatabaseOpenError::DifferentVersion), "{error:?}");
        }
    }

    #[tokio::test]
    async fn opening_a_stopped_servers_database_changes_no_file() {
        let dir = stopped_server(async |_| {}).await;
        let before = files(dir.path());

        let command = open_existing(dir.path()).await;
        assert_eq!(command.jobs().await.len(), 0);
        command.close().await;

        assert!(files(dir.path()) == before, "files were changed: {:?}", files(dir.path()).keys());
    }

    #[tokio::test]
    async fn an_existing_database_keeps_its_journal_mode() {
        let dir = stopped_server(async |db| {
            assert_eq!(pragma::<String>(db, "journal_mode = DELETE", "journal_mode").await, "delete");
        })
        .await;
        let before = files(dir.path());

        let db = connect_existing(&server_url(dir.path())).await.unwrap();
        assert_eq!(pragma::<String>(&db, "journal_mode", "journal_mode").await, "delete");
        assert_eq!(pragma::<i32>(&db, "busy_timeout", "timeout").await, 5000);
        assert_eq!(pragma::<i32>(&db, "synchronous", "synchronous").await, 1);
        assert_eq!(pragma::<i32>(&db, "foreign_keys", "foreign_keys").await, 1);
        assert_eq!(db.get_sqlite_connection_pool().options().get_max_connections(), 1);
        db.close().await.unwrap();

        assert!(files(dir.path()) == before, "files were changed: {:?}", files(dir.path()).keys());
    }

    #[tokio::test]
    async fn an_existing_database_can_be_used_beside_the_server() {
        let dir = tempfile::tempdir().unwrap();
        let server = running_server(dir.path()).await;
        server.add_job().await;
        let before = files(dir.path());

        let command = open_existing(dir.path()).await;
        assert_eq!(command.jobs().await.len(), 1, "the job is still only in the -wal file");
        for name in ["mailkeep.db", "mailkeep.db-wal"] {
            assert!(files(dir.path())[name] == before[name], "{name} was changed");
        }
        command.add_job().await;
        command.close().await;

        assert_eq!(server.jobs().await.len(), 2);
        assert_eq!(files(dir.path()).into_keys().collect::<Vec<_>>(), before.into_keys().collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn opening_after_a_crash_finds_what_was_saved_last() {
        let dir = tempfile::tempdir().unwrap();
        let server = running_server(dir.path()).await;
        server.add_job().await;
        let crashed = tempfile::tempdir().unwrap();
        for name in ["mailkeep.db", "mailkeep.db-wal"] {
            std::fs::copy(dir.path().join(name), crashed.path().join(name)).unwrap();
        }

        let command = open_existing(crashed.path()).await;
        assert_eq!(command.jobs().await.len(), 1);
        command.close().await;

        // As when the server itself is started and stopped: SQLite has moved
        // the content of the -wal file into the database.
        assert_eq!(files(crashed.path()).into_keys().collect::<Vec<_>>(), ["mailkeep.db"]);
        let command = open_existing(crashed.path()).await;
        assert_eq!(command.jobs().await.len(), 1);
    }

    /// Verify that opening a SQLite database via `open_database` configures
    /// the four PRAGMAs we care about. Uses a tempfile-backed database because
    /// `sqlite::memory:` is single-connection and cannot exhibit the locking
    /// behaviour this configuration is designed to fix.
    #[tokio::test]
    async fn open_database_sets_sqlite_pragmas() {
        let dir = tempfile::tempdir().expect("create tempdir");
        let db_path = dir.path().join("bb-pragma-test.sqlite");
        let url = format!("sqlite://{}?mode=rwc", db_path.display());

        let db = open_database(&url).await.expect("open sqlite database");

        let backend = db.get_database_backend();

        let pragma = |name: &str| Statement::from_string(backend, format!("PRAGMA {name}"));

        let journal = db
            .query_one_raw(pragma("journal_mode"))
            .await
            .expect("query journal_mode")
            .expect("journal_mode row");
        let mode: String = journal.try_get("", "journal_mode").expect("journal_mode value");
        assert_eq!(mode.to_lowercase(), "wal", "journal_mode should be WAL");

        let busy = db
            .query_one_raw(pragma("busy_timeout"))
            .await
            .expect("query busy_timeout")
            .expect("busy_timeout row");
        let timeout: i32 = busy.try_get("", "timeout").expect("busy_timeout value");
        assert_eq!(timeout, 5000, "busy_timeout should be 5000ms");

        let sync = db
            .query_one_raw(pragma("synchronous"))
            .await
            .expect("query synchronous")
            .expect("synchronous row");
        let sync_val: i32 = sync.try_get("", "synchronous").expect("synchronous value");
        assert_eq!(sync_val, 1, "synchronous should be NORMAL (1)");

        let fk = db
            .query_one_raw(pragma("foreign_keys"))
            .await
            .expect("query foreign_keys")
            .expect("foreign_keys row");
        let fk_val: i32 = fk.try_get("", "foreign_keys").expect("foreign_keys value");
        assert_eq!(fk_val, 1, "foreign_keys should be ON (1)");
    }
}

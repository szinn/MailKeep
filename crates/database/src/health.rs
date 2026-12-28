use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use mk_core::{Error, health::DatabaseHealthService, repository::Repository};
use sea_orm::{ConnectionTrait, DatabaseBackend, DatabaseConnection, EntityTrait, QueryFilter, Statement, sea_query::Expr};
use sea_orm_migration::seaql_migrations;
use tokio::task;

use crate::{
    entities::{prelude, sessions},
    error::handle_dberr,
    repository::RepositoryImpl,
    transaction::TransactionImpl,
};

/// Written beside the database and removed at once.
const WRITE_TEST_FILE: &str = ".mailkeep-write-test";

const WRITE_TEST_SIZE: usize = 64 * 1024;

/// Creates the checks for a database from `open_database`. Checks nothing yet.
pub async fn create_database_health_service(database: &DatabaseConnection) -> Result<Arc<dyn DatabaseHealthService>, Error> {
    Ok(Arc::new(DatabaseHealth {
        repository: RepositoryImpl::new(database.clone()),
        folder: folder(database).await?,
        database: database.clone(),
    }))
}

/// Where the database file is, or `None` for a database in memory or on a
/// server. SQLite is asked because it also resolves links: that is where it
/// writes.
async fn folder(database: &DatabaseConnection) -> Result<Option<PathBuf>, Error> {
    let backend = database.get_database_backend();
    if backend != DatabaseBackend::Sqlite {
        return Ok(None);
    }
    let statement = Statement::from_string(backend, "SELECT file FROM pragma_database_list WHERE name = 'main'");
    let Some(row) = database.query_one_raw(statement).await.map_err(handle_dberr)? else {
        return Ok(None);
    };
    let file: Option<String> = row.try_get("", "file").map_err(handle_dberr)?;
    // Empty for a database in memory, which has no parent.
    Ok(file.and_then(|file| Path::new(&file).parent().map(Path::to_path_buf)))
}

struct DatabaseHealth {
    database: DatabaseConnection,
    repository: RepositoryImpl,
    folder: Option<PathBuf>,
}

#[async_trait::async_trait]
impl DatabaseHealthService for DatabaseHealth {
    fn location(&self) -> Option<String> {
        self.folder.as_ref().map(|folder| folder.display().to_string())
    }

    async fn check_read(&self) -> Result<(), Error> {
        // The one table that is never empty.
        seaql_migrations::Entity::find().one(&self.database).await.map_err(handle_dberr)?;
        Ok(())
    }

    async fn check_write(&self) -> Result<(), Error> {
        let tx = self.repository.begin().await?;
        // SQLite begins a transaction on a read-only database without an error.
        // Only a statement that could write fails, even if it matches no row.
        prelude::Sessions::update_many()
            .col_expr(sessions::Column::Session, Expr::value(""))
            .filter(Expr::value(false))
            .exec(TransactionImpl::get_db_transaction(&*tx)?)
            .await
            .map_err(handle_dberr)?;
        tx.rollback().await
    }

    async fn check_folder(&self) -> Result<(), Error> {
        let Some(folder) = self.folder.clone() else {
            return Ok(());
        };
        // On NFS this can hang for ever.
        task::spawn_blocking(move || write_test_file(&folder, write_synced).map_err(|e| Error::Infrastructure(format!("{}: {e}", folder.display()))))
            .await
            .map_err(|e| Error::Infrastructure(e.to_string()))?
    }
}

fn write_test_file(folder: &Path, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    let path = folder.join(WRITE_TEST_FILE);
    // A crash can have left one. Replacing it works whatever its permissions
    // are, and never writes through a link.
    match fs::remove_file(&path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut file = File::create_new(&path)?;
    let written = write(&mut file);
    drop(file);
    let removed = fs::remove_file(&path);
    written.and(removed)
}

fn write_synced(file: &mut File) -> io::Result<()> {
    // Random, because some file systems store zeros without using space.
    let mut bytes = vec![0; WRITE_TEST_SIZE];
    rand::fill(&mut bytes);
    file.write_all(&bytes)?;
    // Some file systems report a full disk only now.
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use std::{fs::Permissions, os::unix::fs::PermissionsExt, time::Duration};

    use mk_core::RepositoryError;
    use sea_orm::{ConnectOptions, Database, TransactionTrait};
    use tempfile::TempDir;
    use tokio::time::timeout;

    use super::*;
    use crate::{create_repository_service, open_database};

    fn url(dir: &TempDir, mode: &str) -> String {
        format!("sqlite://{}?mode={mode}", dir.path().join("test.sqlite").display())
    }

    /// The server's database.
    async fn server() -> (TempDir, DatabaseConnection) {
        let dir = tempfile::tempdir().unwrap();
        let database = open_database(&url(&dir, "rwc")).await.unwrap();
        create_repository_service(database.clone()).await.unwrap();
        (dir, database)
    }

    /// Another connection, which never waits for a lock.
    async fn impatient(dir: &TempDir, mode: &str) -> DatabaseConnection {
        let mut options = ConnectOptions::new(url(dir, mode));
        options.max_connections(1).map_sqlx_sqlite_opts(|o| o.busy_timeout(Duration::ZERO));
        Database::connect(options).await.unwrap()
    }

    async fn health(database: &DatabaseConnection) -> Arc<dyn DatabaseHealthService> {
        create_database_health_service(database).await.unwrap()
    }

    fn set_mode(path: &Path, mode: u32) {
        fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
    }

    fn has_test_file(dir: &TempDir) -> bool {
        dir.path().join(".mailkeep-write-test").symlink_metadata().is_ok()
    }

    #[tokio::test]
    async fn a_working_database_passes_and_nothing_is_written_to_it() {
        let (dir, database) = server().await;
        let other = impatient(&dir, "rw").await;
        // Changes whenever another connection has written.
        let version = async || {
            let statement = Statement::from_string(other.get_database_backend(), "PRAGMA data_version");
            let row = other.query_one_raw(statement).await.unwrap().unwrap();
            row.try_get::<i64>("", "data_version").unwrap()
        };
        let before = version().await;
        let health = health(&database).await;

        for _ in 0..2 {
            health.check_read().await.unwrap();
            health.check_write().await.unwrap();
            health.check_folder().await.unwrap();
        }

        assert_eq!(version().await, before);
        assert!(!has_test_file(&dir));
        // The lock was released.
        other.execute_unprepared("BEGIN IMMEDIATE; ROLLBACK").await.unwrap();
    }

    #[tokio::test]
    async fn a_lock_held_by_another_program_fails_only_the_write_check() {
        let (dir, database) = server().await;
        let health = health(&impatient(&dir, "rw").await).await;
        let lock = RepositoryImpl::new(database).begin().await.unwrap();

        health.check_read().await.unwrap();
        health.check_folder().await.unwrap();
        let error = health.check_write().await.unwrap_err();
        assert!(matches!(error, Error::RepositoryError(RepositoryError::Busy(_))), "{error:?}");

        lock.rollback().await.unwrap();
        health.check_write().await.unwrap();
    }

    #[tokio::test]
    async fn a_read_only_database_fails_only_the_write_check() {
        for (mode, permissions) in [("ro", 0o644), ("rw", 0o444)] {
            let (dir, database) = server().await;
            database.close().await.unwrap();
            set_mode(&dir.path().join("test.sqlite"), permissions);
            let health = health(&impatient(&dir, mode).await).await;

            health.check_read().await.unwrap();
            health.check_folder().await.unwrap();
            let error = health.check_write().await.unwrap_err();
            assert!(matches!(error, Error::RepositoryError(RepositoryError::ReadOnly)), "{mode}: {error:?}");
        }
    }

    #[tokio::test]
    async fn a_database_that_cannot_be_read_fails_the_read_check() {
        let (dir, database) = server().await;
        // In WAL mode, nothing keeps others from reading.
        database.execute_unprepared("PRAGMA journal_mode = DELETE").await.unwrap();
        let health = health(&impatient(&dir, "rw").await).await;
        health.check_read().await.unwrap();

        database.execute_unprepared("BEGIN EXCLUSIVE").await.unwrap();

        let error = health.check_read().await.unwrap_err();
        assert!(matches!(error, Error::RepositoryError(RepositoryError::Busy(_))), "{error:?}");
        health.check_folder().await.unwrap();
    }

    #[tokio::test]
    async fn a_read_only_folder_fails_only_the_folder_check() {
        let (dir, database) = server().await;
        let health = health(&database).await;
        set_mode(dir.path(), 0o555);
        let results = (health.check_read().await, health.check_write().await, health.check_folder().await);
        set_mode(dir.path(), 0o755);

        assert!(matches!(results, (Ok(()), Ok(()), Err(_))), "{results:?}");
        let expected = format!("{}: Permission denied (os error 13)", health.location().unwrap());
        assert_eq!(results.2.unwrap_err().to_string(), format!("Infrastructure error: {expected}"));
        health.check_folder().await.unwrap();
    }

    #[tokio::test]
    async fn a_missing_folder_fails_and_is_not_created() {
        let (dir, database) = server().await;
        let health = health(&database).await;
        fs::remove_dir_all(dir.path()).unwrap();

        health.check_folder().await.unwrap_err();

        assert!(!dir.path().exists());
    }

    #[tokio::test]
    async fn the_folder_is_where_the_database_file_really_is() {
        let (dir, database) = server().await;
        database.close().await.unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(dir.path().join("test.sqlite"), elsewhere.path().join("test.sqlite")).unwrap();

        for opened in [&dir, &elsewhere] {
            let health = health(&open_database(&url(opened, "rw")).await.unwrap()).await;
            assert_eq!(health.location().unwrap(), dir.path().canonicalize().unwrap().display().to_string());
        }
    }

    #[tokio::test]
    async fn a_database_in_memory_has_no_folder() {
        let database = open_database("sqlite::memory:").await.unwrap();
        create_repository_service(database.clone()).await.unwrap();
        let health = health(&database).await;

        assert_eq!(health.location(), None);
        health.check_read().await.unwrap();
        health.check_write().await.unwrap();
        health.check_folder().await.unwrap();
    }

    /// Whatever a crash left there, and whatever its permissions.
    #[tokio::test]
    async fn a_leftover_test_file_is_replaced_and_a_link_not_followed() {
        let (dir, database) = server().await;
        let health = health(&database).await;
        let (test_file, other) = (dir.path().join(WRITE_TEST_FILE), dir.path().join("other"));

        fs::write(&test_file, "cut off").unwrap();
        set_mode(&test_file, 0o444);
        health.check_folder().await.unwrap();
        assert!(!has_test_file(&dir));

        fs::write(&other, "another file").unwrap();
        std::os::unix::fs::symlink(&other, &test_file).unwrap();
        health.check_folder().await.unwrap();
        assert!(!has_test_file(&dir));
        assert_eq!(fs::read(&other).unwrap(), b"another file");
    }

    #[test]
    fn a_failed_write_is_reported_and_leaves_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let full = |file: &mut File| {
            file.write_all(b"half")?;
            Err(io::Error::other("disk full"))
        };

        let error = write_test_file(dir.path(), full).unwrap_err();

        assert_eq!(error.to_string(), "disk full");
        assert!(!has_test_file(&dir));
    }

    /// `/dev/null` accepts every write but can't be synced, on Linux and macOS.
    #[test]
    fn the_test_file_has_64_kb_and_is_saved_to_disk() {
        let mut file = tempfile::tempfile().unwrap();
        write_synced(&mut file).unwrap();
        assert_eq!(file.metadata().unwrap().len(), 65_536);

        let mut null = File::options().write(true).open("/dev/null").unwrap();
        write_synced(&mut null).unwrap_err();
    }

    /// Otherwise the only connection would stay in that transaction, and no
    /// other program could write.
    #[tokio::test]
    async fn a_dropped_write_check_leaves_no_transaction_open() {
        let (dir, database) = server().await;
        let health = health(&database).await;
        let other = impatient(&dir, "rw").await;

        // While it waits for the lock.
        let lock = other.begin().await.unwrap();
        lock.execute_unprepared("UPDATE sessions SET session = ''").await.unwrap();
        timeout(Duration::from_millis(100), health.check_write()).await.unwrap_err();
        lock.rollback().await.unwrap();
        health.check_read().await.unwrap();
        other.execute_unprepared("BEGIN IMMEDIATE; ROLLBACK").await.unwrap();

        // At any other moment.
        for round in 0..200 {
            let _ = timeout(Duration::from_micros(round * 5), health.check_write()).await;
            // Waits until the connection is free again.
            health.check_read().await.unwrap();
            other.execute_unprepared("BEGIN IMMEDIATE; ROLLBACK").await.unwrap();
        }
        health.check_write().await.unwrap();
    }
}

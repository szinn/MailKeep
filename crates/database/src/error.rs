use std::path::PathBuf;

use mk_core::RepositoryError;
use sea_orm::{DbErr, RuntimeErr};

/// Errors from `open_existing_database`. Never crosses a core trait.
#[derive(thiserror::Error, Debug)]
pub enum DatabaseOpenError {
    #[error("No database found at {path}")]
    NotFound { path: PathBuf },

    #[error("The database at {path} is empty")]
    Empty { path: PathBuf },

    #[error("{path} is not a database")]
    NotADatabase { path: PathBuf },

    /// It lacks some of this version's migrations, or all of them, or has some
    /// that this version doesn't know.
    #[error("The database is from a different version of MailKeep. Run the same version as the server.")]
    DifferentVersion,

    /// It is there but can't be used, for example because it is locked or this
    /// user may not read it.
    #[error("Couldn't open the database: {0}")]
    Unusable(#[from] RepositoryError),
}

/// `PostgreSQL` error codes.
/// See: <https://www.postgresql.org/docs/current/errcodes-appendix.html>
mod pg_error_codes {
    /// 25006: `read_only_sql_transaction`
    /// Raised when a write operation is attempted on a read-only transaction.
    pub const READ_ONLY_SQL_TRANSACTION: &str = "25006";
    /// 23505: `unique_violation`
    /// Raised when a unique constraint is violated.
    pub const UNIQUE_VIOLATION: &str = "23505";
    /// 23503: `foreign_key_violation`
    /// Raised when a foreign key constraint is violated.
    pub const FOREIGN_KEY_VIOLATION: &str = "23503";
    /// 40001: `serialization_failure`
    /// Raised when a transaction cannot be serialized.
    pub const SERIALIZATION_FAILURE: &str = "40001";
    /// 57014: `query_canceled`
    /// Raised when a query is canceled.
    pub const QUERY_CANCELED: &str = "57014";
}

/// SQLite result codes, some of them extended (surfaced by sqlx as the bare
/// integer string).
/// See: <https://www.sqlite.org/rescode.html>
mod sqlite_busy {
    /// 5: `SQLITE_BUSY` — the database file is locked by another connection.
    pub const BUSY: &str = "5";
    /// 6: `SQLITE_LOCKED` — a table in the database is locked.
    pub const LOCKED: &str = "6";
    /// 261: `SQLITE_BUSY_RECOVERY` — another process is restoring the database
    /// after a crash.
    pub const BUSY_RECOVERY: &str = "261";
    /// 517: `SQLITE_BUSY_SNAPSHOT` — a transaction can't write because another
    /// connection has written since it first read.
    pub const BUSY_SNAPSHOT: &str = "517";
}

/// SQLite result codes for writing to a database that can only be read, for
/// example because it belongs to another user. All are variants of 8,
/// `SQLITE_READONLY`. The one for a database file that was moved isn't here.
mod sqlite_read_only {
    pub const READONLY: &str = "8";
    /// The `-shm` file can't be recovered after a crash.
    pub const RECOVERY: &str = "264";
    /// The `-shm` file can't be locked.
    pub const CANTLOCK: &str = "520";
    /// An unfinished transaction can't be undone.
    pub const ROLLBACK: &str = "776";
    /// The `-shm` file can't be created.
    pub const CANTINIT: &str = "1288";
    /// Files beside the database can't be created.
    pub const DIRECTORY: &str = "1544";
}

/// 26: `SQLITE_NOTADB` — the file isn't a SQLite database.
const SQLITE_NOTADB: &str = "26";

/// Whether opening or reading failed because the file isn't a SQLite database.
pub(crate) fn is_not_a_database(error: &DbErr) -> bool {
    let (DbErr::Conn(RuntimeErr::SqlxError(error)) | DbErr::Query(RuntimeErr::SqlxError(error)) | DbErr::Exec(RuntimeErr::SqlxError(error))) = error else {
        return false;
    };
    error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .is_some_and(|code| code == SQLITE_NOTADB)
}

#[allow(clippy::needless_pass_by_value, reason = "Required for map_err")]
pub fn handle_dberr(error: DbErr) -> RepositoryError {
    // Connectivity errors: network/DNS failure, pool exhaustion, closed pool.
    // Checked before sql_err() because these need special transient handling.
    if let DbErr::Conn(RuntimeErr::SqlxError(ref sqlx_err)) = error
        && matches!(**sqlx_err, sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed)
    {
        return RepositoryError::Connection(error.to_string());
    }
    // Pool acquire failure (e.g. pool exhausted before timeout).
    if let DbErr::ConnectionAcquire(_) = &error {
        return RepositoryError::Connection(error.to_string());
    }

    // Check sql_err first — it is database-agnostic and handles common
    // constraint violations uniformly across Postgres, MySQL, and SQLite.
    if let Some(sql_err) = error.sql_err() {
        return match sql_err {
            sea_orm::SqlErr::UniqueConstraintViolation(msg) => RepositoryError::Constraint(msg),
            sea_orm::SqlErr::ForeignKeyConstraintViolation(msg) => RepositoryError::Constraint(format!("Foreign key violation: {msg}")),
            _ => {
                tracing::error!(error = ?error, "Unhandled sql_err");
                RepositoryError::Database(error.to_string())
            }
        };
    }

    // Fall back to database-specific error codes for errors not covered by
    // sql_err (read-only transactions, serialization failures, query
    // cancellation, etc.).
    if let DbErr::Conn(RuntimeErr::SqlxError(sqlx_err)) | DbErr::Query(RuntimeErr::SqlxError(sqlx_err)) | DbErr::Exec(RuntimeErr::SqlxError(sqlx_err)) = &error
        && let Some(db_err) = sqlx_err.as_database_error()
        && let Some(code) = db_err.code()
    {
        return match code.as_ref() {
            pg_error_codes::READ_ONLY_SQL_TRANSACTION => RepositoryError::ReadOnly,
            pg_error_codes::UNIQUE_VIOLATION => RepositoryError::Constraint(db_err.message().to_string()),
            pg_error_codes::FOREIGN_KEY_VIOLATION => RepositoryError::Constraint(format!("Foreign key violation: {}", db_err.message())),
            // Worth a retry, unlike a `Conflict`, which means an outdated
            // version.
            pg_error_codes::SERIALIZATION_FAILURE => RepositoryError::Busy(db_err.message().to_string()),
            pg_error_codes::QUERY_CANCELED => {
                tracing::warn!(error = %error, "Query canceled");
                RepositoryError::QueryCanceled
            }
            // SQLite contention: SQLITE_BUSY, its variants and SQLITE_LOCKED.
            // The lock clears once the holding transaction commits, so these
            // are transient and must be retried — not treated as a permanent
            // failure. busy_timeout covers simple write waits, but read→write
            // snapshot conflicts (BUSY_SNAPSHOT) still surface here. These bare
            // numeric codes are SQLite-only; Postgres/MySQL use SQLSTATE
            // strings, so there is no collision with the codes matched above.
            sqlite_busy::BUSY | sqlite_busy::LOCKED | sqlite_busy::BUSY_RECOVERY | sqlite_busy::BUSY_SNAPSHOT => {
                tracing::warn!(error_code = %code, error = %error, "Database busy/locked — transient, will retry");
                RepositoryError::Busy(db_err.message().to_string())
            }
            sqlite_read_only::READONLY
            | sqlite_read_only::RECOVERY
            | sqlite_read_only::CANTLOCK
            | sqlite_read_only::ROLLBACK
            | sqlite_read_only::CANTINIT
            | sqlite_read_only::DIRECTORY => {
                tracing::error!(error_code = %code, error = %error, "Database can't be written to");
                RepositoryError::ReadOnly
            }
            _ => {
                tracing::error!(error_code = %code, error = %error, "Unhandled database error code");
                RepositoryError::Database(error.to_string())
            }
        };
    }

    tracing::error!(error = ?error, "Unhandled database error");
    RepositoryError::Database(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::{borrow::Cow, error::Error as StdError, fs::Permissions, os::unix::fs::PermissionsExt, sync::Arc, time::Duration};

    use sea_orm::{ConnectOptions, ConnectionTrait, Database};
    use sqlx::sqlite::SqliteSynchronous;

    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("could not serialize access")]
    struct SerializationFailure;

    impl sqlx::error::DatabaseError for SerializationFailure {
        fn message(&self) -> &'static str {
            "could not serialize access"
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            Some(pg_error_codes::SERIALIZATION_FAILURE.into())
        }

        fn as_error(&self) -> &(dyn StdError + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn StdError + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn StdError + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    /// The job worker drops a job's result on a conflict, but this is worth a
    /// retry.
    #[test]
    fn a_serialization_failure_is_busy_and_not_a_conflict() {
        let cause = sqlx::Error::Database(Box::new(SerializationFailure));
        let error = handle_dberr(DbErr::Query(RuntimeErr::SqlxError(Arc::new(cause))));
        assert!(matches!(error, RepositoryError::Busy(_)), "{error:?}");
    }

    #[tokio::test]
    async fn a_database_that_is_locked_while_it_is_opened_is_busy() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
        let other = Database::connect(&url).await.unwrap();
        other.execute_unprepared("BEGIN EXCLUSIVE; CREATE TABLE t (id INTEGER)").await.unwrap();
        let mut options = ConnectOptions::new(&url);
        options
            .max_connections(1)
            .map_sqlx_sqlite_opts(|o| o.busy_timeout(Duration::ZERO).synchronous(SqliteSynchronous::Normal));

        let error = handle_dberr(Database::connect(options).await.unwrap_err());

        assert!(matches!(error, RepositoryError::Busy(_)), "{error:?}");
        assert_eq!(error.to_string(), "Database busy: database is locked");
    }

    #[tokio::test]
    async fn a_database_that_cannot_be_written_to_is_read_only() {
        let cases = [
            ("DELETE", "test.sqlite", 0o444, sqlite_read_only::READONLY),
            // SQLite can't create its own files beside the database.
            ("DELETE", "", 0o555, sqlite_read_only::DIRECTORY),
            ("WAL", "", 0o555, sqlite_read_only::DIRECTORY),
        ];
        for (journal, protected, mode, code) in cases {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("test.sqlite");
            let url = |mode| format!("sqlite://{}?mode={mode}", path.display());
            let owner = Database::connect(url("rwc")).await.unwrap();
            let setup = format!("PRAGMA journal_mode = {journal}; CREATE TABLE t (id INTEGER)");
            owner.execute_unprepared(&setup).await.unwrap();
            owner.close().await.unwrap();
            let protected = dir.path().join(protected);
            std::fs::set_permissions(&protected, Permissions::from_mode(mode)).unwrap();

            let error = match Database::connect(url("rw")).await {
                Ok(other) => other.execute_unprepared("INSERT INTO t VALUES (1)").await.unwrap_err(),
                Err(e) => e,
            };
            // Lets the folder be deleted.
            std::fs::set_permissions(&protected, Permissions::from_mode(0o755)).unwrap();

            let (DbErr::Exec(RuntimeErr::SqlxError(cause)) | DbErr::Query(RuntimeErr::SqlxError(cause))) = &error else {
                panic!("{error:?}");
            };
            assert_eq!(cause.as_database_error().unwrap().code().unwrap(), code, "{journal}");
            assert!(matches!(handle_dberr(error), RepositoryError::ReadOnly), "{journal}");
        }
    }
}

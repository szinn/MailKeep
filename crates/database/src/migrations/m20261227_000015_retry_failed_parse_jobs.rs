use std::collections::HashSet;

use sea_orm::{QueryResult, prelude::Json};
use sea_orm_migration::prelude::*;

use super::{m20260524_000004_create_jobs_table::Jobs, m20260525_000005_create_accounts_table::Accounts};

/// Queue the messages again that earlier versions gave up on.
///
/// Those versions gave up at the first storage error, and after three attempts
/// at a busy database. The message was stored but never listed. Its job gets
/// the attempts that a new one gets, because the job's handler sets the limit.
///
/// Safe to repeat after an interruption: jobs that wait again are not touched.
#[derive(DeriveMigrationName)]
pub struct Migration;

/// Jobs read at a time, and the most that one statement changes.
const PAGE_SIZE: u64 = 500;

/// How the errors begin that would only come back: mail that can't be parsed,
/// a folder that is gone, and a payload that can't be read.
const PERMANENT_ERRORS: [&str; 3] = [
    "Validation error: ",
    "Constraint Error - ",
    "Infrastructure error: job payload deserialize failed: ",
];

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        let db = manager.get_connection();
        let accounts = Query::select().column(Accounts::Id).from(Accounts::Table).to_owned();
        let accounts: HashSet<i64> = db
            .query_all(&accounts)
            .await?
            .iter()
            .map(|row| row.try_get("", "id"))
            .collect::<Result<_, _>>()?;

        let mut after = 0;
        loop {
            // The status isn't in the filter: SQLite would then use its index
            // and sort all failed jobs again for every page.
            let page = Query::select()
                .columns([Jobs::Id, Jobs::Status, Jobs::Payload, Jobs::ErrorMessage])
                .from(Jobs::Table)
                .and_where(Expr::col(Jobs::JobType).eq("parse_message"))
                .and_where(Expr::col(Jobs::Id).gt(after))
                .order_by(Jobs::Id, Order::Asc)
                .limit(PAGE_SIZE)
                .to_owned();
            let page = db.query_all(&page).await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = last.try_get("", "id")?;

            let mut retry: Vec<i64> = Vec::new();
            for job in &page {
                if is_worth_retrying(job, &accounts)? {
                    retry.push(job.try_get("", "id")?);
                }
            }
            if !retry.is_empty() {
                manager.exec_stmt(wait_again(retry)).await?;
            }
        }
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Ok(())
    }
}

fn is_worth_retrying(job: &QueryResult, accounts: &HashSet<i64>) -> Result<bool, DbErr> {
    if job.try_get::<String>("", "status")? != "Failed" {
        return Ok(false);
    }
    let error: Option<String> = job.try_get("", "error_message")?;
    if error.is_some_and(|error| PERMANENT_ERRORS.iter().any(|start| error.starts_with(start))) {
        return Ok(false);
    }
    // A payload that isn't JSON must not stop the migration.
    let account_id = job.try_get::<Json>("", "payload").ok().and_then(|payload| payload.get("account_id")?.as_i64());
    Ok(account_id.is_some_and(|id| accounts.contains(&id)))
}

/// Makes the jobs like new ones that are due now.
fn wait_again(ids: Vec<i64>) -> UpdateStatement {
    let now = chrono::Utc::now().fixed_offset();
    Query::update()
        .table(Jobs::Table)
        .value(Jobs::Status, "Pending")
        .value(Jobs::Attempt, 0)
        .value(Jobs::ScheduledAt, now)
        .value(Jobs::StartedAt, Keyword::Null)
        .value(Jobs::CompletedAt, Keyword::Null)
        .value(Jobs::ErrorMessage, Keyword::Null)
        .value(Jobs::Version, Expr::col(Jobs::Version).add(1))
        .value(Jobs::UpdatedAt, now)
        .and_where(Expr::col(Jobs::Id).is_in(ids))
        .to_owned()
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    use super::PAGE_SIZE;
    use crate::migrations::Migrator;

    /// The largest ID that an account can have.
    const ACCOUNT: i64 = i64::MAX;
    const DISK_ERROR: &str = "Infrastructure error: Input/output error (os error 5)";

    /// A database from just before this migration, with one account.
    async fn setup() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, Some(14)).await.unwrap();
        // The account's user doesn't matter here.
        execute(&db, "PRAGMA foreign_keys = OFF").await;
        execute(
            &db,
            &format!(
                "INSERT INTO accounts (id, version, token, user_id, display_name, email_address, server, username, credentials, enabled, status, created_at, \
                 updated_at) VALUES ({ACCOUNT}, 1, 'A_1', 1, '', '', '', '', x'', 1, '', '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')"
            ),
        )
        .await;
        db
    }

    async fn execute(db: &DatabaseConnection, sql: &str) {
        db.execute_unprepared(sql).await.unwrap();
    }

    fn payload(account_id: impl std::fmt::Display) -> String {
        format!(r#"{{"account_id":{account_id},"folder_id":2,"uid":3}}"#)
    }

    async fn insert_job(db: &DatabaseConnection, job_type: &str, status: &str, payload: &str, error: Option<&str>) {
        let sql = "INSERT INTO jobs (job_type, payload, status, priority, attempt, max_attempts, version, scheduled_at, started_at, completed_at, \
                   error_message, created_at, updated_at) VALUES (?, ?, ?, 7, 3, 3, 6, '2026-01-01T00:00:00+00:00', '2026-01-02T00:00:00+00:00', \
                   '2026-01-03T00:00:00+00:00', ?, '2026-01-01T00:00:00+00:00', '2026-01-03T00:00:00+00:00')";
        let values = [job_type.into(), payload.into(), status.into(), error.into()];
        db.execute_raw(Statement::from_sql_and_values(DbBackend::Sqlite, sql, values)).await.unwrap();
    }

    /// `count` jobs that failed because of the disk.
    async fn insert_failed_jobs(db: &DatabaseConnection, count: u64) {
        insert_job(db, "parse_message", "Failed", &payload(ACCOUNT), Some(DISK_ERROR)).await;
        let columns = "job_type, payload, status, priority, attempt, max_attempts, version, scheduled_at, started_at, completed_at, error_message, \
                       created_at, updated_at";
        let numbers = format!("WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < {count})");
        execute(
            db,
            &format!("INSERT INTO jobs ({columns}) {numbers} SELECT {columns} FROM jobs, n WHERE id = (SELECT MAX(id) FROM jobs)"),
        )
        .await;
    }

    /// Every job's columns as SQL literals, in the order of the IDs.
    async fn jobs(db: &DatabaseConnection) -> Vec<Vec<String>> {
        let columns = [
            "id",
            "job_type",
            "payload",
            "priority",
            "max_attempts",
            "created_at",
            "status",
            "attempt",
            "version",
            "started_at",
            "completed_at",
            "error_message",
            "scheduled_at",
            "updated_at",
        ];
        let quoted = columns.map(|c| format!("quote({c}) AS {c}")).join(", ");
        let rows = db
            .query_all_raw(Statement::from_string(DbBackend::Sqlite, format!("SELECT {quoted} FROM jobs ORDER BY jobs.id")))
            .await
            .unwrap();
        rows.iter().map(|row| columns.map(|c| row.try_get("", c).unwrap()).to_vec()).collect()
    }

    /// `after` is the job `before`, made to wait like a new one.
    fn assert_waits_again(before: &[String], after: &[String]) {
        assert_eq!(after[..6], before[..6], "these never change");
        assert_eq!(after[6..12], ["'Pending'", "0", "7", "NULL", "NULL", "NULL"], "{after:?}");
        assert_eq!(after[12], after[13], "due when it was changed");
        let changed = chrono::DateTime::parse_from_rfc3339(&after[12].trim_matches('\'').replace(' ', "T")).unwrap();
        let age = chrono::Utc::now().signed_duration_since(changed).num_seconds();
        assert!((0..60).contains(&age), "{after:?}");
    }

    #[tokio::test]
    async fn only_jobs_that_may_succeed_now_wait_again() {
        let db = setup().await;
        let ours = payload(ACCOUNT);
        let ours = ours.as_str();
        let deleted = payload(5);
        let worth_retrying = [
            DISK_ERROR,
            "Blob not found for account 1",
            "Decryption failed",
            "Conflict Error",
            "Not found",
            "Read-only Transaction",
            "Query canceled",
            "Database error: disk image is malformed",
            "Database busy: database is locked",
            "Connection Error: pool timed out",
            // Only what the error begins with counts.
            "Database error: Validation error: x",
            "Infrastructure error: Constraint Error - x",
        ];
        for error in worth_retrying {
            insert_job(&db, "parse_message", "Failed", ours, Some(error)).await;
        }
        insert_job(&db, "parse_message", "Failed", ours, None).await;
        let retried = worth_retrying.len() + 1;

        let too_large = payload("9223372036854775813");
        let text_id = payload(format!("\"{ACCOUNT}\""));
        let left_alone = [
            ("parse_message", "Failed", ours, Some("Validation error: mail-parser could not parse message")),
            (
                "parse_message",
                "Failed",
                ours,
                Some("Constraint Error - Foreign key violation: FOREIGN KEY constraint failed"),
            ),
            (
                "parse_message",
                "Failed",
                ours,
                Some("Infrastructure error: job payload deserialize failed: missing field `flags`"),
            ),
            // The account is gone.
            ("parse_message", "Failed", &deleted, Some(DISK_ERROR)),
            // 5 more than an ID can be.
            ("parse_message", "Failed", &too_large, Some(DISK_ERROR)),
            ("parse_message", "Failed", &text_id, Some(DISK_ERROR)),
            ("parse_message", "Failed", "{}", Some(DISK_ERROR)),
            ("parse_message", "Failed", "null", Some(DISK_ERROR)),
            ("parse_message", "Failed", "not JSON", Some(DISK_ERROR)),
            ("parse_message", "Pending", ours, Some(DISK_ERROR)),
            ("parse_message", "Running", ours, Some(DISK_ERROR)),
            ("parse_message", "Completed", ours, Some(DISK_ERROR)),
            ("parse_message", "Completed", ours, None),
            ("cleanup_account", "Failed", ours, Some(DISK_ERROR)),
        ];
        for (job_type, status, payload, error) in left_alone {
            insert_job(&db, job_type, status, payload, error).await;
        }
        let before = jobs(&db).await;

        Migrator::up(&db, None).await.unwrap();

        let after = jobs(&db).await;
        assert_eq!(after.len(), retried + left_alone.len());
        for (before, after) in before.iter().zip(&after).take(retried) {
            assert_waits_again(before, after);
        }
        assert_eq!(after[retried..], before[retried..]);
    }

    #[tokio::test]
    async fn jobs_on_every_page_wait_again() {
        let db = setup().await;
        insert_failed_jobs(&db, PAGE_SIZE).await;
        // A whole page with nothing to do must not end the search.
        execute(&db, "UPDATE jobs SET status = 'Completed'").await;
        insert_failed_jobs(&db, PAGE_SIZE + 1).await;
        let before = jobs(&db).await;
        let page = usize::try_from(PAGE_SIZE).unwrap();

        Migrator::up(&db, None).await.unwrap();

        let after = jobs(&db).await;
        assert_eq!(after.len(), before.len());
        assert_eq!(after[..page], before[..page]);
        for (before, after) in before.iter().zip(&after).skip(page) {
            assert_waits_again(before, after);
        }
    }

    #[tokio::test]
    async fn an_interrupted_migration_can_be_repeated() {
        let db = setup().await;
        insert_failed_jobs(&db, PAGE_SIZE + 1).await;
        let before = jobs(&db).await;
        let page = usize::try_from(PAGE_SIZE).unwrap();
        execute(
            &db,
            &format!(
                "CREATE TRIGGER interrupt BEFORE UPDATE ON jobs WHEN OLD.id = {} BEGIN SELECT RAISE(ABORT, 'interrupted'); END",
                PAGE_SIZE + 1
            ),
        )
        .await;

        Migrator::up(&db, None).await.unwrap_err();

        let interrupted = jobs(&db).await;
        for (before, after) in before.iter().zip(&interrupted).take(page) {
            assert_waits_again(before, after);
        }
        assert_eq!(interrupted[page], before[page]);

        execute(&db, "DROP TRIGGER interrupt").await;
        Migrator::up(&db, None).await.unwrap();

        let after = jobs(&db).await;
        assert_eq!(after[..page], interrupted[..page], "not changed a second time");
        assert_waits_again(&before[page], &after[page]);
    }

    #[tokio::test]
    async fn a_database_without_jobs_or_accounts_is_fine() {
        let db = Database::connect("sqlite::memory:").await.unwrap();

        Migrator::up(&db, None).await.unwrap();

        assert_eq!(jobs(&db).await.len(), 0);
        assert!(Migrator::get_pending_migrations(&db).await.unwrap().is_empty());
    }
}

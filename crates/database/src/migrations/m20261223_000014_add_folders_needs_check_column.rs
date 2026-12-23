use sea_orm_migration::{prelude::*, schema::boolean};

use super::m20260606_000006_create_folders_table::Folders as FoldersTable;

/// Add the `needs_check` column to `folders`.
///
/// Earlier versions could skip mail that the server refused to send. The sync
/// looks for it once in each folder that exists now. New folders have none, so
/// for them the column defaults to `false`.
#[derive(DeriveMigrationName)]
pub struct Migration;

#[derive(DeriveIden)]
enum Folders {
    NeedsCheck,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(FoldersTable::Table)
                    .add_column(boolean(Folders::NeedsCheck).default(false))
                    .to_owned(),
            )
            .await?;

        manager
            .exec_stmt(
                Query::update()
                    .table(FoldersTable::Table)
                    .value(Folders::NeedsCheck, true)
                    .value(FoldersTable::Version, Expr::col(FoldersTable::Version).add(1))
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    use crate::migrations::Migrator;

    async fn execute(db: &DatabaseConnection, sql: &str) {
        db.execute_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap();
    }

    async fn insert_folder(db: &DatabaseConnection, id: u32) {
        execute(
            db,
            &format!(
                "INSERT INTO folders (id, version, token, account_id, path, last_uid, created_at, updated_at) VALUES ({id}, 4, 'F_{id}', 1, 'Folder {id}', \
                 300, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')"
            ),
        )
        .await;
    }

    #[tokio::test]
    async fn only_folders_that_exist_already_need_checking() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        // The last migration in a released version.
        Migrator::up(&db, Some(11)).await.unwrap();
        // The account's columns don't matter here.
        execute(&db, "PRAGMA foreign_keys = OFF").await;
        insert_folder(&db, 1).await;
        insert_folder(&db, 2).await;

        Migrator::up(&db, None).await.unwrap();
        insert_folder(&db, 3).await;

        let sql = "SELECT id, needs_check, version, last_uid FROM folders ORDER BY id";
        let rows = db.query_all_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap();
        let rows: Vec<(i64, bool, i64, i64)> = rows
            .iter()
            .map(|row| {
                (
                    row.try_get("", "id").unwrap(),
                    row.try_get("", "needs_check").unwrap(),
                    row.try_get("", "version").unwrap(),
                    row.try_get("", "last_uid").unwrap(),
                )
            })
            .collect();
        assert_eq!(rows, [(1, true, 5, 300), (2, true, 5, 300), (3, false, 4, 300)]);
    }
}

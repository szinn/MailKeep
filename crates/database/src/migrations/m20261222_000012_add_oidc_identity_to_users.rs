use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // SQLite only supports one column per ALTER TABLE statement.
        manager
            .alter_table(
                Table::alter()
                    .table(Users::Table)
                    .add_column(ColumnDef::new(Users::OidcIssuer).string_len(255).null())
                    .to_owned(),
            )
            .await?;

        manager
            .alter_table(
                Table::alter()
                    .table(Users::Table)
                    .add_column(ColumnDef::new(Users::OidcSubject).string_len(255).null())
                    .to_owned(),
            )
            .await?;

        manager
            .create_index(
                Index::create()
                    .name("idx_users_oidc_identity")
                    .table(Users::Table)
                    .col(Users::OidcIssuer)
                    .col(Users::OidcSubject)
                    .unique()
                    .to_owned(),
            )
            .await?;

        manager
            .alter_table(
                Table::alter()
                    .table(Sessions::Table)
                    .add_column(ColumnDef::new(Sessions::UserId).big_integer().null())
                    .to_owned(),
            )
            .await?;

        manager
            .create_index(
                Index::create()
                    .name("idx_sessions_user_id")
                    .table(Sessions::Table)
                    .col(Sessions::UserId)
                    .to_owned(),
            )
            .await?;

        // Identity is now keyed on (iss, sub) and sessions record their owner;
        // invalidate all existing web sessions.
        manager.exec_stmt(Query::delete().from_table(Sessions::Table).to_owned()).await
    }

    async fn down(&self, _manager: &SchemaManager) -> Result<(), DbErr> {
        Ok(())
    }
}

#[derive(DeriveIden)]
enum Users {
    Table,
    OidcIssuer,
    OidcSubject,
}

#[derive(DeriveIden)]
enum Sessions {
    Table,
    UserId,
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement};
    use sea_orm_migration::MigratorTrait;

    use crate::migrations::Migrator;

    async fn execute(db: &DatabaseConnection, sql: &str) {
        db.execute_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap();
    }

    async fn count(db: &DatabaseConnection, sql: &str) -> i64 {
        let row = db.query_one_raw(Statement::from_string(DbBackend::Sqlite, sql)).await.unwrap().unwrap();
        row.try_get::<i64>("", "c").unwrap()
    }

    #[tokio::test]
    async fn test_migration_000012_keeps_users_and_clears_sessions() {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        Migrator::up(&db, Some(11)).await.unwrap();

        execute(
            &db,
            "INSERT INTO users (id, token, username, full_name, password_hash, email_address, capabilities, change_password_on_login, version, created_at, \
             updated_at) VALUES (1, 'U_1', 'alice', 'Alice', 'hash', 'alice@example.com', '[]', 0, 0, '2026-01-01T00:00:00+00:00', \
             '2026-01-01T00:00:00+00:00')",
        )
        .await;
        execute(
            &db,
            "INSERT INTO sessions (id, session, expires_at, created_at) VALUES ('s1', '{}', '2030-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00')",
        )
        .await;
        assert_eq!(count(&db, "SELECT COUNT(*) AS c FROM sessions").await, 1);

        Migrator::up(&db, None).await.unwrap();

        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) AS c FROM users WHERE id = 1 AND oidc_issuer IS NULL AND oidc_subject IS NULL"
            )
            .await,
            1
        );
        assert_eq!(count(&db, "SELECT COUNT(*) AS c FROM sessions").await, 0);
    }
}

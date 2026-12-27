use mk_core::{
    Error,
    repository::{Repository, Transaction},
};
use sea_orm::{AccessMode, DatabaseConnection, IsolationLevel, SqliteTransactionMode, TransactionOptions, TransactionTrait};

use crate::{error::handle_dberr, transaction::TransactionImpl};

#[derive(Clone)]
pub(crate) struct RepositoryImpl {
    database: DatabaseConnection,
}

impl RepositoryImpl {
    pub(crate) fn new(database_connection: DatabaseConnection) -> Self {
        Self { database: database_connection }
    }
}

#[async_trait::async_trait]
impl Repository for RepositoryImpl {
    async fn begin(&self) -> Result<Box<dyn Transaction>, Error> {
        // On SQLite, take the write lock now, waiting for it if another process
        // has it. By default it's taken at the first write, which fails at once
        // if another process has written since this transaction first read.
        let options = TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        };
        let transaction = self.database.begin_with_options(options).await.map_err(handle_dberr)?;
        Ok(Box::new(TransactionImpl::new(transaction)))
    }

    async fn begin_read_only(&self) -> Result<Box<dyn Transaction>, Error> {
        let transaction = match self.database.get_database_backend() {
            // The first read fixes what the whole transaction sees.
            sea_orm::DatabaseBackend::Sqlite => self.database.begin().await.map_err(handle_dberr)?,
            // By default each statement in Postgres sees the latest commits.
            _ => self
                .database
                .begin_with_config(Some(IsolationLevel::RepeatableRead), Some(AccessMode::ReadOnly))
                .await
                .map_err(handle_dberr)?,
        };
        Ok(Box::new(TransactionImpl::new(transaction)))
    }

    async fn close(&self) -> Result<(), Error> {
        self.database.clone().close().await.map_err(handle_dberr)?;

        Ok(())
    }

    async fn ping(&self) -> Result<(), Error> {
        self.database.ping().await.map_err(|e| mk_core::RepositoryError::Connection(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use mk_core::{
        Error,
        repository::{Repository, RepositoryService},
    };
    use sea_orm::{ConnectOptions, Database, DatabaseConnection, EntityTrait, PaginatorTrait, TransactionTrait};

    use super::RepositoryImpl;
    use crate::{create_repository_service, entities::prelude, error::handle_dberr, open_database};

    /// Two connections to one new database, as the server and a command have.
    async fn connections() -> (tempfile::TempDir, DatabaseConnection, DatabaseConnection) {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
        let first = open_database(&url).await.unwrap();
        create_repository_service(first.clone()).await.unwrap();
        (dir, first, open_database(&url).await.unwrap())
    }

    async fn services() -> (tempfile::TempDir, Arc<RepositoryService>, Arc<RepositoryService>) {
        let (dir, first, second) = connections().await;
        (
            dir,
            create_repository_service(first).await.unwrap(),
            create_repository_service(second).await.unwrap(),
        )
    }

    async fn add_job(service: &RepositoryService) {
        let tx = service.repository().begin().await.unwrap();
        service.job_repository().enqueue_raw(&*tx, "test", serde_json::json!({}), 0).await.unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn a_read_only_transaction_sees_one_moment() {
        let (_dir, server, command) = services().await;
        add_job(&server).await;
        let jobs = command.job_repository();

        let tx = command.repository().begin_read_only().await.unwrap();
        assert!(!command.account_repository().exists(&*tx, 1).await.unwrap());
        add_job(&server).await;
        assert_eq!(jobs.count_all_pending(&*tx).await.unwrap(), 1);
        tx.rollback().await.unwrap();

        let tx = command.repository().begin_read_only().await.unwrap();
        assert_eq!(jobs.count_all_pending(&*tx).await.unwrap(), 2);
    }

    /// Otherwise another program could write after the transaction's first
    /// read, and its own first write would then fail because what it read is
    /// outdated.
    #[tokio::test]
    async fn a_transaction_keeps_others_from_writing_from_its_start() {
        let (dir, server, _) = connections().await;
        let mut options = ConnectOptions::new(format!("sqlite://{}", dir.path().join("test.sqlite").display()));
        options.max_connections(1).map_sqlx_sqlite_opts(|o| o.busy_timeout(Duration::ZERO));
        let impatient = RepositoryImpl::new(Database::connect(options).await.unwrap());

        let tx = RepositoryImpl::new(server).begin().await.unwrap();
        let Err(error) = impatient.begin().await else {
            panic!("both can write");
        };
        assert!(error.is_transient(), "{error:?}");

        tx.commit().await.unwrap();
        impatient.begin().await.unwrap();
    }

    /// By default, a job that fails with an error that isn't transient isn't
    /// tried again.
    #[tokio::test]
    async fn a_write_based_on_an_outdated_read_is_transient() {
        let (_dir, first, second) = connections().await;
        let tx = first.begin().await.unwrap();
        prelude::Jobs::find().count(&tx).await.unwrap();
        add_job(&create_repository_service(second).await.unwrap()).await;

        let error = prelude::Jobs::delete_many().exec(&tx).await.unwrap_err();
        let error = Error::from(handle_dberr(error));
        assert!(error.is_transient(), "{error:?}");
    }
}

use chrono::Utc;
use mk_core::{
    Error, RepositoryError,
    auth::{NewSession, Session, SessionRepository},
    repository::Transaction,
    user::UserId,
};
use sea_orm::{
    ActiveValue::Set,
    ColumnTrait, Condition, DbErr, EntityTrait, PaginatorTrait, QueryFilter, QuerySelect, RuntimeErr,
    sea_query::{IntoCondition, OnConflict},
};

use crate::{
    entities::{prelude, sessions},
    error::handle_dberr,
    transaction::TransactionImpl,
};

impl From<sessions::Model> for Session {
    fn from(model: sessions::Model) -> Self {
        Self {
            id: model.id,
            session: model.session,
            expires_at: model.expires_at.with_timezone(&Utc),
            created_at: model.created_at.with_timezone(&Utc),
        }
    }
}

pub struct SessionRepositoryAdapter;

impl SessionRepositoryAdapter {
    pub(crate) fn new() -> Self {
        Self
    }
}

/// Whether a query reached the row but couldn't decode one of its values.
/// Trying again can't help then, unlike after other errors.
fn is_unreadable_row(error: &DbErr) -> bool {
    matches!(error, DbErr::Query(RuntimeErr::SqlxError(error)) if matches!(**error, sqlx::Error::ColumnDecode { .. }))
}

/// Deletes the sessions matching `condition` and returns their ids.
async fn delete_where(transaction: &dyn Transaction, condition: impl IntoCondition) -> Result<Vec<String>, Error> {
    let transaction = TransactionImpl::get_db_transaction(transaction)?;
    let condition = condition.into_condition();

    let ids: Vec<String> = prelude::Sessions::find()
        .select_only()
        .column(sessions::Column::Id)
        .filter(condition.clone())
        .into_tuple()
        .all(transaction)
        .await
        .map_err(handle_dberr)?;

    prelude::Sessions::delete_many()
        .filter(condition)
        .exec(transaction)
        .await
        .map_err(handle_dberr)?;

    Ok(ids)
}

#[async_trait::async_trait]
impl SessionRepository for SessionRepositoryAdapter {
    async fn count(&self, transaction: &dyn Transaction) -> Result<i64, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        let count = prelude::Sessions::find().count(transaction).await.map_err(handle_dberr)?;

        Ok(count as i64)
    }

    async fn store(&self, transaction: &dyn Transaction, session: NewSession) -> Result<Session, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        // An update would keep an unreadable `created_at`.
        match prelude::Sessions::find_by_id(&session.id).one(transaction).await {
            Err(e) if is_unreadable_row(&e) => {
                prelude::Sessions::delete_by_id(&session.id).exec(transaction).await.map_err(handle_dberr)?;
            }
            existing => {
                existing.map_err(handle_dberr)?;
            }
        }

        let model = sessions::ActiveModel {
            id: Set(session.id.clone()),
            session: Set(session.session),
            expires_at: Set(session.expires_at.into()),
            created_at: Set(Utc::now().into()),
            user_id: Set(session.user_id.map(|id| id as i64)),
        };

        let on_conflict = OnConflict::column(sessions::Column::Id)
            .update_columns([sessions::Column::Session, sessions::Column::ExpiresAt, sessions::Column::UserId])
            .to_owned();

        prelude::Sessions::insert(model)
            .on_conflict(on_conflict)
            .exec(transaction)
            .await
            .map_err(handle_dberr)?;

        // Reload to get the final state (handles both insert and update cases)
        let stored = prelude::Sessions::find_by_id(&session.id)
            .one(transaction)
            .await
            .map_err(handle_dberr)?
            .ok_or(Error::RepositoryError(RepositoryError::NotFound))?;

        Ok(stored.into())
    }

    async fn load(&self, transaction: &dyn Transaction, id: &str) -> Result<Option<Session>, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        match prelude::Sessions::find_by_id(id).one(transaction).await {
            Err(e) if is_unreadable_row(&e) => {
                tracing::error!(error = %e, "Couldn't read a stored session, so the user has to sign in again");
                Ok(None)
            }
            session => Ok(session.map_err(handle_dberr)?.map(Into::into)),
        }
    }

    async fn delete_by_id(&self, transaction: &dyn Transaction, id: &str) -> Result<(), Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        // Without loading the row first, which fails if it is unreadable.
        prelude::Sessions::delete_by_id(id).exec(transaction).await.map_err(handle_dberr)?;

        Ok(())
    }

    async fn exists(&self, transaction: &dyn Transaction, id: &str) -> Result<bool, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        let count = prelude::Sessions::find_by_id(id).count(transaction).await.map_err(handle_dberr)?;

        Ok(count > 0)
    }

    async fn delete_by_expiry(&self, transaction: &dyn Transaction) -> Result<Vec<String>, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;
        let now = Utc::now();
        let anonymous_cutoff = now - chrono::Duration::hours(48);

        // Match expired sessions OR stale anonymous sessions (empty data, older
        // than 48h)
        let condition = Condition::any().add(sessions::Column::ExpiresAt.lt(now)).add(
            Condition::all()
                .add(sessions::Column::Session.contains("\"data\":{}"))
                .add(sessions::Column::CreatedAt.lt(anonymous_cutoff)),
        );

        // Fetch only the IDs of sessions to delete
        let ids: Vec<String> = prelude::Sessions::find()
            .select_only()
            .column(sessions::Column::Id)
            .filter(condition.clone())
            .into_tuple()
            .all(transaction)
            .await
            .map_err(handle_dberr)?;

        // Bulk delete in a single query
        prelude::Sessions::delete_many()
            .filter(condition)
            .exec(transaction)
            .await
            .map_err(handle_dberr)?;

        Ok(ids)
    }

    async fn delete_by_user_id(&self, transaction: &dyn Transaction, user_id: UserId) -> Result<Vec<String>, Error> {
        delete_where(transaction, sessions::Column::UserId.eq(user_id as i64)).await
    }

    async fn delete_by_user_id_except(&self, transaction: &dyn Transaction, user_id: UserId, keep_id: &str) -> Result<Vec<String>, Error> {
        let condition = Condition::all()
            .add(sessions::Column::UserId.eq(user_id as i64))
            .add(sessions::Column::Id.ne(keep_id));

        delete_where(transaction, condition).await
    }

    async fn delete_all(&self, transaction: &dyn Transaction) -> Result<(), Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        prelude::Sessions::delete_many().exec(transaction).await.map_err(handle_dberr)?;

        Ok(())
    }

    async fn get_ids(&self, transaction: &dyn Transaction) -> Result<Vec<String>, Error> {
        let transaction = TransactionImpl::get_db_transaction(transaction)?;

        let ids: Vec<String> = prelude::Sessions::find()
            .select_only()
            .column(sessions::Column::Id)
            .into_tuple()
            .all(transaction)
            .await
            .map_err(handle_dberr)?;

        Ok(ids)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fmt::{Debug, Write},
        sync::{Arc, Mutex},
    };

    use chrono::{Duration, Utc};
    use mk_core::{
        Error, RepositoryError,
        auth::NewSession,
        repository::{RepositoryService, Transaction},
        user::UserId,
    };
    use sea_orm::{ActiveModelTrait, ConnectionTrait, Database, EntityTrait, IntoActiveModel};
    use tracing::{
        Event, Metadata, Subscriber,
        field::{Field, Visit},
        span::{Attributes, Id, Record},
    };

    use crate::{create_repository_service, transaction::TransactionImpl};

    async fn setup() -> Arc<RepositoryService> {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        create_repository_service(db).await.unwrap()
    }

    // ===================
    // Tests: store
    // ===================
    #[tokio::test]
    async fn test_store_success() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let new_session = NewSession::new("sess-1", "session-data", Utc::now() + Duration::hours(1)).unwrap();
        let result = svc.session_repository().store(&*tx, new_session).await;

        assert!(result.is_ok());
        let session = result.unwrap();
        assert_eq!(session.id, "sess-1");
        assert_eq!(session.session, "session-data");
    }

    #[tokio::test]
    async fn test_store_updates_existing() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let new_session = NewSession::new("sess-1", "original-data", Utc::now() + Duration::hours(1)).unwrap();
        svc.session_repository().store(&*tx, new_session).await.unwrap();

        let updated_session = NewSession::new("sess-1", "updated-data", Utc::now() + Duration::hours(2)).unwrap();
        let result = svc.session_repository().store(&*tx, updated_session).await;

        assert!(result.is_ok());
        let session = result.unwrap();
        assert_eq!(session.id, "sess-1");
        assert_eq!(session.session, "updated-data");

        // Only one record exists
        let count = svc.session_repository().count(&*tx).await.unwrap();
        assert_eq!(count, 1);
    }

    // ===================
    // Tests: count
    // ===================
    #[tokio::test]
    async fn test_count_empty() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let result = svc.session_repository().count(&*tx).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 0);
    }

    #[tokio::test]
    async fn test_count_after_inserts() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository()
            .store(&*tx, NewSession::new("sess-1", "data-1", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();
        svc.session_repository()
            .store(&*tx, NewSession::new("sess-2", "data-2", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().count(&*tx).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 2);
    }

    // ===================
    // Tests: load
    // ===================
    #[tokio::test]
    async fn test_load_found() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository()
            .store(&*tx, NewSession::new("sess-1", "session-data", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().load(&*tx, "sess-1").await;

        assert!(result.is_ok());
        let session = result.unwrap();
        assert!(session.is_some());
        let session = session.unwrap();
        assert_eq!(session.id, "sess-1");
        assert_eq!(session.session, "session-data");
    }

    #[tokio::test]
    async fn test_load_not_found() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let result = svc.session_repository().load(&*tx, "nonexistent").await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    // ===================
    // Tests: exists
    // ===================
    #[tokio::test]
    async fn test_exists_true() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository()
            .store(&*tx, NewSession::new("sess-1", "data", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().exists(&*tx, "sess-1").await;

        assert!(result.is_ok());
        assert!(result.unwrap());
    }

    #[tokio::test]
    async fn test_exists_false() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let result = svc.session_repository().exists(&*tx, "nonexistent").await;

        assert!(result.is_ok());
        assert!(!result.unwrap());
    }

    // ===================
    // Tests: delete_by_id
    // ===================
    #[tokio::test]
    async fn test_delete_by_id_success() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository()
            .store(&*tx, NewSession::new("sess-1", "data", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().delete_by_id(&*tx, "sess-1").await;
        result.unwrap();

        let loaded = svc.session_repository().load(&*tx, "sess-1").await.unwrap();
        assert!(loaded.is_none());
    }

    #[tokio::test]
    async fn test_delete_by_id_nonexistent_is_ok() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let result = svc.session_repository().delete_by_id(&*tx, "nonexistent").await;

        result.unwrap();
    }

    // ===================
    // Tests: delete_all
    // ===================
    #[tokio::test]
    async fn test_delete_all_success() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository()
            .store(&*tx, NewSession::new("sess-1", "data-1", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();
        svc.session_repository()
            .store(&*tx, NewSession::new("sess-2", "data-2", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().delete_all(&*tx).await;
        result.unwrap();

        let count = svc.session_repository().count(&*tx).await.unwrap();
        assert_eq!(count, 0);
    }

    // ===================
    // Tests: user_id
    // ===================
    fn owned(id: &str, user_id: Option<UserId>) -> NewSession {
        NewSession::new(id, "data", Utc::now() + Duration::hours(1)).unwrap().with_user_id(user_id)
    }

    async fn stored_user_id(tx: &dyn Transaction, id: &str) -> Option<i64> {
        crate::entities::prelude::Sessions::find_by_id(id)
            .one(TransactionImpl::get_db_transaction(tx).unwrap())
            .await
            .unwrap()
            .unwrap()
            .user_id
    }

    #[tokio::test]
    async fn test_delete_by_user_id_deletes_only_that_users_sessions() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        for (id, user_id) in [("mine-1", Some(1)), ("mine-2", Some(1)), ("theirs", Some(2)), ("anonymous", None)] {
            svc.session_repository().store(&*tx, owned(id, user_id)).await.unwrap();
        }

        let mut deleted = svc.session_repository().delete_by_user_id(&*tx, 1).await.unwrap();
        deleted.sort();

        assert_eq!(deleted, vec!["mine-1", "mine-2"]);
        let mut remaining = svc.session_repository().get_ids(&*tx).await.unwrap();
        remaining.sort();
        assert_eq!(remaining, vec!["anonymous", "theirs"]);
    }

    /// Stores Bob's (user 1) three sessions and Alice's (user 2) one.
    async fn store_bob_and_alice_sessions(svc: &RepositoryService, tx: &dyn Transaction) {
        for (id, user_id) in [("bob-1", 1), ("bob-2", 1), ("bob-3", 1), ("alice", 2)] {
            svc.session_repository().store(tx, owned(id, Some(user_id))).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_delete_by_user_id_except_keeps_the_given_session() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        store_bob_and_alice_sessions(&svc, &*tx).await;

        let mut deleted = svc.session_repository().delete_by_user_id_except(&*tx, 1, "bob-2").await.unwrap();
        deleted.sort();

        assert_eq!(deleted, vec!["bob-1", "bob-3"]);
        let mut remaining = svc.session_repository().get_ids(&*tx).await.unwrap();
        remaining.sort();
        assert_eq!(remaining, vec!["alice", "bob-2"]);
    }

    #[tokio::test]
    async fn test_delete_by_user_id_except_keep_id_not_owned_by_the_user_deletes_all_of_theirs() {
        for keep_id in ["alice", "nobody"] {
            let svc = setup().await;
            let tx = svc.repository().begin().await.unwrap();
            store_bob_and_alice_sessions(&svc, &*tx).await;

            let mut deleted = svc.session_repository().delete_by_user_id_except(&*tx, 1, keep_id).await.unwrap();
            deleted.sort();

            assert_eq!(deleted, vec!["bob-1", "bob-2", "bob-3"], "keep_id {keep_id}");
            assert_eq!(svc.session_repository().get_ids(&*tx).await.unwrap(), vec!["alice"], "keep_id {keep_id}");
        }
    }

    #[tokio::test]
    async fn test_store_updates_user_id_including_to_none() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository().store(&*tx, owned("sess-1", None)).await.unwrap();
        assert_eq!(stored_user_id(&*tx, "sess-1").await, None);

        svc.session_repository().store(&*tx, owned("sess-1", Some(1))).await.unwrap();
        assert_eq!(stored_user_id(&*tx, "sess-1").await, Some(1));

        svc.session_repository().store(&*tx, owned("sess-1", None)).await.unwrap();
        assert_eq!(stored_user_id(&*tx, "sess-1").await, None);
    }

    // ===================
    // Tests: unreadable rows
    // ===================

    /// Columns with an SQL value that can't be read from them.
    const UNREADABLE: [(&str, &str); 5] = [
        ("session", "CAST(X'FF' AS TEXT)"),
        ("expires_at", "'not a date'"),
        ("expires_at", "CAST(X'FF' AS TEXT)"),
        // Saving over a readable row keeps this column.
        ("created_at", "'not a date'"),
        ("user_id", "'not a number'"),
    ];

    async fn execute(tx: &dyn Transaction, sql: &str) {
        TransactionImpl::get_db_transaction(tx).unwrap().execute_unprepared(sql).await.unwrap();
    }

    /// Stores a readable session "other" and the session "sess-1", of user 1,
    /// with an unreadable `column`.
    async fn store_unreadable(svc: &RepositoryService, tx: &dyn Transaction, column: &str, value: &str) {
        for id in ["other", "sess-1"] {
            svc.session_repository().store(tx, owned(id, Some(1))).await.unwrap();
        }
        execute(tx, &format!("UPDATE sessions SET {column} = {value} WHERE id = 'sess-1'")).await;
    }

    /// The ERROR lines of this crate, with their fields.
    #[derive(Clone, Default)]
    struct Errors(Arc<Mutex<Vec<String>>>);

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
            write!(self.0, "{field}={value:?} ").unwrap();
        }
    }

    impl Subscriber for Errors {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target().starts_with("mk_") && *metadata.level() == tracing::Level::ERROR
        }

        fn event(&self, event: &Event<'_>) {
            let mut line = Line(String::new());
            event.record(&mut line);
            self.0.lock().unwrap().push(line.0);
        }

        // Spans aren't captured.
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _: &Id, _: &Record<'_>) {}

        fn record_follows_from(&self, _: &Id, _: &Id) {}

        fn enter(&self, _: &Id) {}

        fn exit(&self, _: &Id) {}
    }

    #[tokio::test]
    async fn test_load_unreadable_is_missing_and_logged_without_its_id() {
        for (column, value) in UNREADABLE {
            let svc = setup().await;
            let tx = svc.repository().begin().await.unwrap();
            store_unreadable(&svc, &*tx, column, value).await;
            let errors = Errors::default();
            let _guard = tracing::subscriber::set_default(errors.clone());

            let loaded = svc.session_repository().load(&*tx, "sess-1").await;

            assert!(matches!(loaded, Ok(None)), "{column} = {value}: {loaded:?}");
            let errors = errors.0.lock().unwrap();
            assert_eq!(errors.len(), 1, "{errors:?}");
            assert!(
                errors[0].contains("message=Couldn't read a stored session, so the user has to sign in again "),
                "{errors:?}"
            );
            // The cause names the column.
            assert!(errors[0].contains(&format!("\"{column}\"")), "{errors:?}");
            assert!(!errors[0].contains("sess-1"), "{errors:?}");
        }
    }

    #[tokio::test]
    async fn test_store_replaces_unreadable_completely() {
        for (column, value) in UNREADABLE {
            let svc = setup().await;
            let tx = svc.repository().begin().await.unwrap();
            store_unreadable(&svc, &*tx, column, value).await;
            let start = Utc::now();
            let expires_at = start + Duration::hours(2);
            let session = NewSession::new("sess-1", "new data", expires_at).unwrap().with_user_id(Some(2));

            let stored = svc.session_repository().store(&*tx, session).await.unwrap();

            let loaded = svc.session_repository().load(&*tx, "sess-1").await.unwrap().unwrap();
            for session in [stored, loaded] {
                assert_eq!(session.session, "new data", "{column} = {value}");
                assert_eq!(session.expires_at, expires_at, "{column} = {value}");
                assert!(session.created_at >= start, "{column} = {value}");
            }
            assert_eq!(stored_user_id(&*tx, "sess-1").await, Some(2), "{column} = {value}");
            assert!(svc.session_repository().load(&*tx, "other").await.unwrap().is_some());
            assert_eq!(svc.session_repository().count(&*tx).await.unwrap(), 2);
        }
    }

    #[tokio::test]
    async fn test_delete_by_id_deletes_unreadable() {
        for (column, value) in UNREADABLE {
            let svc = setup().await;
            let tx = svc.repository().begin().await.unwrap();
            store_unreadable(&svc, &*tx, column, value).await;

            svc.session_repository().delete_by_id(&*tx, "sess-1").await.unwrap();

            assert_eq!(svc.session_repository().get_ids(&*tx).await.unwrap(), ["other"], "{column} = {value}");
        }
    }

    #[tokio::test]
    async fn test_missing_table_is_still_an_error() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();
        execute(&*tx, "DROP TABLE sessions").await;
        let repo = svc.session_repository();

        for result in [
            repo.load(&*tx, "sess-1").await.map(|_| ()),
            repo.store(&*tx, owned("sess-1", None)).await.map(|_| ()),
            repo.delete_by_id(&*tx, "sess-1").await,
        ] {
            assert!(
                matches!(&result, Err(Error::RepositoryError(RepositoryError::Database(cause))) if cause.contains("no such table")),
                "{result:?}"
            );
        }
    }

    // ===================
    // Tests: get_ids
    // ===================
    #[tokio::test]
    async fn test_get_ids_empty() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let result = svc.session_repository().get_ids(&*tx).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), [] as [std::string::String; 0]);
    }

    #[tokio::test]
    async fn test_get_ids_returns_all() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository()
            .store(&*tx, NewSession::new("sess-1", "data-1", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();
        svc.session_repository()
            .store(&*tx, NewSession::new("sess-2", "data-2", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().get_ids(&*tx).await;

        assert!(result.is_ok());
        let mut ids = result.unwrap();
        ids.sort();
        assert_eq!(ids, vec!["sess-1", "sess-2"]);
    }

    // ===================
    // Tests: delete_by_expiry
    // ===================
    #[tokio::test]
    async fn test_delete_by_expiry_removes_expired() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Insert an expired session
        svc.session_repository()
            .store(&*tx, NewSession::new("expired", "data", Utc::now() - Duration::hours(1)).unwrap())
            .await
            .unwrap();
        // Insert a valid session
        svc.session_repository()
            .store(&*tx, NewSession::new("valid", "data", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().delete_by_expiry(&*tx).await;

        assert!(result.is_ok());
        let deleted_ids = result.unwrap();
        assert_eq!(deleted_ids, vec!["expired"]);

        // Valid session still exists
        assert!(svc.session_repository().exists(&*tx, "valid").await.unwrap());
        // Expired session is gone
        assert!(!svc.session_repository().exists(&*tx, "expired").await.unwrap());
    }

    #[tokio::test]
    async fn test_delete_by_expiry_empty_table() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let result = svc.session_repository().delete_by_expiry(&*tx).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), [] as [std::string::String; 0]);
    }

    #[tokio::test]
    async fn test_store_preserves_created_at_on_upsert() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        let original = svc
            .session_repository()
            .store(&*tx, NewSession::new("sess-1", "original", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let updated = svc
            .session_repository()
            .store(&*tx, NewSession::new("sess-1", "updated", Utc::now() + Duration::hours(2)).unwrap())
            .await
            .unwrap();

        assert_eq!(updated.session, "updated");
        assert_eq!(
            updated.created_at.timestamp(),
            original.created_at.timestamp(),
            "created_at should not change on upsert"
        );
    }

    #[tokio::test]
    async fn test_delete_by_expiry_removes_stale_anonymous_sessions() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Stale anonymous session (empty data, created > 48h ago) — should be
        // deleted
        svc.session_repository()
            .store(
                &*tx,
                NewSession::new("anon-stale", r#"{"data":{},"longterm":false}"#, Utc::now() + Duration::hours(24)).unwrap(),
            )
            .await
            .unwrap();
        // Backdate created_at to 72h ago via a raw update so it qualifies as
        // stale
        let model: crate::entities::sessions::Model = crate::entities::prelude::Sessions::find_by_id("anon-stale")
            .one(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap()
            .unwrap();
        let mut active = model.into_active_model();
        active.created_at = sea_orm::ActiveValue::Set((Utc::now() - Duration::hours(72)).into());
        active.update(TransactionImpl::get_db_transaction(&*tx).unwrap()).await.unwrap();

        // Recent anonymous session (< 48h old) — should be kept
        svc.session_repository()
            .store(
                &*tx,
                NewSession::new("anon-recent", r#"{"data":{},"longterm":false}"#, Utc::now() + Duration::hours(24)).unwrap(),
            )
            .await
            .unwrap();

        // Logged-in session with old created_at — should be kept (has user
        // data)
        svc.session_repository()
            .store(
                &*tx,
                NewSession::new(
                    "logged-in-old",
                    r#"{"data":{"user_auth_session_id":"123"},"longterm":false}"#,
                    Utc::now() + Duration::hours(24),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let model: crate::entities::sessions::Model = crate::entities::prelude::Sessions::find_by_id("logged-in-old")
            .one(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap()
            .unwrap();
        let mut active = model.into_active_model();
        active.created_at = sea_orm::ActiveValue::Set((Utc::now() - Duration::hours(72)).into());
        active.update(TransactionImpl::get_db_transaction(&*tx).unwrap()).await.unwrap();

        let deleted = svc.session_repository().delete_by_expiry(&*tx).await.unwrap();

        assert_eq!(deleted, vec!["anon-stale"]);
        assert!(svc.session_repository().exists(&*tx, "anon-recent").await.unwrap());
        assert!(svc.session_repository().exists(&*tx, "logged-in-old").await.unwrap());
    }

    #[tokio::test]
    async fn test_delete_by_expiry_removes_both_expired_and_stale_anonymous() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        // Expired session (any data, past expiry)
        svc.session_repository()
            .store(&*tx, NewSession::new("expired", "data", Utc::now() - Duration::hours(1)).unwrap())
            .await
            .unwrap();

        // Stale anonymous session
        svc.session_repository()
            .store(
                &*tx,
                NewSession::new("anon-stale", r#"{"data":{},"longterm":false}"#, Utc::now() + Duration::hours(24)).unwrap(),
            )
            .await
            .unwrap();
        let model: crate::entities::sessions::Model = crate::entities::prelude::Sessions::find_by_id("anon-stale")
            .one(TransactionImpl::get_db_transaction(&*tx).unwrap())
            .await
            .unwrap()
            .unwrap();
        let mut active = model.into_active_model();
        active.created_at = sea_orm::ActiveValue::Set((Utc::now() - Duration::hours(72)).into());
        active.update(TransactionImpl::get_db_transaction(&*tx).unwrap()).await.unwrap();

        // Valid logged-in session — should survive
        svc.session_repository()
            .store(
                &*tx,
                NewSession::new(
                    "valid",
                    r#"{"data":{"user_auth_session_id":"456"},"longterm":false}"#,
                    Utc::now() + Duration::hours(24),
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let mut deleted = svc.session_repository().delete_by_expiry(&*tx).await.unwrap();
        deleted.sort();

        assert_eq!(deleted, vec!["anon-stale", "expired"]);
        assert!(svc.session_repository().exists(&*tx, "valid").await.unwrap());
    }

    #[tokio::test]
    async fn test_delete_by_expiry_none_expired() {
        let svc = setup().await;
        let tx = svc.repository().begin().await.unwrap();

        svc.session_repository()
            .store(&*tx, NewSession::new("valid", "data", Utc::now() + Duration::hours(1)).unwrap())
            .await
            .unwrap();

        let result = svc.session_repository().delete_by_expiry(&*tx).await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), [] as [std::string::String; 0]);
    }
}

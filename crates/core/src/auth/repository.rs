use crate::{
    Error,
    auth::{NewSession, Session},
    repository::Transaction,
    user::UserId,
};

#[async_trait::async_trait]
#[cfg_attr(any(test, feature = "test-support"), mockall::automock)]
pub trait SessionRepository: Send + Sync {
    async fn count(&self, transaction: &dyn Transaction) -> Result<i64, Error>;
    async fn store(&self, transaction: &dyn Transaction, session: NewSession) -> Result<Session, Error>;
    /// Returns the session, or `None` if there is none or its stored values
    /// can't be read. Any other failure is an error.
    async fn load(&self, transaction: &dyn Transaction, id: &str) -> Result<Option<Session>, Error>;
    async fn delete_by_id(&self, transaction: &dyn Transaction, id: &str) -> Result<(), Error>;
    async fn exists(&self, transaction: &dyn Transaction, id: &str) -> Result<bool, Error>;
    async fn delete_by_expiry(&self, transaction: &dyn Transaction) -> Result<Vec<String>, Error>;
    /// Deletes all sessions owned by a user and returns their ids.
    async fn delete_by_user_id(&self, transaction: &dyn Transaction, user_id: UserId) -> Result<Vec<String>, Error>;
    /// Deletes the user's sessions other than `keep_id` and returns the deleted
    /// ids.
    async fn delete_by_user_id_except(&self, transaction: &dyn Transaction, user_id: UserId, keep_id: &str) -> Result<Vec<String>, Error>;
    async fn delete_all(&self, transaction: &dyn Transaction) -> Result<(), Error>;
    async fn get_ids(&self, transaction: &dyn Transaction) -> Result<Vec<String>, Error>;
}

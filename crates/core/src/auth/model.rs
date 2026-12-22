use chrono::{DateTime, Utc};
use derive_builder::Builder;

use crate::{Error, user::UserId};

#[derive(Debug, Clone, Builder)]
pub struct Session {
    pub id: String,
    pub session: String,
    pub expires_at: DateTime<Utc>,
    #[builder(default = "Utc::now()")]
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewSession {
    pub id: String,
    pub session: String,
    pub expires_at: DateTime<Utc>,
    /// The signed-in user who owns this session; `None` when anonymous.
    pub user_id: Option<UserId>,
}

impl NewSession {
    pub fn new(id: impl Into<String>, session: impl Into<String>, expires_at: DateTime<Utc>) -> Result<Self, Error> {
        Ok(Self {
            id: id.into(),
            session: session.into(),
            expires_at,
            user_id: None,
        })
    }

    /// Sets the owner of this session.
    #[must_use]
    pub fn with_user_id(mut self, user_id: Option<UserId>) -> Self {
        self.user_id = user_id;
        self
    }
}

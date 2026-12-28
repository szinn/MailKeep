use chrono::{DateTime, Utc};
use derive_builder::Builder;

use crate::{
    Error,
    user::{User, UserId},
};

#[derive(Debug, Clone, Builder)]
pub struct Session {
    pub id: String,
    pub session: String,
    pub expires_at: DateTime<Utc>,
    #[builder(default = "Utc::now()")]
    pub created_at: DateTime<Utc>,
}

impl Session {
    /// Returns whether the session no longer counts at `now`.
    pub(crate) fn is_expired_at(&self, now: DateTime<Utc>) -> bool {
        self.expires_at <= now
    }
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

/// Result of resolving an OIDC login against MailKeep users.
#[derive(Debug, Clone)]
pub enum OidcLoginOutcome {
    /// Matched by `(iss, sub)`.
    LoggedIn(User),
    /// Matched by email; the identity was stored now.
    Linked(User),
    /// No `(iss, sub)` match and no email match.
    NoSuchUser,
    /// No `(iss, sub)` match and no usable email.
    MissingEmail,
    /// Email matched a user linked to another identity (including a lost race).
    AlreadyLinked(User),
}

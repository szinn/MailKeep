use std::collections::HashSet;

use axum_session_auth::Authentication;
use mk_core::user::UserId;
use serde::{Deserialize, Serialize};

use crate::server::BackendSessionPool;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct AuthUser {
    id: UserId,
    anonymous: bool,
    pub username: String,
    pub permissions: HashSet<String>,
}

impl Default for AuthUser {
    fn default() -> Self {
        Self {
            id: 0,
            anonymous: true,
            username: String::new(),
            permissions: HashSet::new(),
        }
    }
}

#[async_trait::async_trait]
impl Authentication<Self, UserId, BackendSessionPool> for AuthUser {
    async fn load_user(userid: UserId, pool: Option<&BackendSessionPool>) -> Result<Self, anyhow::Error> {
        let Some(pool) = pool else {
            return Ok(Self::default());
        };
        // The library discards this error and carries on without a user.
        let user = pool.core_services.user_service.find_by_id(userid).await.inspect_err(|e| {
            tracing::warn!(error = %e, user_id = userid, "User lookup failed, so the request is treated as signed out");
        })?;
        match user {
            Some(user) => Ok(Self {
                id: userid,
                anonymous: false,
                username: user.username,
                permissions: user.capabilities.iter().map(|c| c.as_str().to_owned()).collect(),
            }),
            None => Ok(Self::default()),
        }
    }

    fn is_authenticated(&self) -> bool {
        !self.anonymous
    }

    fn is_active(&self) -> bool {
        !self.anonymous
    }

    fn is_anonymous(&self) -> bool {
        self.anonymous
    }
}

impl AuthUser {
    pub(crate) fn id(&self) -> UserId {
        self.id
    }
}

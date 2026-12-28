use std::{fmt::Debug, sync::Arc};

use axum_session::{DatabaseError, DatabasePool, SessionConfig, SessionError, SessionStore};
use axum_session_auth::{AuthConfig, HasPermission};
use chrono::DateTime;
use mk_core::{
    CoreServices, Error,
    auth::NewSession,
    types::Capability,
    user::{User, UserId},
};
use time::Duration;

use crate::server::AuthUser;

/// How long a session lasts without being used.
///
/// This must stay longer than the library keeps an unused session in memory (60
/// minutes, `with_memory_lifetime`). Otherwise it accepts and renews an expired
/// session that is still in memory, without loading it from the database.
const SESSION_LIFETIME: Duration = Duration::days(7);

/// Session data key holding the signed-in user's id. `auth_config` sets it,
/// and `session_user_id` reads it back.
const USER_ID_SESSION_KEY: &str = "user_auth_session_id";

#[derive(Clone)]
pub(crate) struct BackendSessionPool {
    pub(crate) core_services: Arc<CoreServices>,
}

impl BackendSessionPool {
    pub(crate) fn new(core_services: Arc<CoreServices>) -> Self {
        Self { core_services }
    }
}

impl Debug for BackendSessionPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackendSessionPool").finish()
    }
}

/// Returns whether browsers may send the session cookie only over HTTPS, which
/// is the case when `base_url` is an HTTPS address.
pub(crate) fn is_cookie_https_only(base_url: &str) -> bool {
    base_url
        .trim()
        .split_once("://")
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("https"))
}

/// Configuration for the session layer of a server whose public address is
/// `base_url`.
fn session_config(base_url: &str) -> SessionConfig {
    // Don't add `with_prefix_with_host`: axum_session 0.23.1 then writes the
    // cookie under one name and reads it under another, so no sign-in sticks.
    SessionConfig::default()
        .with_lifetime(SESSION_LIFETIME)
        .with_secure(is_cookie_https_only(base_url))
}

/// Creates the session store of a server whose public address is `base_url`,
/// and deletes expired sessions.
///
/// The library first does that 6 hours after the start, so a server that is
/// restarted more often would never do it.
pub(crate) async fn start_session_store(pool: BackendSessionPool, base_url: &str) -> Result<SessionStore<BackendSessionPool>, SessionError> {
    let store = SessionStore::new(Some(pool), session_config(base_url)).await?;
    // A failure has already been logged, and mustn't stop the start.
    let _ = store.cleanup().await;
    Ok(store)
}

/// Configuration for the authentication layer.
pub(crate) fn auth_config() -> AuthConfig<UserId> {
    // The library's user cache is off so that role changes and deletions apply
    // on the next request. It keeps a user for 6 hours, renewed by every
    // request, and also remembers a failed `load_user` as "no user".
    AuthConfig::default().with_session_id(USER_ID_SESSION_KEY).set_cache(false)
}

/// Returns the id of the user signed in to a serialized `axum_session`
/// session, or `None` if it is anonymous or unreadable.
fn session_user_id(session: &str) -> Option<UserId> {
    let session: serde_json::Value = serde_json::from_str(session).ok()?;
    // Each value under `data` is itself a JSON-encoded string.
    let user_id = session.get("data")?.get(USER_ID_SESSION_KEY)?.as_str()?;
    serde_json::from_str(user_id).ok().filter(|id| *id != 0)
}

/// Clears a user's SSO link and ends all of their sessions.
///
/// Fails, changing nothing, if `actor` may not edit the user. The audit log is
/// written as soon as the link is cleared, even if ending the sessions then
/// fails.
pub(crate) async fn clear_sso_and_end_sessions(
    core_services: &CoreServices,
    session_store: &SessionStore<BackendSessionPool>,
    actor: &AuthUser,
    user: &User,
) -> Result<(), Error> {
    let first_ids = core_services.user_service.clear_oidc_identity(actor.id(), user.id).await?;
    tracing::info!(actor = %actor.username, target = %user.username, user_id = user.id, "Cleared SSO link");
    end_remaining_sessions(core_services, session_store, user.id, &first_ids, None).await
}

/// Deletes a user and ends all of their sessions.
///
/// Fails, changing nothing, if `actor` may not delete the user. Once the user
/// is deleted this succeeds even if ending the sessions then fails: users are
/// looked up on every request, so a leftover session is anonymous.
pub(crate) async fn delete_user_and_end_sessions(
    core_services: &CoreServices,
    session_store: &SessionStore<BackendSessionPool>,
    actor: &AuthUser,
    user: &User,
) -> Result<(), Error> {
    let first_ids = core_services.user_service.delete_user(actor.id(), user.id).await?;
    tracing::info!(actor = %actor.username, target = %user.username, user_id = user.id, "Deleted user");
    // A failure has already been logged.
    let _ = end_remaining_sessions(core_services, session_store, user.id, &first_ids, None).await;
    Ok(())
}

/// Saves a user whose password has changed and ends their sessions: all of
/// them, or all but `keep_session`.
///
/// `user` already carries the new password hash. `actor` is the username
/// recorded in the audit log, which is written as soon as the password is
/// changed, even if ending the sessions then fails.
///
/// `keep_session` is the current session of a user changing their own
/// password. This then succeeds once the password is changed, because trying
/// again with the old password can't work. Without it, as when an admin sets
/// the password, a failure to finish ending the sessions is returned so that
/// the admin can save again.
///
/// The kept session still has its old ID, so the caller must renew it once
/// this returns `Ok`, or a copy of its cookie stays signed in.
pub(crate) async fn change_password_and_end_sessions(
    core_services: &CoreServices,
    session_store: &SessionStore<BackendSessionPool>,
    actor: &str,
    user: User,
    keep_session: Option<&str>,
) -> Result<(), Error> {
    let user_id = user.id;
    let target = user.username.clone();
    let first_ids = core_services.user_service.update_user_and_delete_sessions(user, keep_session).await?;
    tracing::info!(actor = %actor, target = %target, user_id, "Changed password");
    let ended = end_remaining_sessions(core_services, session_store, user_id, &first_ids, keep_session).await;
    // A failure has already been logged.
    if keep_session.is_some() { Ok(()) } else { ended }
}

/// Finishes ending a user's sessions, apart from `keep_session`, after a first
/// pass has deleted the rows of `first_ids`.
///
/// `axum_session` keeps live sessions in memory and writes them back to the
/// database, so each deleted session is also evicted from `session_store`.
/// The second pass catches a request that was loading or saving a session
/// during the first.
///
/// One race remains: a login or request that reads its state before the first
/// pass and saves it after the second can leave a live session. The library
/// has no hook to prevent this.
///
/// Renewing `keep_session` afterwards has the same race: a request that loads
/// or saves the old ID while the session moves to the new one can leave the old
/// ID signed in, or can be the one that is given the new ID. More often, a
/// request that overlaps the renewal only answers with the old cookie. If that
/// reaches the browser last, the user has to sign in again.
async fn end_remaining_sessions(
    core_services: &CoreServices,
    session_store: &SessionStore<BackendSessionPool>,
    user_id: UserId,
    first_ids: &[String],
    keep_session: Option<&str>,
) -> Result<(), Error> {
    evict_sessions(session_store, first_ids);

    let second_pass = match keep_session {
        Some(keep_id) => core_services.auth_service.delete_by_user_id_except(user_id, keep_id).await,
        None => core_services.auth_service.delete_by_user_id(user_id).await,
    };
    // A session loaded just before the first delete can be back in memory
    // without a row, so the first ids are evicted again whatever the result.
    evict_sessions(session_store, first_ids);
    let second_ids = second_pass.inspect_err(|e| {
        tracing::error!(error = %e, user_id, "The second pass of ending a user's sessions failed");
    })?;
    evict_sessions(session_store, &second_ids);
    Ok(())
}

/// Removes sessions from the session layer's memory.
///
/// Evicting a session that is in use makes `axum_session` log "Session data
/// unexpectedly missing" at WARN. That is expected.
fn evict_sessions(session_store: &SessionStore<BackendSessionPool>, session_ids: &[String]) {
    for id in session_ids {
        // The only error is that the session isn't in memory.
        let _ = session_store.force_memory_remove_session(id.clone());
    }
}

pub(crate) type AuthSession = axum_session_auth::AuthSession<AuthUser, UserId, BackendSessionPool, BackendSessionPool>;

#[async_trait::async_trait]
impl DatabasePool for BackendSessionPool {
    async fn initiate(&self, _table_name: &str) -> Result<(), DatabaseError> {
        Ok(())
    }

    async fn count(&self, _table_name: &str) -> Result<i64, DatabaseError> {
        self.core_services
            .auth_service
            .count()
            .await
            .map_err(|e| DatabaseError::GenericSelectError(e.to_string()))
    }

    async fn store(&self, id: &str, session: &str, expires: i64, _table_name: &str) -> Result<(), DatabaseError> {
        let expires_at = DateTime::from_timestamp(expires, 0).ok_or_else(|| DatabaseError::GenericInsertError(format!("invalid timestamp: {expires}")))?;
        let new_session = NewSession::new(id, session, expires_at)
            .map_err(|e| DatabaseError::GenericInsertError(e.to_string()))?
            .with_user_id(session_user_id(session));
        self.core_services
            .auth_service
            .store(new_session)
            .await
            .map(|_| ())
            .map_err(|e| DatabaseError::GenericInsertError(e.to_string()))
    }

    async fn load(&self, id: &str, _table_name: &str) -> Result<Option<String>, DatabaseError> {
        self.core_services
            .auth_service
            .load(id)
            .await
            .map(|opt| opt.map(|s| s.session))
            // The library drops this error and starts an empty session instead.
            .inspect_err(|e| tracing::error!(error = %e, "Couldn't load a session, so the user may be signed out"))
            .map_err(|e| DatabaseError::GenericSelectError(e.to_string()))
    }

    async fn delete_one_by_id(&self, id: &str, _table_name: &str) -> Result<(), DatabaseError> {
        self.core_services
            .auth_service
            .delete_by_id(id)
            .await
            .map_err(|e| DatabaseError::GenericDeleteError(e.to_string()))
    }

    async fn exists(&self, id: &str, _table_name: &str) -> Result<bool, DatabaseError> {
        self.core_services
            .auth_service
            .exists(id)
            .await
            .map_err(|e| DatabaseError::GenericSelectError(e.to_string()))
    }

    async fn delete_by_expiry(&self, _table_name: &str) -> Result<Vec<String>, DatabaseError> {
        // An error would end the library's cleanup loop, for its memory too,
        // until the next restart. The list can be empty instead, because the
        // library only uses it with its `key-store` feature, which is off.
        Ok(self.core_services.auth_service.delete_by_expiry().await.unwrap_or_else(|e| {
            tracing::error!(error = %e, "Couldn't delete expired sessions, will try again later");
            Vec::new()
        }))
    }

    async fn delete_all(&self, _table_name: &str) -> Result<(), DatabaseError> {
        self.core_services
            .auth_service
            .delete_all()
            .await
            .map_err(|e| DatabaseError::GenericDeleteError(e.to_string()))
    }

    async fn get_ids(&self, _table_name: &str) -> Result<Vec<String>, DatabaseError> {
        self.core_services
            .auth_service
            .get_ids()
            .await
            .map_err(|e| DatabaseError::GenericSelectError(e.to_string()))
    }

    fn auto_handles_expiry(&self) -> bool {
        false
    }
}

#[async_trait::async_trait]
impl HasPermission<BackendSessionPool> for AuthUser {
    #[allow(clippy::ref_option_ref, reason = "signature required by axum_session_auth::HasPermission trait")]
    async fn has(&self, perm: &str, _pool: &Option<&BackendSessionPool>) -> bool {
        self.permissions.contains(Capability::SuperAdmin.as_str())
            || self.permissions.contains(perm)
            || (perm != Capability::SuperAdmin.as_str() && self.permissions.contains(Capability::Admin.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{HashMap, HashSet},
        fmt::Write,
        sync::{LazyLock, Mutex},
    };

    use axum::{
        Router,
        body::Body,
        extract::{Extension, Path},
        http::{HeaderMap, Method, Request, StatusCode, header},
        response::Response,
        routing::get,
    };
    use axum_session::SessionLayer;
    use axum_session_auth::{AuthSessionLayer, Authentication};
    use dioxus::server::{DioxusRouterExt, FullstackState};
    use futures::future::BoxFuture;
    use mk_core::{
        RepositoryError,
        account::repository::MockAccountRepository,
        auth::{Session, repository::MockSessionRepository},
        create_services,
        repository::testing::default_repository_service_builder,
        test_support::default_external_services_builder,
        user::{UserToken, repository::user::MockUserRepository},
    };
    use tokio::{sync::Notify, task::JoinHandle};
    use tower::{ServiceBuilder, ServiceExt};
    use tracing::{
        Event, Metadata, Subscriber,
        field::{Field, Visit},
        span::{Attributes, Id, Record},
    };

    use super::*;
    use crate::FrontendConfig;

    // ─── session_user_id ─────────────────────────────────────────────────────

    #[test]
    fn session_user_id_reads_signed_in_user() {
        assert_eq!(session_user_id(r#"{"data":{"user_auth_session_id":"123"},"longterm":false}"#), Some(123));
    }

    #[test]
    fn session_user_id_is_none_without_a_usable_id() {
        for session in [
            r#"{"data":{},"longterm":false}"#,
            r#"{"data":{"user_auth_session_id":"0"},"longterm":false}"#,
            r#"{"data":{"other":"123"},"longterm":false}"#,
            r#"{"data":{"user_auth_session_id":"abc"},"longterm":false}"#,
            r#"{"data":{"user_auth_session_id":123},"longterm":false}"#,
            r#"{"longterm":false}"#,
            "not json",
            "",
        ] {
            assert_eq!(session_user_id(session), None, "{session}");
        }
    }

    // ─── clear_sso_and_end_sessions ──────────────────────────────────────────
    // These run through the real session layers, because the layer's in-memory
    // copy of a session is what keeps a user signed in after its row is gone.

    const ALICE: UserId = 1;
    const BOB: UserId = 2;
    const CAROL: UserId = 3;
    const DAVE: UserId = 4;

    /// Everyone's starting password.
    const PASSWORD: &str = "old password";
    const NEW_PASSWORD: &str = "new password";
    const OTHER_PASSWORD: &str = "other password";

    /// Hashed once, because hashing is slow by design.
    static PASSWORD_HASH: LazyLock<String> = LazyLock::new(|| User::encrypt_password(PASSWORD).unwrap());

    /// In-memory users and sessions tables, with hooks for pausing at the
    /// points where a concurrent request can race with ending sessions.
    #[derive(Default)]
    struct FakeDb {
        rows: Mutex<HashMap<String, NewSession>>,
        /// Runs once, after the next `load` has read its row.
        after_load: Mutex<Option<BoxFuture<'static, ()>>>,
        /// Saved once, straight after the first delete of a user's sessions.
        late_save: Mutex<Option<NewSession>>,
        /// Runs once, before the second delete of a user's sessions.
        before_second_delete: Mutex<Option<BoxFuture<'static, ()>>>,
        /// Makes the second delete of a user's sessions fail.
        fail_second_delete: Mutex<bool>,
        /// Counts the deletes of a user's sessions.
        deletes: Mutex<usize>,
        /// Users whose SSO link was cleared.
        cleared_links: Mutex<Vec<UserId>>,
        /// Users that have changed since the start.
        changed_users: Mutex<HashMap<UserId, User>>,
        removed_users: Mutex<HashSet<UserId>>,
        /// Makes this user an Admin just before the next save of any user.
        promote_before_save: Mutex<Option<UserId>>,
        /// Makes the next user lookup fail.
        fail_next_lookup: Mutex<bool>,
        /// Makes saving and deleting a session fail, as when another program
        /// keeps the database locked.
        fail_session_writes: Mutex<bool>,
        /// Makes loading a session fail in the same way.
        fail_session_loads: Mutex<bool>,
    }

    impl FakeDb {
        /// Alice and Dave start as Admins, Bob as an ordinary user and Carol as
        /// a Super Admin.
        fn user(&self, id: UserId) -> Option<User> {
            if self.removed_users.lock().unwrap().contains(&id) {
                return None;
            }
            if let Some(user) = self.changed_users.lock().unwrap().get(&id) {
                return Some(user.clone());
            }
            let (name, capabilities) = match id {
                ALICE => ("alice", HashSet::from([Capability::Admin])),
                BOB => ("bob", HashSet::new()),
                CAROL => ("carol", HashSet::from([Capability::SuperAdmin])),
                DAVE => ("dave", HashSet::from([Capability::Admin])),
                _ => panic!("unexpected user id {id}"),
            };
            Some(User::fake(id, name, PASSWORD_HASH.as_str(), format!("{name}@example.com"), capabilities))
        }

        fn user_by_name(&self, username: &str) -> Option<User> {
            [ALICE, BOB, CAROL, DAVE]
                .into_iter()
                .filter_map(|id| self.user(id))
                .find(|user| user.username.eq_ignore_ascii_case(username))
        }

        /// Changes a user directly, as test setup.
        fn edit_user(&self, id: UserId, edit: impl FnOnce(&mut User)) {
            let mut user = self.user(id).unwrap();
            edit(&mut user);
            self.changed_users.lock().unwrap().insert(id, user);
        }

        /// Saves a user as the real repository does, rejecting a stale version.
        fn update_user(&self, user: User) -> Result<User, Error> {
            let promoted = self.promote_before_save.lock().unwrap().take();
            if let Some(id) = promoted {
                self.edit_user(id, |user| {
                    user.capabilities = HashSet::from([Capability::Admin]);
                    user.version += 1;
                });
            }
            let stored = self.user(user.id).ok_or(Error::RepositoryError(RepositoryError::NotFound))?;
            if stored.version != user.version {
                return Err(Error::RepositoryError(RepositoryError::Conflict));
            }
            let user = User {
                version: user.version + 1,
                ..user
            };
            self.changed_users.lock().unwrap().insert(user.id, user.clone());
            Ok(user)
        }

        /// Makes all sessions expire yesterday.
        fn expire_sessions(&self) {
            for row in self.rows.lock().unwrap().values_mut() {
                row.expires_at = chrono::Utc::now() - chrono::Duration::days(1);
            }
        }

        fn delete_expired_sessions(&self) -> Vec<String> {
            let now = chrono::Utc::now();
            let mut rows = self.rows.lock().unwrap();
            let ids: Vec<_> = rows.values().filter(|s| s.expires_at < now).map(|s| s.id.clone()).collect();
            rows.retain(|id, _| !ids.contains(id));
            ids
        }

        /// Fails if session writes are set to fail.
        fn check_session_write(&self) -> Result<(), Error> {
            if *self.fail_session_writes.lock().unwrap() {
                return Err(Error::RepositoryError(RepositoryError::Busy("database is locked".into())));
            }
            Ok(())
        }

        fn session_ids(&self, user_id: UserId) -> Vec<String> {
            let rows = self.rows.lock().unwrap();
            rows.values().filter(|s| s.user_id == Some(user_id)).map(|s| s.id.clone()).collect()
        }

        fn store(&self, session: NewSession) -> Session {
            self.rows.lock().unwrap().insert(session.id.clone(), session.clone());
            to_session(session)
        }

        async fn load(&self, id: String) -> Result<Option<Session>, Error> {
            if *self.fail_session_loads.lock().unwrap() {
                return Err(Error::RepositoryError(RepositoryError::Busy("database is locked".into())));
            }
            let row = self.rows.lock().unwrap().get(&id).cloned();
            let hook = self.after_load.lock().unwrap().take();
            if let Some(hook) = hook {
                hook.await;
            }
            Ok(row.map(to_session))
        }

        /// Deletes a user's sessions, apart from `keep_id`.
        async fn delete_user_sessions(&self, user_id: UserId, keep_id: Option<String>) -> Result<Vec<String>, Error> {
            let is_second = {
                let mut deletes = self.deletes.lock().unwrap();
                *deletes += 1;
                *deletes == 2
            };
            if is_second {
                let hook = self.before_second_delete.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook.await;
                }
                if *self.fail_second_delete.lock().unwrap() {
                    return Err(Error::RepositoryError(RepositoryError::Database("second delete failed".into())));
                }
            }
            let mut ids = self.session_ids(user_id);
            ids.retain(|id| Some(id) != keep_id.as_ref());
            self.rows.lock().unwrap().retain(|id, _| !ids.contains(id));
            if let Some(session) = self.late_save.lock().unwrap().take() {
                self.store(session);
            }
            Ok(ids)
        }
    }

    fn to_session(session: NewSession) -> Session {
        Session {
            id: session.id,
            session: session.session,
            expires_at: session.expires_at,
            created_at: chrono::Utc::now(),
        }
    }

    fn session_repository(db: &Arc<FakeDb>) -> MockSessionRepository {
        let mut repo = MockSessionRepository::new();
        let fake = db.clone();
        repo.expect_exists().returning(move |_, id| {
            let exists = fake.rows.lock().unwrap().contains_key(id);
            Box::pin(async move { Ok(exists) })
        });
        let fake = db.clone();
        repo.expect_store().returning(move |_, session| {
            let stored = fake.check_session_write().map(|()| fake.store(session));
            Box::pin(async move { stored })
        });
        let fake = db.clone();
        repo.expect_load().returning(move |_, id| {
            let (fake, id) = (fake.clone(), id.to_owned());
            Box::pin(async move { fake.load(id).await })
        });
        let fake = db.clone();
        repo.expect_delete_by_id().returning(move |_, id| {
            let deleted = fake.check_session_write().map(|()| {
                fake.rows.lock().unwrap().remove(id);
            });
            Box::pin(async move { deleted })
        });
        let fake = db.clone();
        repo.expect_delete_by_expiry().returning(move |_| {
            let deleted = fake.check_session_write().map(|()| fake.delete_expired_sessions());
            Box::pin(async move { deleted })
        });
        let fake = db.clone();
        repo.expect_delete_by_user_id().returning(move |_, user_id| {
            let fake = fake.clone();
            Box::pin(async move { fake.delete_user_sessions(user_id, None).await })
        });
        let fake = db.clone();
        repo.expect_delete_by_user_id_except().returning(move |_, user_id, keep_id| {
            let (fake, keep_id) = (fake.clone(), keep_id.to_owned());
            Box::pin(async move { fake.delete_user_sessions(user_id, Some(keep_id)).await })
        });
        repo
    }

    fn user_repository(db: &Arc<FakeDb>) -> MockUserRepository {
        let mut repo = MockUserRepository::new();
        let fake = db.clone();
        repo.expect_find_by_id().returning(move |_, id| {
            let result = if std::mem::take(&mut *fake.fail_next_lookup.lock().unwrap()) {
                Err(Error::RepositoryError(RepositoryError::Database("user lookup failed".into())))
            } else {
                Ok(fake.user(id))
            };
            Box::pin(async move { result })
        });
        let fake = db.clone();
        repo.expect_find_by_username().returning(move |_, username| {
            let user = fake.user_by_name(username);
            Box::pin(async move { Ok(user) })
        });
        let fake = db.clone();
        repo.expect_list_users().returning(move |_, _, _| {
            let users = [ALICE, BOB, CAROL, DAVE].into_iter().filter_map(|id| fake.user(id)).collect();
            Box::pin(async move { Ok(users) })
        });
        let fake = db.clone();
        repo.expect_update_user().returning(move |_, user| {
            let result = fake.update_user(user);
            Box::pin(async move { result })
        });
        let fake = db.clone();
        repo.expect_clear_oidc_identity().returning(move |_, id| {
            fake.cleared_links.lock().unwrap().push(id);
            Box::pin(async { Ok(()) })
        });
        let fake = db.clone();
        repo.expect_delete_user().returning(move |_, user| {
            fake.removed_users.lock().unwrap().insert(user.id);
            Box::pin(async move { Ok(user) })
        });
        repo
    }

    /// The session pool of a server over `db`.
    fn session_pool(db: &Arc<FakeDb>) -> BackendSessionPool {
        let repository_service = default_repository_service_builder()
            .session_repository(Arc::new(session_repository(db)))
            .user_repository(Arc::new(user_repository(db)))
            .account_repository(Arc::new(account_repository()))
            .build()
            .unwrap();
        let external = default_external_services_builder()
            .repository_service(Arc::new(repository_service))
            .build()
            .unwrap();
        BackendSessionPool::new(create_services(external).unwrap())
    }

    /// No user has any accounts.
    fn account_repository() -> MockAccountRepository {
        let mut repo = MockAccountRepository::new();
        repo.expect_list_for_user().returning(|_, _| Box::pin(async { Ok(vec![]) }));
        repo
    }

    /// Lets a test hold a request open at a chosen point.
    #[derive(Default)]
    struct Hold {
        entered: Notify,
        release: Notify,
    }

    struct TestApp {
        router: Router,
        hold: Arc<Hold>,
    }

    impl TestApp {
        /// Starts a server over `db` with the default `base_url`, and with
        /// nothing in the session layer's memory yet.
        async fn start(db: &Arc<FakeDb>) -> Self {
            Self::start_at(db, &FrontendConfig::default().base_url).await
        }

        /// Like `start`, with a chosen `base_url`.
        async fn start_at(db: &Arc<FakeDb>, base_url: &str) -> Self {
            let pool = session_pool(db);
            let store = start_session_store(pool.clone(), base_url).await.unwrap();
            let hold = Arc::new(Hold::default());

            let router = Router::new()
                .route("/login/{id}", get(login))
                .route("/whoami", get(whoami))
                .route("/hold", get(hold_open))
                .route("/save", get(save))
                .merge(Router::new().register_server_functions().with_state(FullstackState::headless()))
                .layer(Extension(pool.core_services.clone()))
                .layer(Extension(hold.clone()))
                .layer(
                    ServiceBuilder::new()
                        .layer(SessionLayer::new(store))
                        .layer(AuthSessionLayer::<AuthUser, UserId, BackendSessionPool, BackendSessionPool>::new(Some(pool)).with_config(auth_config())),
                );
            Self { router, hold }
        }

        /// Sends a request and returns the session cookie and body it answers
        /// with.
        async fn send(&self, path: &str, cookie: Option<&str>) -> (String, String) {
            send(self.router.clone(), path.to_owned(), cookie.map(ToOwned::to_owned)).await
        }

        /// Signs in from a new browser and returns its session cookie.
        async fn sign_in(&self, user_id: UserId) -> String {
            self.send(&format!("/login/{user_id}"), None).await.0
        }

        async fn whoami(&self, cookie: &str) -> String {
            self.send("/whoami", Some(cookie)).await.1
        }

        /// Calls a server function and returns its status and body.
        async fn call(&self, path: &str, cookie: &str, args: serde_json::Value) -> (StatusCode, String) {
            let (status, body, _) = self.call_from(path, Some(cookie), args).await;
            (status, body)
        }

        /// Calls a server function, from a new browser if there is no cookie,
        /// and returns its status, body and session cookie.
        async fn call_from(&self, path: &str, cookie: Option<&str>, args: serde_json::Value) -> (StatusCode, String, String) {
            let response = self.request(Method::POST, path, cookie, args).await;
            let status = response.status();
            let cookie = session_cookie(response.headers());
            (status, body_text(response.into_body()).await, cookie)
        }

        /// Sends a request with a JSON body, from a new browser if there is no
        /// cookie.
        async fn request(&self, method: Method, path: &str, cookie: Option<&str>, args: serde_json::Value) -> Response {
            let mut request = Request::builder().method(method).uri(path).header(header::CONTENT_TYPE, "application/json");
            if let Some(cookie) = cookie {
                request = request.header(header::COOKIE, cookie);
            }
            self.router.clone().oneshot(request.body(Body::from(args.to_string())).unwrap()).await.unwrap()
        }

        /// Calls `perform_login` from a new browser and returns its status,
        /// body and session cookie.
        async fn try_login(&self, username: &str, password: &str) -> (StatusCode, String, String) {
            let args = serde_json::json!({ "username": username, "password": password });
            self.call_from("/api/v1/auth/login", None, args).await
        }

        /// Calls `change_initial_password` and returns its status, body and
        /// session cookie.
        async fn try_forced_change(&self, cookie: Option<&str>, username: &str, current: &str, new: &str) -> (StatusCode, String, String) {
            let args = serde_json::json!({ "username": username, "current_password": current, "new_password": new });
            self.call_from("/api/v1/auth/change_initial_password", cookie, args).await
        }

        /// Calls `admin_clear_user_sso` and returns its status and body.
        async fn try_clear(&self, cookie: &str, user_id: UserId) -> (StatusCode, String) {
            let args = serde_json::json!({ "token": UserToken::new(user_id).to_string() });
            self.call("/api/v1/admin/users/clear-sso", cookie, args).await
        }

        /// Calls `admin_delete_user` and returns its status and body.
        async fn try_delete(&self, cookie: &str, user_id: UserId) -> (StatusCode, String) {
            self.try_delete_token(cookie, &UserToken::new(user_id).to_string()).await
        }

        async fn try_delete_token(&self, cookie: &str, token: &str) -> (StatusCode, String) {
            let args = serde_json::json!({ "token": token });
            self.call("/api/v1/admin/users/delete", cookie, args).await
        }

        /// Calls `admin_update_user` with the given role and returns its
        /// status, body and session cookie.
        async fn try_admin_update(&self, cookie: &str, token: &str, role: &[&str], password: Option<&str>) -> (StatusCode, String, String) {
            let args = serde_json::json!({
                "token": token,
                "full_name": "New Name",
                "email": "new@example.com",
                "password": password,
                "capabilities": role,
            });
            self.call_from("/api/v1/admin/users/update", Some(cookie), args).await
        }

        /// Sets Bob's password as an admin and returns the status and body.
        async fn try_reset_bob(&self, cookie: &str) -> (StatusCode, String) {
            let (status, body, _) = self.try_admin_update(cookie, &UserToken::new(BOB).to_string(), &[], Some(NEW_PASSWORD)).await;
            (status, body)
        }

        /// Calls the profile page's `change_password` and returns its status,
        /// body and session cookie.
        async fn try_change_password(&self, cookie: &str, current: &str) -> (StatusCode, String, String) {
            let args = serde_json::json!({ "current": current, "new_password": NEW_PASSWORD });
            self.call_from("/api/v1/profile/change-password", Some(cookie), args).await
        }

        /// Sends a request that writes its session row, from memory if the
        /// session is still there. An evicted session comes back as a new,
        /// anonymous one, which `FakeDb::session_ids` doesn't count.
        async fn save(&self, cookie: &str) {
            self.send("/save", Some(cookie)).await;
        }

        /// Calls `list_users_admin` and returns its status and body.
        async fn list_users(&self, cookie: &str) -> (StatusCode, String) {
            self.call("/api/v1/admin/users/list", cookie, serde_json::json!({})).await
        }

        async fn clear(&self, cookie: &str, user_id: UserId) {
            let (status, body) = self.try_clear(cookie, user_id).await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
    }

    async fn send(router: Router, path: String, cookie: Option<String>) -> (String, String) {
        let mut request = Request::get(&path);
        if let Some(cookie) = cookie {
            request = request.header(header::COOKIE, cookie);
        }
        let response = router.oneshot(request.body(Body::empty()).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");

        let cookie = session_cookie(response.headers());
        (cookie, body_text(response.into_body()).await)
    }

    /// Returns the session cookie set by a response.
    fn session_cookie(headers: &HeaderMap) -> String {
        headers
            .get_all(header::SET_COOKIE)
            .iter()
            .filter_map(|value| value.to_str().unwrap().split(';').next())
            .find(|value| value.starts_with("session="))
            .expect("session cookie")
            .to_owned()
    }

    async fn body_text(body: Body) -> String {
        let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    async fn login(auth_session: AuthSession, Path(user_id): Path<UserId>) {
        auth_session.login_user(user_id);
    }

    async fn whoami(auth_session: AuthSession) -> String {
        auth_session
            .current_user
            .filter(Authentication::is_authenticated)
            .map_or_else(|| "anonymous".to_owned(), |user| user.username)
    }

    async fn hold_open(Extension(hold): Extension<Arc<Hold>>) {
        hold.entered.notify_one();
        hold.release.notified().await;
    }

    async fn save(auth_session: AuthSession) {
        auth_session.session.update();
    }

    /// Returns both strings that parse to a user's token.
    fn token_spellings(user_id: UserId) -> [String; 2] {
        let token = UserToken::new(user_id).to_string();
        // Parsing drops the top bit of the first digit.
        let other_spelling = token.replacen("U_Y", "U_T", 1);
        assert_ne!(other_spelling, token);
        assert_eq!(other_spelling.parse::<UserToken>().unwrap().id(), user_id);
        [token, other_spelling]
    }

    /// Asserts that a request was refused with exactly `message`.
    fn assert_refused((status, body): (StatusCode, String), message: &str) {
        assert_ne!(status, StatusCode::OK, "expected: {message}");
        assert!(body.contains(&format!("\"{message}\"")), "expected: {message}, got: {body}");
    }

    /// Asserts that no user, SSO link or session has been changed or deleted.
    fn assert_nothing_changed(db: &FakeDb) {
        assert!(db.changed_users.lock().unwrap().is_empty());
        assert!(db.cleared_links.lock().unwrap().is_empty());
        assert!(db.removed_users.lock().unwrap().is_empty());
        assert_eq!(*db.deletes.lock().unwrap(), 0);
    }

    /// Starts a request that reads its session row before the first delete, but
    /// only reaches memory, unsaved, just before the second. `load` is where it
    /// stalls; it then stays open until `app.hold` is released.
    async fn request_loading_across_first_delete(db: &FakeDb, app: &TestApp, load: &Arc<Hold>, cookie: &str) -> JoinHandle<(String, String)> {
        let stalled = load.clone();
        *db.after_load.lock().unwrap() = Some(Box::pin(async move {
            stalled.entered.notify_one();
            stalled.release.notified().await;
        }));
        let (stalled, hold) = (load.clone(), app.hold.clone());
        *db.before_second_delete.lock().unwrap() = Some(Box::pin(async move {
            stalled.release.notify_one();
            hold.entered.notified().await;
        }));
        let request = tokio::spawn(send(app.router.clone(), "/hold".to_owned(), Some(cookie.to_owned())));
        load.entered.notified().await;
        request
    }

    #[tokio::test]
    async fn clearing_another_user_ends_only_their_sessions() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob_laptop = app.sign_in(BOB).await;
        let bob_phone = app.sign_in(BOB).await;
        let carol = app.sign_in(CAROL).await;
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
        assert_eq!(app.whoami(&bob_phone).await, "bob");

        app.clear(&alice, BOB).await;

        assert_eq!(app.whoami(&bob_laptop).await, "anonymous");
        assert_eq!(app.whoami(&bob_phone).await, "anonymous");
        assert_eq!(app.whoami(&alice).await, "alice");
        assert_eq!(app.whoami(&carol).await, "carol");
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
    }

    #[tokio::test]
    async fn clearing_yourself_ends_your_sessions_only() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let alice_phone = app.sign_in(ALICE).await;
        let bob = app.sign_in(BOB).await;

        app.clear(&alice, ALICE).await;

        assert_eq!(app.whoami(&alice).await, "anonymous");
        assert_eq!(app.whoami(&alice_phone).await, "anonymous");
        assert_eq!(app.whoami(&bob).await, "bob");
        assert_eq!(db.session_ids(ALICE), Vec::<String>::new());
    }

    #[tokio::test]
    async fn request_in_progress_does_not_revive_session() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob = app.sign_in(BOB).await;
        let request = tokio::spawn(send(app.router.clone(), "/hold".to_owned(), Some(bob.clone())));
        app.hold.entered.notified().await;

        app.clear(&alice, BOB).await;
        app.hold.release.notify_one();
        request.await.unwrap();

        assert_eq!(app.whoami(&bob).await, "anonymous");
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
    }

    #[tokio::test]
    async fn session_saved_after_first_delete_is_ended() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob = app.sign_in(BOB).await;
        // A request that was already saving Bob's session writes its row back.
        let row = db.rows.lock().unwrap().values().find(|s| s.user_id == Some(BOB)).cloned().unwrap();
        *db.late_save.lock().unwrap() = Some(row);

        app.clear(&alice, BOB).await;

        assert_eq!(app.whoami(&bob).await, "anonymous");
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
    }

    #[tokio::test]
    async fn session_loaded_before_first_delete_is_ended() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob = app.sign_in(BOB).await;
        // Restart, so that Bob's next request has to load his row.
        let app = TestApp::start(&db).await;
        assert_eq!(app.whoami(&alice).await, "alice");
        let load = Arc::new(Hold::default());
        let request = request_loading_across_first_delete(&db, &app, &load, &bob).await;

        app.clear(&alice, BOB).await;
        // Already released, unless there was no second delete.
        load.release.notify_one();
        app.hold.release.notify_one();
        request.await.unwrap();

        assert_eq!(app.whoami(&bob).await, "anonymous");
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
    }

    #[tokio::test]
    async fn failed_second_delete_still_evicts_first_sessions() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob = app.sign_in(BOB).await;
        // Restart, so that Bob's next request has to load his row.
        let app = TestApp::start(&db).await;
        assert_eq!(app.whoami(&alice).await, "alice");
        let load = Arc::new(Hold::default());
        let request = request_loading_across_first_delete(&db, &app, &load, &bob).await;
        *db.fail_second_delete.lock().unwrap() = true;

        let (status, body) = app.try_clear(&alice, BOB).await;
        app.hold.release.notify_one();
        request.await.unwrap();

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("second delete failed"), "{body}");
        assert_eq!(*db.cleared_links.lock().unwrap(), [BOB]);
        assert_eq!(app.whoami(&bob).await, "anonymous");
    }

    #[tokio::test]
    async fn admin_cannot_clear_a_super_admin() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let carol = app.sign_in(CAROL).await;

        let (status, body) = app.try_clear(&alice, CAROL).await;

        assert_ne!(status, StatusCode::OK);
        assert!(body.contains("Only Super Admin can edit a Super Admin user"), "{body}");
        assert_eq!(*db.cleared_links.lock().unwrap(), Vec::<UserId>::new());
        assert_eq!(db.session_ids(CAROL).len(), 1);
        assert_eq!(app.whoami(&carol).await, "carol");
    }

    // ─── delete_user_and_end_sessions ────────────────────────────────────────
    // A deleted user's cookie is anonymous even if its session survives, so
    // these also check that the session can't be written back.

    #[tokio::test]
    async fn deleting_a_user_ends_only_their_sessions() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob_laptop = app.sign_in(BOB).await;
        let bob_phone = app.sign_in(BOB).await;
        let carol = app.sign_in(CAROL).await;
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
        assert_eq!(app.whoami(&bob_phone).await, "bob");

        let (status, body) = app.try_delete(&alice, BOB).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(*db.removed_users.lock().unwrap(), HashSet::from([BOB]));
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
        assert_eq!(app.whoami(&bob_laptop).await, "anonymous");
        assert_eq!(app.whoami(&bob_phone).await, "anonymous");
        assert_eq!(app.whoami(&alice).await, "alice");
        assert_eq!(app.whoami(&carol).await, "carol");
        app.save(&bob_laptop).await;
        app.save(&bob_phone).await;
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
    }

    #[tokio::test]
    async fn deleting_a_user_succeeds_when_second_delete_fails() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob = app.sign_in(BOB).await;
        // Restart, so that Bob's next request has to load his row.
        let app = TestApp::start(&db).await;
        assert_eq!(app.whoami(&alice).await, "alice");
        let load = Arc::new(Hold::default());
        let request = request_loading_across_first_delete(&db, &app, &load, &bob).await;
        *db.fail_second_delete.lock().unwrap() = true;

        let (status, body) = app.try_delete(&alice, BOB).await;
        // Already released, unless there was no second delete.
        load.release.notify_one();
        app.hold.release.notify_one();
        request.await.unwrap();

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(*db.deletes.lock().unwrap(), 2);
        assert_eq!(app.whoami(&bob).await, "anonymous");
        app.save(&bob).await;
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
    }

    #[tokio::test]
    async fn admin_cannot_delete_a_super_admin() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let carol = app.sign_in(CAROL).await;

        let (status, body) = app.try_delete(&alice, CAROL).await;

        assert_ne!(status, StatusCode::OK);
        assert!(body.contains("Cannot delete the Super Admin user"), "{body}");
        assert_eq!(*db.removed_users.lock().unwrap(), HashSet::new());
        assert_eq!(db.session_ids(CAROL).len(), 1);
        assert_eq!(app.whoami(&carol).await, "carol");
    }

    // ─── change_password_and_end_sessions ────────────────────────────────────

    #[tokio::test]
    async fn admin_reset_ends_only_that_users_sessions() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob_laptop = app.sign_in(BOB).await;
        let bob_phone = app.sign_in(BOB).await;
        let carol = app.sign_in(CAROL).await;
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
        assert_eq!(app.whoami(&bob_phone).await, "bob");

        let (status, body) = app.try_reset_bob(&alice).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        let bob = db.user(BOB).unwrap();
        assert!(bob.check_password(NEW_PASSWORD));
        assert!(bob.change_password_on_login);
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
        // Saving first, while a session left in memory could still be written
        // back.
        app.save(&bob_laptop).await;
        app.save(&bob_phone).await;
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
        assert_eq!(app.whoami(&bob_laptop).await, "anonymous");
        assert_eq!(app.whoami(&bob_phone).await, "anonymous");
        assert_eq!(app.whoami(&alice).await, "alice");
        assert_eq!(app.whoami(&carol).await, "carol");
    }

    #[tokio::test]
    async fn admin_edit_without_a_password_keeps_sessions() {
        // An empty password also means no change.
        for password in [None, Some("")] {
            let db = Arc::new(FakeDb::default());
            let app = TestApp::start(&db).await;
            let alice = app.sign_in(ALICE).await;
            let bob_laptop = app.sign_in(BOB).await;
            let bob_phone = app.sign_in(BOB).await;

            let (status, body, _) = app.try_admin_update(&alice, &UserToken::new(BOB).to_string(), &[], password).await;

            assert_eq!(status, StatusCode::OK, "{body}");
            let bob = db.user(BOB).unwrap();
            assert_eq!(bob.full_name, "New Name");
            assert_eq!(bob.password_hash, *PASSWORD_HASH);
            assert!(!bob.change_password_on_login);
            assert_eq!(*db.deletes.lock().unwrap(), 0);
            assert_eq!(app.whoami(&bob_laptop).await, "bob");
            assert_eq!(app.whoami(&bob_phone).await, "bob");
        }
    }

    #[tokio::test]
    async fn profile_change_ends_only_the_other_sessions() {
        let db = Arc::new(FakeDb::default());
        db.edit_user(BOB, |user| user.change_password_on_login = true);
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob_laptop = app.sign_in(BOB).await;
        let bob_phone = app.sign_in(BOB).await;

        let (status, body, bob_laptop) = app.try_change_password(&bob_laptop, PASSWORD).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        let bob = db.user(BOB).unwrap();
        assert!(bob.check_password(NEW_PASSWORD));
        assert!(!bob.change_password_on_login);
        assert_eq!(db.session_ids(BOB).len(), 1);
        app.save(&bob_phone).await;
        app.save(&bob_laptop).await;
        assert_eq!(db.session_ids(BOB).len(), 1);
        assert_eq!(app.whoami(&bob_phone).await, "anonymous");
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
        assert_eq!(app.whoami(&alice).await, "alice");
        // The kept session is the one in the database too.
        let app = TestApp::start(&db).await;
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
    }

    #[tokio::test]
    async fn profile_change_ends_another_session_saved_after_first_delete() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let bob_phone = app.sign_in(BOB).await;
        // A request that was already saving this session writes its row back.
        let row = db.rows.lock().unwrap().values().find(|s| s.user_id == Some(BOB)).cloned().unwrap();
        let bob_laptop = app.sign_in(BOB).await;
        *db.late_save.lock().unwrap() = Some(row);

        let (status, body, bob_laptop) = app.try_change_password(&bob_laptop, PASSWORD).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(db.session_ids(BOB).len(), 1);
        assert_eq!(app.whoami(&bob_phone).await, "anonymous");
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
    }

    #[tokio::test]
    async fn profile_change_with_a_wrong_password_changes_nothing() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let bob_laptop = app.sign_in(BOB).await;
        let bob_phone = app.sign_in(BOB).await;

        let (status, body, _) = app.try_change_password(&bob_laptop, "wrong password").await;

        assert_ne!(status, StatusCode::OK);
        assert!(body.contains("Current password is incorrect"), "{body}");
        assert!(db.changed_users.lock().unwrap().is_empty());
        assert_eq!(*db.deletes.lock().unwrap(), 0);
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
        assert_eq!(app.whoami(&bob_phone).await, "bob");
    }

    #[tokio::test]
    async fn profile_change_cannot_keep_a_temporary_password() {
        // `try_change_password` always asks for `NEW_PASSWORD`.
        let hash = User::encrypt_password(NEW_PASSWORD).unwrap();
        for pending in [true, false] {
            let db = Arc::new(FakeDb::default());
            db.edit_user(BOB, |user| {
                user.password_hash = hash.clone();
                user.change_password_on_login = pending;
            });
            let app = TestApp::start(&db).await;
            let bob = app.sign_in(BOB).await;

            let (status, body, bob) = app.try_change_password(&bob, NEW_PASSWORD).await;

            if pending {
                assert_ne!(status, StatusCode::OK);
                assert!(body.contains("New password must be different from the temporary password"), "{body}");
            } else {
                assert_eq!(status, StatusCode::OK, "{body}");
            }
            assert_eq!(db.user(BOB).unwrap().change_password_on_login, pending);
            assert_eq!(app.whoami(&bob).await, "bob");
        }
    }

    #[tokio::test]
    async fn setting_your_own_password_in_settings_keeps_the_current_session() {
        for token in token_spellings(CAROL) {
            let db = Arc::new(FakeDb::default());
            let app = TestApp::start(&db).await;
            let carol_laptop = app.sign_in(CAROL).await;
            let carol_phone = app.sign_in(CAROL).await;

            let (status, body, carol_laptop) = app.try_admin_update(&carol_laptop, &token, &["SuperAdmin"], Some(NEW_PASSWORD)).await;

            assert_eq!(status, StatusCode::OK, "{body}");
            let carol = db.user(CAROL).unwrap();
            assert!(carol.check_password(NEW_PASSWORD));
            assert!(!carol.change_password_on_login);
            app.save(&carol_phone).await;
            app.save(&carol_laptop).await;
            assert_eq!(db.session_ids(CAROL).len(), 1);
            assert_eq!(app.whoami(&carol_phone).await, "anonymous");
            assert_eq!(app.whoami(&carol_laptop).await, "carol");
        }
    }

    #[tokio::test]
    async fn admin_reset_reports_a_failed_second_delete_and_can_be_repeated() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let bob = app.sign_in(BOB).await;
        *db.fail_second_delete.lock().unwrap() = true;

        let (status, body) = app.try_reset_bob(&alice).await;

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.contains("second delete failed"), "{body}");
        assert!(db.user(BOB).unwrap().check_password(NEW_PASSWORD));
        assert_eq!(app.whoami(&bob).await, "anonymous");

        let (status, body) = app.try_reset_bob(&alice).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    #[tokio::test]
    async fn profile_change_succeeds_when_second_delete_fails() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let bob_laptop = app.sign_in(BOB).await;
        let bob_phone = app.sign_in(BOB).await;
        *db.fail_second_delete.lock().unwrap() = true;

        let (status, body, bob_laptop) = app.try_change_password(&bob_laptop, PASSWORD).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(*db.deletes.lock().unwrap(), 2);
        assert!(db.user(BOB).unwrap().check_password(NEW_PASSWORD));
        assert_eq!(app.whoami(&bob_phone).await, "anonymous");
        assert_eq!(app.whoami(&bob_laptop).await, "bob");
    }

    // ─── session renewal after a password change ─────────────────────────────

    /// Asserts that a user's session moved from the cookie `old` to `new`, and
    /// that `old` can't bring it back.
    async fn assert_session_renewed(db: &Arc<FakeDb>, app: &TestApp, user_id: UserId, old: &str, new: &str) {
        let username = db.user(user_id).unwrap().username;
        let new_id = new.strip_prefix("session=").unwrap();
        assert_ne!(new, old);
        assert_eq!(db.session_ids(user_id), [new_id]);
        // Saving first, while a session left in memory could still be written
        // back.
        app.save(old).await;
        assert_eq!(db.session_ids(user_id), [new_id]);
        assert_eq!(app.whoami(old).await, "anonymous");
        assert_eq!(app.whoami(new).await, username);
        // The same holds for what is in the database.
        let app = TestApp::start(db).await;
        assert_eq!(app.whoami(old).await, "anonymous");
        assert_eq!(app.whoami(new).await, username);
    }

    #[tokio::test]
    async fn profile_change_renews_the_session() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let old = app.sign_in(BOB).await;

        let (status, body, new) = app.try_change_password(&old, PASSWORD).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_session_renewed(&db, &app, BOB, &old, &new).await;
    }

    #[tokio::test]
    async fn setting_your_own_password_in_settings_renews_the_session() {
        for (user_id, role) in [(CAROL, "SuperAdmin"), (ALICE, "Admin")] {
            for token in token_spellings(user_id) {
                let db = Arc::new(FakeDb::default());
                let app = TestApp::start(&db).await;
                let old = app.sign_in(user_id).await;

                let (status, body, new) = app.try_admin_update(&old, &token, &[role], Some(NEW_PASSWORD)).await;

                assert_eq!(status, StatusCode::OK, "{body}");
                assert_session_renewed(&db, &app, user_id, &old, &new).await;
            }
        }
    }

    #[tokio::test]
    async fn resetting_someone_else_does_not_renew_the_admins_session() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;

        let (status, body, after) = app.try_admin_update(&alice, &UserToken::new(BOB).to_string(), &[], Some(NEW_PASSWORD)).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(after, alice);
        assert_eq!(app.whoami(&alice).await, "alice");
    }

    #[tokio::test]
    async fn failed_change_does_not_renew_the_session() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let bob = app.sign_in(BOB).await;
        let carol = app.sign_in(CAROL).await;

        let (status, _, after) = app.try_change_password(&bob, "wrong password").await;
        assert_ne!(status, StatusCode::OK);
        assert_eq!(after, bob);

        // These get as far as saving, which fails because the user has changed.
        *db.promote_before_save.lock().unwrap() = Some(BOB);
        let (status, body, after) = app.try_change_password(&bob, PASSWORD).await;
        assert_refused((status, body), "Conflict Error");
        assert_eq!(after, bob);

        *db.promote_before_save.lock().unwrap() = Some(CAROL);
        let token = UserToken::new(CAROL).to_string();
        let (status, body, after) = app.try_admin_update(&carol, &token, &["SuperAdmin"], Some(NEW_PASSWORD)).await;
        assert_refused((status, body), "Conflict Error");
        assert_eq!(after, carol);

        // The next response would show a renewal that was only delayed.
        assert_eq!(app.send("/whoami", Some(&bob)).await, (bob, "bob".to_owned()));
        assert_eq!(app.send("/whoami", Some(&carol)).await, (carol, "carol".to_owned()));
    }

    #[tokio::test]
    async fn request_in_progress_does_not_revive_the_renewed_session() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let old = app.sign_in(BOB).await;
        let request = tokio::spawn(send(app.router.clone(), "/hold".to_owned(), Some(old.clone())));
        app.hold.entered.notified().await;

        let (status, body, new) = app.try_change_password(&old, PASSWORD).await;
        app.hold.release.notify_one();
        let (late_cookie, _) = request.await.unwrap();

        assert_eq!(status, StatusCode::OK, "{body}");
        // An accepted limitation: if this response reaches the browser after
        // the new cookie, it replaces it and the user has to sign in again.
        assert_eq!(late_cookie, old);
        assert_session_renewed(&db, &app, BOB, &old, &new).await;
    }

    #[tokio::test]
    async fn new_request_with_the_old_cookie_is_anonymous() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let old = app.sign_in(BOB).await;
        let (status, body, new) = app.try_change_password(&old, PASSWORD).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (cookie, user) = app.send("/whoami", Some(&old)).await;

        assert_eq!(user, "anonymous");
        // It isn't handed the new session.
        assert_ne!(cookie, new);
        assert_eq!(app.send("/whoami", Some(&new)).await, (new, "bob".to_owned()));
    }

    // ─── failed saves ────────────────────────────────────────────────────────

    #[tokio::test]
    async fn failing_to_save_a_session_does_not_sign_the_user_out() {
        let db = Arc::new(FakeDb::default());
        let bob = TestApp::start(&db).await.sign_in(BOB).await;
        // After a restart the session is loaded and then saved again.
        let app = TestApp::start(&db).await;
        *db.fail_session_writes.lock().unwrap() = true;

        let response = app.request(Method::GET, "/whoami", Some(&bob), serde_json::json!({})).await;

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        *db.fail_session_writes.lock().unwrap() = false;
        assert_eq!(app.whoami(&bob).await, "bob");
        assert_eq!(TestApp::start(&db).await.whoami(&bob).await, "bob", "the saved row is intact");
    }

    #[tokio::test]
    async fn failing_to_renew_a_session_does_not_sign_the_user_out() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let old = app.sign_in(BOB).await;
        *db.fail_session_writes.lock().unwrap() = true;

        let response = app.request(Method::GET, &format!("/login/{BOB}"), Some(&old), serde_json::json!({})).await;

        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        *db.fail_session_writes.lock().unwrap() = false;
        // The next request finishes the renewal.
        let (new, user) = app.send("/whoami", Some(&old)).await;
        assert_eq!(user, "bob");
        assert_session_renewed(&db, &app, BOB, &old, &new).await;
    }

    // ─── failed loads ────────────────────────────────────────────────────────

    const MADE_UP_ID: &str = "made-up-session-id";

    /// The log lines of MailKeep's own crates, with their level and fields.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<String>>>);

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
            write!(self.0, " {field}={value:?}").unwrap();
        }
    }

    impl Subscriber for Logs {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target().starts_with("mk_")
        }

        fn event(&self, event: &Event<'_>) {
            let mut line = Line(event.metadata().level().to_string());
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
    async fn failing_to_load_a_session_is_logged_without_its_id() {
        let db = Arc::new(FakeDb::default());
        *db.fail_session_loads.lock().unwrap() = true;
        let pool = session_pool(&db);
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        let result = pool.load(MADE_UP_ID, "sessions").await;

        assert!(
            matches!(&result, Err(DatabaseError::GenericSelectError(cause)) if cause == "Database busy: database is locked"),
            "{result:?}"
        );
        let logs = logs.0.lock().unwrap();
        assert_eq!(
            *logs,
            ["ERROR message=Couldn't load a session, so the user may be signed out error=Database busy: database is locked"]
        );
        assert!(!logs[0].contains(MADE_UP_ID));
    }

    #[tokio::test]
    async fn loading_a_missing_session_logs_nothing() {
        let pool = session_pool(&Arc::new(FakeDb::default()));
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        assert_eq!(pool.load(MADE_UP_ID, "sessions").await.unwrap(), None);

        assert_eq!(*logs.0.lock().unwrap(), Vec::<String>::new());
    }

    // ─── expired sessions ────────────────────────────────────────────────────

    /// Signs Bob in and starts a second server, so that his session isn't in
    /// memory, and then makes it expire. Returns the server and his cookie.
    async fn app_with_expired_bob(db: &Arc<FakeDb>) -> (TestApp, String) {
        let bob = TestApp::start(db).await.sign_in(BOB).await;
        let app = TestApp::start(db).await;
        db.expire_sessions();
        (app, bob)
    }

    #[tokio::test]
    async fn expired_session_is_anonymous_and_not_renewed() {
        let db = Arc::new(FakeDb::default());
        let (app, bob) = app_with_expired_bob(&db).await;
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        assert_eq!(app.whoami(&bob).await, "anonymous");
        app.save(&bob).await;

        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
        assert_eq!(app.whoami(&bob).await, "anonymous");
        assert_eq!(TestApp::start(&db).await.whoami(&bob).await, "anonymous");
        assert_eq!(*logs.0.lock().unwrap(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn signing_in_with_an_expired_cookie_gives_a_new_session() {
        let db = Arc::new(FakeDb::default());
        let (app, old) = app_with_expired_bob(&db).await;

        let (new, _) = app.send(&format!("/login/{BOB}"), Some(&old)).await;

        assert_session_renewed(&db, &app, BOB, &old, &new).await;
    }

    #[tokio::test]
    async fn valid_session_continues_after_a_restart() {
        let db = Arc::new(FakeDb::default());
        let bob = TestApp::start(&db).await.sign_in(BOB).await;

        assert_eq!(TestApp::start(&db).await.whoami(&bob).await, "bob");
    }

    // ─── cleaning up expired sessions ────────────────────────────────────────

    const FAILED_CLEANUP: &str = "ERROR message=Couldn't delete expired sessions, will try again later error=Database busy: database is locked";

    /// A database with one expired session, whose ID is `MADE_UP_ID`.
    fn db_with_expired_session() -> Arc<FakeDb> {
        let db = Arc::new(FakeDb::default());
        db.store(NewSession::new(MADE_UP_ID, "{}", chrono::Utc::now()).unwrap());
        db.expire_sessions();
        db
    }

    #[tokio::test]
    async fn failing_to_delete_expired_sessions_is_logged_and_not_returned() {
        let db = db_with_expired_session();
        *db.fail_session_writes.lock().unwrap() = true;
        let pool = session_pool(&db);
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        let result = pool.delete_by_expiry("sessions").await;

        assert_eq!(result.unwrap(), Vec::<String>::new());
        let logs = logs.0.lock().unwrap();
        assert_eq!(*logs, [FAILED_CLEANUP]);
        assert!(!logs[0].contains(MADE_UP_ID));
    }

    #[tokio::test]
    async fn starting_deletes_only_expired_sessions_and_logs_nothing() {
        let db = db_with_expired_session();
        let valid = NewSession::new("valid", "{}", chrono::Utc::now() + chrono::Duration::days(1)).unwrap();
        db.store(valid);
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        TestApp::start(&db).await;

        assert_eq!(db.rows.lock().unwrap().keys().collect::<Vec<_>>(), ["valid"]);
        assert_eq!(*logs.0.lock().unwrap(), Vec::<String>::new());
    }

    #[tokio::test]
    async fn server_starts_when_deleting_expired_sessions_fails() {
        let db = db_with_expired_session();
        *db.fail_session_writes.lock().unwrap() = true;
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());

        let app = TestApp::start(&db).await;

        assert_eq!(*logs.0.lock().unwrap(), [FAILED_CLEANUP]);
        assert!(db.rows.lock().unwrap().contains_key(MADE_UP_ID));
        *db.fail_session_writes.lock().unwrap() = false;
        let bob = app.sign_in(BOB).await;
        assert_eq!(app.whoami(&bob).await, "bob");
    }

    // ─── who may act on whom ─────────────────────────────────────────────────

    #[tokio::test]
    async fn admin_cannot_take_over_another_admin() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let dave = app.sign_in(DAVE).await;

        let (status, body, _) = app.try_admin_update(&alice, &UserToken::new(DAVE).to_string(), &[], Some(NEW_PASSWORD)).await;

        assert_refused((status, body), "Only Super Admin can edit an Admin user");
        assert_nothing_changed(&db);
        assert_eq!(app.whoami(&dave).await, "dave");
    }

    #[tokio::test]
    async fn admin_cannot_edit_unlink_or_delete_another_admin() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let dave = app.sign_in(DAVE).await;

        for token in token_spellings(DAVE) {
            for role in [&["Admin"][..], &[]] {
                let (status, body, _) = app.try_admin_update(&alice, &token, role, None).await;
                assert_refused((status, body), "Only Super Admin can edit an Admin user");
            }
        }
        assert_refused(app.try_clear(&alice, DAVE).await, "Only Super Admin can edit an Admin user");
        assert_refused(app.try_delete(&alice, DAVE).await, "Only Super Admin can delete an Admin user");

        assert_nothing_changed(&db);
        assert_eq!(app.whoami(&dave).await, "dave");
    }

    #[tokio::test]
    async fn admin_cannot_edit_a_super_admin() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let carol = app.sign_in(CAROL).await;

        for role in [&["SuperAdmin"][..], &[]] {
            let (status, body, _) = app.try_admin_update(&alice, &UserToken::new(CAROL).to_string(), role, Some(NEW_PASSWORD)).await;
            assert_refused((status, body), "Only Super Admin can edit a Super Admin user");
        }

        assert_nothing_changed(&db);
        assert_eq!(app.whoami(&carol).await, "carol");
    }

    #[tokio::test]
    async fn super_admin_can_edit_demote_unlink_and_delete_an_admin() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let carol = app.sign_in(CAROL).await;
        let dave_token = UserToken::new(DAVE).to_string();

        let (status, body, _) = app.try_admin_update(&carol, &dave_token, &["Admin"], None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let dave = db.user(DAVE).unwrap();
        assert_eq!(dave.full_name, "New Name");
        assert_eq!(dave.capabilities, HashSet::from([Capability::Admin]));

        app.clear(&carol, DAVE).await;
        assert_eq!(*db.cleared_links.lock().unwrap(), [DAVE]);

        let (status, body, _) = app.try_admin_update(&carol, &dave_token, &[], Some(NEW_PASSWORD)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let dave = db.user(DAVE).unwrap();
        assert!(dave.capabilities.is_empty());
        assert!(dave.check_password(NEW_PASSWORD));

        let (status, body, _) = app.try_admin_update(&carol, &dave_token, &["Admin"], None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, body) = app.try_delete(&carol, DAVE).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(*db.removed_users.lock().unwrap(), HashSet::from([DAVE]));
    }

    #[tokio::test]
    async fn admin_cannot_promote_a_user() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;

        let (status, body, _) = app.try_admin_update(&alice, &UserToken::new(BOB).to_string(), &["Admin"], None).await;

        assert_refused((status, body), "Only Super Admin can assign Admin role");
        assert_nothing_changed(&db);
    }

    #[tokio::test]
    async fn nobody_can_assign_super_admin_together_with_admin() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;

        for (caller, target) in [(ALICE, BOB), (ALICE, ALICE), (CAROL, BOB), (CAROL, DAVE)] {
            let cookie = app.sign_in(caller).await;
            let token = UserToken::new(target).to_string();
            let (status, body, _) = app.try_admin_update(&cookie, &token, &["Admin", "SuperAdmin"], Some(NEW_PASSWORD)).await;
            assert_refused((status, body), "Cannot assign Super Admin role");
        }

        assert_nothing_changed(&db);
    }

    #[tokio::test]
    async fn unknown_capability_is_refused() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;

        for (caller, target) in [(ALICE, BOB), (CAROL, DAVE)] {
            let cookie = app.sign_in(caller).await;
            let token = UserToken::new(target).to_string();
            let (status, body, _) = app.try_admin_update(&cookie, &token, &["Owner"], Some(NEW_PASSWORD)).await;
            assert_refused((status, body), "Unknown capability: Owner");
        }

        assert_nothing_changed(&db);
    }

    #[tokio::test]
    async fn user_promoted_between_the_check_and_the_save_is_not_changed() {
        for password in [None, Some(NEW_PASSWORD)] {
            let db = Arc::new(FakeDb::default());
            let app = TestApp::start(&db).await;
            let alice = app.sign_in(ALICE).await;
            let bob_phone = app.sign_in(BOB).await;
            *db.promote_before_save.lock().unwrap() = Some(BOB);

            let (status, body, _) = app.try_admin_update(&alice, &UserToken::new(BOB).to_string(), &[], password).await;

            assert_refused((status, body), "Conflict Error");
            let bob = db.user(BOB).unwrap();
            // Only the promotion was saved.
            assert_eq!(bob.version, 1);
            assert_eq!(bob.capabilities, HashSet::from([Capability::Admin]));
            assert_eq!(bob.full_name, "");
            assert_eq!(bob.email_address.as_str(), "bob@example.com");
            assert_eq!(bob.password_hash, *PASSWORD_HASH);
            assert_eq!(*db.deletes.lock().unwrap(), 0);
            assert_eq!(app.whoami(&bob_phone).await, "bob");
        }
    }

    #[tokio::test]
    async fn admin_can_save_their_own_name_and_password_and_keeps_their_role() {
        for token in token_spellings(ALICE) {
            let db = Arc::new(FakeDb::default());
            let app = TestApp::start(&db).await;
            let alice_laptop = app.sign_in(ALICE).await;
            let alice_phone = app.sign_in(ALICE).await;

            let (status, body, alice_laptop) = app.try_admin_update(&alice_laptop, &token, &["Admin"], Some(NEW_PASSWORD)).await;

            assert_eq!(status, StatusCode::OK, "{body}");
            let alice = db.user(ALICE).unwrap();
            assert_eq!(alice.full_name, "New Name");
            assert!(alice.check_password(NEW_PASSWORD));
            assert!(!alice.change_password_on_login);
            assert_eq!(alice.capabilities, HashSet::from([Capability::Admin]));
            assert_eq!(app.whoami(&alice_laptop).await, "alice");
            assert_eq!(app.whoami(&alice_phone).await, "anonymous");
        }
    }

    #[tokio::test]
    async fn admin_cannot_demote_themselves() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;

        for token in token_spellings(ALICE) {
            let (status, body, _) = app.try_admin_update(&alice, &token, &[], None).await;
            assert_refused((status, body), "Only Super Admin can remove Admin role");
        }

        assert_nothing_changed(&db);
    }

    #[tokio::test]
    async fn nobody_can_delete_themselves() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;

        for user_id in [ALICE, CAROL] {
            let cookie = app.sign_in(user_id).await;
            for token in token_spellings(user_id) {
                let result = app.try_delete_token(&cookie, &token).await;
                assert_refused(result, "You cannot delete your own account");
            }
        }

        assert_nothing_changed(&db);
    }

    #[tokio::test]
    async fn non_admin_is_refused_before_any_lookup() {
        const UNKNOWN: UserId = 99;
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let bob = app.sign_in(BOB).await;

        // `FakeDb::user` panics if the unknown user is looked up.
        for user_id in [UNKNOWN, ALICE, BOB] {
            let token = UserToken::new(user_id).to_string();
            let (status, body, _) = app.try_admin_update(&bob, &token, &[], Some(NEW_PASSWORD)).await;
            assert_refused((status, body), "Insufficient permissions");
            assert_refused(app.try_clear(&bob, user_id).await, "Insufficient permissions");
            assert_refused(app.try_delete(&bob, user_id).await, "Insufficient permissions");
        }

        assert_nothing_changed(&db);
    }

    // ─── perform_login and change_initial_password ───────────────────────────

    /// A database where Bob has to change his password, which is `PASSWORD`.
    fn db_with_pending_bob() -> Arc<FakeDb> {
        let db = Arc::new(FakeDb::default());
        db.edit_user(BOB, |user| user.change_password_on_login = true);
        db
    }

    /// Asserts that Bob still has to change `PASSWORD` and that no sessions
    /// were ended.
    fn assert_bob_unchanged(db: &FakeDb) {
        let bob = db.user(BOB).unwrap();
        assert!(bob.change_password_on_login);
        assert_eq!(bob.password_hash, *PASSWORD_HASH);
        assert_eq!(*db.deletes.lock().unwrap(), 0);
    }

    #[tokio::test]
    async fn login_without_a_pending_change_signs_in() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;

        let (status, body, cookie) = app.try_login("bob", PASSWORD).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, r#""LoggedIn""#);
        assert_eq!(app.whoami(&cookie).await, "bob");
    }

    #[tokio::test]
    async fn pending_login_returns_no_token_and_no_session() {
        let db = db_with_pending_bob();
        let app = TestApp::start(&db).await;

        let (status, body, cookie) = app.try_login("bob", PASSWORD).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(!body.contains(&UserToken::new(BOB).to_string()), "{body}");
        assert_eq!(body, r#""MustChangePassword""#);
        assert_eq!(app.whoami(&cookie).await, "anonymous");
        assert_eq!(db.session_ids(BOB), Vec::<String>::new());
    }

    #[tokio::test]
    async fn forced_change_signs_in_and_ends_other_sessions() {
        // The browser can already be signed in as Bob, through SSO.
        for signed_in in [false, true] {
            let db = db_with_pending_bob();
            let app = TestApp::start(&db).await;
            let alice = app.sign_in(ALICE).await;
            let bob_phone = app.sign_in(BOB).await;
            let before = if signed_in {
                app.sign_in(BOB).await
            } else {
                app.try_login("bob", PASSWORD).await.2
            };

            let (status, body, bob_laptop) = app.try_forced_change(Some(&before), "bob", PASSWORD, NEW_PASSWORD).await;

            assert_eq!(status, StatusCode::OK, "{body}");
            let bob = db.user(BOB).unwrap();
            assert!(bob.check_password(NEW_PASSWORD));
            assert!(!bob.change_password_on_login);
            app.save(&bob_phone).await;
            app.save(&bob_laptop).await;
            assert_eq!(db.session_ids(BOB).len(), 1);
            assert_eq!(app.whoami(&bob_phone).await, "anonymous");
            assert_eq!(app.whoami(&bob_laptop).await, "bob");
            // Signing in renewed the session id.
            assert_eq!(app.whoami(&before).await, "anonymous");
            assert_eq!(app.whoami(&alice).await, "alice");
            // The new session is the one in the database too.
            let app = TestApp::start(&db).await;
            assert_eq!(app.whoami(&bob_laptop).await, "bob");

            let (status, body, cookie) = app.try_login("bob", NEW_PASSWORD).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(app.whoami(&cookie).await, "bob");
            let (status, body, cookie) = app.try_login("bob", PASSWORD).await;
            assert_ne!(status, StatusCode::OK);
            assert!(body.contains("Invalid username or password"), "{body}");
            assert_eq!(app.whoami(&cookie).await, "anonymous");
        }
    }

    #[tokio::test]
    async fn forced_change_works_without_a_cookie() {
        let db = db_with_pending_bob();
        let app = TestApp::start(&db).await;

        let (status, body, cookie) = app.try_forced_change(None, "bob", PASSWORD, NEW_PASSWORD).await;

        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(app.whoami(&cookie).await, "bob");
    }

    #[tokio::test]
    async fn refused_forced_changes_look_the_same_and_change_nothing() {
        let db = db_with_pending_bob();
        let app = TestApp::start(&db).await;
        let bob_phone = app.sign_in(BOB).await;
        let login_failure = app.try_login("bob", "wrong password").await;
        assert!(login_failure.1.contains(r#""Invalid username or password""#), "{}", login_failure.1);

        for (username, current, new) in [
            ("bob", "wrong password", NEW_PASSWORD),
            ("nobody", PASSWORD, NEW_PASSWORD),
            // Alice has no change pending.
            ("alice", PASSWORD, NEW_PASSWORD),
            // The new password is only looked at once the old one is proven.
            ("bob", "wrong password", ""),
            ("bob", "wrong password", "wrong password"),
            ("alice", PASSWORD, ""),
            ("alice", PASSWORD, PASSWORD),
        ] {
            let (status, body, cookie) = app.try_forced_change(None, username, current, new).await;

            assert_eq!((status, &body), (login_failure.0, &login_failure.1), "{username}, {current}, {new}");
            assert_eq!(app.whoami(&cookie).await, "anonymous");
        }

        assert_bob_unchanged(&db);
        assert_eq!(db.user(ALICE).unwrap().password_hash, *PASSWORD_HASH);
        assert_eq!(app.whoami(&bob_phone).await, "bob");
    }

    #[tokio::test]
    async fn forced_change_with_only_a_token_is_refused() {
        let db = db_with_pending_bob();
        let app = TestApp::start(&db).await;
        let args = serde_json::json!({ "token": UserToken::new(BOB).to_string(), "new_password": NEW_PASSWORD });

        let (status, body, cookie) = app.call_from("/api/v1/auth/change_initial_password", None, args).await;

        assert_ne!(status, StatusCode::OK, "{body}");
        assert_bob_unchanged(&db);
        assert_eq!(app.whoami(&cookie).await, "anonymous");
    }

    #[tokio::test]
    async fn forced_change_needs_a_different_new_password() {
        for (new, message) in [
            ("", "Password must not be empty"),
            ("   ", "Password must not be empty"),
            (PASSWORD, "New password must be different from the temporary password"),
        ] {
            let db = db_with_pending_bob();
            let app = TestApp::start(&db).await;

            let (status, body, cookie) = app.try_forced_change(None, "bob", PASSWORD, new).await;

            assert_ne!(status, StatusCode::OK);
            assert!(body.contains(message), "{body}");
            assert_bob_unchanged(&db);
            assert_eq!(app.whoami(&cookie).await, "anonymous");
        }
    }

    #[tokio::test]
    async fn completed_forced_change_cannot_be_repeated() {
        let db = db_with_pending_bob();
        let app = TestApp::start(&db).await;
        let (status, body, _) = app.try_forced_change(None, "bob", PASSWORD, NEW_PASSWORD).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        for current in [PASSWORD, NEW_PASSWORD] {
            let (status, body, cookie) = app.try_forced_change(None, "bob", current, OTHER_PASSWORD).await;

            assert_ne!(status, StatusCode::OK);
            assert!(body.contains("Invalid username or password"), "{body}");
            assert_eq!(app.whoami(&cookie).await, "anonymous");
        }
        assert!(db.user(BOB).unwrap().check_password(NEW_PASSWORD));
    }

    #[tokio::test]
    async fn second_admin_reset_replaces_the_first_temporary_password() {
        let db = db_with_pending_bob();
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let (status, body) = app.try_reset_bob(&alice).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, body, cookie) = app.try_forced_change(None, "bob", PASSWORD, OTHER_PASSWORD).await;

        assert_ne!(status, StatusCode::OK);
        assert!(body.contains("Invalid username or password"), "{body}");
        assert_eq!(app.whoami(&cookie).await, "anonymous");
        let bob = db.user(BOB).unwrap();
        assert!(bob.check_password(NEW_PASSWORD));
        assert!(bob.change_password_on_login);

        let (status, body, _) = app.try_forced_change(None, "bob", NEW_PASSWORD, OTHER_PASSWORD).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    // ─── session_config ──────────────────────────────────────────────────────

    /// Asserts that a response sets the `session` and `store` cookies, with
    /// `Secure` only if expected and all their other attributes either way.
    fn assert_cookie_attributes(response: &Response, secure: bool, context: &str) {
        let mut names = Vec::new();
        for value in response.headers().get_all(header::SET_COOKIE) {
            let mut parts = value.to_str().unwrap().split("; ");
            let (name, _) = parts.next().unwrap().split_once('=').unwrap();
            let attributes: Vec<_> = parts.collect();
            for attribute in ["HttpOnly", "SameSite=Lax", "Path=/"] {
                assert!(attributes.contains(&attribute), "{context}: {name} has no {attribute}: {attributes:?}");
            }
            assert_eq!(attributes.contains(&"Secure"), secure, "{context}: {name}: {attributes:?}");
            names.push(name);
        }
        names.sort_unstable();
        assert_eq!(names, ["session", "store"], "{context}");
    }

    /// Asserts whether the cookies of a server at `base_url` are `Secure`, on
    /// an anonymous response, a sign-in and a sign-out.
    async fn assert_cookies_secure(base_url: &str, secure: bool) {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start_at(&db, base_url).await;

        let response = app.request(Method::GET, "/whoami", None, serde_json::json!({})).await;
        assert_cookie_attributes(&response, secure, "anonymous");

        let args = serde_json::json!({ "username": "bob", "password": PASSWORD });
        let response = app.request(Method::POST, "/api/v1/auth/login", None, args).await;
        assert_cookie_attributes(&response, secure, "sign-in");
        let signed_in = session_cookie(response.headers());
        assert_eq!(app.whoami(&signed_in).await, "bob");

        let response = app.request(Method::PUT, "/api/v1/logout", Some(&signed_in), serde_json::json!({})).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_cookie_attributes(&response, secure, "sign-out");
        assert_eq!(app.whoami(&session_cookie(response.headers())).await, "anonymous");
    }

    #[tokio::test]
    async fn cookies_are_secure_over_https() {
        assert_cookies_secure("https://mailkeep.example.com", true).await;
    }

    #[tokio::test]
    async fn cookies_are_not_secure_over_http() {
        assert_cookies_secure("http://mailkeep.example.com", false).await;
        assert_cookies_secure(&FrontendConfig::default().base_url, false).await;
    }

    #[tokio::test]
    async fn only_an_https_scheme_makes_cookies_secure() {
        for (base_url, secure) in [
            ("HTTPS://mailkeep.example.com", true),
            ("  https://mailkeep.example.com  ", true),
            ("", false),
            ("mailkeep.example.com", false),
            ("https.example.com", false),
            ("http://https.example.com", false),
            ("http://example.com/?next=https://example.com", false),
        ] {
            let app = TestApp::start_at(&Arc::new(FakeDb::default()), base_url).await;
            let response = app.request(Method::GET, "/whoami", None, serde_json::json!({})).await;
            assert_cookie_attributes(&response, secure, &format!("{base_url:?}"));
        }
    }

    #[tokio::test]
    async fn session_started_over_http_continues_over_https() {
        let db = Arc::new(FakeDb::default());
        let bob = TestApp::start_at(&db, "http://mailkeep.example.com").await.sign_in(BOB).await;
        let app = TestApp::start_at(&db, "https://mailkeep.example.com").await;

        let response = app.request(Method::GET, "/whoami", Some(&bob), serde_json::json!({})).await;

        assert_cookie_attributes(&response, true, "upgrade");
        assert_eq!(session_cookie(response.headers()), bob);
        assert_eq!(body_text(response.into_body()).await, "bob");
    }

    // ─── auth_config ─────────────────────────────────────────────────────────

    #[tokio::test]
    async fn demoted_admin_loses_access_on_the_next_request() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let alice = app.sign_in(ALICE).await;
        let (status, body) = app.list_users(&alice).await;
        assert_eq!(status, StatusCode::OK, "{body}");

        db.edit_user(ALICE, |user| user.capabilities = HashSet::new());

        let (status, body) = app.list_users(&alice).await;
        assert_ne!(status, StatusCode::OK);
        assert!(body.contains("Insufficient permissions"), "{body}");
        assert_eq!(app.whoami(&alice).await, "alice");
    }

    #[tokio::test]
    async fn removed_user_is_anonymous_on_the_next_request() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let bob = app.sign_in(BOB).await;
        assert_eq!(app.whoami(&bob).await, "bob");

        db.removed_users.lock().unwrap().insert(BOB);

        assert_eq!(app.whoami(&bob).await, "anonymous");
    }

    #[tokio::test]
    async fn failed_user_lookup_is_not_remembered() {
        let db = Arc::new(FakeDb::default());
        let app = TestApp::start(&db).await;
        let bob = app.sign_in(BOB).await;
        assert_eq!(app.whoami(&bob).await, "bob");
        // Restart, so that nothing about Bob is held in memory and the failing
        // lookup is the one a user cache would keep.
        let app = TestApp::start(&db).await;

        *db.fail_next_lookup.lock().unwrap() = true;

        assert_eq!(app.whoami(&bob).await, "anonymous");
        assert_eq!(app.whoami(&bob).await, "bob");
    }
}

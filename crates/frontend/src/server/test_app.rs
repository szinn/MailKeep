//! Test server with the real pages, server functions and session layers, over
//! an in-memory users and sessions database.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use axum::{
    Router,
    body::Body,
    extract::{Extension, Path, State},
    http::{HeaderMap, Method, Request, StatusCode, header},
    middleware::{Next, from_fn_with_state},
    response::Response,
    routing::get,
};
use axum_session_auth::Authentication;
use dioxus::server::{DioxusRouterExt, ServeConfig};
use futures::future::BoxFuture;
use mk_core::{
    Error, RepositoryError,
    account::repository::MockAccountRepository,
    auth::{NewSession, Session, repository::MockSessionRepository},
    create_services,
    repository::testing::default_repository_service_builder,
    test_support::default_external_services_builder,
    types::Capability,
    user::{OidcIdentity, User, UserId, UserToken, repository::user::MockUserRepository},
};
use tokio::sync::Notify;
use tower::ServiceExt;

use crate::{
    FrontendConfig, MailKeepFrontend,
    server::{
        AuthSession, BackendSessionPool, OidcClientCell,
        fake_provider::{FakeProvider, config_for},
        oidc::oidc_router,
        session_pool::{start_session_store, with_session_layers},
    },
};

pub(crate) const ALICE: UserId = 1;
pub(crate) const BOB: UserId = 2;
pub(crate) const CAROL: UserId = 3;
pub(crate) const DAVE: UserId = 4;

/// Everyone's starting password.
pub(crate) const PASSWORD: &str = "old password";
pub(crate) const NEW_PASSWORD: &str = "new password";

/// Hashed once, because hashing is slow by design.
pub(crate) static PASSWORD_HASH: LazyLock<String> = LazyLock::new(|| User::encrypt_password(PASSWORD).unwrap());

/// In-memory users and sessions tables, with hooks for pausing at the
/// points where a concurrent request can race with ending sessions.
#[derive(Default)]
pub(crate) struct FakeDb {
    pub(crate) rows: Mutex<HashMap<String, NewSession>>,
    /// Runs once, after the next `load` has read its row.
    pub(crate) after_load: Mutex<Option<BoxFuture<'static, ()>>>,
    /// Saved once, straight after the first delete of a user's sessions.
    pub(crate) late_save: Mutex<Option<NewSession>>,
    /// Runs once, before the second delete of a user's sessions.
    pub(crate) before_second_delete: Mutex<Option<BoxFuture<'static, ()>>>,
    /// Makes the second delete of a user's sessions fail.
    pub(crate) fail_second_delete: Mutex<bool>,
    /// Counts the deletes of a user's sessions.
    pub(crate) deletes: Mutex<usize>,
    /// Users whose SSO link was cleared.
    pub(crate) cleared_links: Mutex<Vec<UserId>>,
    /// Users that have changed since the start.
    pub(crate) changed_users: Mutex<HashMap<UserId, User>>,
    pub(crate) removed_users: Mutex<HashSet<UserId>>,
    /// Makes this user an Admin just before the next save of any user.
    pub(crate) promote_before_save: Mutex<Option<UserId>>,
    /// Makes the next user lookup fail.
    pub(crate) fail_next_lookup: Mutex<bool>,
    /// Makes saving and deleting a session fail, as when another program
    /// keeps the database locked.
    pub(crate) fail_session_writes: Mutex<bool>,
    /// How many of the next session loads fail in the same way.
    pub(crate) failing_session_loads: Mutex<usize>,
    /// Sessions whose stored values can't be read. As in the real repository,
    /// these load as missing until they are saved again.
    pub(crate) unreadable_sessions: Mutex<HashSet<String>>,
}

impl FakeDb {
    /// Alice and Dave start as Admins, Bob as an ordinary user and Carol as
    /// a Super Admin.
    pub(crate) fn user(&self, id: UserId) -> Option<User> {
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

    fn users(&self) -> impl Iterator<Item = User> {
        [ALICE, BOB, CAROL, DAVE].into_iter().filter_map(|id| self.user(id))
    }

    fn user_by_name(&self, username: &str) -> Option<User> {
        self.users().find(|user| user.username.eq_ignore_ascii_case(username))
    }

    /// Links a user to an SSO identity, unless they already have one.
    fn link_identity(&self, id: UserId, identity: &OidcIdentity) -> bool {
        if self.user(id).is_none_or(|user| user.oidc_identity.is_some()) {
            return false;
        }
        self.edit_user(id, |user| {
            user.oidc_identity = Some(identity.clone());
            user.version += 1;
        });
        true
    }

    /// Changes a user directly, as test setup.
    pub(crate) fn edit_user(&self, id: UserId, edit: impl FnOnce(&mut User)) {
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
    pub(crate) fn expire_sessions(&self) {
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

    pub(crate) fn session_ids(&self, user_id: UserId) -> Vec<String> {
        let rows = self.rows.lock().unwrap();
        rows.values().filter(|s| s.user_id == Some(user_id)).map(|s| s.id.clone()).collect()
    }

    pub(crate) fn store(&self, session: NewSession) -> Session {
        self.unreadable_sessions.lock().unwrap().remove(&session.id);
        self.rows.lock().unwrap().insert(session.id.clone(), session.clone());
        to_session(session)
    }

    async fn load(&self, id: String) -> Result<Option<Session>, Error> {
        {
            let mut failing = self.failing_session_loads.lock().unwrap();
            if *failing > 0 {
                *failing -= 1;
                return Err(Error::RepositoryError(RepositoryError::Busy("database is locked".into())));
            }
        }
        if self.unreadable_sessions.lock().unwrap().contains(&id) {
            return Ok(None);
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
        let users = fake.users().collect();
        Box::pin(async move { Ok(users) })
    });
    let fake = db.clone();
    repo.expect_update_user().returning(move |_, user| {
        let result = fake.update_user(user);
        Box::pin(async move { result })
    });
    let fake = db.clone();
    repo.expect_find_by_email().returning(move |_, email| {
        let user = fake.users().find(|user| user.email_address == *email);
        Box::pin(async move { Ok(user) })
    });
    let fake = db.clone();
    repo.expect_find_by_oidc_identity().returning(move |_, identity| {
        let user = fake.users().find(|user| user.oidc_identity.as_ref() == Some(identity));
        Box::pin(async move { Ok(user) })
    });
    let fake = db.clone();
    repo.expect_link_oidc_identity().returning(move |_, id, identity| {
        let linked = fake.link_identity(id, identity);
        Box::pin(async move { Ok(linked) })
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
pub(crate) fn session_pool(db: &Arc<FakeDb>) -> BackendSessionPool {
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
pub(crate) struct Hold {
    pub(crate) entered: Notify,
    pub(crate) release: Notify,
}

pub(crate) struct TestApp {
    pub(crate) router: Router,
    pub(crate) hold: Arc<Hold>,
    /// Removes the next request's session from memory just before its handler
    /// runs, as a parallel request whose load failed can do.
    pub(crate) lose_next_session: Arc<AtomicBool>,
}

impl TestApp {
    /// Starts a server over `db` with the default `base_url`, and with
    /// nothing in the session layer's memory yet.
    pub(crate) async fn start(db: &Arc<FakeDb>) -> Self {
        Self::start_at(db, &FrontendConfig::default().base_url).await
    }

    /// Like `start`, with a chosen `base_url`.
    pub(crate) async fn start_at(db: &Arc<FakeDb>, base_url: &str) -> Self {
        Self::build(db, base_url, None).await
    }

    /// Like `start_at`, with SSO through `provider`.
    pub(crate) async fn start_with_sso(db: &Arc<FakeDb>, base_url: &str, provider: &FakeProvider) -> Self {
        let oidc_cell = OidcClientCell::new(config_for(&provider.base), base_url.to_owned());
        Self::build(db, base_url, Some(oidc_cell)).await
    }

    async fn build(db: &Arc<FakeDb>, base_url: &str, oidc_cell: Option<OidcClientCell>) -> Self {
        let pool = session_pool(db);
        let store = start_session_store(pool.clone(), base_url).await.unwrap();
        let hold = Arc::new(Hold::default());

        let mut router = Router::new()
            .route("/login/{id}", get(login))
            .route("/whoami", get(whoami))
            .route("/hold", get(hold_open))
            .route("/save", get(save))
            .merge(Router::new().serve_api_application(ServeConfig::new(), MailKeepFrontend));
        if let Some(cell) = oidc_cell {
            router = router.merge(oidc_router()).layer(Extension(Arc::new(cell)));
        }
        let lose_next_session = Arc::new(AtomicBool::default());
        let router = router
            .layer(Extension(pool.core_services))
            .layer(Extension(hold.clone()))
            .layer(from_fn_with_state(lose_next_session.clone(), lose_session));
        let router = with_session_layers(router, store);
        Self {
            router,
            hold,
            lose_next_session,
        }
    }

    /// Sends a request and returns the session cookie and body it answers
    /// with.
    pub(crate) async fn send(&self, path: &str, cookie: Option<&str>) -> (String, String) {
        send(self.router.clone(), path.to_owned(), cookie.map(ToOwned::to_owned)).await
    }

    /// Signs in from a new browser and returns its session cookie.
    pub(crate) async fn sign_in(&self, user_id: UserId) -> String {
        self.send(&format!("/login/{user_id}"), None).await.0
    }

    pub(crate) async fn whoami(&self, cookie: &str) -> String {
        self.send("/whoami", Some(cookie)).await.1
    }

    /// Calls a server function and returns its status and body.
    async fn call(&self, path: &str, cookie: &str, args: serde_json::Value) -> (StatusCode, String) {
        let (status, body, _) = self.call_from(path, Some(cookie), args).await;
        (status, body)
    }

    /// Calls a server function, from a new browser if there is no cookie,
    /// and returns its status, body and session cookie.
    pub(crate) async fn call_from(&self, path: &str, cookie: Option<&str>, args: serde_json::Value) -> (StatusCode, String, String) {
        let response = self.request(Method::POST, path, cookie, args).await;
        let status = response.status();
        let cookie = session_cookie(response.headers());
        (status, body_text(response.into_body()).await, cookie)
    }

    /// Sends a request with a JSON body, from a new browser if there is no
    /// cookie.
    pub(crate) async fn request(&self, method: Method, path: &str, cookie: Option<&str>, args: serde_json::Value) -> Response {
        let mut request = Request::builder().method(method).uri(path).header(header::CONTENT_TYPE, "application/json");
        if let Some(cookie) = cookie {
            request = request.header(header::COOKIE, cookie);
        }
        self.router.clone().oneshot(request.body(Body::from(args.to_string())).unwrap()).await.unwrap()
    }

    /// Sends a GET request that must be answered with a redirect, and
    /// returns its address and the session cookie.
    pub(crate) async fn redirect(&self, path: &str, cookie: Option<&str>) -> (String, String) {
        let response = self.request(Method::GET, path, cookie, serde_json::json!({})).await;
        assert!(response.status().is_redirection(), "{path}: {}", response.status());
        let location = response.headers()[header::LOCATION].to_str().unwrap().to_owned();
        (location, session_cookie(response.headers()))
    }

    /// Calls `perform_login` from a new browser and returns its status,
    /// body and session cookie.
    pub(crate) async fn try_login(&self, username: &str, password: &str) -> (StatusCode, String, String) {
        let args = serde_json::json!({ "username": username, "password": password });
        self.call_from("/api/v1/auth/login", None, args).await
    }

    /// Calls `logout` and returns its status, body and session cookie.
    pub(crate) async fn try_sign_out(&self, cookie: &str) -> (StatusCode, String, String) {
        let response = self.request(Method::PUT, "/api/v1/logout", Some(cookie), serde_json::json!({})).await;
        let status = response.status();
        let cookie = session_cookie(response.headers());
        (status, body_text(response.into_body()).await, cookie)
    }

    /// Calls `change_initial_password` and returns its status, body and
    /// session cookie.
    pub(crate) async fn try_forced_change(&self, cookie: Option<&str>, username: &str, current: &str, new: &str) -> (StatusCode, String, String) {
        let args = serde_json::json!({ "username": username, "current_password": current, "new_password": new });
        self.call_from("/api/v1/auth/change_initial_password", cookie, args).await
    }

    /// Calls `admin_clear_user_sso` and returns its status and body.
    pub(crate) async fn try_clear(&self, cookie: &str, user_id: UserId) -> (StatusCode, String) {
        let args = serde_json::json!({ "token": UserToken::new(user_id).to_string() });
        self.call("/api/v1/admin/users/clear-sso", cookie, args).await
    }

    /// Calls `admin_delete_user` and returns its status and body.
    pub(crate) async fn try_delete(&self, cookie: &str, user_id: UserId) -> (StatusCode, String) {
        self.try_delete_token(cookie, &UserToken::new(user_id).to_string()).await
    }

    pub(crate) async fn try_delete_token(&self, cookie: &str, token: &str) -> (StatusCode, String) {
        let args = serde_json::json!({ "token": token });
        self.call("/api/v1/admin/users/delete", cookie, args).await
    }

    /// Calls `admin_update_user` with the given role and returns its
    /// status, body and session cookie.
    pub(crate) async fn try_admin_update(&self, cookie: &str, token: &str, role: &[&str], password: Option<&str>) -> (StatusCode, String, String) {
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
    pub(crate) async fn try_reset_bob(&self, cookie: &str) -> (StatusCode, String) {
        let (status, body, _) = self.try_admin_update(cookie, &UserToken::new(BOB).to_string(), &[], Some(NEW_PASSWORD)).await;
        (status, body)
    }

    /// Calls the profile page's `change_password` and returns its status,
    /// body and session cookie.
    pub(crate) async fn try_change_password(&self, cookie: &str, current: &str) -> (StatusCode, String, String) {
        let args = serde_json::json!({ "current": current, "new_password": NEW_PASSWORD });
        self.call_from("/api/v1/profile/change-password", Some(cookie), args).await
    }

    /// Sends a request that writes its session row, from memory if the
    /// session is still there. An evicted session comes back as a new,
    /// anonymous one, which `FakeDb::session_ids` doesn't count.
    pub(crate) async fn save(&self, cookie: &str) {
        self.send("/save", Some(cookie)).await;
    }

    /// Calls `list_users_admin` and returns its status and body.
    pub(crate) async fn list_users(&self, cookie: &str) -> (StatusCode, String) {
        self.call("/api/v1/admin/users/list", cookie, serde_json::json!({})).await
    }

    pub(crate) async fn clear(&self, cookie: &str, user_id: UserId) {
        let (status, body) = self.try_clear(cookie, user_id).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
}

pub(crate) async fn send(router: Router, path: String, cookie: Option<String>) -> (String, String) {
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
pub(crate) fn session_cookie(headers: &HeaderMap) -> String {
    headers
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().unwrap().split(';').next())
        .find(|value| value.starts_with("session="))
        .expect("session cookie")
        .to_owned()
}

pub(crate) async fn body_text(body: Body) -> String {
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

/// Runs inside the session layers, so the session has passed their checks.
async fn lose_session(State(lose): State<Arc<AtomicBool>>, auth_session: AuthSession, request: Request<Body>, next: Next) -> Response {
    if lose.swap(false, Ordering::Relaxed) {
        let session = auth_session.session;
        session.get_store().force_memory_remove_session(session.get_session_id()).unwrap();
    }
    next.run(request).await
}

async fn hold_open(Extension(hold): Extension<Arc<Hold>>) {
    hold.entered.notify_one();
    hold.release.notified().await;
}

async fn save(auth_session: AuthSession) {
    auth_session.session.update();
}

use dioxus::prelude::*;
#[cfg(feature = "server")]
use {
    crate::routes::server_helpers::to_server_err,
    crate::server::{AuthSession, OidcClientCell, change_password_and_end_sessions},
    mk_core::{
        CoreServices,
        types::{Capabilities, Capability},
        user::{NewUser, User},
    },
    std::collections::HashSet,
    std::sync::Arc,
};

use crate::{
    Route,
    components::{LoginForm, RegisterAdminForm, TemporaryCredentials},
};

/// Refusal for credentials that don't work, whatever the reason.
const INVALID_LOGIN: &str = "Invalid username or password";

/// What the login form needs to show the SSO button.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct SsoConfig {
    pub(crate) label: String,
    /// The button's address.
    pub(crate) start_url: String,
}

/// Returns the SSO sign-in button's label and address, or `None` if SSO is not
/// configured or is currently unavailable (e.g. the IdP is unreachable).
/// Attempts OIDC discovery on demand via [`OidcClientCell::ensure_client`] if
/// it hasn't succeeded yet, so a recovered IdP is picked up on the next
/// login-page load without restarting the server.
#[get(
    "/api/v1/sso/config",
    oidc_cell: Option<axum::Extension<Arc<OidcClientCell>>>,
)]
pub(crate) async fn get_sso_config() -> Result<Option<SsoConfig>, ServerFnError> {
    let Some(axum::Extension(cell)) = oidc_cell else {
        return Ok(None);
    };
    if cell.ensure_client().await.is_some() {
        Ok(Some(SsoConfig {
            label: cell.config().button_label().to_owned(),
            start_url: cell.start_url(),
        }))
    } else {
        Ok(None)
    }
}

/// Returns `true` if at least one user exists, so the landing page can decide
/// whether to render the login form or the bootstrap-admin form.
#[get(
    "/api/v1/bootstrap/has_users",
    core_services: axum::Extension<Arc<CoreServices>>,
)]
async fn has_any_user() -> Result<bool, ServerFnError> {
    let users = core_services.user_service.list_users(None, Some(1)).await.map_err(to_server_err)?;
    Ok(!users.is_empty())
}

/// The result of a login with valid credentials.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) enum LoginOutcome {
    /// The session is established.
    LoggedIn,
    /// There is no session until the user completes
    /// [`change_initial_password`].
    MustChangePassword,
}

/// Authenticates a user by username/password. Invalid credentials are an
/// error.
#[post(
    "/api/v1/auth/login",
    auth_session: axum::Extension<AuthSession>,
    core_services: axum::Extension<Arc<CoreServices>>,
)]
pub(crate) async fn perform_login(username: String, password: String) -> Result<LoginOutcome, ServerFnError> {
    let user = core_services
        .auth_service
        .is_valid_login(&username, &password)
        .await
        .map_err(to_server_err)?
        .ok_or_else(|| ServerFnError::new(INVALID_LOGIN))?;

    if user.change_password_on_login {
        return Ok(LoginOutcome::MustChangePassword);
    }

    auth_session.login_user(user.id);
    Ok(LoginOutcome::LoggedIn)
}

/// Creates the initial administrator. Fails if any user already exists, so this
/// can only run once during initial bootstrap.
#[post(
    "/api/v1/bootstrap/register_admin",
    auth_session: axum::Extension<AuthSession>,
    core_services: axum::Extension<Arc<CoreServices>>,
)]
pub(crate) async fn register_admin(username: String, full_name: String, password: String, email: String) -> Result<(), ServerFnError> {
    let existing = core_services.user_service.list_users(None, Some(1)).await.map_err(to_server_err)?;
    if !existing.is_empty() {
        return Err(ServerFnError::new("Admin already exists"));
    }

    let mut capabilities: Capabilities = HashSet::new();
    capabilities.insert(Capability::SuperAdmin);

    let new_user = NewUser::new(username, password, email, capabilities, full_name, false).map_err(to_server_err)?;
    let user = core_services.user_service.add_user(new_user).await.map_err(to_server_err)?;
    auth_session.login_user(user.id);
    Ok(())
}

/// Completes a forced password change, ends the user's other sessions and signs
/// them in.
///
/// The caller usually has no session, so `current_password`, the temporary
/// password, is what proves who they are. An unknown user, a wrong password and
/// a user with no change pending all get the same error, so that the endpoint
/// doesn't reveal which it was.
#[post(
    "/api/v1/auth/change_initial_password",
    auth_session: axum::Extension<AuthSession>,
    core_services: axum::Extension<Arc<CoreServices>>,
)]
async fn change_initial_password(username: String, current_password: String, new_password: String) -> Result<(), ServerFnError> {
    let user = core_services
        .auth_service
        .is_valid_login(&username, &current_password)
        .await
        .map_err(to_server_err)?
        .filter(|user| user.change_password_on_login)
        .ok_or_else(|| ServerFnError::new(INVALID_LOGIN))?;

    if new_password.trim().is_empty() {
        return Err(ServerFnError::new("Password must not be empty"));
    }
    if new_password == current_password {
        return Err(ServerFnError::new("New password must be different from the temporary password"));
    }

    let new_hash = User::encrypt_password(&new_password).map_err(to_server_err)?;
    let user_id = user.id;
    let actor = user.username.clone();
    change_password_and_end_sessions(
        &core_services,
        auth_session.session.get_store(),
        &actor,
        User {
            password_hash: new_hash,
            change_password_on_login: false,
            ..user
        },
        Some(&auth_session.session.get_session_id()),
    )
    .await
    .map_err(to_server_err)?;

    auth_session.login_user(user_id);
    Ok(())
}

#[component]
pub(crate) fn LandingPage(login_failed: Option<u8>) -> Element {
    let navigator = use_navigator();
    let has_users = use_server_future(has_any_user)?;
    let mut must_change: Signal<Option<TemporaryCredentials>> = use_signal(|| None);

    // Why the forced change sent the user back to the login form.
    let mut rejected: Signal<Option<String>> = use_signal(|| None);

    let initial_error = rejected().or_else(|| login_failed.map(|_| "Sign-in failed. Please try again.".to_string()));

    let show_bootstrap = matches!(has_users(), Some(Ok(false)));

    rsx! {
        div { class: "min-h-screen flex items-center justify-center bg-gray-100 dark:bg-slate-900 p-4",
            if let Some(credentials) = must_change() {
                ChangeInitialPasswordForm {
                    credentials,
                    on_done: move |()| {
                        must_change.set(None);
                        navigator.replace(Route::HomePage {});
                    },
                    on_rejected: move |message| {
                        rejected.set(Some(message));
                        must_change.set(None);
                    },
                }
            } else if show_bootstrap {
                RegisterAdminForm {}
            } else {
                LoginForm {
                    initial_error,
                    on_must_change: move |credentials| {
                        rejected.set(None);
                        must_change.set(Some(credentials));
                    },
                }
            }
        }
    }
}

/// Asks for a new password to replace the temporary one in `credentials`.
///
/// `on_rejected` gets the message to show when `credentials` no longer work,
/// for example after another reset. Retrying here can't succeed.
#[component]
fn ChangeInitialPasswordForm(credentials: TemporaryCredentials, on_done: EventHandler<()>, on_rejected: EventHandler<String>) -> Element {
    let mut new_password = use_signal(String::new);
    let mut confirm = use_signal(String::new);
    let mut error_msg: Signal<Option<String>> = use_signal(|| None);
    let mut saving = use_signal(|| false);

    rsx! {
        div { class: "bg-white dark:bg-slate-800 rounded-2xl shadow-lg w-full max-w-md p-8",
            h2 { class: "text-xl font-semibold text-gray-900 dark:text-slate-100 mb-1 text-center",
                "Set a new password"
            }
            p { class: "text-sm text-gray-500 dark:text-slate-400 text-center mb-6",
                "Your account requires a new password before continuing."
            }
            if let Some(msg) = error_msg() {
                div { class: "mb-4 p-3 bg-red-50 dark:bg-red-950 border border-red-200 dark:border-red-800 text-red-700 dark:text-red-300 rounded-lg text-sm",
                    "{msg}"
                }
            }
            div { class: "mb-4",
                label { class: "block text-sm font-medium text-gray-700 dark:text-slate-300 mb-1", "New password" }
                input {
                    r#type: "password",
                    class: "w-full px-3 py-2 border border-gray-300 dark:border-slate-600 rounded-lg bg-white dark:bg-slate-700 text-gray-900 dark:text-slate-100",
                    value: new_password,
                    oninput: move |e| new_password.set(e.value()),
                    disabled: saving,
                }
            }
            div { class: "mb-4",
                label { class: "block text-sm font-medium text-gray-700 dark:text-slate-300 mb-1", "Confirm new password" }
                input {
                    r#type: "password",
                    class: "w-full px-3 py-2 border border-gray-300 dark:border-slate-600 rounded-lg bg-white dark:bg-slate-700 text-gray-900 dark:text-slate-100",
                    value: confirm,
                    oninput: move |e| confirm.set(e.value()),
                    disabled: saving,
                }
            }
            button {
                class: "w-full py-2 px-4 bg-indigo-600 hover:bg-indigo-700 disabled:bg-indigo-400 text-white font-semibold rounded-lg",
                disabled: saving,
                onclick: {
                    let credentials = credentials.clone();
                    move |_| {
                        let np = new_password();
                        let cp = confirm();
                        if np != cp {
                            error_msg.set(Some("Passwords do not match.".to_string()));
                            return;
                        }
                        error_msg.set(None);
                        saving.set(true);
                        let TemporaryCredentials { username, password } = credentials.clone();
                        spawn(async move {
                            match change_initial_password(username, password, np).await {
                                Ok(()) => on_done.call(()),
                                Err(ServerFnError::ServerError { message, .. }) if message == INVALID_LOGIN => {
                                    on_rejected.call(message);
                                }
                                Err(ServerFnError::ServerError { message, .. }) => {
                                    error_msg.set(Some(message));
                                    saving.set(false);
                                }
                                Err(e) => {
                                    error_msg.set(Some(e.to_string()));
                                    saving.set(false);
                                }
                            }
                        });
                    }
                },
                if saving() { "Saving…" } else { "Set password" }
            }
        }
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use std::sync::Arc;

    use axum::http::Method;
    use serde_json::json;

    use crate::server::{
        fake_provider::FakeProvider,
        test_app::{FakeDb, TestApp, body_text},
    };

    async fn get(app: &TestApp, path: &str) -> String {
        body_text(app.request(Method::GET, path, None, json!({})).await.into_body()).await
    }

    #[tokio::test]
    async fn sso_button_links_to_the_base_url() {
        let provider = FakeProvider::healthy("").await;

        for base_url in ["https://mailkeep.example.com", "https://mailkeep.example.com/"] {
            let app = TestApp::start_with_sso(&Arc::new(FakeDb::default()), base_url, &provider).await;

            let config: serde_json::Value = serde_json::from_str(&get(&app, "/api/v1/sso/config").await).unwrap();
            let page = get(&app, "/login").await;

            let start_url = "https://mailkeep.example.com/auth/oidc/start";
            assert_eq!(config, json!({ "label": "Sign in with SSO", "start_url": start_url }), "{base_url}");
            assert!(page.contains(&format!("href=\"{start_url}\"")), "{base_url}: {page}");
        }
    }
}

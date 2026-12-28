//! Addresses for monitoring. They need no sign-in, so they answer with fixed
//! words only: errors and folders are in the log.

use std::sync::Arc;

use axum::{Router, http::StatusCode, routing::get};
use mk_core::health::{HealthService, HealthStatus};

/// Adds the addresses to `app`, outside its layers, so that they never load or
/// start a session.
pub(crate) fn with_health_routes(app: Router, health: Arc<dyn HealthService>) -> Router {
    let for_statusz = health.clone();
    Router::new()
        // Fails only if the server doesn't answer. Whoever restarts the server
        // asks here, and a restart repairs nothing that the others report.
        .route("/healthz", get(async || StatusCode::OK))
        .route("/readyz", get(async move || readyz(health.status())))
        .route("/statusz", get(async move || statusz(for_statusz.status())))
        .merge(app)
}

/// Fails only if no page works, because the whole site is then taken offline.
fn readyz(status: HealthStatus) -> (StatusCode, &'static str) {
    if status.database_readable {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

/// Fails if anything needs a person to look at it.
fn statusz(status: HealthStatus) -> (StatusCode, &'static str) {
    match (status.database_works, status.storage_works) {
        (true, true) => (StatusCode::OK, "ok"),
        (false, true) => (StatusCode::SERVICE_UNAVAILABLE, "not working: database"),
        (true, false) => (StatusCode::SERVICE_UNAVAILABLE, "not working: storage"),
        (false, false) => (StatusCode::SERVICE_UNAVAILABLE, "not working: database, storage"),
    }
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{Body, to_bytes},
        http::{HeaderValue, Request, header},
        response::Response,
    };
    use mk_core::health::MockHealthService;
    use tower::{ServiceBuilder, ServiceExt};

    use super::*;

    const COOKIE: HeaderValue = HeaderValue::from_static("session=1");

    /// The addresses beside an app that gives every visitor a cookie.
    async fn get_from(status: HealthStatus, path: &str) -> Response {
        let mut health = MockHealthService::new();
        health.expect_status().return_const(status);
        let session = ServiceBuilder::new().map_response(|mut response: Response| {
            response.headers_mut().insert(header::SET_COOKIE, COOKIE);
            response
        });
        let app = Router::new().route("/", get(|| async { "page" })).layer(session);
        let router = with_health_routes(app, Arc::new(health));
        router.oneshot(Request::get(path).body(Body::empty()).unwrap()).await.unwrap()
    }

    async fn answer(status: HealthStatus, path: &str) -> (u16, String) {
        let response = get_from(status, path).await;
        assert!(!response.headers().contains_key(header::SET_COOKIE), "{path}");
        let code = response.status().as_u16();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (code, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn each_address_answers_with_its_status_and_exact_text() {
        const READY: (u16, &str) = (200, "ready");
        const NOT_READY: (u16, &str) = (503, "not ready");
        const DATABASE: (u16, &str) = (503, "not working: database");
        const STORAGE: (u16, &str) = (503, "not working: storage");
        const BOTH: (u16, &str) = (503, "not working: database, storage");

        for ((database_readable, database_works, storage_works), readyz, statusz) in [
            ((true, true, true), READY, (200, "ok")),
            ((true, true, false), READY, STORAGE),
            ((true, false, true), READY, DATABASE),
            ((true, false, false), READY, BOTH),
            ((false, false, true), NOT_READY, DATABASE),
            ((false, false, false), NOT_READY, BOTH),
        ] {
            let status = HealthStatus {
                database_readable,
                database_works,
                storage_works,
            };
            for (path, (code, text)) in [("/healthz", (200, "")), ("/readyz", readyz), ("/statusz", statusz)] {
                assert_eq!(answer(status, path).await, (code, text.to_owned()), "{path}, {status:?}");
            }
        }
    }

    #[tokio::test]
    async fn the_app_still_answers_everything_else_and_texts_are_plain() {
        let status = HealthStatus {
            database_readable: true,
            database_works: true,
            storage_works: true,
        };
        assert_eq!(get_from(status, "/").await.headers()[header::SET_COOKIE], COOKIE);
        for path in ["/readyz", "/statusz"] {
            let response = get_from(status, path).await;
            assert_eq!(response.headers()[header::CONTENT_TYPE], "text/plain; charset=utf-8", "{path}");
        }
    }
}

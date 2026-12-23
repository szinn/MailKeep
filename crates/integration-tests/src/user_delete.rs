//! Integration test for deleting a user together with their sessions, against
//! a real sqlite::memory: database.

use std::collections::HashSet;

use chrono::{Duration, Utc};
use mk_core::{
    auth::NewSession,
    types::Capability,
    user::{NewUser, User},
};

use crate::{context::TestContext, setup};

async fn make_user(ctx: &TestContext, username: &str, capabilities: HashSet<Capability>) -> User {
    let email = format!("{username}@example.com");
    let new_user = NewUser::new(username, "password-hash", email, capabilities, "Test User", false).unwrap();
    ctx.services.user_service.add_user(new_user).await.unwrap()
}

async fn make_session(ctx: &TestContext, id: &str, user: &User) {
    let session = NewSession::new(id, "{}", Utc::now() + Duration::hours(1)).unwrap().with_user_id(Some(user.id));
    ctx.services.auth_service.store(session).await.unwrap();
}

#[tokio::test]
async fn deleting_a_user_deletes_only_their_sessions() {
    let ctx = setup().await;
    let alice = make_user(&ctx, "alice", HashSet::from([Capability::Admin])).await;
    let bob = make_user(&ctx, "bob", HashSet::new()).await;
    make_session(&ctx, "alice-phone", &alice).await;
    make_session(&ctx, "bob-laptop", &bob).await;
    make_session(&ctx, "bob-phone", &bob).await;

    let mut deleted = ctx.services.user_service.delete_user(alice.id, bob.id).await.unwrap();

    deleted.sort();
    assert_eq!(deleted, ["bob-laptop", "bob-phone"]);
    assert!(ctx.services.user_service.find_by_id(bob.id).await.unwrap().is_none());
    assert!(ctx.services.user_service.find_by_id(alice.id).await.unwrap().is_some());
    assert_eq!(ctx.services.auth_service.get_ids().await.unwrap(), ["alice-phone"]);
}

//! The server beside another program that is writing to the same database.

use std::{collections::HashSet, sync::Arc, time::Duration};

use chrono::Utc;
use mk_core::{
    CoreServices,
    account::{AccountId, CreateAccountParams},
    auth::NewSession,
    create_services,
    folder::{FolderId, NewFolderRequest},
    imap::{ImapServerConfig, TlsMode},
    message::{MessageFlags, ParsedAttachment, ParsedMessage},
    test_support::default_external_services_builder,
    types::{ContentHash, EmailAddress},
    user::NewUser,
};
use mk_database::{create_repository_service, open_database};
use secrecy::SecretString;
use tokio::{sync::Barrier, time::timeout};

/// axum_session treats a session it can't load as missing and saves an empty
/// one over it, which signs the user out for good.
#[tokio::test]
async fn sessions_can_be_read_while_another_program_writes() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
    let repos = create_repository_service(open_database(&url).await.unwrap()).await.unwrap();
    let services = create_services(default_external_services_builder().repository_service(repos).build().unwrap()).unwrap();
    let auth = &services.auth_service;
    let session = NewSession::new("phone", "{}", Utc::now() + chrono::Duration::hours(1)).unwrap();
    auth.store(session).await.unwrap();

    let other_program = create_repository_service(open_database(&url).await.unwrap()).await.unwrap();
    let tx = other_program.repository().begin().await.unwrap();
    other_program
        .job_repository()
        .enqueue_raw(&*tx, "test", serde_json::json!({}), 0)
        .await
        .unwrap();

    // Less than the 5 seconds that a write would wait.
    let reads = timeout(Duration::from_secs(2), async {
        let loaded = auth.load("phone").await.unwrap().map(|session| session.id);
        (
            loaded,
            auth.exists("phone").await.unwrap(),
            auth.count().await.unwrap(),
            auth.get_ids().await.unwrap(),
        )
    });
    let expected = (Some("phone".to_owned()), true, 1, vec!["phone".to_owned()]);
    assert_eq!(reads.await.expect("a read waited for the other program"), expected);
}

/// The parser gives up on a message if recording it breaks a constraint. That
/// must not happen just because another worker or program records it too.
#[tokio::test(flavor = "multi_thread")]
async fn recording_a_message_twice_at_once_breaks_no_constraint() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("test.sqlite").display());
    let mut programs = Vec::new();
    for _ in 0..2 {
        let repos = create_repository_service(open_database(&url).await.unwrap()).await.unwrap();
        programs.push(create_services(default_external_services_builder().repository_service(repos).build().unwrap()).unwrap());
    }
    let user = NewUser::new("alice", "hash", "alice@example.com", HashSet::new(), "Alice", false).unwrap();
    let user = programs[0].user_service.add_user(user).await.unwrap();
    let account_id = make_account(&programs[0], user.id).await;
    let folder_id = make_folder(&programs[0], account_id).await;

    for round in 0..50_u8 {
        // Four at once: two in each program.
        let start = Arc::new(Barrier::new(4));
        let recordings = [0, 1, 0, 1].map(|program| {
            let (services, start) = (programs[program].clone(), start.clone());
            tokio::spawn(async move {
                start.wait().await;
                let message = parsed_message(round);
                services
                    .message_service
                    .record_parsed_message(account_id, folder_id, 1, 1000, Utc::now(), MessageFlags::default(), message)
                    .await
            })
        });
        let mut created = 0;
        for recording in recordings {
            created += usize::from(recording.await.unwrap().unwrap().created);
        }
        assert_eq!(created, 1);
    }
}

async fn make_account(services: &CoreServices, user_id: u64) -> AccountId {
    let params = CreateAccountParams {
        user_id,
        display_name: "Test".into(),
        email_address: EmailAddress::new("alice@example.com").unwrap(),
        server: ImapServerConfig {
            host: "example.com".into(),
            port: 993,
            tls: TlsMode::Tls,
        },
        username: "alice".into(),
        password: SecretString::from("password".to_owned()),
    };
    services.account_service.create_account(params).await.unwrap().id
}

async fn make_folder(services: &CoreServices, account_id: AccountId) -> FolderId {
    let folder = NewFolderRequest {
        path: "INBOX".into(),
        display_name: None,
        special_use: None,
        uidvalidity: Some(1000),
    };
    services.folder_service.create_folders_for_account(account_id, vec![folder]).await.unwrap()[0].id
}

fn parsed_message(number: u8) -> ParsedMessage {
    ParsedMessage {
        rfc822_message_id: format!("<{number}@example.com>"),
        content_hash: ContentHash::compute(&[number]),
        subject: None,
        from_address: EmailAddress::new("alice@example.com").unwrap(),
        from_name: None,
        to_addresses: vec![],
        cc_addresses: vec![],
        bcc_addresses: vec![],
        reply_to_addresses: vec![],
        sent_date: None,
        in_reply_to: None,
        references: vec![],
        snippet: String::new(),
        size_bytes: 1,
        attachments: vec![ParsedAttachment {
            content_hash: ContentHash::compute(b"attachment"),
            filename: None,
            content_type: "text/plain".into(),
            size_bytes: 10,
            is_inline: false,
            content_id: None,
        }],
    }
}

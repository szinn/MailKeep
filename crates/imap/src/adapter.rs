//! [`ImapPort`] implementation. MK-6 ships `test_connection` and
//! `list_folders`; MK-7 (this task) adds the per-account sync lifecycle:
//! `start_account` spawns a background task that connects, SELECTs, and
//! fetches; `stop_account` cancels it and waits for its end; `status` reports
//! live health.

use std::{
    borrow::Cow,
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_imap::{Session, imap_proto::MailboxListData, types::NameAttribute};
use async_trait::async_trait;
use chrono::Utc;
use mk_core::{
    Error,
    account::AccountId,
    folder::FolderService,
    imap::{ImapConnectionParams, ImapCredentials, ImapPort, ImapServerConfig, RemoteFolder, SyncStatus, special_use_from_attributes},
    ingest::IngestService,
    message::MessageService,
    unreadable::UnreadableMessageService,
};
use rustls::ClientConfig;
use tokio::{sync::Mutex, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    account_handle::AccountHandle,
    commands::{self, Transport},
    connect::{connect_and_login, production_client_config},
    folder_sync::SyncContext,
    limits::{Limits, in_seconds},
    status::{TaskStatus, account_status, not_running_status},
    sync::{idle_task, poll_task},
};

/// Production IMAP adapter over async-imap + tokio-rustls.
///
/// Owns the long-lived per-account sync tasks and calls back into the injected
/// core services. It deliberately holds service trait objects (not `database`,
/// `crypto`, or `storage`) so the hexagonal boundary is preserved.
pub struct ImapAdapter {
    tls_config: Arc<ClientConfig>,
    ingest_service: Arc<dyn IngestService>,
    folder_service: Arc<dyn FolderService>,
    message_service: Arc<dyn MessageService>,
    unreadable_message_service: Arc<dyn UnreadableMessageService>,
    // Interval between poll passes over the non-IDLE folders.
    poll_interval: Duration,
    limits: Limits,
    /// Accounts stay here until their tasks have ended. Never locked while
    /// waiting for that, so that one account can't hold up the others.
    tracked: Mutex<HashMap<AccountId, Arc<AccountHandle>>>,
    /// Held by an account's start until it is done. Whoever waits for it gets
    /// it in the order of the calls, so the settings of the last start apply.
    starts: std::sync::Mutex<HashMap<AccountId, Arc<Mutex<()>>>>,
    /// Read and set only while `tracked` is locked.
    refuses_starts: AtomicBool,
}

impl ImapAdapter {
    /// Build the adapter with the production rustls config (webpki roots) and
    /// the injected core services.
    #[must_use]
    pub fn new(
        ingest_service: Arc<dyn IngestService>,
        folder_service: Arc<dyn FolderService>,
        message_service: Arc<dyn MessageService>,
        unreadable_message_service: Arc<dyn UnreadableMessageService>,
        poll_interval: Duration,
    ) -> Self {
        Self {
            tls_config: production_client_config(),
            ingest_service,
            folder_service,
            message_service,
            unreadable_message_service,
            poll_interval,
            limits: Limits::default(),
            tracked: Mutex::new(HashMap::new()),
            starts: std::sync::Mutex::default(),
            refuses_starts: AtomicBool::new(false),
        }
    }

    /// Probe-only constructor for the `mailkeep imap` diagnostic command, which
    /// uses only `test_connection`/`list_folders` (no sync services). Backed by
    /// nop services that panic if a sync method is reached. Never wire this
    /// into production sync.
    #[must_use]
    pub fn probe() -> Self {
        let (ingest_service, folder_service, message_service, unreadable_message_service) = crate::probe::nop_services();
        Self {
            tls_config: production_client_config(),
            ingest_service,
            folder_service,
            message_service,
            unreadable_message_service,
            poll_interval: Duration::from_secs(300),
            limits: Limits::default(),
            tracked: Mutex::new(HashMap::new()),
            starts: std::sync::Mutex::default(),
            refuses_starts: AtomicBool::new(false),
        }
    }

    /// Test-only constructor that injects a custom rustls config (e.g. one that
    /// trusts a self-signed greenmail cert) plus the sync services. Gated
    /// behind `test-support` so production builds cannot accidentally
    /// weaken trust. Used by the full-sync greenmail integration tests
    /// (MK-7 Task 7).
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn with_tls_config(
        ingest_service: Arc<dyn IngestService>,
        folder_service: Arc<dyn FolderService>,
        message_service: Arc<dyn MessageService>,
        unreadable_message_service: Arc<dyn UnreadableMessageService>,
        poll_interval: Duration,
        tls_config: Arc<ClientConfig>,
    ) -> Self {
        Self {
            tls_config,
            ingest_service,
            folder_service,
            message_service,
            unreadable_message_service,
            poll_interval,
            limits: Limits::default(),
            tracked: Mutex::new(HashMap::new()),
            starts: std::sync::Mutex::default(),
            refuses_starts: AtomicBool::new(false),
        }
    }

    /// Test-only probe constructor that injects a custom rustls config but uses
    /// nop sync services. For connectivity/LIST tests that never drive the sync
    /// lifecycle (e.g. the greenmail harness probe).
    #[cfg(feature = "test-support")]
    #[must_use]
    pub fn probe_with_tls_config(tls_config: Arc<ClientConfig>) -> Self {
        let (ingest_service, folder_service, message_service, unreadable_message_service) = crate::probe::nop_services();
        Self {
            tls_config,
            ingest_service,
            folder_service,
            message_service,
            unreadable_message_service,
            poll_interval: Duration::from_secs(300),
            limits: Limits::default(),
            tracked: Mutex::new(HashMap::new()),
            starts: std::sync::Mutex::default(),
            refuses_starts: AtomicBool::new(false),
        }
    }

    /// Starts the tasks that sync an account.
    fn spawn_tasks(&self, account_id: AccountId, params: ImapConnectionParams) -> AccountHandle {
        let ImapConnectionParams {
            server,
            credentials,
            folders,
            account_label,
        } = params;
        let context = |status: TaskStatus, cancel: CancellationToken| SyncContext {
            account_id,
            account_label: account_label.clone(),
            ingest: self.ingest_service.clone(),
            folders: self.folder_service.clone(),
            messages: self.message_service.clone(),
            unreadable: self.unreadable_message_service.clone(),
            clock: Arc::new(Utc::now),
            status,
            cancel,
            limits: self.limits,
        };
        let mut handle = AccountHandle::new();

        // The `idle_enabled` folder has a connection of its own, and the others
        // are polled on a second one. At most one folder is IDLE-enabled; if a
        // server somehow advertises more, the extras are polled, so that they
        // still get synced.
        let (idle_folders, poll_folders): (Vec<_>, Vec<_>) = folders.into_iter().partition(|f| f.idle_enabled);
        let mut idle_folders = idle_folders.into_iter();
        let idle_folder = idle_folders.next();
        let poll_folders: Vec<_> = poll_folders.into_iter().chain(idle_folders).collect();

        // The IDLE task's status comes first.
        if let Some(folder) = idle_folder {
            handle.spawn(|status, cancel| idle_task(context(status, cancel), server.clone(), credentials.clone(), self.tls_config.clone(), folder));
        }
        if !poll_folders.is_empty() {
            let tls = self.tls_config.clone();
            handle.spawn(|status, cancel| poll_task(context(status, cancel), server, credentials, tls, poll_folders, self.poll_interval));
        }
        handle
    }
}

/// Normalize a single LIST attribute to the lowercased, backslash-stripped name
/// that `core::special_use_from_attributes` expects (e.g. `\Sent` → `"sent"`,
/// `\Noselect` → `"noselect"`). async-imap parses RFC 6154 special-use flags
/// into typed variants; unknown flags arrive as `Extension`.
fn normalize_attribute(attr: &NameAttribute<'_>) -> String {
    match attr {
        NameAttribute::NoInferiors => "noinferiors".to_string(),
        NameAttribute::NoSelect => "noselect".to_string(),
        NameAttribute::Marked => "marked".to_string(),
        NameAttribute::Unmarked => "unmarked".to_string(),
        NameAttribute::All => "all".to_string(),
        NameAttribute::Archive => "archive".to_string(),
        NameAttribute::Drafts => "drafts".to_string(),
        NameAttribute::Flagged => "flagged".to_string(),
        NameAttribute::Junk => "junk".to_string(),
        NameAttribute::Sent => "sent".to_string(),
        NameAttribute::Trash => "trash".to_string(),
        // Extension flags carry the raw token, sometimes still
        // backslash-prefixed (e.g. `\HasChildren`); strip the leading backslash
        // and lowercase.
        NameAttribute::Extension(name) => name.trim_start_matches('\\').to_ascii_lowercase(),
        // `NameAttribute` is `#[non_exhaustive]`; treat any future flag as an
        // uncategorized structural attribute (its Debug rendering, normalized).
        other => format!("{other:?}").trim_start_matches('\\').to_ascii_lowercase(),
    }
}

/// Map one LIST entry to our `RemoteFolder`.
fn remote_folder(entry: MailboxListData<'_>) -> RemoteFolder {
    let attrs: Vec<String> = entry.name_attributes.iter().map(normalize_attribute).collect();
    let path = entry.name.into_owned();

    RemoteFolder {
        special_use: special_use_from_attributes(&path, &attrs),
        no_select: attrs.iter().any(|a| a == "noselect"),
        has_children: attrs.iter().any(|a| a == "haschildren"),
        delimiter: entry.delimiter.map(Cow::into_owned),
        path,
    }
}

/// The server's folders. An incomplete list is an error, since a folder missing
/// from it would be left out of the archive.
async fn remote_folders<T: Transport>(session: &mut Session<T>) -> Result<Vec<RemoteFolder>, Error> {
    let entries = commands::list(session, &CancellationToken::new())
        .await
        .map_err(|e| Error::Infrastructure(format!("IMAP LIST failed: {e}")))?;
    for entry in &entries {
        tracing::debug!(folder = %entry.name, attributes = ?entry.name_attributes, "IMAP LIST entry");
    }
    Ok(entries.into_iter().map(remote_folder).collect())
}

/// [`remote_folders`], for at most `limit`. A list that is cut short is an
/// error too.
async fn list_in_time<T: Transport>(session: &mut Session<T>, server: &ImapServerConfig, limit: Duration) -> Result<Vec<RemoteFolder>, Error> {
    timeout(limit, remote_folders(session)).await.unwrap_or_else(|_| {
        let ImapServerConfig { host, port, .. } = server;
        Err(Error::Infrastructure(format!(
            "listing the folders of {host}:{port} timed out after {}",
            in_seconds(limit)
        )))
    })
}

#[async_trait]
impl ImapPort for ImapAdapter {
    async fn test_connection(&self, server: &ImapServerConfig, creds: &ImapCredentials) -> Result<(), Error> {
        let mut session = connect_and_login(server, creds, self.tls_config.clone(), self.limits).await?;
        // Best-effort logout; a successful login already proves connectivity.
        if let Err(error) = commands::log_out(&mut session, self.limits.goodbye).await {
            tracing::debug!(%error, "IMAP logout failed after test_connection");
        }
        Ok(())
    }

    async fn list_folders(&self, server: &ImapServerConfig, creds: &ImapCredentials) -> Result<Vec<RemoteFolder>, Error> {
        let mut session = connect_and_login(server, creds, self.tls_config.clone(), self.limits).await?;

        let out = list_in_time(&mut session, server, self.limits.listing).await?;
        if let Err(error) = commands::log_out(&mut session, self.limits.goodbye).await {
            tracing::debug!(%error, "IMAP logout failed after list_folders");
        }
        Ok(out)
    }

    async fn start_account(&self, account_id: AccountId, params: ImapConnectionParams) -> Result<(), Error> {
        let start = self.starts.lock().expect("starts lock poisoned").entry(account_id).or_default().clone();
        let _turn = start.lock().await;
        loop {
            let old = {
                let mut tracked = self.tracked.lock().await;
                if self.refuses_starts.load(Ordering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                match tracked.get(&account_id) {
                    Some(old) if !old.has_stopped() => {
                        old.stop();
                        old.clone()
                    }
                    _ => {
                        tracked.insert(account_id, Arc::new(self.spawn_tasks(account_id, params)));
                        return Ok(());
                    }
                }
            };
            old.ended().await;
        }
    }

    async fn refuse_starts(&self) {
        let _tracked = self.tracked.lock().await;
        self.refuses_starts.store(true, Ordering::Relaxed);
    }

    async fn stop_account(&self, account_id: AccountId) -> Result<bool, Error> {
        let (handle, stopped) = {
            let tracked = self.tracked.lock().await;
            let Some(handle) = tracked.get(&account_id) else {
                return Ok(false);
            };
            (handle.clone(), handle.stop())
        };
        handle.ended().await;

        // Unless a new sync has started since.
        let mut tracked = self.tracked.lock().await;
        if tracked.get(&account_id).is_some_and(|handle| handle.has_stopped()) {
            tracked.remove(&account_id);
        }
        Ok(stopped)
    }

    async fn status(&self, account_id: AccountId) -> Result<SyncStatus, Error> {
        let handle = self.tracked.lock().await.get(&account_id).cloned();
        match handle {
            Some(handle) if !handle.is_stopping() => Ok(account_status(&handle.statuses).await),
            // What a sync that is being stopped last reported no longer says
            // anything about the account.
            _ => Ok(not_running_status()),
        }
    }

    async fn tracked_accounts(&self) -> Vec<AccountId> {
        let mut tracked = self.tracked.lock().await;
        // Left over if nobody waited for the end of a stop.
        tracked.retain(|_, handle| !handle.has_stopped());
        tracked.keys().copied().collect()
    }
}

#[cfg(test)]
mod tests {
    use mk_core::{
        folder::{FolderId, SpecialUse},
        imap::{FolderConfig, SyncState, TlsMode},
    };
    use secrecy::SecretString;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };

    use super::*;
    use crate::{
        folder_sync::{SyncMemory, sync_folder},
        test_server::{CRASHES_PARSER, Command, Folders, Reply, TestArchive, TestServer, any_server_config, in_time},
    };

    #[test]
    fn normalize_typed_special_use_attributes() {
        assert_eq!(normalize_attribute(&NameAttribute::Sent), "sent");
        assert_eq!(normalize_attribute(&NameAttribute::Drafts), "drafts");
        assert_eq!(normalize_attribute(&NameAttribute::Trash), "trash");
        assert_eq!(normalize_attribute(&NameAttribute::Archive), "archive");
        assert_eq!(normalize_attribute(&NameAttribute::Junk), "junk");
        assert_eq!(normalize_attribute(&NameAttribute::All), "all");
    }

    #[test]
    fn normalize_structural_attributes() {
        assert_eq!(normalize_attribute(&NameAttribute::NoSelect), "noselect");
        assert_eq!(normalize_attribute(&NameAttribute::NoInferiors), "noinferiors");
        assert_eq!(normalize_attribute(&NameAttribute::Marked), "marked");
        assert_eq!(normalize_attribute(&NameAttribute::Unmarked), "unmarked");
    }

    #[test]
    fn normalize_extension_strips_backslash_and_lowercases() {
        // Servers that don't have first-class parsing land structural flags
        // such as \HasChildren in Extension; ensure they normalize for
        // our checks.
        assert_eq!(normalize_attribute(&NameAttribute::Extension(Cow::Borrowed("\\HasChildren"))), "haschildren");
        assert_eq!(
            normalize_attribute(&NameAttribute::Extension(Cow::Borrowed("\\HasNoChildren"))),
            "hasnochildren"
        );
        assert_eq!(normalize_attribute(&NameAttribute::Extension(Cow::Borrowed("\\Sent"))), "sent");
    }

    #[test]
    fn sent_extension_flows_through_core_special_use() {
        // A \Sent arriving as Extension must still resolve to SpecialUse::Sent
        // once normalized and handed to the core helper.
        let attrs = vec![normalize_attribute(&NameAttribute::Extension(Cow::Borrowed("\\Sent")))];
        assert_eq!(special_use_from_attributes("Sent", &attrs), Some(SpecialUse::Sent));
    }

    #[test]
    fn typed_sent_flows_through_core_special_use() {
        let attrs = vec![normalize_attribute(&NameAttribute::Sent)];
        assert_eq!(special_use_from_attributes("[Gmail]/Sent Mail", &attrs), Some(SpecialUse::Sent));
    }

    #[tokio::test]
    async fn fresh_adapter_tracks_no_accounts() {
        let adapter = ImapAdapter::probe();
        assert_eq!(adapter.tracked_accounts().await, [] as [u64; 0]);
    }

    #[tokio::test]
    async fn folders_are_listed_with_their_attributes() {
        in_time(async {
            let server = TestServer::new([]);
            server.script(|_, _| {
                let list = "* LIST (\\HasChildren \\Noselect) \"/\" \"[Gmail]\"\r\n* LIST (\\Sent) NIL \"Sent Mail\"\r\n";
                Some(Reply::tagged(list, "OK"))
            });

            let folders = remote_folders(&mut server.connect().await.unwrap()).await.unwrap();

            assert_eq!(
                folders,
                [
                    RemoteFolder {
                        path: "[Gmail]".into(),
                        special_use: None,
                        has_children: true,
                        no_select: true,
                        delimiter: Some("/".into()),
                    },
                    RemoteFolder {
                        path: "Sent Mail".into(),
                        special_use: Some(SpecialUse::Sent),
                        has_children: false,
                        no_select: false,
                        delimiter: None,
                    },
                ]
            );
        })
        .await;
    }

    /// The add-account page would show a short list as if it were complete.
    #[tokio::test]
    async fn an_incomplete_folder_list_is_an_error() {
        in_time(async {
            const PART: &str = "* LIST () \"/\" \"INBOX\"\r\n";
            let server = TestServer::new([]);
            let mut session = server.connect().await.unwrap();

            for (list, end, reason) in [
                (PART, "OK [MESSAGELIMIT 1000] partial", "the server listed only some folders"),
                ("", "OK listed", "the server listed no folders"),
            ] {
                server.script(move |_, _| Some(Reply::tagged(list, end)));
                let error = remote_folders(&mut session).await.unwrap_err();
                assert_eq!(error.to_string(), format!("Infrastructure error: IMAP LIST failed: {reason}"));
            }

            for end in ["NO [UNAVAILABLE] refused", "BAD [UNAVAILABLE] refused"] {
                server.script(move |_, _| Some(Reply::tagged(PART, end)));
                let error = remote_folders(&mut session).await.unwrap_err();
                assert_eq!(error.to_string(), "Infrastructure error: IMAP LIST failed: [UNAVAILABLE] refused");
            }

            server.script(|_, _| Some(Reply::close(PART)));
            let error = remote_folders(&mut session).await.unwrap_err();
            assert_eq!(error.to_string(), "Infrastructure error: IMAP LIST failed: the connection closed");
        })
        .await;
    }

    // --- Limits ---

    fn creds() -> ImapCredentials {
        ImapCredentials {
            username: "alice".into(),
            password: SecretString::from("pw"),
        }
    }

    /// An adapter that accepts the test server's certificate.
    fn adapter_with(limits: Limits) -> ImapAdapter {
        ImapAdapter {
            tls_config: any_server_config(),
            limits,
            ..ImapAdapter::probe()
        }
    }

    /// A server that sends `greeting`, answers `STARTTLS` if it `starts_tls`,
    /// and then says nothing.
    async fn silent_server(tls: TlsMode, greeting: &'static str, starts_tls: bool) -> ImapServerConfig {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let _ = socket.write_all(greeting.as_bytes()).await;
                    if starts_tls {
                        let mut command = [0; 1024];
                        let length = socket.read(&mut command).await.unwrap();
                        let command = std::str::from_utf8(&command[..length]).unwrap();
                        let tag = command.split(' ').next().unwrap();
                        socket.write_all(format!("{tag} OK begin\r\n").as_bytes()).await.unwrap();
                    }
                    wait_for_disconnect(socket).await;
                });
            }
        });
        ImapServerConfig {
            host: "127.0.0.1".into(),
            port,
            tls,
        }
    }

    /// Long enough that a busy machine still gets to the step that stalls.
    const LONG_ENOUGH: Duration = Duration::from_secs(2);

    #[tokio::test]
    async fn a_silent_server_fails_a_test_and_a_folder_listing_in_time() {
        const GREETING: &str = "* OK ready\r\n";
        let adapter = adapter_with(Limits {
            connect: LONG_ENOUGH,
            ..Limits::default()
        });
        let check = async |tls, greeting, starts_tls, step| {
            let (server, creds) = (silent_server(tls, greeting, starts_tls).await, creds());
            let expected = format!("{step} 127.0.0.1:{} timed out after 2 seconds in total", server.port);

            let (tested, listed) = tokio::join!(adapter.test_connection(&server, &creds), adapter.list_folders(&server, &creds));

            for error in [tested.unwrap_err(), listed.unwrap_err()] {
                assert!(matches!(&error, Error::Infrastructure(text) if *text == expected), "{error:?}");
            }
        };
        // At once, to wait only once.
        in_time(async {
            tokio::join!(
                check(TlsMode::Tls, "", false, "the TLS handshake with"),
                check(TlsMode::StartTls, "", false, "waiting for the greeting of"),
                check(TlsMode::StartTls, GREETING, false, "STARTTLS with"),
                check(TlsMode::StartTls, GREETING, true, "the TLS handshake with"),
            )
        })
        .await;
    }

    #[tokio::test]
    async fn an_unanswered_sign_in_fails_in_time() {
        let adapter = adapter_with(Limits {
            connect: LONG_ENOUGH,
            ..Limits::default()
        });
        let check = async |tls| {
            let server = TestServer::new([]);
            server.answer_login(|| Reply::stall(""));
            let config = server.listen(tls).await;

            let error = adapter.test_connection(&config, &creds()).await.unwrap_err();

            let expected = format!("signing in to 127.0.0.1:{} timed out after 2 seconds in total", config.port);
            assert!(matches!(&error, Error::Infrastructure(text) if *text == expected), "{error:?}");
        };
        in_time(async { tokio::join!(check(TlsMode::Tls), check(TlsMode::StartTls)) }).await;
    }

    #[tokio::test]
    async fn a_timeout_closes_the_connection() {
        for tls in [TlsMode::Tls, TlsMode::StartTls] {
            in_time(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut server = params_for(&listener, &[]).server;
                server.tls = tls;
                let adapter = adapter_with(Limits {
                    connect: Duration::from_millis(100),
                    ..Limits::default()
                });

                adapter.test_connection(&server, &creds()).await.unwrap_err();

                let (connection, _) = listener.accept().await.unwrap();
                wait_for_disconnect(connection).await;
            })
            .await;
        }
    }

    #[tokio::test]
    async fn a_rejected_sign_in_is_a_validation_error() {
        in_time(async {
            let server = TestServer::new([]);
            server.answer_login(|| Reply::tagged("", "NO rejected"));
            let config = server.listen(TlsMode::Tls).await;
            let adapter = adapter_with(Limits::default());

            let tested = adapter.test_connection(&config, &creds()).await.unwrap_err();
            let listed = adapter.list_folders(&config, &creds()).await.unwrap_err();

            assert!(matches!(tested, Error::Validation(_)), "{tested:?}");
            assert!(matches!(listed, Error::Validation(_)), "{listed:?}");
        })
        .await;
    }

    #[tokio::test]
    async fn a_failed_goodbye_does_not_change_a_good_result() {
        let adapter = adapter_with(Limits {
            goodbye: Duration::from_millis(50),
            ..Limits::default()
        });
        for tls in [TlsMode::Tls, TlsMode::StartTls] {
            for goodbye in [|| Reply::stall(""), || Reply::close(""), || Reply::tagged("", "BAD no")] {
                in_time(async {
                    let server = TestServer::new([("INBOX", 1..=1)]);
                    server.script(move |_, command| (command.text == "LOGOUT").then(goodbye));
                    let config = server.listen(tls).await;

                    adapter.test_connection(&config, &creds()).await.unwrap();
                    assert_eq!(server.take_commands(), ["LOGOUT"]);

                    let folders = adapter.list_folders(&config, &creds()).await.unwrap();
                    assert_eq!(folders.iter().map(|folder| folder.path.as_str()).collect::<Vec<_>>(), ["INBOX"]);
                    assert_eq!(server.take_commands(), ["LIST \"\" *", "LOGOUT"]);
                })
                .await;
            }
        }
    }

    /// The connection can't be used any more, not even to say goodbye.
    #[tokio::test]
    async fn a_folder_listing_that_crashes_the_parser_is_an_error() {
        in_time(async {
            let server = TestServer::new([]);
            server.script(|_, _| Some(Reply::tagged(format!("* LIST () \"/\" \"INBOX\"\r\n{CRASHES_PARSER}"), "OK")));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = params_for(&listener, &[]).server;
            config.tls = TlsMode::Tls;
            let adapter = adapter_with(Limits::default());
            // Until the server sees that the connection is closed.
            let serve = async {
                let (stream, _) = listener.accept().await.unwrap();
                server.clone().serve_tls(stream, TlsMode::Tls, 1).await;
            };

            let creds = creds();
            let (listed, ()) = tokio::join!(adapter.list_folders(&config, &creds), serve);

            let error = listed.unwrap_err();
            assert_eq!(
                error.to_string(),
                "Infrastructure error: IMAP LIST failed: the server sent an answer that couldn't be read"
            );
            assert_eq!(server.take_commands(), ["LIST \"\" *"]);
        })
        .await;
    }

    /// Whether or not some folders have arrived.
    #[tokio::test(start_paused = true)]
    async fn a_folder_listing_that_stalls_is_an_error() {
        for part in ["", "* LIST () \"/\" \"INBOX\"\r\n"] {
            // Longer than the limit. Time is paused.
            tokio::time::timeout(Duration::from_mins(1), async {
                let server = TestServer::new([]);
                server.script(move |_: &mut Folders, _: &Command| Some(Reply::stall(part)));
                let mut session = server.connect().await.unwrap();
                let config = ImapServerConfig {
                    host: "mail.example.com".into(),
                    port: 993,
                    tls: TlsMode::Tls,
                };
                let started = tokio::time::Instant::now();

                let error = list_in_time(&mut session, &config, Limits::default().listing).await.unwrap_err();

                assert!(
                    matches!(&error, Error::Infrastructure(text) if text == "listing the folders of mail.example.com:993 timed out after 30 seconds"),
                    "{error:?}"
                );
                assert_eq!(started.elapsed().as_secs(), 30);
            })
            .await
            .expect("the listing hung");
        }
    }

    /// Together they take longer than either limit.
    #[tokio::test]
    async fn the_time_for_listing_starts_after_signing_in() {
        const SLOW: Duration = Duration::from_secs(1);
        in_time(async {
            let server = TestServer::new([]);
            server.answer_login(|| Reply::tagged("", "OK").after(SLOW));
            server.script(|_, command| {
                let list = command.text.starts_with("LIST");
                list.then(|| Reply::tagged("* LIST () \"/\" \"INBOX\"\r\n", "OK").after(SLOW))
            });
            let config = server.listen(TlsMode::Tls).await;
            let adapter = adapter_with(Limits {
                connect: Duration::from_millis(1_800),
                listing: Duration::from_millis(1_800),
                ..Limits::default()
            });

            assert_eq!(adapter.list_folders(&config, &creds()).await.unwrap().len(), 1);
        })
        .await;
    }

    /// Reads until the client goes away.
    async fn wait_for_disconnect(mut socket: TcpStream) {
        let mut buf = [0u8; 1024];
        while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
    }

    /// An account on `listener` with these folders, and whether each uses IDLE.
    fn params_for(listener: &TcpListener, folders: &[(&str, bool)]) -> ImapConnectionParams {
        let folder = |(id, (path, idle_enabled)): (FolderId, &(&str, bool))| FolderConfig {
            id,
            path: (*path).into(),
            idle_enabled: *idle_enabled,
        };
        ImapConnectionParams {
            server: ImapServerConfig {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
                tls: TlsMode::Tls,
            },
            credentials: creds(),
            folders: (1..).zip(folders).map(folder).collect(),
            account_label: "test".into(),
        }
    }

    /// Otherwise the last task to write its status would hide the other's.
    #[tokio::test]
    async fn each_task_reports_its_own_status() {
        in_time(async {
            for (folders, tasks) in [
                (&[("INBOX", true), ("Sent", false)][..], 2),
                (&[("INBOX", true)], 1),
                (&[("INBOX", false), ("Sent", false)], 1),
            ] {
                // A server that says nothing, so the tasks stay connecting.
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let adapter = ImapAdapter::probe();
                adapter.start_account(7, params_for(&listener, folders)).await.unwrap();
                let mut connections = vec![];
                for _ in 0..tasks {
                    connections.push(listener.accept().await.unwrap());
                }
                let statuses = adapter.tracked.lock().await[&7].statuses.clone();
                assert_eq!(statuses.len(), tasks);
                for status in &statuses {
                    let started = account_status(std::slice::from_ref(status)).await.last_sync_started_at;
                    assert!(started.is_some(), "every status belongs to a running task");
                }

                for failing in &statuses {
                    failing.failed(&Error::Infrastructure("refused".into()), 5).await;
                    for other in statuses.iter().filter(|other| !std::ptr::eq(*other, failing)) {
                        other.completed().await;
                    }
                    let status = adapter.status(7).await.unwrap();
                    assert_eq!(status.state, SyncState::Error);
                    assert_eq!(status.last_error.as_deref(), Some("Infrastructure error: refused"));
                    failing.completed().await;
                    assert_eq!(adapter.status(7).await.unwrap().state, SyncState::Idle);
                }
            }
        })
        .await;
    }

    // --- Stopping ---

    const ACCOUNT: AccountId = 7;

    /// A server that accepts connections, sends `greeting`, and then says
    /// nothing. So the client hangs in the TLS handshake, waiting for the
    /// greeting, or after its `STARTTLS`.
    #[tokio::test]
    async fn a_silent_server_does_not_hold_up_a_stop() {
        for (tls, greeting) in [(TlsMode::Tls, ""), (TlsMode::StartTls, ""), (TlsMode::StartTls, "* OK ready\r\n")] {
            in_time(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut params = params_for(&listener, &[("INBOX", true), ("Sent", false)]);
                params.server.tls = tls;
                let adapter = ImapAdapter::probe();
                adapter.start_account(ACCOUNT, params).await.unwrap();
                let mut connections = vec![];
                for _ in 0..2 {
                    let (mut connection, _) = listener.accept().await.unwrap();
                    connection.write_all(greeting.as_bytes()).await.unwrap();
                    connections.push(connection);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;

                assert!(adapter.stop_account(ACCOUNT).await.unwrap());

                for connection in connections {
                    wait_for_disconnect(connection).await;
                }
                assert_eq!(adapter.tracked_accounts().await, [] as [u64; 0]);
            })
            .await;
        }
    }

    #[tokio::test]
    async fn an_unanswered_sign_in_does_not_hold_up_a_stop() {
        for tls in [TlsMode::Tls, TlsMode::StartTls] {
            in_time(async {
                let server = TestServer::new([]);
                let (asked, mut signing_in) = tokio::sync::mpsc::unbounded_channel();
                server.answer_login(move || {
                    asked.send(()).unwrap();
                    Reply::stall("")
                });
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut params = params_for(&listener, &[("INBOX", true), ("Sent", false)]);
                params.server = server.listen(tls).await;
                let adapter = adapter_with(Limits::default());
                adapter.start_account(ACCOUNT, params).await.unwrap();
                for _ in 0..2 {
                    signing_in.recv().await.unwrap();
                }

                assert!(adapter.stop_account(ACCOUNT).await.unwrap());
            })
            .await;
        }
    }

    /// Adds an account with one task that is still busy after it is cancelled,
    /// until something is sent. The sender is closed once the task is gone.
    async fn add_busy_account(adapter: &ImapAdapter, account_id: AccountId) -> oneshot::Sender<()> {
        let (finish, finished) = oneshot::channel();
        let mut handle = AccountHandle::new();
        handle.spawn(|_, cancel| async move {
            cancel.cancelled().await;
            let _ = finished.await;
        });
        adapter.tracked.lock().await.insert(account_id, handle.into());
        finish
    }

    async fn is_waiting(call: &mut (impl Future + Unpin)) -> bool {
        tokio::time::timeout(Duration::from_millis(50), call).await.is_err()
    }

    #[tokio::test]
    async fn stopping_an_account_that_is_not_running_stops_nothing() {
        assert!(!ImapAdapter::probe().stop_account(ACCOUNT).await.unwrap());
    }

    #[tokio::test]
    async fn a_second_stop_waits_for_the_tasks_too() {
        in_time(async {
            let adapter = ImapAdapter::probe();
            let finish = add_busy_account(&adapter, ACCOUNT).await;
            let (mut first, mut second) = (adapter.stop_account(ACCOUNT), adapter.stop_account(ACCOUNT));

            assert!(is_waiting(&mut first).await);
            assert!(is_waiting(&mut second).await);
            assert_eq!(adapter.tracked_accounts().await, [ACCOUNT], "its tasks are still running");
            assert_eq!(adapter.status(ACCOUNT).await.unwrap().state, SyncState::NotRunning);

            finish.send(()).unwrap();
            // Only the first is what stopped it.
            assert!(first.await.unwrap());
            assert!(!second.await.unwrap());
            assert_eq!(adapter.tracked_accounts().await, [] as [u64; 0]);
        })
        .await;
    }

    /// Two syncs of one folder must never overlap, and the newest settings
    /// apply. The second start has two tasks, and the first has one.
    ///
    /// With several threads, as in the app, the one that began to wait last is
    /// usually the first to go on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn starts_wait_for_the_old_tasks_and_the_last_one_wins() {
        in_time(async {
            for _ in 0..20 {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let start = |adapter: &Arc<ImapAdapter>, folders: &[(&str, bool)]| {
                    let (adapter, params) = (adapter.clone(), params_for(&listener, folders));
                    tokio::spawn(async move { adapter.start_account(ACCOUNT, params).await })
                };
                let adapter = Arc::new(ImapAdapter::probe());
                let finish = add_busy_account(&adapter, ACCOUNT).await;
                let old = adapter.tracked.lock().await[&ACCOUNT].clone();

                let first = start(&adapter, &[("INBOX", true)]);
                while !old.is_stopping() {
                    tokio::task::yield_now().await;
                }
                let mut second = start(&adapter, &[("INBOX", true), ("Sent", false)]);
                // If it isn't waiting yet after this, it is still the last.
                tokio::time::timeout(Duration::from_millis(5), &mut second).await.unwrap_err();

                assert!(!first.is_finished());
                assert!(
                    Arc::ptr_eq(&old, &adapter.tracked.lock().await[&ACCOUNT]),
                    "nothing starts before the old task has ended"
                );
                finish.send(()).unwrap();
                first.await.unwrap().unwrap();
                second.await.unwrap().unwrap();

                assert_eq!(adapter.tracked.lock().await[&ACCOUNT].statuses.len(), 2);
                assert_eq!(adapter.status(ACCOUNT).await.unwrap().state, SyncState::Connecting);
                assert!(adapter.stop_account(ACCOUNT).await.unwrap());
                assert_eq!(adapter.tracked_accounts().await, [] as [u64; 0]);
            }
        })
        .await;
    }

    /// Nothing may begin during a shutdown.
    #[tokio::test]
    async fn starts_are_refused_during_a_shutdown() {
        in_time(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let adapter = ImapAdapter::probe();
            let start = |id| adapter.start_account(id, params_for(&listener, &[("INBOX", true)]));
            let finish = add_busy_account(&adapter, ACCOUNT).await;
            let _running = add_busy_account(&adapter, 8).await;
            let mut waiting = start(ACCOUNT);
            assert!(is_waiting(&mut waiting).await);

            adapter.refuse_starts().await;

            finish.send(()).unwrap();
            for refused in [waiting.await, start(ACCOUNT).await, start(8).await] {
                assert!(matches!(refused, Err(Error::Cancelled)), "{refused:?}");
            }
            assert_eq!(adapter.tracked_accounts().await, [8]);
            assert!(!adapter.tracked.lock().await[&8].is_stopping(), "a refused start stops nothing");
        })
        .await;
    }

    /// The stop has nothing to do with the new sync, which nobody asked to
    /// stop yet.
    #[tokio::test]
    async fn a_stop_and_a_start_at_once_both_end() {
        for stop_first in [false, true] {
            in_time(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let adapter = ImapAdapter::probe();
                let finish = add_busy_account(&adapter, ACCOUNT).await;
                let mut stop = adapter.stop_account(ACCOUNT);
                let mut start = adapter.start_account(ACCOUNT, params_for(&listener, &[("INBOX", true)]));
                if stop_first {
                    assert!(is_waiting(&mut stop).await);
                    assert!(is_waiting(&mut start).await);
                } else {
                    assert!(is_waiting(&mut start).await);
                    assert!(is_waiting(&mut stop).await);
                }

                finish.send(()).unwrap();
                let (stopped, started) = tokio::join!(stop, start);

                assert_eq!(stopped.unwrap(), stop_first);
                started.unwrap();
                assert_eq!(adapter.status(ACCOUNT).await.unwrap().state, SyncState::Connecting);
            })
            .await;
        }
    }

    #[tokio::test]
    async fn an_account_that_is_slow_to_stop_does_not_hold_up_others() {
        in_time(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let adapter = ImapAdapter::probe();
            let _busy = add_busy_account(&adapter, ACCOUNT).await;
            let mut stop = adapter.stop_account(ACCOUNT);
            assert!(is_waiting(&mut stop).await);

            adapter.start_account(8, params_for(&listener, &[("INBOX", true)])).await.unwrap();
            assert_eq!(adapter.status(8).await.unwrap().state, SyncState::Connecting);
            assert!(adapter.stop_account(8).await.unwrap());
            assert_eq!(adapter.tracked_accounts().await, [ACCOUNT]);
        })
        .await;
    }

    /// The account cleanup job gives up on a stop that takes too long, and then
    /// deletes the account's files. So that must end the tasks, not leave them
    /// running unattended, whoever else is waiting for them.
    #[tokio::test]
    async fn abandoned_stop_still_ends_the_sync_tasks() {
        for others in [0, 1] {
            in_time(async {
                let adapter = ImapAdapter::probe();
                let mut busy = add_busy_account(&adapter, ACCOUNT).await;
                let mut other = adapter.stop_account(ACCOUNT);
                if others == 1 {
                    assert!(is_waiting(&mut other).await);
                }

                let stop = tokio::time::timeout(Duration::from_millis(50), adapter.stop_account(ACCOUNT)).await;

                assert!(stop.is_err(), "the task is busy");
                busy.closed().await;
                if others == 1 {
                    other.await.unwrap();
                }
                // The task's end is noticed a moment after what it held is
                // gone.
                while adapter.tracked_accounts().await != [] as [u64; 0] {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }
    }

    #[tokio::test]
    async fn an_abandoned_start_ends_the_old_tasks_and_starts_nothing() {
        in_time(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let adapter = ImapAdapter::probe();
            let mut busy = add_busy_account(&adapter, ACCOUNT).await;

            let start = adapter.start_account(ACCOUNT, params_for(&listener, &[("INBOX", true)]));
            tokio::time::timeout(Duration::from_millis(50), start).await.unwrap_err();

            busy.closed().await;
            assert!(is_waiting(&mut Box::pin(listener.accept())).await);
            assert_eq!(adapter.tracked_accounts().await, [] as [u64; 0]);
        })
        .await;
    }

    #[tokio::test]
    async fn dropping_the_adapter_ends_the_sync_tasks() {
        in_time(async {
            let adapter = ImapAdapter::probe();
            let mut busy = add_busy_account(&adapter, ACCOUNT).await;
            drop(adapter);
            busy.closed().await;
        })
        .await;
    }

    /// The cleanup job removes an account's files as soon as its sync has
    /// stopped, so nothing may be saved after that.
    #[tokio::test]
    async fn nothing_is_saved_after_a_stop_during_a_long_check() {
        in_time(async {
            let (server, archive) = (TestServer::new([("Archive", 1..=100_000)]), TestArchive::default());
            archive.set_position(1, 1, 100_000);
            archive.set_needs_check(1);
            let adapter = ImapAdapter::probe();
            let mut handle = AccountHandle::new();
            let (task_server, task_archive) = (server.clone(), archive.clone());
            handle.spawn(|status, cancel| async move {
                let context = SyncContext {
                    status,
                    cancel,
                    ..task_archive.context()
                };
                let mut session = task_server.connect().await.unwrap();
                let folder = crate::test_server::folder(1, "Archive");
                let _ = sync_folder(&mut session, &context, &folder, &mut SyncMemory::default()).await;
            });
            adapter.tracked.lock().await.insert(ACCOUNT, handle.into());
            while archive.begun().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }

            assert!(adapter.stop_account(ACCOUNT).await.unwrap());

            let begun = archive.begun();
            assert!(begun.len() < 100_000, "the check was still running");
            assert_eq!(archive.stored_log(), begun);
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(archive.begun(), begun);
            assert!(archive.needs_check(1));
        })
        .await;
    }
}

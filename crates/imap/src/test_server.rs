//! A scripted IMAP server for tests, spoken to over an in-memory stream or, to
//! test connecting, over TLS on a local port, and a
//! [`TestArchive`] that records what a sync stored and saved.
//!
//! By default the server answers correctly from its folders. A test's script
//! can replace any answer.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Write,
    ops::RangeInclusive,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_imap::{Client, Session};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use mk_core::{
    Error, RepositoryError,
    account::AccountId,
    folder::{FolderBuilder, FolderId, FolderToken, MockFolderService},
    imap::{FolderConfig, ImapServerConfig, TlsMode},
    ingest::{IngestRequest, IngestResult, IngestService},
    message::{Message, MessageAttachment, MessageFlags, MessageId, MessageService, MessageToken, ParsedMessage, RecordedMessage},
    types::ContentHash,
    unreadable::{UnreadableMessage, UnreadableMessageService, retry_delay},
};
use rustls::{
    ClientConfig, DigitallySignedStruct, ServerConfig, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, UnixTime},
    sign::{CertifiedKey, SingleCertAndKey},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream},
    net::TcpListener,
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
    subscriber::DefaultGuard,
};

use crate::{commands::Transport, folder_sync::SyncContext, limits::Limits, silence::SilenceLimit, status::TaskStatus};

pub(crate) type TestSession = Session<TestTransport>;

/// With the real limit on silence.
type TestTransport = SilenceLimit<DuplexStream>;

/// The UIDs in each folder.
pub(crate) type Folders = BTreeMap<String, BTreeSet<u32>>;

/// Returns the answer to `LOGIN`. Separate from [`Script`], since most scripts
/// answer whatever they get.
type LoginScript = Box<dyn FnMut() -> Reply + Send>;

/// Returns the answer to a command, or `None` for the correct one.
type Script = Box<dyn FnMut(&mut Folders, &Command) -> Option<Reply> + Send>;

/// One command from the client.
pub(crate) struct Command {
    /// Without the tag, e.g. `UID FETCH 1:200 (UID ...)`.
    pub text: String,
    /// The selected folder, or the one being selected.
    pub folder: String,
    /// The UIDs asked for by `UID FETCH` or `UID SEARCH`.
    pub uids: RangeInclusive<u32>,
    /// Which connection it came on, counted from 1.
    pub connection: usize,
}

impl Command {
    pub(crate) fn is_fetch(&self) -> bool {
        self.text.starts_with("UID FETCH")
    }

    fn asks_for_date(&self) -> bool {
        self.text.contains("INTERNALDATE")
    }

    /// Message `uid`, with its server date only if that was asked for.
    fn message(&self, uid: u32) -> String {
        if self.asks_for_date() { message(uid) } else { message_with_date(uid, "") }
    }

    /// The UIDs asked for that `folders` has, without `except`.
    pub(crate) fn messages_except(&self, folders: &Folders, except: RangeInclusive<u32>) -> String {
        folders[&self.folder]
            .range(self.uids.clone())
            .filter(|uid| !except.contains(uid))
            .map(|uid| self.message(*uid))
            .collect()
    }
}

/// What the server sends back.
pub(crate) struct Reply {
    /// Untagged answers, each ending in CRLF.
    untagged: String,
    end: End,
    /// How long the server takes before it sends any of it.
    delay: Duration,
    /// It is sent in pieces of this many bytes, with this much time between
    /// them.
    pieces: Option<(usize, Duration)>,
}

enum End {
    Tagged(String),
    Close,
    Stall,
}

impl Reply {
    /// Ends with a tagged answer such as `NO too busy`.
    pub(crate) fn tagged(untagged: impl Into<String>, end: impl Into<String>) -> Self {
        Self {
            untagged: untagged.into(),
            end: End::Tagged(end.into()),
            delay: Duration::ZERO,
            pieces: None,
        }
    }

    /// Closes the connection after `untagged`.
    pub(crate) fn close(untagged: impl Into<String>) -> Self {
        Self {
            untagged: untagged.into(),
            end: End::Close,
            delay: Duration::ZERO,
            pieces: None,
        }
    }

    /// Sends `untagged` and never finishes the answer, but keeps the connection
    /// open.
    pub(crate) fn stall(untagged: impl Into<String>) -> Self {
        Self {
            untagged: untagged.into(),
            end: End::Stall,
            delay: Duration::ZERO,
            pieces: None,
        }
    }

    pub(crate) fn after(self, delay: Duration) -> Self {
        Self { delay, ..self }
    }

    /// Sends the whole answer in pieces of `size` bytes, one `every` so often.
    pub(crate) fn in_pieces(self, size: usize, every: Duration) -> Self {
        Self {
            pieces: Some((size, every)),
            ..self
        }
    }
}

/// A name as an IMAP quoted string.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('\\', r"\\").replace('"', "\\\""))
}

fn unquote(string: &str) -> String {
    let mut chars = string.strip_prefix('"').unwrap().strip_suffix('"').unwrap().chars();
    let mut name = String::new();
    while let Some(c) = chars.next() {
        name.push(if c == '\\' { chars.next().unwrap() } else { c });
    }
    name
}

/// Fails a test that hangs.
pub(crate) async fn in_time<F: Future>(test: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(10), test).await.expect("the test hung")
}

/// Fails a test with paused time that hangs. Such a test may wait for hours.
pub(crate) async fn in_paused_time<F: Future>(test: F) -> F::Output {
    tokio::time::timeout(Duration::from_hours(1000), test).await.expect("the test hung")
}

fn limited(stream: DuplexStream) -> TestTransport {
    SilenceLimit::new(stream, "mail.example.com:993".into(), Limits::default().silence)
}

/// A session with a server that accepts the sign-in, and then takes no more
/// data.
pub(crate) async fn deaf_server() -> TestSession {
    let (client, server) = tokio::io::duplex(8);
    tokio::spawn(async move {
        let mut server = BufReader::new(server);
        let mut login = String::new();
        server.read_line(&mut login).await.unwrap();
        let tag = login.split(' ').next().unwrap();
        server.write_all(format!("{tag} OK\r\n").as_bytes()).await.unwrap();
        // Keeps the connection open.
        std::future::pending::<()>().await;
    });
    Client::new(limited(client)).login("alice", "pw").await.map_err(|(e, _)| e).unwrap()
}

/// A script for a server that never answers commands starting with `command`,
/// and that cancels `cancel` when it gets one.
pub(crate) fn stall_on(command: &'static str, cancel: &CancellationToken) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send + use<> {
    let cancel = cancel.clone();
    move |_, received| {
        received.text.starts_with(command).then(|| {
            cancel.cancel();
            Reply::stall("")
        })
    }
}

/// Cancels `cancel` once the client and the server both wait. Only for tests
/// with paused time, which moves on exactly when no task can run, and so
/// without a real delay.
pub(crate) fn cancel_when_idle(cancel: &CancellationToken) {
    let cancel = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1)).await;
        cancel.cancel();
    });
}

/// The FETCH answer that delivers message `uid`.
pub(crate) fn message(uid: u32) -> String {
    let body = format!("Subject: {uid}\r\n\r\nhi");
    format!(
        "* {uid} FETCH (UID {uid} FLAGS (\\Seen) INTERNALDATE \"01-Jan-2026 00:00:00 +0000\" BODY[] {{{}}}\r\n{body})\r\n",
        body.len()
    )
}

/// Like [`message`], with `date` instead of its server date: empty, or such as
/// `INTERNALDATE "" ` with a space at the end.
pub(crate) fn message_with_date(uid: u32, date: &str) -> String {
    let message = message(uid);
    let (start, end) = message.split_once("INTERNALDATE \"01-Jan-2026 00:00:00 +0000\" ").unwrap();
    format!("{start}{date}{end}")
}

/// An answer that crashes the parser.
pub(crate) const CRASHES_PARSER: &str = "* 1 FETCH (UID 1 INTERNALDATE NIL)\r\n";

/// Where a message has its `INTERNALDATE NIL`, which crashes the parser.
#[derive(Debug, Clone, Copy)]
pub(crate) enum NilDate {
    BeforeBody,
    AfterBody,
}

/// Like [`message`], with `NIL` as the server date.
fn message_with_nil_date(uid: u32, place: NilDate) -> String {
    match place {
        NilDate::BeforeBody => message_with_date(uid, "INTERNALDATE NIL "),
        NilDate::AfterBody => format!("{} INTERNALDATE NIL)\r\n", message_with_date(uid, "").strip_suffix(")\r\n").unwrap()),
    }
}

/// A script that sends the messages `broken` with `NIL` as their server date,
/// even if the client didn't ask for the date. So they can't be read at all.
pub(crate) fn nil_dates(broken: impl IntoIterator<Item = u32>, place: NilDate) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
    let broken: BTreeSet<u32> = broken.into_iter().collect();
    move |folders, command| {
        let send = |uid: &u32| {
            if broken.contains(uid) {
                message_with_nil_date(*uid, place)
            } else {
                message(*uid)
            }
        };
        command
            .is_fetch()
            .then(|| Reply::tagged(folders[&command.folder].range(command.uids.clone()).map(send).collect::<String>(), "OK fetched"))
    }
}

/// Like [`nil_dates`], but only if the client asked for the date, as a real
/// server would.
pub(crate) fn nil_dates_if_asked(broken: impl IntoIterator<Item = u32>, place: NilDate) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
    let mut script = nil_dates(broken, place);
    move |folders, command| if command.asks_for_date() { script(folders, command) } else { None }
}

/// A script that closes each connection when asked for more than `limit`
/// messages in total, after sending that many.
pub(crate) fn hang_up_after(limit: usize) -> impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send {
    let (mut connection, mut left) = (0, 0);
    move |folders, command| {
        if command.connection != connection {
            (connection, left) = (command.connection, limit);
        }
        if !command.is_fetch() {
            return None;
        }
        let asked: Vec<u32> = folders[&command.folder].range(command.uids.clone()).copied().collect();
        if asked.len() <= left {
            left -= asked.len();
            return None;
        }
        Some(Reply::close(asked.into_iter().take(left).map(message).collect::<String>()))
    }
}

struct State {
    folders: Folders,
    script: Script,
    login: LoginScript,
    sends_uidnext: bool,
    after_starttls: &'static str,
    commands: Vec<String>,
    connections: usize,
    max_connections: usize,
}

#[derive(Clone)]
pub(crate) struct TestServer(Arc<Mutex<State>>);

impl TestServer {
    pub(crate) fn new<const N: usize>(folders: [(&str, RangeInclusive<u32>); N]) -> Self {
        Self(Arc::new(Mutex::new(State {
            folders: folders.into_iter().map(|(name, uids)| (name.to_string(), uids.collect())).collect(),
            script: Box::new(|_, _| None),
            login: Box::new(|| Reply::tagged("", "OK")),
            sends_uidnext: true,
            after_starttls: "",
            commands: vec![],
            connections: 0,
            max_connections: usize::MAX,
        })))
    }

    pub(crate) fn script(&self, script: impl FnMut(&mut Folders, &Command) -> Option<Reply> + Send + 'static) {
        self.0.lock().unwrap().script = Box::new(script);
    }

    pub(crate) fn answer_login(&self, login: impl FnMut() -> Reply + Send + 'static) {
        self.0.lock().unwrap().login = Box::new(login);
    }

    pub(crate) fn omit_uidnext(&self) {
        self.0.lock().unwrap().sends_uidnext = false;
    }

    /// Sends `plaintext` along with the `OK` to `STARTTLS`, as an attacker
    /// between the client and the server could.
    pub(crate) fn inject_after_starttls(&self, plaintext: &'static str) {
        self.0.lock().unwrap().after_starttls = plaintext;
    }

    /// Refuses connections after the first `max`.
    pub(crate) fn limit_connections(&self, max: usize) {
        self.0.lock().unwrap().max_connections = max;
    }

    /// Connections accepted and refused so far.
    pub(crate) fn connections(&self) -> usize {
        self.0.lock().unwrap().connections
    }

    /// The commands received since the last call.
    pub(crate) fn take_commands(&self) -> Vec<String> {
        std::mem::take(&mut self.0.lock().unwrap().commands)
    }

    pub(crate) async fn connect(&self) -> Result<TestSession, Error> {
        let connection = {
            let mut state = self.0.lock().unwrap();
            state.connections += 1;
            if state.connections > state.max_connections {
                return Err(Error::Infrastructure("connection refused".into()));
            }
            state.connections
        };
        Ok(self.client(connection).login("alice", "pw").await.map_err(|(e, _)| e).unwrap())
    }

    /// A client that hasn't signed in yet.
    pub(crate) fn client(&self, connection: usize) -> Client<TestTransport> {
        let (client, server) = tokio::io::duplex(64 * 1024);
        tokio::spawn(self.clone().serve(server, connection));
        Client::new(limited(client))
    }

    /// Listens on a real port, with TLS from the start or after `STARTTLS`.
    /// Clients need [`any_server_config`].
    pub(crate) async fn listen(&self, tls: TlsMode) -> ImapServerConfig {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = self.clone();
        tokio::spawn(async move {
            let mut connection = 0;
            loop {
                connection += 1;
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(server.clone().serve_tls(stream, tls, connection));
            }
        });
        ImapServerConfig {
            host: "127.0.0.1".into(),
            port,
            tls,
        }
    }

    pub(crate) async fn serve_tls(self, mut stream: impl Transport, tls: TlsMode, connection: usize) {
        const GREETING: &[u8] = b"* OK ready\r\n";

        if tls == TlsMode::StartTls {
            stream.write_all(GREETING).await.unwrap();
            let mut plain = BufReader::new(stream);
            let mut line = String::new();
            plain.read_line(&mut line).await.unwrap();
            let tag = line.strip_suffix(" STARTTLS\r\n").unwrap();
            let injected = self.0.lock().unwrap().after_starttls;
            // In one piece, so that the client reads it all at once.
            plain.write_all(format!("{tag} OK begin\r\n{injected}").as_bytes()).await.unwrap();
            stream = plain.into_inner();
        }
        // The client may give up at any time.
        let Ok(mut stream) = tls_acceptor().accept(stream).await else { return };
        if tls == TlsMode::Tls && stream.write_all(GREETING).await.is_err() {
            return;
        }
        self.serve(stream, connection).await;
    }

    async fn serve(self, stream: impl Transport, connection: usize) {
        let (reader, mut writer) = tokio::io::split(stream);
        let mut lines = BufReader::new(reader).lines();
        let mut selected = String::new();
        let mut idle_tag = String::new();
        while let Ok(Some(line)) = lines.next_line().await {
            // `DONE` has no tag. Its answer has that of `IDLE`.
            let (tag, text) = line.split_once(' ').unwrap_or(("", &line));
            let tag = if text == "DONE" { idle_tag.clone() } else { tag.to_string() };
            let reply = self.0.lock().unwrap().answer(text, &mut selected, connection);
            let (out, close) = match reply.end {
                End::Tagged(end) => (format!("{}{tag} {end}\r\n", reply.untagged), false),
                End::Close => (reply.untagged, true),
                End::Stall => (reply.untagged, false),
            };
            if text == "IDLE" {
                idle_tag = tag;
            }
            if !reply.delay.is_zero() {
                tokio::time::sleep(reply.delay).await;
            }
            let (size, every) = reply.pieces.unwrap_or((out.len().max(1), Duration::ZERO));
            let mut sent = Ok(());
            for (n, piece) in out.as_bytes().chunks(size).enumerate() {
                if n > 0 {
                    tokio::time::sleep(every).await;
                }
                sent = async {
                    writer.write_all(piece).await?;
                    // TLS keeps what the connection has no room for.
                    writer.flush().await
                }
                .await;
                if sent.is_err() {
                    break;
                }
            }
            if sent.is_err() || close {
                break;
            }
        }
        let _ = writer.shutdown().await;
    }
}

impl State {
    fn answer(&mut self, text: &str, selected: &mut String, connection: usize) -> Reply {
        if text.starts_with("LOGIN") {
            return (self.login)();
        }
        self.commands.push(text.to_string());
        if let Some(name) = text.strip_prefix("SELECT ") {
            *selected = unquote(name);
        }
        let command = Command {
            text: text.to_string(),
            folder: selected.clone(),
            uids: self.requested_uids(text, selected),
            connection,
        };
        (self.script)(&mut self.folders, &command).unwrap_or_else(|| self.correct_answer(&command))
    }

    fn requested_uids(&self, text: &str, selected: &str) -> RangeInclusive<u32> {
        let Some(range) = text.strip_prefix("UID SEARCH UID ").or_else(|| text.strip_prefix("UID FETCH ")) else {
            return 0..=0;
        };
        let range = range.split(' ').next().unwrap();
        let (first, last) = range.split_once(':').unwrap_or((range, range));
        let first: u32 = first.parse().unwrap();
        // `*` is the highest UID in use, and a range works in either order.
        let highest = || self.folders[selected].last().copied().unwrap_or(0);
        let last = if last == "*" { highest() } else { last.parse().unwrap() };
        first.min(last)..=first.max(last)
    }

    fn correct_answer(&self, command: &Command) -> Reply {
        let uids = self.folders.get(&command.folder);
        if command.text.starts_with("SELECT") {
            let Some(uids) = uids else {
                return Reply::tagged("", "NO no such folder");
            };
            let mut out = format!("* {} EXISTS\r\n* OK [UIDVALIDITY 1] valid\r\n", uids.len());
            if self.sends_uidnext {
                write!(out, "* OK [UIDNEXT {}] next\r\n", uids.last().unwrap_or(&0) + 1).unwrap();
            }
            Reply::tagged(out, "OK selected")
        } else if command.text.starts_with("UID SEARCH") {
            let mut out = "* SEARCH".to_string();
            for uid in uids.unwrap().range(command.uids.clone()) {
                write!(out, " {uid}").unwrap();
            }
            Reply::tagged(out + "\r\n", "OK searched")
        } else if command.is_fetch() {
            Reply::tagged(command.messages_except(&self.folders, 0..=0), "OK fetched")
        } else if command.text.starts_with("LIST") {
            let mut out = String::new();
            for name in self.folders.keys() {
                write!(out, "* LIST () \"/\" {}\r\n", quoted(name)).unwrap();
            }
            Reply::tagged(out, "OK listed")
        } else if command.text == "IDLE" {
            Reply::stall("+ idling\r\n")
        } else {
            Reply::tagged("", "OK")
        }
    }
}

/// Speaks TLS with a certificate that is no certificate at all, which only
/// [`any_server_config`] accepts.
fn tls_acceptor() -> TlsAcceptor {
    // A fixed Ed25519 key in PKCS #8: this header, and then the key's 32 bytes.
    let mut key = b"\x30\x2e\x02\x01\x00\x30\x05\x06\x03\x2b\x65\x70\x04\x22\x04\x20".to_vec();
    key.extend([7; 32]);
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let key = provider.key_provider.load_private_key(PrivatePkcs8KeyDer::from(key).into()).unwrap();
    let certified = CertifiedKey::new(vec![CertificateDer::from(b"test".to_vec())], key);
    let config = ServerConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(SingleCertAndKey::from(certified)));
    TlsAcceptor::from(Arc::new(config))
}

/// Trusts any server.
pub(crate) fn any_server_config() -> Arc<ClientConfig> {
    let config = ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyServer))
        .with_no_client_auth();
    Arc::new(config)
}

#[derive(Debug)]
struct AnyServer;

impl ServerCertVerifier for AnyServer {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![SignatureScheme::ED25519]
    }
}

/// A saved position: the folder, its UIDVALIDITY, the UID, and whether "last
/// synced" was updated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Saved {
    pub folder: FolderId,
    pub uidvalidity: u32,
    pub uid: u32,
    pub synced: bool,
}

#[derive(Default)]
struct Records {
    /// Every message that storage began to save.
    begun: Vec<u32>,
    /// Cancels while that message is being saved.
    cancels_during: Option<(u32, CancellationToken)>,
    /// How long each save takes.
    saves_for: Duration,
    stored: Vec<(FolderId, u32)>,
    /// The server date each message was last stored with, by UID.
    server_dates: HashMap<u32, DateTime<Utc>>,
    /// The last message stored.
    last_body: Bytes,
    saved: Vec<Saved>,
    /// The UIDVALIDITY and position in each folder's row. A folder that isn't
    /// here is new: it has no UIDVALIDITY yet, and starts at 0.
    positions: HashMap<FolderId, (u32, u32)>,
    /// Folders to be checked for skipped mail.
    needs_check: BTreeSet<FolderId>,
    /// Makes changing `needs_check` fail.
    fails_to_finish_check: bool,
    /// The folder, UIDVALIDITY and UID of each message location.
    locations: BTreeSet<(FolderId, u32, u32)>,
    /// Keeps stored messages from getting a location.
    parses_nothing: bool,
    /// Folders without a row.
    removed: BTreeSet<FolderId>,
    fails_to_read_folders: bool,
    fails_to_delete_locations: bool,
    fails_to_store: Option<u32>,
    /// The message during whose save the account is deleted.
    deletes_account_during: Option<u32>,
    account_deleted: bool,
    panics_on: Option<u32>,
    unreadable: Vec<UnreadableMessage>,
    /// Makes changes to the unreadable messages fail.
    fails_to_record: bool,
    /// The real time, unless set.
    time: Option<DateTime<Utc>>,
    /// What changed, in order: positions, locations and unreadable messages.
    changes: Vec<&'static str>,
}

impl Records {
    /// Whether a folder has no row. Deleting an account deletes those of its
    /// folders.
    fn is_gone(&self, folder: FolderId) -> bool {
        self.account_deleted || self.removed.contains(&folder)
    }

    fn check_can_record(&self) -> Result<(), Error> {
        if self.fails_to_record {
            return Err(Error::Infrastructure("database is locked".into()));
        }
        Ok(())
    }
}

/// Stands for mail or a password that ended up in the message of a panic.
pub(crate) const PANIC_TEXT: &str = "hunter2";

/// Stands in for storage and the database.
#[derive(Clone, Default)]
pub(crate) struct TestArchive(Arc<Mutex<Records>>);

impl TestArchive {
    /// Makes storing message `uid` fail.
    pub(crate) fn fail_to_store(&self, uid: Option<u32>) {
        self.0.lock().unwrap().fails_to_store = uid;
    }

    /// Deletes the account while message `uid` is being saved.
    pub(crate) fn delete_account_during(&self, uid: u32) {
        self.0.lock().unwrap().deletes_account_during = Some(uid);
    }

    /// Makes storing message `uid` panic, with [`PANIC_TEXT`] in the message.
    pub(crate) fn panic_on(&self, uid: Option<u32>) {
        self.0.lock().unwrap().panics_on = uid;
    }

    /// Cancels `cancel` while message `uid` is being saved. The save then takes
    /// a while longer.
    pub(crate) fn cancel_during(&self, uid: u32, cancel: &CancellationToken) {
        self.0.lock().unwrap().cancels_during = Some((uid, cancel.clone()));
    }

    /// Makes each save take this long.
    pub(crate) fn save_slowly(&self, time: Duration) {
        self.0.lock().unwrap().saves_for = time;
    }

    /// The stored messages that don't have the server date of [`message`].
    pub(crate) fn without_server_date(&self) -> Vec<u32> {
        let sent: DateTime<Utc> = "2026-01-01T00:00:00Z".parse().unwrap();
        let records = self.0.lock().unwrap();
        let mut uids: Vec<u32> = records.server_dates.iter().filter(|(_, date)| **date != sent).map(|(uid, _)| *uid).collect();
        uids.sort_unstable();
        uids
    }

    /// The last message stored.
    pub(crate) fn last_body(&self) -> Bytes {
        self.0.lock().unwrap().last_body.clone()
    }

    /// Every message that storage began to save, finished or not.
    pub(crate) fn begun(&self) -> Vec<u32> {
        self.0.lock().unwrap().begun.clone()
    }

    /// Makes recording and removing unreadable messages fail.
    pub(crate) fn fail_to_record(&self, fails: bool) {
        self.0.lock().unwrap().fails_to_record = fails;
    }

    /// Sets a folder's row, as an earlier sync would have left it.
    pub(crate) fn set_position(&self, folder: FolderId, uidvalidity: u32, uid: u32) {
        self.0.lock().unwrap().positions.insert(folder, (uidvalidity, uid));
    }

    /// The UIDVALIDITY and position in a folder's row, once they are saved.
    pub(crate) fn row(&self, folder: FolderId) -> Option<(u32, u32)> {
        self.0.lock().unwrap().positions.get(&folder).copied()
    }

    /// Marks a folder as one that an earlier version synced.
    pub(crate) fn set_needs_check(&self, folder: FolderId) {
        self.0.lock().unwrap().needs_check.insert(folder);
    }

    pub(crate) fn needs_check(&self, folder: FolderId) -> bool {
        self.0.lock().unwrap().needs_check.contains(&folder)
    }

    /// Makes saving that a folder has been checked fail.
    pub(crate) fn fail_to_finish_check(&self, fails: bool) {
        self.0.lock().unwrap().fails_to_finish_check = fails;
    }

    /// Adds locations for messages that an earlier sync stored.
    pub(crate) fn add_locations(&self, folder: FolderId, uidvalidity: u32, uids: impl IntoIterator<Item = u32>) {
        let locations = uids.into_iter().map(|uid| (folder, uidvalidity, uid));
        self.0.lock().unwrap().locations.extend(locations);
    }

    /// Keeps messages stored from now on without a location, like second
    /// copies and those that aren't parsed.
    pub(crate) fn parse_nothing(&self) {
        self.0.lock().unwrap().parses_nothing = true;
    }

    /// Deletes a folder's row.
    pub(crate) fn remove_folder(&self, folder: FolderId) {
        self.0.lock().unwrap().removed.insert(folder);
    }

    /// Makes reading a folder's row fail.
    pub(crate) fn fail_to_read_folders(&self, fails: bool) {
        self.0.lock().unwrap().fails_to_read_folders = fails;
    }

    /// Makes dropping a folder's message locations fail.
    pub(crate) fn fail_to_delete_locations(&self, fails: bool) {
        self.0.lock().unwrap().fails_to_delete_locations = fails;
    }

    pub(crate) fn set_time(&self, time: DateTime<Utc>) {
        self.0.lock().unwrap().time = Some(time);
    }

    /// The stored UIDs of a folder, in order and without repeats.
    pub(crate) fn stored(&self, folder: FolderId) -> Vec<u32> {
        let records = self.0.lock().unwrap();
        let uids: BTreeSet<u32> = records.stored.iter().filter(|(id, _)| *id == folder).map(|(_, uid)| *uid).collect();
        uids.into_iter().collect()
    }

    pub(crate) fn saved(&self) -> Vec<Saved> {
        self.0.lock().unwrap().saved.clone()
    }

    /// The folder's last saved position, or 0.
    pub(crate) fn position(&self, folder: FolderId) -> u32 {
        self.saved().iter().rev().find(|saved| saved.folder == folder).map_or(0, |saved| saved.uid)
    }

    /// Whether the folder's "last synced" was ever updated.
    pub(crate) fn synced(&self, folder: FolderId) -> bool {
        self.saved().iter().any(|saved| saved.folder == folder && saved.synced)
    }

    /// Every message handed to storage, in order and with repeats.
    pub(crate) fn stored_log(&self) -> Vec<u32> {
        self.0.lock().unwrap().stored.iter().map(|(_, uid)| *uid).collect()
    }

    pub(crate) fn unreadable(&self) -> Vec<UnreadableMessage> {
        self.0.lock().unwrap().unreadable.clone()
    }

    /// The UIDs recorded as unreadable, in the order they were recorded.
    pub(crate) fn unreadable_uids(&self) -> Vec<u32> {
        self.unreadable().iter().map(|record| record.uid).collect()
    }

    /// Records a message as unreadable since `at`.
    pub(crate) async fn add_unreadable(&self, folder: FolderId, uidvalidity: u32, uid: u32, at: DateTime<Utc>) {
        self.record_failure(folder, uidvalidity, uid, "refused", at).await.unwrap();
    }

    pub(crate) fn take_changes(&self) -> Vec<&'static str> {
        std::mem::take(&mut self.0.lock().unwrap().changes)
    }

    pub(crate) fn context(&self) -> SyncContext {
        let mut folders = MockFolderService::new();
        let records = self.0.clone();
        folders.expect_record_sync_progress().returning(move |folder, uidvalidity, uid, synced_at| {
            let mut records = records.lock().unwrap();
            if records.is_gone(folder) {
                return Err(Error::RepositoryError(RepositoryError::NotFound));
            }
            records.changes.push("position");
            records.positions.insert(folder, (uidvalidity, uid));
            records.saved.push(Saved {
                folder,
                uidvalidity,
                uid,
                synced: synced_at.is_some(),
            });
            Ok(())
        });
        let archive = self.clone();
        folders.expect_get_folder().returning(move |account_id, id| {
            let saved = archive.row(id);
            let records = archive.0.lock().unwrap();
            if records.fails_to_read_folders {
                return Err(Error::Infrastructure("database is locked".into()));
            }
            let mut row = FolderBuilder::default();
            row.id(id).version(1).token(FolderToken::new(id)).account_id(account_id).path(String::new());
            row.uidvalidity(saved.map(|(uidvalidity, _)| uidvalidity))
                .last_uid(saved.map_or(0, |(_, uid)| uid));
            row.needs_check(records.needs_check.contains(&id));
            Ok((!records.is_gone(id)).then(|| row.build().unwrap()))
        });
        let records = self.0.clone();
        folders.expect_set_needs_check().returning(move |folder, needs_check| {
            let mut records = records.lock().unwrap();
            if records.fails_to_finish_check {
                return Err(Error::Infrastructure("database is locked".into()));
            }
            assert!(!needs_check, "a sync only finishes checks");
            records.needs_check.remove(&folder);
            Ok(())
        });
        let clock = self.0.clone();
        SyncContext {
            account_id: 1,
            account_label: "test".into(),
            ingest: Arc::new(self.clone()),
            folders: Arc::new(folders),
            messages: Arc::new(self.clone()),
            unreadable: Arc::new(self.clone()),
            clock: Arc::new(move || clock.lock().unwrap().time.unwrap_or_else(Utc::now)),
            status: TaskStatus::new(),
            cancel: CancellationToken::new(),
            limits: Limits {
                goodbye: Duration::from_millis(100),
                ..Limits::default()
            },
        }
    }
}

/// A polled folder.
pub(crate) fn folder(id: FolderId, path: &str) -> FolderConfig {
    FolderConfig {
        id,
        path: path.into(),
        idle_enabled: false,
    }
}

#[async_trait]
impl IngestService for TestArchive {
    async fn ingest_raw(&self, request: IngestRequest) -> Result<IngestResult, Error> {
        let (cancel, saves_for, panics) = {
            let mut records = self.0.lock().unwrap();
            records.begun.push(request.uid);
            (
                records.cancels_during.take_if(|(uid, _)| *uid == request.uid),
                records.saves_for,
                records.panics_on == Some(request.uid),
            )
        };
        assert!(!panics, "can't store message {}: {PANIC_TEXT}", request.uid);
        if !saves_for.is_zero() {
            tokio::time::sleep(saves_for).await;
        }
        if let Some((_, cancel)) = cancel {
            cancel.cancel();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut records = self.0.lock().unwrap();
        if records.fails_to_store == Some(request.uid) {
            return Err(Error::Infrastructure("disk full".into()));
        }
        records.account_deleted |= records.deletes_account_during == Some(request.uid);
        if records.account_deleted {
            return Err(Error::AccountRowNotFound);
        }
        records.stored.push((request.folder_id, request.uid));
        records.server_dates.insert(request.uid, request.internal_date);
        records.last_body = request.raw_bytes.clone();
        if !records.parses_nothing {
            records.locations.insert((request.folder_id, request.uidvalidity, request.uid));
        }
        Ok(IngestResult {
            content_hash: ContentHash::compute(&request.raw_bytes),
            job_id: 1,
        })
    }
}

#[async_trait]
impl MessageService for TestArchive {
    async fn delete_locations_for_folder(&self, folder_id: FolderId) -> Result<u64, Error> {
        let mut records = self.0.lock().unwrap();
        if records.fails_to_delete_locations {
            return Err(Error::Infrastructure("database is locked".into()));
        }
        records.changes.push("locations");
        records.locations.retain(|(folder, ..)| *folder != folder_id);
        Ok(0)
    }

    async fn list_uids_in_folder(&self, folder_id: FolderId, uidvalidity: u32) -> Result<Vec<u32>, Error> {
        let records = self.0.lock().unwrap();
        let located = records
            .locations
            .iter()
            .filter(|(folder, validity, _)| (*folder, *validity) == (folder_id, uidvalidity));
        Ok(located.map(|(.., uid)| *uid).collect())
    }

    async fn record_parsed_message(
        &self,
        _account_id: AccountId,
        _folder_id: FolderId,
        _uid: u32,
        _uidvalidity: u32,
        _internal_date: DateTime<Utc>,
        _flags: MessageFlags,
        _parsed: ParsedMessage,
    ) -> Result<RecordedMessage, Error> {
        unimplemented!()
    }

    async fn get_message_for_account(&self, _account_id: AccountId, _message_id: MessageId) -> Result<Option<Message>, Error> {
        unimplemented!()
    }

    async fn list_messages_for_account(&self, _account_id: AccountId, _limit: u32, _offset: u32) -> Result<Vec<Message>, Error> {
        unimplemented!()
    }

    async fn get_messages_by_ids(&self, _user_id: mk_core::user::UserId, _ids: &[MessageId]) -> Result<Vec<Message>, Error> {
        unimplemented!()
    }

    async fn get_message_with_attachments(
        &self,
        _user_id: mk_core::user::UserId,
        _token: MessageToken,
    ) -> Result<Option<(Message, Vec<MessageAttachment>)>, Error> {
        unimplemented!()
    }
}

#[async_trait]
impl UnreadableMessageService for TestArchive {
    async fn list_for_folder(&self, folder_id: FolderId) -> Result<Vec<UnreadableMessage>, Error> {
        Ok(self.unreadable().into_iter().filter(|record| record.folder_id == folder_id).collect())
    }

    async fn record_failure(&self, folder_id: FolderId, uidvalidity: u32, uid: u32, error: &str, now: DateTime<Utc>) -> Result<UnreadableMessage, Error> {
        let mut records = self.0.lock().unwrap();
        records.check_can_record()?;
        let key = (folder_id, uidvalidity, uid);
        let index = records.unreadable.iter().position(|r| (r.folder_id, r.uidvalidity, r.uid) == key);
        let index = index.unwrap_or_else(|| {
            records.unreadable.push(UnreadableMessage {
                id: 1,
                version: 1,
                folder_id,
                uidvalidity,
                uid,
                attempts: 0,
                next_try_at: now,
                last_error: String::new(),
                created_at: now,
                updated_at: now,
            });
            records.unreadable.len() - 1
        });
        let record = &mut records.unreadable[index];
        record.attempts += 1;
        record.next_try_at = now + retry_delay(record.attempts);
        record.last_error = error.into();
        Ok(record.clone())
    }

    async fn remove(&self, folder_id: FolderId, uidvalidity: u32, uid: u32) -> Result<(), Error> {
        let mut records = self.0.lock().unwrap();
        records.check_can_record()?;
        records
            .unreadable
            .retain(|r| (r.folder_id, r.uidvalidity, r.uid) != (folder_id, uidvalidity, uid));
        Ok(())
    }

    async fn remove_outdated(&self, folder_id: FolderId, uidvalidity: u32) -> Result<u64, Error> {
        let mut records = self.0.lock().unwrap();
        records.changes.push("unreadable");
        let before = records.unreadable.len();
        records.unreadable.retain(|r| r.folder_id != folder_id || r.uidvalidity == uidvalidity);
        Ok((before - records.unreadable.len()) as u64)
    }

    async fn count_by_account(&self, _account_ids: &[AccountId]) -> Result<HashMap<AccountId, u64>, Error> {
        unimplemented!()
    }
}

/// The log lines of this crate, such as `WARN could not reconnect folder=Sent`,
/// written while the guard from [`Logs::capture`] exists.
#[derive(Clone, Default)]
pub(crate) struct Logs(Arc<Mutex<Vec<String>>>);

impl Logs {
    pub(crate) fn capture() -> (Self, DefaultGuard) {
        let logs = Self::default();
        let guard = tracing::subscriber::set_default(logs.clone());
        (logs, guard)
    }

    /// The lines that contain `text`, so far.
    pub(crate) fn with(&self, text: &str) -> Vec<String> {
        self.0.lock().unwrap().iter().filter(|line| line.contains(text)).cloned().collect()
    }
}

struct Line(String);

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            write!(self.0, " {value:?}").unwrap();
        } else {
            write!(self.0, " {}={value:?}", field.name()).unwrap();
        }
    }
}

impl Subscriber for Logs {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("mk_imap")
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

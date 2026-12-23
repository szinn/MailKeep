//! TLS dialing + IMAP LOGIN. Builds a logged-in async-imap [`Session`] over a
//! tokio-rustls stream for both implicit TLS ([`TlsMode::Tls`]) and
//! opportunistic STARTTLS ([`TlsMode::StartTls`]).
//!
//! With async-imap's `runtime-tokio` feature the client speaks tokio's
//! `AsyncRead`/`AsyncWrite` directly, so the raw `TcpStream` and the
//! `tokio_rustls` `TlsStream` are usable without any futures-io compat shim.

use std::{fmt::Display, io, net::SocketAddr, sync::Arc};

use async_imap::{
    Client, Session,
    error::Error as ImapError,
    imap_proto::{Response, Status},
};
use mk_core::{
    Error,
    imap::{ImapCredentials, ImapServerConfig, TlsMode},
};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use secrecy::ExposeSecret;
use tokio::{
    io::AsyncWriteExt,
    net::{TcpStream, lookup_host},
    time::{Instant, timeout_at},
};
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::{
    commands::{CommandError, Transport, reason_given},
    limits::{Limits, in_seconds},
    silence::SilenceLimit,
};

/// The logged-in session type this adapter operates on. Both TLS paths converge
/// here: implicit TLS wraps the socket up front, STARTTLS upgrades the same
/// `TcpStream` in place, so in either case the transport is a rustls client
/// stream over a tokio `TcpStream`, with a limit on its silence.
pub(crate) type ImapSession = Session<TlsTransport>;

type TlsTransport<S = TcpStream> = SilenceLimit<TlsStream<S>>;

/// Production rustls config trusting the Mozilla webpki root store.
///
/// rustls 0.23 needs a crypto provider; we pin the `ring` provider explicitly
/// (matching what `sea-orm` already pulls into the workspace) so we never
/// depend on a process-level default provider being installed.
#[must_use]
pub fn production_client_config() -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let config = ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
        .with_safe_default_protocol_versions()
        .expect("ring provider supports the default protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth();

    Arc::new(config)
}

/// Connect to `server`, perform LOGIN with `creds`, and return the live
/// session, all within [`Limits::connect`].
///
/// Error mapping:
/// - an authentication rejection (`NO` response to LOGIN, unless its code says
///   that something else is wrong) → [`Error::Validation`]
/// - everything else (DNS, TCP, TLS handshake, protocol, BAD, a timeout) →
///   [`Error::Infrastructure`]
pub(crate) async fn connect_and_login(
    server: &ImapServerConfig,
    creds: &ImapCredentials,
    tls_config: Arc<ClientConfig>,
    limits: Limits,
) -> Result<ImapSession, Error> {
    let attempt = Attempt::new(server, limits);
    let tcp = attempt.open_tcp().await?;
    let client = match server.tls {
        TlsMode::Tls => {
            let mut client = Client::new(attempt.tls_handshake(tcp, tls_config).await?);
            attempt.read_greeting(&mut client).await?;
            client
        }
        TlsMode::StartTls => attempt.start_tls(tcp, tls_config).await?,
    };
    attempt.sign_in(client, creds).await
}

/// One attempt to connect and sign in. All its steps share one deadline.
struct Attempt<'a> {
    server: &'a ImapServerConfig,
    limits: Limits,
    deadline: Instant,
}

impl<'a> Attempt<'a> {
    fn new(server: &'a ImapServerConfig, limits: Limits) -> Self {
        Self {
            server,
            limits,
            deadline: Instant::now() + limits.connect,
        }
    }

    /// An error about a step, such as `connecting to`, with the server's name.
    fn error(&self, step: &str, problem: impl Display) -> Error {
        Error::Infrastructure(format!("{step} {}:{} {problem}", self.server.host, self.server.port))
    }

    /// Does one step, unless the time for the whole attempt runs out.
    async fn within<T>(&self, step: &str, work: impl Future<Output = T>) -> Result<T, Error> {
        timeout_at(self.deadline, work).await.map_err(|_| self.out_of_time(step))
    }

    /// The error if the time for the whole attempt ran out during `step`.
    fn out_of_time(&self, step: &str) -> Error {
        self.error(step, format_args!("timed out after {} in total", in_seconds(self.limits.connect)))
    }

    /// The same for a step that can fail.
    async fn step<T, E: Display>(&self, step: &str, work: impl Future<Output = Result<T, E>>) -> Result<T, Error> {
        self.within(step, work).await?.map_err(|e| self.error(step, format_args!("failed: {e}")))
    }

    async fn open_tcp(&self) -> Result<TcpStream, Error> {
        let addresses = self.step("looking up", lookup_host((self.server.host.as_str(), self.server.port))).await?;
        self.dial(addresses.collect(), TcpStream::connect::<SocketAddr>).await
    }

    /// Tries the addresses in this order, until `connect` reaches one. If none
    /// can be reached, the error is about the last one that timed out, or else
    /// the last. An address that fails at once is often one that this computer
    /// has no route to, which says little about the server.
    ///
    /// Each gets [`Limits::address`], or an equal share of the time that is
    /// left if that is less. Otherwise a few that never answer could use up all
    /// of it, on every attempt, and one that works would never have its turn.
    async fn dial<S, F>(&self, addresses: Vec<SocketAddr>, connect: impl Fn(SocketAddr) -> F) -> Result<S, Error>
    where
        F: Future<Output = io::Result<S>>,
    {
        const STEP: &str = "connecting to";

        let mut timed_out = None;
        let mut failed = self.error(STEP, "failed: the name has no address");
        let count = addresses.len();
        for (tried, address) in addresses.into_iter().enumerate() {
            let now = Instant::now();
            let share = self.deadline.saturating_duration_since(now) / u32::try_from(count - tried).unwrap_or(u32::MAX);
            let limit = self.limits.address.min(share);
            let until = now + limit;
            match timeout_at(until, connect(address)).await {
                Ok(Ok(stream)) => return Ok(stream),
                Ok(Err(e)) => failed = self.error(STEP, format_args!("failed: {e}")),
                Err(_) if until >= self.deadline => timed_out = Some(self.out_of_time(STEP)),
                Err(_) => timed_out = Some(self.error(STEP, format_args!("timed out after {}", in_seconds(limit)))),
            }
        }
        Err(timed_out.unwrap_or(failed))
    }

    /// Perform the rustls handshake over `tcp`, validating the host against the
    /// cert.
    async fn tls_handshake<S: Transport>(&self, tcp: S, tls_config: Arc<ClientConfig>) -> Result<TlsTransport<S>, Error> {
        let host = &self.server.host;
        let server_name = ServerName::try_from(host.clone()).map_err(|e| Error::Infrastructure(format!("invalid IMAP server name {host:?}: {e}")))?;
        let tls = self
            .step("the TLS handshake with", TlsConnector::from(tls_config).connect(server_name, tcp))
            .await?;
        let server = format!("{}:{}", self.server.host, self.server.port);
        Ok(SilenceLimit::new(tls, server, self.limits.silence))
    }

    /// Consume the untagged server greeting (`* OK ...`) that follows
    /// connection. A server that turns the client away sends `* BYE` instead.
    async fn read_greeting<T: Transport>(&self, client: &mut Client<T>) -> Result<(), Error> {
        self.step("waiting for the greeting of", read_answer(client, |_| ())).await
    }

    /// STARTTLS: read the greeting in plaintext, issue STARTTLS, then upgrade
    /// the same TCP stream to TLS in place.
    async fn start_tls(&self, tcp: TcpStream, tls_config: Arc<ClientConfig>) -> Result<Client<TlsTransport>, Error> {
        let mut plain = Client::new(tcp);
        self.read_greeting(&mut plain).await?;
        self.ask_for_tls(&mut plain).await?;

        // Recover the underlying TCP stream and upgrade it; STARTTLS does not
        // emit a second greeting, so we do not read one here.
        // MK-7: if/when we start trusting server CAPABILITY, re-issue it after
        // the TLS upgrade — the pre-STARTTLS capability list must not be
        // trusted.
        Ok(Client::new(self.tls_handshake(plain.into_inner(), tls_config).await?))
    }

    /// Sends `STARTTLS` and waits for the server to agree.
    ///
    /// async-imap can do this too, but buries the server's text in a
    /// description of its own.
    async fn ask_for_tls<T: Transport>(&self, client: &mut Client<T>) -> Result<(), Error> {
        let answered = async {
            let stream = client.get_mut();
            let sent = async {
                stream.write_all(b"T1 STARTTLS\r\n").await?;
                stream.flush().await
            };
            sent.await.map_err(|e| CommandError::from_io(&e).to_string())?;
            loop {
                let refusal = |answer: &Response<'_>| match answer {
                    Response::Done { tag: done, status, outcome } if done.0 == "T1" => Some((*status != Status::Ok).then(|| reason_given(outcome).to_string())),
                    _ => None,
                };
                match read_answer(client, refusal).await? {
                    Some(None) => return Ok(()),
                    // No password has been sent yet that this could repeat.
                    Some(Some(reason)) => return Err(format!("the server refused: {reason}")),
                    None => {}
                }
            }
        };
        self.step("STARTTLS with", answered).await
    }

    async fn sign_in<T: Transport>(&self, client: Client<T>, creds: &ImapCredentials) -> Result<Session<T>, Error> {
        const STEP: &str = "signing in to";

        let answer = self.within(STEP, client.login(&creds.username, creds.password.expose_secret())).await?;
        answer.map_err(|(error, _client)| {
            let reason = match &error {
                ImapError::No(answer) | ImapError::Bad(answer) => known_reason(answer),
                _ => None,
            };
            match (error, reason) {
                (_, Some(reason)) => self.error(STEP, format_args!("failed: {reason}")),
                (ImapError::No(_), None) => Error::Validation("IMAP authentication failed".to_string()),
                (other, None) => self.error(STEP, format_args!("failed: {}", login_problem(&other))),
            }
        })
    }
}

/// Reads one answer from a server that isn't signed in to yet, and returns what
/// `pick` makes of it. The error says why there is none.
async fn read_answer<T: Transport, R>(client: &mut Client<T>, pick: impl FnOnce(&Response<'_>) -> R) -> Result<R, String> {
    match client.read_response().await {
        Ok(Some(answer)) => match answer.parsed() {
            Response::Data { status: Status::Bye, outcome } => Err(format!("the server closed the connection: {}", reason_given(outcome))),
            other => Ok(pick(other)),
        },
        Ok(None) => Err("the connection closed".into()),
        Err(e) => Err(CommandError::from_io(&e).to_string()),
    }
}

/// Why the server refused a sign-in that may be fine, if it says so with a code
/// from RFC 5530 or `LIMIT`. Only the code is used, since the text after it may
/// repeat the password.
///
/// `answer` is async-imap's description. imap-proto doesn't know these codes,
/// so they are still at the start of the text, as in
/// `code: None, info: Some("[UNAVAILABLE] try later")`.
fn known_reason(answer: &str) -> Option<&'static str> {
    const REASONS: [(&str, &str); 4] = [
        ("UNAVAILABLE", "the server is temporarily unavailable"),
        ("LIMIT", "a limit on the server was reached, such as too many connections"),
        ("INUSE", "the account is in use by another connection"),
        ("SERVERBUG", "the server has an internal error"),
    ];

    let (code, _) = answer.strip_prefix("code: None, info: Some(\"[")?.split_once(']')?;
    let known = REASONS.iter().find(|(known, _)| code.eq_ignore_ascii_case(known));
    known.map(|(_, reason)| *reason)
}

/// Why signing in failed, without the server's text, which may repeat the
/// command and so the password.
fn login_problem(error: &ImapError) -> String {
    match error {
        ImapError::Io(e) => CommandError::from_io(e).to_string(),
        ImapError::ConnectionLost => "the connection closed".into(),
        ImapError::Validate(_) => "the user name or password contains a line break".into(),
        _ => "the server didn't accept the command".into(),
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use secrecy::SecretString;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        commands::select,
        folder_sync::{SyncMemory, sync_folder},
        test_server::{Logs, Reply, TestArchive, TestServer, any_server_config, folder, in_paused_time, in_time, message},
    };

    fn mail_server() -> ImapServerConfig {
        ImapServerConfig {
            host: "mail.example.com".into(),
            port: 993,
            tls: TlsMode::Tls,
        }
    }

    /// Over a real TLS connection, however it began.
    #[tokio::test]
    async fn a_signed_in_connection_has_a_limit_on_its_silence() {
        for tls in [TlsMode::Tls, TlsMode::StartTls] {
            in_time(async {
                let server = TestServer::new([("INBOX", 1..=1)]);
                server.script(|_, command| command.text.starts_with("SELECT").then(|| Reply::stall("")));
                let config = server.listen(tls).await;
                let creds = ImapCredentials {
                    username: "alice".into(),
                    password: SecretString::from("pw"),
                };
                let limits = Limits {
                    silence: Duration::from_secs(2),
                    ..Limits::default()
                };
                let mut session = Box::pin(connect_and_login(&config, &creds, any_server_config(), limits)).await.unwrap();

                let error = select(&mut session, &CancellationToken::new(), "INBOX").await.unwrap_err();

                assert_eq!(error.to_string(), format!("127.0.0.1:{} sent nothing for 2 seconds", config.port));
            })
            .await;
        }
    }

    /// Over TLS as in the app, since TLS decides when the clock sees data.
    #[tokio::test(start_paused = true)]
    async fn slow_downloads_and_slow_saves_work_over_tls() {
        let body = format!("Subject: large\r\n\r\n{}", "x".repeat(100_000));
        let large = format!("* 1 FETCH (UID 1 BODY[] {{{}}}\r\n{body})\r\n", body.len());
        let small: String = (1..=3).map(message).collect();
        let message_size = small.len() / 3;
        for (count, answer, size, every, save) in [
            (1, large, 10_000, 50, 0),
            // One message at a time. While each is saved, the server is silent
            // for longer than the limit, but then the client waits for only 50
            // seconds.
            (3, small, message_size, 170, 120),
        ] {
            Box::pin(in_paused_time(async {
                let (server, archive, config) = (TestServer::new([("Archive", 1..=count)]), TestArchive::default(), mail_server());
                archive.save_slowly(Duration::from_secs(save));
                server.script(move |_, command| {
                    let reply = || Reply::tagged(answer.clone(), "OK").in_pieces(size, Duration::from_secs(every));
                    command.is_fetch().then(reply)
                });
                // Holds less than one piece of the large message.
                let (client, stream) = tokio::io::duplex(4096);
                tokio::spawn(server.clone().serve_tls(stream, TlsMode::Tls, 1));
                let creds = ImapCredentials {
                    username: "alice".into(),
                    password: SecretString::from("pw"),
                };
                let attempt = Attempt::new(&config, Limits::default());
                let mut client = Client::new(attempt.tls_handshake(client, any_server_config()).await.unwrap());
                attempt.read_greeting(&mut client).await.unwrap();
                let mut session = attempt.sign_in(client, &creds).await.unwrap();

                let synced = sync_folder(&mut session, &archive.context(), &folder(1, "Archive"), &mut SyncMemory::default()).await;

                synced.unwrap();
                assert_eq!(archive.stored_log(), (1..=count).collect::<Vec<_>>());
                assert_eq!(archive.last_body().len(), if count == 1 { body.len() } else { "Subject: 3\r\n\r\nhi".len() });
            }))
            .await;
        }
    }

    // --- Several addresses ---

    #[derive(Clone, Copy)]
    enum Address {
        Silent,
        Refuses,
        Answers,
        AnswersAfter(Duration),
    }
    use Address::{Answers, AnswersAfter, Refuses, Silent};

    /// Dials a server with these addresses, once `spent` of the time has gone.
    /// Returns which address answered, how long after the start each was tried,
    /// and how long it all took, in milliseconds.
    async fn dial(addresses: &[Address], spent: Duration) -> (Result<usize, String>, Vec<u128>, u128) {
        let server = mail_server();
        let attempt = Attempt::new(&server, Limits::default());
        let started = Instant::now();
        tokio::time::sleep(spent).await;
        let tried = Mutex::new(vec![]);
        let connect = |address: SocketAddr| {
            tried.lock().unwrap().push(started.elapsed().as_millis());
            async move {
                match addresses[usize::from(address.port())] {
                    Silent => std::future::pending().await,
                    Refuses => Err(io::ErrorKind::ConnectionRefused.into()),
                    Answers => Ok(usize::from(address.port())),
                    AnswersAfter(delay) => {
                        tokio::time::sleep(delay).await;
                        Ok(usize::from(address.port()))
                    }
                }
            }
        };
        // The port tells the addresses apart.
        let list = (0..addresses.len()).map(|n| SocketAddr::from(([192, 0, 2, 1], u16::try_from(n).unwrap())));
        // Longer than any attempt may take. Time is paused.
        let dialed = tokio::time::timeout(Duration::from_hours(1), attempt.dial(list.collect(), connect)).await;
        let result = dialed.expect("dialing hung").map_err(|e| e.to_string());
        (result, tried.into_inner().unwrap(), started.elapsed().as_millis())
    }

    #[tokio::test(start_paused = true)]
    async fn an_address_that_never_answers_does_not_stop_the_next_from_being_tried() {
        assert_eq!(dial(&[Silent, Answers, Answers], Duration::ZERO).await, (Ok(1), vec![0, 10_000], 10_000));
        assert_eq!(dial(&[Refuses, Answers], Duration::ZERO).await, (Ok(1), vec![0, 0], 0));
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_last_address_still_has_its_turn() {
        let slow = AnswersAfter(Duration::from_secs(9));
        assert_eq!(dial(&[Silent, Silent, slow], Duration::ZERO).await, (Ok(2), vec![0, 10_000, 20_000], 29_000));
    }

    #[tokio::test(start_paused = true)]
    async fn if_no_address_works_the_error_is_about_the_last_timeout_or_failure() {
        const TIMED_OUT: &str = "Infrastructure error: connecting to mail.example.com:993 timed out after 10 seconds";
        const OUT_OF_TIME: &str = "Infrastructure error: connecting to mail.example.com:993 timed out after 30 seconds in total";
        const REFUSED: &str = "Infrastructure error: connecting to mail.example.com:993 failed: connection refused";
        const NONE: &str = "Infrastructure error: connecting to mail.example.com:993 failed: the name has no address";

        for (addresses, error, took) in [
            (&[Silent][..], TIMED_OUT, 10_000),
            (&[Refuses, Silent], TIMED_OUT, 10_000),
            (&[Silent, Silent, Silent], OUT_OF_TIME, 30_000),
            // As when IPv4 times out and there is no route for IPv6.
            (&[Silent, Refuses], TIMED_OUT, 10_000),
            (&[Refuses, Refuses], REFUSED, 0),
            (&[], NONE, 0),
        ] {
            let (result, _, elapsed) = dial(addresses, Duration::ZERO).await;
            assert_eq!((result, elapsed), (Err(error.to_string()), took));
        }
    }

    /// Half of them don't work, as with a server that has 8 IPv6 and 8 IPv4
    /// addresses when IPv6 is broken. That leaves half of the time.
    #[tokio::test(start_paused = true)]
    async fn many_addresses_share_the_time() {
        let mut addresses = [Silent; 16];
        addresses[8..].fill(Answers);
        let (result, _, elapsed) = dial(&addresses, Duration::ZERO).await;
        assert_eq!((result, elapsed), (Ok(8), 15_000));

        let (_, tried, elapsed) = dial(&[Silent; 4], Duration::ZERO).await;
        assert_eq!((tried, elapsed), (vec![0, 7_500, 15_000, 22_500], 30_000));

        let (result, ..) = dial(&[Silent, Refuses, Refuses, Refuses], Duration::ZERO).await;
        assert_eq!(
            result.unwrap_err(),
            "Infrastructure error: connecting to mail.example.com:993 timed out after 7.5 seconds"
        );

        // What one doesn't use is left for the others.
        let (_, tried, _) = dial(&[Refuses, Silent, Silent, Silent], Duration::ZERO).await;
        assert_eq!(tried, [0, 0, 10_000, 20_000]);
    }

    /// Looking up the name took most of the time.
    #[tokio::test(start_paused = true)]
    async fn dialing_ends_when_the_time_for_the_whole_attempt_is_over() {
        const OUT_OF_TIME: &str = "Infrastructure error: connecting to mail.example.com:993 timed out after 30 seconds in total";

        let (result, tried, elapsed) = dial(&[Silent, Silent], Duration::from_secs(20)).await;
        assert_eq!((tried, elapsed), (vec![20_000, 25_000], 30_000));
        assert_eq!(result.unwrap_err(), OUT_OF_TIME);

        // Nothing is left.
        let (result, _, elapsed) = dial(&[Silent], Duration::from_secs(30)).await;
        assert_eq!((result, elapsed), (Err(OUT_OF_TIME.into()), 30_000));
    }

    // --- Greeting and STARTTLS ---

    /// Reads the greeting `sent` by a server that then hangs up.
    async fn greeting(sent: &str) -> Result<(), String> {
        let config = mail_server();
        let (client, mut server) = tokio::io::duplex(1024);
        server.write_all(sent.as_bytes()).await.unwrap();
        drop(server);
        let attempt = Attempt::new(&config, Limits::default());
        attempt.read_greeting(&mut Client::new(client)).await.map_err(|e| e.to_string())
    }

    #[tokio::test]
    async fn a_greeting_must_be_a_welcome() {
        const FAILED: &str = "Infrastructure error: waiting for the greeting of mail.example.com:993 failed:";
        in_time(async {
            greeting("* OK ready\r\n").await.unwrap();
            for (sent, reason) in [
                ("* BYE too many connections\r\n", "the server closed the connection: too many connections"),
                ("* BYE\r\n", "the server closed the connection: no reason given"),
                ("", "the connection closed"),
                ("HTTP/1.1 400 Bad Request\r\n\r\n", "the server sent an answer that couldn't be read"),
            ] {
                assert_eq!(greeting(sent).await.unwrap_err(), format!("{FAILED} {reason}"));
            }
        })
        .await;
    }

    #[tokio::test]
    async fn a_refused_starttls_says_so() {
        const FAILED: &str = "Infrastructure error: STARTTLS with mail.example.com:993 failed:";
        in_time(async {
            let config = mail_server();
            let server = TestServer::new([]);
            for (end, reason) in [
                ("NO [UNAVAILABLE] no certificate", Some("the server refused: [UNAVAILABLE] no certificate")),
                ("BAD unknown command", Some("the server refused: unknown command")),
                ("NO", Some("the server refused: no reason given")),
                ("OK begin", None),
            ] {
                server.script(move |_, _| Some(Reply::tagged("* OK news\r\n", end)));
                let answer = Attempt::new(&config, Limits::default()).ask_for_tls(&mut server.client(1)).await;
                assert_eq!(answer.err().map(|e| e.to_string()), reason.map(|reason| format!("{FAILED} {reason}")));
            }

            server.script(|_, _| Some(Reply::close("* BYE going down\r\n")));
            let error = Attempt::new(&config, Limits::default()).ask_for_tls(&mut server.client(1)).await.unwrap_err();
            assert_eq!(error.to_string(), format!("{FAILED} the server closed the connection: going down"));
        })
        .await;
    }

    /// Somebody between the client and the server could add it, since nothing
    /// is encrypted yet. The client must not take it for an answer of the
    /// server.
    #[tokio::test]
    async fn plaintext_after_the_answer_to_starttls_never_reaches_the_encrypted_session() {
        in_time(async {
            let server = TestServer::new([]);
            server.inject_after_starttls("* BYE injected\r\n");
            let config = server.listen(TlsMode::StartTls).await;
            let attempt = Attempt::new(&config, Limits::default());

            // It has arrived by then, so it could be read.
            let mut plain = Client::new(attempt.open_tcp().await.unwrap());
            attempt.read_greeting(&mut plain).await.unwrap();
            attempt.ask_for_tls(&mut plain).await.unwrap();
            let next = read_answer(&mut plain, |_| ()).await;
            assert_eq!(next.unwrap_err(), "the server closed the connection: injected");

            let tcp = attempt.open_tcp().await.unwrap();
            let mut encrypted = attempt.start_tls(tcp, any_server_config()).await.unwrap();
            encrypted.get_mut().write_all(b"T2 NOOP\r\n").await.unwrap();
            encrypted.get_mut().flush().await.unwrap();
            let is_t2 = read_answer(&mut encrypted, |answer| matches!(answer, Response::Done { tag, .. } if tag.0 == "T2")).await;
            assert_eq!(is_t2, Ok(true));
        })
        .await;
    }

    // --- Signing in ---

    async fn sign_in(server: &TestServer) -> Result<(), Error> {
        let (config, creds) = (
            mail_server(),
            ImapCredentials {
                username: "alice".into(),
                password: SecretString::from("hunter2"),
            },
        );
        let attempt = Attempt::new(&config, Limits::default());
        attempt.sign_in(server.client(1), &creds).await.map(|_| ())
    }

    #[tokio::test(start_paused = true)]
    async fn a_sign_in_that_is_not_answered_times_out() {
        // Longer than the limit. Time is paused.
        tokio::time::timeout(Duration::from_mins(1), async {
            let server = TestServer::new([]);
            // Other answers don't extend the limit.
            server.answer_login(|| Reply::stall("* OK working on it\r\n"));
            let started = Instant::now();

            let error = sign_in(&server).await.unwrap_err();

            assert_eq!(
                error.to_string(),
                "Infrastructure error: signing in to mail.example.com:993 timed out after 30 seconds in total"
            );
            assert_eq!(started.elapsed().as_secs(), 30);
        })
        .await
        .expect("signing in hung");
    }

    /// The server may repeat what it was sent.
    #[tokio::test]
    async fn a_failed_sign_in_reveals_no_password_or_user_name() {
        const FAILED: &str = "Infrastructure error: signing in to mail.example.com:993 failed:";
        let (logs, _guard) = Logs::capture();
        in_time(async {
            let server = TestServer::new([]);

            server.answer_login(|| Reply::tagged("", "NO alice hunter2 rejected"));
            let error = sign_in(&server).await.unwrap_err();
            assert!(matches!(&error, Error::Validation(text) if text == "IMAP authentication failed"), "{error:?}");

            server.answer_login(|| Reply::tagged("", "BAD unknown: LOGIN \"alice\" \"hunter2\""));
            let error = sign_in(&server).await.unwrap_err();
            assert_eq!(error.to_string(), format!("{FAILED} the server didn't accept the command"));

            server.answer_login(|| Reply::tagged("* 1 FETCH (alice hunter2\r\n", "OK"));
            let error = sign_in(&server).await.unwrap_err();
            assert_eq!(error.to_string(), format!("{FAILED} the server sent an answer that couldn't be read"));

            server.answer_login(|| Reply::close(""));
            let error = sign_in(&server).await.unwrap_err();
            assert_eq!(error.to_string(), format!("{FAILED} the connection closed"));
        })
        .await;
        assert_eq!(logs.with(""), [] as [String; 0]);
    }

    /// Some refusals have nothing to do with the password.
    #[tokio::test]
    async fn a_known_code_says_why_signing_in_failed() {
        const FAILED: &str = "Infrastructure error: signing in to mail.example.com:993 failed:";
        const REJECTED: &str = "Validation error: IMAP authentication failed";
        in_time(async {
            let server = TestServer::new([]);
            for (code, reason) in [
                ("UNAVAILABLE", "the server is temporarily unavailable"),
                ("unavailable", "the server is temporarily unavailable"),
                ("LIMIT", "a limit on the server was reached, such as too many connections"),
                ("INUSE", "the account is in use by another connection"),
                ("SERVERBUG", "the server has an internal error"),
            ] {
                for status in ["NO", "BAD"] {
                    server.answer_login(move || Reply::tagged("", format!("{status} [{code}] alice hunter2")));
                    let error = sign_in(&server).await.unwrap_err();
                    assert!(matches!(error, Error::Infrastructure(_)), "{error:?}");
                    assert_eq!(error.to_string(), format!("{FAILED} {reason}"));
                }
            }

            for text in [
                "[AUTHENTICATIONFAILED] no",
                "[AUTHORIZATIONFAILED] no",
                "[EXPIRED] no",
                "[PRIVACYREQUIRED] no",
                "[CONTACTADMIN] no",
                "[ALERT] no",
                // Not in their place, or not quite these codes.
                "rejected [UNAVAILABLE] no",
                "[ALERT] [UNAVAILABLE] no",
                "[AUTHENTICATIONFAILED] [LIMIT] no",
                "UNAVAILABLE no",
                "[UNAVAILABLE no",
                "[LIMITED] no",
                "\\\"[INUSE] no",
            ] {
                server.answer_login(move || Reply::tagged("", format!("NO {text}")));
                let error = sign_in(&server).await.unwrap_err();
                assert!(matches!(error, Error::Validation(_)), "{text}: {error:?}");
                assert_eq!(error.to_string(), REJECTED);
            }
        })
        .await;
    }

    #[tokio::test]
    async fn a_password_with_a_line_break_is_an_error_without_it() {
        in_time(async {
            let (config, creds) = (
                mail_server(),
                ImapCredentials {
                    username: "alice".into(),
                    password: SecretString::from("hunter2\n"),
                },
            );
            let attempt = Attempt::new(&config, Limits::default());

            let error = attempt.sign_in(TestServer::new([]).client(1), &creds).await.unwrap_err();

            assert_eq!(
                error.to_string(),
                "Infrastructure error: signing in to mail.example.com:993 failed: the user name or password contains a line break"
            );
        })
        .await;
    }
}

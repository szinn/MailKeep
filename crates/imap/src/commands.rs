//! IMAP commands whose final answer is checked.
//!
//! async-imap's own `uid_search`, `uid_fetch` and `list` end at the server's
//! final answer without looking at it, so a refusal, or a closed connection,
//! looks like an empty result. That lost mail (MK-43). Everything here returns
//! an error instead. Each ends at once when its token is cancelled, except
//! [`log_out`], which has a time limit instead.

use std::{collections::BTreeSet, fmt::Debug, io, panic::AssertUnwindSafe, time::Duration};

use async_imap::{
    Session,
    imap_proto::{AttributeValue, MailboxDatum, MailboxListData, Outcome, RequestId, Response, ResponseCode, Status},
    types::Flag,
};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::FutureExt;
use mk_core::message::MessageFlags;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{limits::in_seconds, silence::Silence};

/// Any stream an IMAP session can run over.
pub(crate) trait Transport: AsyncRead + AsyncWrite + Unpin + Debug + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Debug + Send> Transport for T {}

/// Why a command failed, with the server's text where it gave one.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CommandError {
    /// The server answered `NO` or `BAD`. The connection still works.
    Refused(String),
    /// The server gave a reason in `* BYE` and closed the connection.
    HungUp(String),
    /// The connection closed without a reason, went silent, or sent something
    /// unreadable. It can't be used again.
    Disconnected(String),
    /// It failed, though the server didn't refuse. The connection still works.
    Failed(String),
    /// We were told to stop. Says nothing about the server. The rest of its
    /// answer is unread, so the connection can't be used again.
    Cancelled,
}

impl CommandError {
    pub(crate) fn from_io(error: &io::Error) -> Self {
        if let Some(silence) = Silence::find(error) {
            return Self::Disconnected(silence.to_string());
        }
        // async-imap reports an answer it can't parse as `Other`, with the
        // answer in the text. That can be somebody's mail, so leave it out.
        if error.kind() == io::ErrorKind::Other {
            Self::unreadable()
        } else {
            Self::Disconnected(format!("the connection closed: {error}"))
        }
    }

    fn unreadable() -> Self {
        Self::Disconnected("the server sent an answer that couldn't be read".into())
    }
}

impl From<async_imap::error::Error> for CommandError {
    fn from(error: async_imap::error::Error) -> Self {
        match error {
            async_imap::error::Error::Io(e) => Self::from_io(&e),
            other => Self::Disconnected(other.to_string()),
        }
    }
}

impl std::fmt::Display for CommandError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(text) | Self::HungUp(text) | Self::Disconnected(text) | Self::Failed(text) => f.write_str(text),
            Self::Cancelled => f.write_str("cancelled"),
        }
    }
}

/// Does `work`, unless or until `cancel` is cancelled. If both happen at the
/// same moment, cancelling wins, so that a timeout then isn't counted as a
/// failure.
pub(crate) async fn unless_cancelled<R>(cancel: &CancellationToken, work: impl Future<Output = R>) -> Option<R> {
    cancel.run_until_cancelled(work).await.filter(|_| !cancel.is_cancelled())
}

/// The answers to one command, up to the final one.
struct Answers<'a, T: Transport> {
    session: &'a mut Session<T>,
    cancel: CancellationToken,
    tag: RequestId,
    /// The server's reason for closing the connection, from `* BYE`.
    goodbye: Option<String>,
    /// The text of an untagged `NO` or `BAD`, which is only a warning: the
    /// final answer decides.
    warning: Option<String>,
    /// Set if the server processed only some of the messages, though it
    /// answers `OK`.
    limit: Option<MessageLimit>,
}

/// The MESSAGELIMIT response code (RFC 9738).
struct MessageLimit {
    /// The server got down to this UID. It may leave this out.
    lowest_uid: Option<u32>,
}

impl MessageLimit {
    /// imap-proto doesn't know the code, so it is still in the text, as in
    /// `[MESSAGELIMIT 1000 23221] partial results`.
    fn find(outcome: &Outcome<'_>) -> Option<Self> {
        let (code, _) = outcome.information.as_deref()?.strip_prefix('[')?.split_once(']')?;
        let mut words = code.split_ascii_whitespace();
        if !words.next()?.eq_ignore_ascii_case("MESSAGELIMIT") {
            return None;
        }
        let lowest_uid = words.nth(1).and_then(|uid| uid.parse().ok()).filter(|uid| *uid > 0);
        Some(Self { lowest_uid })
    }
}

/// The server's text in an answer.
pub(crate) fn reason_given<'a>(outcome: &'a Outcome<'_>) -> &'a str {
    outcome.information.as_deref().unwrap_or("no reason given")
}

impl<'a, T: Transport> Answers<'a, T> {
    async fn request(session: &'a mut Session<T>, cancel: &CancellationToken, command: &str) -> Result<Self, CommandError> {
        let sent = unless_cancelled(cancel, session.run_command(command)).await;
        let tag = sent.ok_or(CommandError::Cancelled)??;
        Ok(Self {
            session,
            cancel: cancel.clone(),
            tag,
            goodbye: None,
            warning: None,
            limit: None,
        })
    }

    /// The next answer that `pick` wants, or `None` once the server has
    /// answered `OK`. Other untagged answers are skipped, since a server may
    /// send news such as `EXISTS` at any time.
    ///
    /// `OK` doesn't always mean complete: check `limit` afterwards.
    ///
    /// Every checked command reads its answers here. Once cancelled, it returns
    /// no more of them, even if they have already arrived.
    async fn next<R>(&mut self, pick: fn(&Response<'_>) -> Option<R>) -> Result<Option<R>, CommandError> {
        loop {
            // imap-proto panics on some answers, such as `INTERNALDATE NIL`.
            // async-imap has lost what it had read by then, so the session must
            // not be used again. The panic's text could contain mail.
            let read = AssertUnwindSafe(self.session.read_response()).catch_unwind();
            let answer = match unless_cancelled(&self.cancel, read).await.ok_or(CommandError::Cancelled)? {
                Ok(Ok(Some(answer))) => answer,
                Ok(Ok(None)) => return Err(self.closed(CommandError::Disconnected("the connection closed".into()))),
                Ok(Err(e)) => return Err(self.closed(CommandError::from_io(&e))),
                Err(_) => return Err(self.closed(CommandError::unreadable())),
            };
            let limit = match answer.parsed() {
                Response::Done { outcome, .. } | Response::Data { outcome, .. } => MessageLimit::find(outcome),
                _ => None,
            };
            let limited = limit.is_some();
            self.limit = limit.or(self.limit.take());
            match answer.parsed() {
                Response::Done { tag, status, outcome } if *tag == self.tag => {
                    return match status {
                        Status::Ok => Ok(None),
                        _ => Err(CommandError::Refused(reason_given(outcome).to_string())),
                    };
                }
                Response::Data { status: Status::Bye, outcome } => {
                    self.goodbye = outcome.information.as_deref().map(str::to_string);
                }
                Response::Data {
                    status: Status::No | Status::Bad,
                    outcome,
                } if !limited => {
                    let text = reason_given(outcome);
                    tracing::warn!(text, "IMAP server warning");
                    self.warning = Some(text.to_string());
                }
                other => {
                    if let Some(picked) = pick(other) {
                        return Ok(Some(picked));
                    }
                }
            }
        }
    }

    fn closed(&mut self, error: CommandError) -> CommandError {
        self.goodbye.take().map_or(error, CommandError::HungUp)
    }
}

/// What `SELECT` says about a folder.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SelectedFolder {
    pub uidvalidity: Option<u32>,
    pub uidnext: Option<u32>,
}

pub(crate) async fn select<T: Transport>(session: &mut Session<T>, cancel: &CancellationToken, path: &str) -> Result<SelectedFolder, CommandError> {
    let command = format!("SELECT {}", quote(path)?);
    let mut answers = Answers::request(session, cancel, &command).await?;
    let mut selected = SelectedFolder::default();
    while let Some(found) = answers
        .next(|answer| match answer {
            Response::Data { status: Status::Ok, outcome } => match outcome.code {
                Some(ResponseCode::UidValidity(n)) => Some(SelectedFolder {
                    uidvalidity: Some(n),
                    uidnext: None,
                }),
                Some(ResponseCode::UidNext(n)) => Some(SelectedFolder {
                    uidvalidity: None,
                    uidnext: Some(n),
                }),
                _ => None,
            },
            _ => None,
        })
        .await?
    {
        selected.uidvalidity = found.uidvalidity.or(selected.uidvalidity);
        selected.uidnext = found.uidnext.or(selected.uidnext);
    }
    Ok(selected)
}

/// Quotes a folder name.
///
/// imap-proto returns quoted names from LIST without removing their escapes,
/// and they are stored like that. Escaping them again would name a folder that
/// doesn't exist, so a name that is already valid inside quotes is sent as it
/// is. Others came from a literal, which has no escapes.
fn quote(name: &str) -> Result<String, CommandError> {
    if name.contains(['\r', '\n']) {
        return Err(CommandError::Failed("the folder name contains a line break".into()));
    }
    if is_escaped(name) {
        return Ok(format!("\"{name}\""));
    }
    Ok(format!("\"{}\"", name.replace('\\', "\\\\").replace('"', "\\\"")))
}

/// Whether every `"` and `\` in `name` is escaped with a `\`.
fn is_escaped(name: &str) -> bool {
    let mut chars = name.chars();
    while let Some(c) = chars.next() {
        if c == '"' || (c == '\\' && !matches!(chars.next(), Some('"' | '\\'))) {
            return false;
        }
    }
    true
}

/// Every folder on the server. Never an empty or cut-off list.
pub(crate) async fn list<T: Transport>(session: &mut Session<T>, cancel: &CancellationToken) -> Result<Vec<MailboxListData<'static>>, CommandError> {
    let mut answers = Answers::request(session, cancel, "LIST \"\" *").await?;
    let mut names = Vec::new();
    while let Some(name) = answers
        .next(|answer| match answer {
            Response::MailboxData(MailboxDatum::List(name)) => Some(name.clone().into_owned()),
            _ => None,
        })
        .await?
    {
        names.push(name);
    }
    if answers.limit.is_some() {
        return Err(CommandError::Failed("the server listed only some folders".into()));
    }
    // INBOX always exists, so there is something wrong with an empty list.
    if names.is_empty() {
        return Err(CommandError::Failed("the server listed no folders".into()));
    }
    Ok(names)
}

/// Says goodbye, for at most `limit`. By then the work is done, so a failure is
/// only worth logging.
pub(crate) async fn log_out<T: Transport>(session: &mut Session<T>, limit: Duration) -> Result<(), CommandError> {
    match timeout(limit, session.logout()).await {
        Ok(answer) => Ok(answer?),
        Err(_) => Err(CommandError::Disconnected(format!("no answer within {}", in_seconds(limit)))),
    }
}

/// What a search found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Found {
    pub uids: BTreeSet<u32>,
    /// Why UIDs that aren't in `uids` may exist all the same, if there is a
    /// reason to think so.
    pub doubt: Option<String>,
}

/// The answer to one `UID SEARCH`.
struct SearchAnswer {
    /// Only UIDs in the range asked for.
    uids: BTreeSet<u32>,
    /// Whether there was a SEARCH line, which may be empty.
    has_result: bool,
    limit: Option<MessageLimit>,
    warning: Option<String>,
}

async fn search_once<T: Transport>(session: &mut Session<T>, cancel: &CancellationToken, first: u32, last: Option<u32>) -> Result<SearchAnswer, CommandError> {
    let range_end = last.map_or_else(|| "*".to_string(), |last| last.to_string());
    let mut answers = Answers::request(session, cancel, &format!("UID SEARCH UID {first}:{range_end}")).await?;
    let mut uids = BTreeSet::new();
    let mut has_result = false;
    while let Some(found) = answers
        .next(|answer| match answer {
            Response::MailboxData(MailboxDatum::Search(uids)) => Some(uids.clone()),
            _ => None,
        })
        .await?
    {
        has_result = true;
        uids.extend(found);
    }
    // `401:*` also returns the last message when its UID is below 401.
    uids.retain(|uid| *uid >= first && last.is_none_or(|last| *uid <= last));
    Ok(SearchAnswer {
        uids,
        has_result,
        limit: answers.limit,
        warning: answers.warning,
    })
}

/// Some of the UIDs that exist from `first` to `last`: those the server lists
/// in one answer. One that is missing may exist all the same.
pub(crate) async fn uid_search_some<T: Transport>(
    session: &mut Session<T>,
    cancel: &CancellationToken,
    first: u32,
    last: u32,
) -> Result<BTreeSet<u32>, CommandError> {
    Ok(search_once(session, cancel, first, Some(last)).await?.uids)
}

/// The UIDs that exist in the selected folder from `first` to `last`, or to
/// the end without `last`. If the server stops early, the search is repeated
/// for the rest.
pub(crate) async fn uid_search<T: Transport>(
    session: &mut Session<T>,
    cancel: &CancellationToken,
    first: u32,
    last: Option<u32>,
) -> Result<Found, CommandError> {
    const NO_RESULT: &str = "the server sent no search result";

    let mut uids = BTreeSet::new();
    let mut doubt = None;
    let mut continued = false;
    let mut end = last;
    loop {
        let answer = search_once(session, cancel, first, end).await?;
        doubt = doubt.or(answer.warning.map(|text| format!("the server warned: {text}")));

        if !answer.has_result {
            // RFC 3501 requires a SEARCH line, but some servers leave it out
            // when nothing matches. If the server stopped early, though, the
            // line is needed to know that no message was passed over.
            if continued || answer.limit.is_some() {
                return Err(CommandError::Failed(NO_RESULT.into()));
            }
            doubt.get_or_insert_with(|| NO_RESULT.into());
        }

        let lowest_listed = answer.uids.first().copied();
        uids.extend(answer.uids);

        // The server works from the highest UID down (RFC 9738, 3.1), so what
        // is left is below the lowest one it got to. If it claims to have got
        // lower than what it listed, don't believe it: the messages in between
        // would be passed over. So if it listed nothing, nothing is known.
        let Some(limit) = answer.limit else { break };
        match limit.lowest_uid.zip(lowest_listed).map(|(lowest, listed)| lowest.max(listed)) {
            Some(lowest) if lowest == first => break,
            Some(lowest) if lowest > first && end.is_none_or(|end| lowest <= end) => end = Some(lowest - 1),
            _ => return Err(CommandError::Failed("the server limited the search and can't continue it".into())),
        }
        continued = true;
    }
    Ok(Found { uids, doubt })
}

/// A message the server sent, with a non-empty body.
#[derive(Debug)]
pub(crate) struct FetchedMessage {
    pub uid: u32,
    /// Now, if the server didn't say or wasn't asked.
    pub internal_date: DateTime<Utc>,
    pub flags: MessageFlags,
    pub body: Bytes,
}

/// Whether to ask for the date on which the server received a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServerDate {
    Ask,
    /// For a message that may be unreadable only because of it.
    LeaveOut,
}

/// Messages arriving from [`uid_fetch`]. Read to the end: only then is it known
/// whether the server refused, and only then can the connection be used again.
pub(crate) struct FetchedMessages<'a, T: Transport>(Answers<'a, T>);

/// Asks for the messages from `first` to `last`. The server leaves out UIDs
/// that don't exist, and may leave out others, so check what arrives.
pub(crate) async fn uid_fetch<'a, T: Transport>(
    session: &'a mut Session<T>,
    cancel: &CancellationToken,
    first: u32,
    last: u32,
    date: ServerDate,
) -> Result<FetchedMessages<'a, T>, CommandError> {
    let range = if first == last { first.to_string() } else { format!("{first}:{last}") };
    // BODY.PEEK[] (not BODY[]) so fetching the message does NOT implicitly set
    // the \Seen flag server-side (RFC 3501 §6.4.5). Archiving must never mark
    // the origin mail as read.
    let date = match date {
        ServerDate::Ask => " INTERNALDATE",
        ServerDate::LeaveOut => "",
    };
    let command = format!("UID FETCH {range} (UID FLAGS{date} BODY.PEEK[])");
    Answers::request(session, cancel, &command).await.map(FetchedMessages)
}

impl<T: Transport> FetchedMessages<'_, T> {
    pub(crate) async fn next(&mut self) -> Result<Option<FetchedMessage>, CommandError> {
        self.0
            .next(|answer| match answer {
                Response::Fetch(_, attributes) => fetched_message(attributes),
                _ => None,
            })
            .await
    }
}

/// `None` if there is no UID or no body, as in a flag update or for a message
/// the server couldn't read.
fn fetched_message(attributes: &[AttributeValue<'_>]) -> Option<FetchedMessage> {
    const DATE_FORMAT: &str = "%d-%b-%Y %H:%M:%S %z";

    let mut uid = None;
    let mut body = None;
    let mut internal_date = None;
    let mut flags = MessageFlags::default();
    for attribute in attributes {
        match attribute {
            AttributeValue::Uid(n) => uid = Some(*n),
            AttributeValue::BodySection {
                section: None,
                data: Some(data),
                ..
            } if !data.is_empty() => body = Some(data),
            AttributeValue::InternalDate(date) => internal_date = DateTime::parse_from_str(date, DATE_FORMAT).ok(),
            AttributeValue::Flags(raw) => flags = map_flags(raw.iter().map(|flag| Flag::from(flag.as_ref()))),
            _ => {}
        }
    }
    Some(FetchedMessage {
        uid: uid?,
        internal_date: internal_date.map_or_else(Utc::now, |date| date.with_timezone(&Utc)),
        flags,
        body: Bytes::copy_from_slice(body?),
    })
}

/// Map async-imap FLAGS to our `MessageFlags`. `\Recent` and friends map to the
/// matching boolean; non-standard keywords land in `custom`. `MayCreate` (`\*`)
/// is mailbox-level metadata, not a per-message flag, so it is ignored.
fn map_flags<'a>(flags: impl Iterator<Item = Flag<'a>>) -> MessageFlags {
    let mut f = MessageFlags::default();
    for flag in flags {
        match flag {
            Flag::Seen => f.seen = true,
            Flag::Answered => f.answered = true,
            Flag::Flagged => f.flagged = true,
            Flag::Draft => f.draft = true,
            Flag::Deleted => f.deleted = true,
            Flag::Recent => f.recent = true,
            Flag::Custom(s) => f.custom.push(s.to_string()),
            // `\*` (MayCreate) is mailbox metadata, not a per-message flag.
            Flag::MayCreate => {}
        }
    }
    f
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;
    use crate::test_server::{CRASHES_PARSER, Logs, Reply, TestServer, TestSession, deaf_server, in_paused_time, in_time, message};

    // The commands as these tests use them: nothing is cancelled, except where
    // a test says so.

    async fn select<T: Transport>(session: &mut Session<T>, path: &str) -> Result<SelectedFolder, CommandError> {
        super::select(session, &CancellationToken::new(), path).await
    }

    async fn list<T: Transport>(session: &mut Session<T>) -> Result<Vec<MailboxListData<'static>>, CommandError> {
        super::list(session, &CancellationToken::new()).await
    }

    async fn uid_search<T: Transport>(session: &mut Session<T>, first: u32, last: Option<u32>) -> Result<Found, CommandError> {
        super::uid_search(session, &CancellationToken::new(), first, last).await
    }

    async fn uid_fetch<T: Transport>(session: &mut Session<T>, first: u32, last: u32) -> Result<FetchedMessages<'_, T>, CommandError> {
        super::uid_fetch(session, &CancellationToken::new(), first, last, ServerDate::Ask).await
    }

    /// A session with a folder of 3 messages selected, on a server that gives
    /// `untagged` and `end` as its answer to everything after that.
    async fn answering(untagged: &'static str, end: Option<&'static str>) -> TestSession {
        let server = TestServer::new([("Archive", 1..=3)]);
        let mut session = server.connect().await.unwrap();
        select(&mut session, "Archive").await.unwrap();
        server.script(move |_, _| {
            Some(match end {
                Some(end) => Reply::tagged(untagged, end),
                None => Reply::close(untagged),
            })
        });
        session
    }

    async fn fetch_all<T: Transport>(session: &mut Session<T>) -> Result<Vec<u32>, CommandError> {
        let mut messages = uid_fetch(session, 1, 3).await?;
        let mut uids = vec![];
        while let Some(message) = messages.next().await? {
            uids.push(message.uid);
        }
        Ok(uids)
    }

    #[tokio::test]
    async fn refusals_carry_the_servers_text() {
        in_time(async {
            for (end, text) in [
                ("NO [UNAVAILABLE] try later", "[UNAVAILABLE] try later"),
                ("BAD Request is throttled", "Request is throttled"),
                ("NO", "no reason given"),
            ] {
                let refused = CommandError::Refused(text.into());
                let mut session = answering("", Some(end)).await;
                assert_eq!(uid_search(&mut session, 1, Some(3)).await.unwrap_err(), refused);
                assert_eq!(fetch_all(&mut session).await.unwrap_err(), refused);
                assert_eq!(list(&mut session).await.unwrap_err(), refused);
                assert_eq!(select(&mut session, "Archive").await.unwrap_err(), refused);
            }
        })
        .await;
    }

    #[tokio::test]
    async fn a_closed_connection_is_an_error() {
        in_time(async {
            for (untagged, text) in [
                ("", "the connection closed"),
                ("* BYE\r\n", "the connection closed"),
                ("* BYE FETCH failed\r\n", "FETCH failed"),
                ("* 1 FETCH (UID 1 BODY[] {500}\r\nabc", "the connection closed: bytes remaining in stream"),
            ] {
                let closed = if untagged.starts_with("* BYE FETCH") {
                    CommandError::HungUp(text.into())
                } else {
                    CommandError::Disconnected(text.into())
                };
                assert_eq!(uid_search(&mut answering(untagged, None).await, 1, Some(3)).await.unwrap_err(), closed);
                assert_eq!(fetch_all(&mut answering(untagged, None).await).await.unwrap_err(), closed);
                assert_eq!(list(&mut answering(untagged, None).await).await.unwrap_err(), closed);
                assert_eq!(select(&mut answering(untagged, None).await, "Archive").await.unwrap_err(), closed);
            }
        })
        .await;
    }

    #[tokio::test]
    async fn an_unreadable_answer_is_an_error_without_its_contents() {
        in_time(async {
            let mut session = answering("* 1 FETCH (secret\r\n", Some("OK")).await;
            let error = fetch_all(&mut session).await.unwrap_err();
            assert_eq!(error, CommandError::Disconnected("the server sent an answer that couldn't be read".into()));
        })
        .await;
    }

    /// It may come as news in the answer to any command. The panic's text could
    /// contain mail.
    #[tokio::test]
    async fn an_answer_that_crashes_the_parser_is_unreadable() {
        in_time(async {
            let (logs, _guard) = Logs::capture();
            for (goodbye, error) in [
                ("", CommandError::Disconnected("the server sent an answer that couldn't be read".into())),
                ("* BYE FETCH failed\r\n", CommandError::HungUp("FETCH failed".into())),
            ] {
                let session = async || {
                    let server = TestServer::new([("Archive", 1..=3)]);
                    let mut session = server.connect().await.unwrap();
                    select(&mut session, "Archive").await.unwrap();
                    server.script(move |_, _| Some(Reply::tagged(format!("{goodbye}{CRASHES_PARSER}"), "OK")));
                    session
                };
                assert_eq!(uid_search(&mut session().await, 1, Some(3)).await.unwrap_err(), error);
                assert_eq!(fetch_all(&mut session().await).await.unwrap_err(), error);
                assert_eq!(list(&mut session().await).await.unwrap_err(), error);
                assert_eq!(select(&mut session().await, "Archive").await.unwrap_err(), error);
            }
            assert_eq!(logs.with(""), [] as [String; 0]);
        })
        .await;
    }

    /// Only the parser's panics are the server's doing.
    #[tokio::test]
    async fn a_crash_in_our_own_code_is_not_an_unreadable_answer() {
        in_time(async {
            let mut session = answering("* 9 EXISTS\r\n", Some("OK")).await;
            let mut answers = Answers::request(&mut session, &CancellationToken::new(), "NOOP").await.unwrap();

            let next = answers.next(|_| -> Option<()> { panic!("simulated") });

            AssertUnwindSafe(next).catch_unwind().await.unwrap_err();
        })
        .await;
    }

    /// By the time the client goes on, the answer is there too.
    #[tokio::test]
    async fn cancelling_wins_over_a_crash_of_the_parser_at_the_same_moment() {
        in_time(async {
            let server = TestServer::new([("Archive", 1..=3)]);
            let mut session = server.connect().await.unwrap();
            let cancel = CancellationToken::new();
            let asked = cancel.clone();
            server.script(move |_, _| {
                asked.cancel();
                Some(Reply::tagged(CRASHES_PARSER, "OK"))
            });

            let error = super::select(&mut session, &cancel, "Archive").await.unwrap_err();

            assert_eq!(error, CommandError::Cancelled);
            assert_eq!(server.take_commands(), ["SELECT \"Archive\""]);
        })
        .await;
    }

    /// Also when the answers have arrived already, or nothing is sent yet.
    #[tokio::test]
    async fn nothing_is_read_or_sent_once_cancelled() {
        in_time(async {
            let server = TestServer::new([("Archive", 1..=3)]);
            let mut session = server.connect().await.unwrap();
            select(&mut session, "Archive").await.unwrap();
            let cancel = CancellationToken::new();

            let mut messages = super::uid_fetch(&mut session, &cancel, 1, 3, ServerDate::Ask).await.unwrap();
            assert_eq!(messages.next().await.unwrap().unwrap().uid, 1);
            cancel.cancel();
            assert_eq!(messages.next().await.unwrap_err(), CommandError::Cancelled);

            server.take_commands();
            let fetched = super::uid_fetch(&mut session, &cancel, 1, 3, ServerDate::Ask).await;
            assert_eq!(fetched.err(), Some(CommandError::Cancelled));
            assert_eq!(super::select(&mut session, &cancel, "Archive").await.unwrap_err(), CommandError::Cancelled);
            tokio::task::yield_now().await;
            assert_eq!(server.take_commands(), [] as [String; 0]);
        })
        .await;
    }

    /// Such as one during the last moment before a stop.
    #[tokio::test(start_paused = true)]
    async fn cancelling_wins_over_silence_at_the_same_moment() {
        in_paused_time(async {
            // `None` if the server doesn't even take the command.
            for command in [Some("SELECT"), None] {
                let server = TestServer::new([("Archive", 1..=3)]);
                server.script(|_, _| Some(Reply::stall("")));
                let mut session = if command.is_some() {
                    server.connect().await.unwrap()
                } else {
                    deaf_server().await
                };
                let cancel = CancellationToken::new();
                let started = tokio::time::Instant::now();

                let error = tokio::select! {
                    biased;
                    () = async {
                        tokio::time::sleep(Duration::from_mins(1)).await;
                        cancel.cancel();
                        std::future::pending::<()>().await;
                    } => unreachable!(),
                    selected = super::select(&mut session, &cancel, "Archive") => selected.unwrap_err(),
                };

                assert_eq!(error, CommandError::Cancelled);
                assert_eq!(started.elapsed().as_secs(), 60);
            }
        })
        .await;
    }

    /// The connection must be left ready for the next command.
    #[tokio::test]
    async fn the_connection_works_after_a_refusal() {
        in_time(async {
            let server = TestServer::new([("Archive", 1..=3)]);
            let mut session = server.connect().await.unwrap();
            select(&mut session, "Archive").await.unwrap();
            let mut first = true;
            server.script(move |_, _| std::mem::take(&mut first).then(|| Reply::tagged(message(1), "NO refused")));

            assert_eq!(fetch_all(&mut session).await.unwrap_err(), CommandError::Refused("refused".into()));
            assert_eq!(fetch_all(&mut session).await.unwrap(), [1, 2, 3]);
        })
        .await;
    }

    #[tokio::test]
    async fn unrequested_answers_are_not_messages_or_results() {
        in_time(async {
            const NEWS: &str =
                "* 9 EXISTS\r\n* 2 EXPUNGE\r\n* 1 FETCH (UID 1 FLAGS (\\Seen))\r\n* 3 FETCH (FLAGS ())\r\n* NO disk nearly full\r\n* OK still here\r\n";
            let server = TestServer::new([("Archive", 1..=3)]);
            let mut session = server.connect().await.unwrap();
            select(&mut session, "Archive").await.unwrap();
            server.script(|_, command| {
                let answer = if command.is_fetch() { message(2) } else { "* SEARCH 2\r\n".into() };
                Some(Reply::tagged(format!("{NEWS}{answer}{NEWS}"), "OK"))
            });

            assert_eq!(fetch_all(&mut session).await.unwrap(), [2]);
            assert_eq!(
                uid_search(&mut session, 1, Some(3)).await.unwrap(),
                Found {
                    uids: BTreeSet::from([2]),
                    doubt: Some("the server warned: disk nearly full".into()),
                }
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_message_needs_a_body() {
        in_time(async {
            let empty = "* 1 FETCH (UID 1 BODY[] NIL)\r\n* 2 FETCH (UID 2 BODY[] \"\")\r\n* 3 FETCH (UID 3 BODY[] {0}\r\n)\r\n";
            assert_eq!(fetch_all(&mut answering(empty, Some("OK")).await).await.unwrap(), [] as [u32; 0]);
        })
        .await;
    }

    #[tokio::test]
    async fn a_fetched_message_has_its_date_flags_and_body() {
        in_time(async {
            let server = TestServer::new([("Archive", 7..=7)]);
            let mut session = server.connect().await.unwrap();
            select(&mut session, "Archive").await.unwrap();

            let message = uid_fetch(&mut session, 7, 7).await.unwrap().next().await.unwrap().unwrap();

            assert_eq!(message.uid, 7);
            assert_eq!(message.internal_date.to_rfc3339(), "2026-01-01T00:00:00+00:00");
            assert!(message.flags.seen);
            assert_eq!(message.body, "Subject: 7\r\n\r\nhi");
        })
        .await;
    }

    #[tokio::test]
    async fn an_open_ended_search_ignores_lower_uids() {
        in_time(async {
            let server = TestServer::new([("Archive", 1..=3)]);
            let mut session = server.connect().await.unwrap();
            select(&mut session, "Archive").await.unwrap();

            // The server answers `* SEARCH 3`.
            assert_eq!(
                uid_search(&mut session, 4, None).await.unwrap(),
                Found {
                    uids: BTreeSet::new(),
                    doubt: None
                }
            );
            assert_eq!(
                uid_search(&mut session, 2, None).await.unwrap(),
                Found {
                    uids: BTreeSet::from([2, 3]),
                    doubt: None
                }
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_search_without_a_result_line_is_in_doubt() {
        in_time(async {
            let mut session = answering("", Some("OK searched")).await;
            assert_eq!(
                uid_search(&mut session, 1, Some(3)).await.unwrap(),
                Found {
                    uids: BTreeSet::new(),
                    doubt: Some("the server sent no search result".into())
                }
            );
        })
        .await;
    }

    #[tokio::test]
    async fn a_limited_search_is_complete_only_at_the_first_uid() {
        in_time(async {
            let mut session = answering("* SEARCH 2 3\r\n", Some("OK [MESSAGELIMIT 2 2] partial")).await;
            let complete = Found {
                uids: BTreeSet::from([2, 3]),
                doubt: None,
            };
            assert_eq!(uid_search(&mut session, 2, Some(3)).await.unwrap(), complete);

            // UID 1 wasn't asked for, so this answer makes no sense.
            let mut session = answering("* SEARCH 3\r\n", Some("OK [MESSAGELIMIT 1 1] partial")).await;
            uid_search(&mut session, 2, Some(3)).await.unwrap_err();
        })
        .await;
    }

    #[tokio::test]
    async fn select_reads_the_uid_numbers_past_a_warning() {
        in_time(async {
            let untagged = "* NO disk nearly full\r\n* OK [UIDVALIDITY 5] valid\r\n* OK [UIDNEXT 9] next\r\n";
            let selected = select(&mut answering(untagged, Some("OK [READ-WRITE] done")).await, "Archive").await.unwrap();
            assert_eq!(
                selected,
                SelectedFolder {
                    uidvalidity: Some(5),
                    uidnext: Some(9)
                }
            );
        })
        .await;
    }

    #[test]
    fn folder_names_are_quoted() {
        assert_eq!(quote("Sent Mail").unwrap(), "\"Sent Mail\"");
        assert_eq!(quote("a\"b\\c").unwrap(), "\"a\\\"b\\\\c\"");
        quote("a\r\nb").unwrap_err();
        // As LIST gave them: already escaped.
        assert_eq!(quote(r#"a\"b"#).unwrap(), r#""a\"b""#);
        assert_eq!(quote(r"a\\b").unwrap(), r#""a\\b""#);
        // Not a valid quoted string, so it can't have been escaped.
        assert_eq!(quote(r"a\").unwrap(), r#""a\\""#);
        assert_eq!(quote(r#"a\\"b"#).unwrap(), r#""a\\\\\"b""#);
    }

    #[test]
    fn map_flags_sets_each_system_flag() {
        let flags = [Flag::Seen, Flag::Answered, Flag::Flagged, Flag::Draft, Flag::Deleted, Flag::Recent];
        let mapped = map_flags(flags.into_iter());
        assert!(mapped.seen);
        assert!(mapped.answered);
        assert!(mapped.flagged);
        assert!(mapped.draft);
        assert!(mapped.deleted);
        assert!(mapped.recent);
        assert_eq!(mapped.custom, [] as [std::string::String; 0]);
    }

    #[test]
    fn map_flags_empty_is_all_false() {
        let mapped = map_flags(std::iter::empty());
        assert!(!mapped.seen);
        assert!(!mapped.answered);
        assert!(!mapped.flagged);
        assert!(!mapped.draft);
        assert!(!mapped.deleted);
        assert!(!mapped.recent);
        assert_eq!(mapped.custom, [] as [std::string::String; 0]);
    }

    #[test]
    fn map_flags_collects_custom_keywords() {
        let flags = [Flag::Seen, Flag::Custom(Cow::Borrowed("$Important")), Flag::Custom(Cow::Borrowed("$Phishing"))];
        let mapped = map_flags(flags.into_iter());
        assert!(mapped.seen);
        assert_eq!(mapped.custom, vec!["$Important".to_string(), "$Phishing".to_string()]);
    }

    #[test]
    fn map_flags_ignores_may_create() {
        // `\*` (MayCreate) is mailbox metadata, not a per-message flag.
        let mapped = map_flags([Flag::MayCreate, Flag::Seen].into_iter());
        assert!(mapped.seen);
        assert_eq!(mapped.custom, [] as [std::string::String; 0]);
    }
}

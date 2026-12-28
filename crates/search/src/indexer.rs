//! The search indexer subsystem (tokio-graceful-shutdown).
//!
//! This is the **write side** of the search feature. It converges the Tantivy
//! index toward the database:
//!
//! - **Startup reconcile/rebuild.** When the on-disk schema version no longer
//!   matches [`crate::SCHEMA_VERSION`] (see [`needs_rebuild`]), every message
//!   row is reset to `indexed = false`, the whole index is cleared, and the
//!   version sidecar is rewritten. If that fails it is tried again, and no
//!   message is indexed until it works. Otherwise the rows still flagged
//!   `indexed = false` are simply the pending backlog.
//! - **Idempotent passes.** [`SearchSubsystem::index_pass`] walks all `indexed
//!   = false` messages once, in batches by ascending id. For each batch it
//!   decrypts the blobs on demand, extracts the text bodies, and writes one
//!   document per message. Each write is a `delete_term(message_id)`
//!   immediately followed by `add_document`, so re-indexing a message (e.g.
//!   after a crash between `commit` and `mark_indexed`) never leaves a
//!   duplicate. Only after the batch commits are the rows flagged indexed.
//! - **Unreadable messages are skipped, never flagged.** The error can't show
//!   whether one file is damaged or all of storage is missing or has the wrong
//!   key. So a message that can't be read stays `indexed = false`, and
//!   [`Skipped`] remembers it in memory and decides when to try it again. A
//!   restart tries all of them at once. Bytes that were read but aren't a
//!   message are flagged, because trying again can't help.
//! - **Other errors end the pass.** Database errors, index errors and errors
//!   where [`Error::is_transient`] is true aren't about one message. The next
//!   pass starts over with what is still pending.
//!
//! # Writer discipline
//!
//! There is exactly one [`tantivy::IndexWriter`] per index directory — the
//! shared one owned by [`SearchIndex`]. All writes go through
//! [`SearchIndex::write`], which is fully synchronous: no lock is held across
//! an `.await`, and a failed write leaves a working writer or none.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    iter,
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use mail_parser::{MessageParser, MessagePart, PartKind, PartRole};
use mk_core::{
    Error,
    message::{Message, MessageId},
    repository::{RepositoryService, read_only_transaction, transaction},
    storage::RawStorageService,
};
use tantivy::Term;
use tokio::time::Instant;
use tokio_graceful_shutdown::{IntoSubsystem, SubsystemHandle};

use crate::{
    SearchIndex,
    html_text::html_to_text,
    index::{needs_rebuild, write_version},
    schema::to_document,
};

/// Number of unindexed messages pulled and committed per batch. Bounds the
/// memory held (decrypted blobs + documents) between commits.
const BATCH: u32 = 128;

/// How often the subsystem looks for new messages. A crude poll; wiring the job
/// service's `wake_notify` to nudge the indexer immediately is a documented
/// follow-up, not needed for v1.
const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// The poll interval while more than [`MANY_SKIPPED`] messages are skipped.
/// Every pass lists them again, which would keep the database's only connection
/// busy.
const SLOW_POLL_INTERVAL: Duration = Duration::from_mins(1);
const MANY_SKIPPED: usize = 1000;

/// Delay before skipped messages are tried again. It doubles after each round
/// without success, up to the maximum.
const MIN_RETRY_DELAY: Duration = Duration::from_mins(1);
const MAX_RETRY_DELAY: Duration = Duration::from_hours(1);

/// Delay before a failed startup rebuild is tried again. The reset changes
/// every message row, so not as often as the polls.
const REBUILD_RETRY_DELAY: Duration = MIN_RETRY_DELAY;

/// How many failures of a round are logged as warnings.
const LOGGED_FAILURES: usize = 10;

/// The messages that couldn't be read, and when to try them again.
///
/// All of them are retried together. A round starts when the retry time comes,
/// and its first complete pass sets the next retry time. A message that fails
/// after that waits for the same time as the others.
#[derive(Debug, Default)]
struct Skipped {
    /// Not read again before the retry time.
    waiting: HashSet<MessageId>,
    /// Failed in an earlier round and not yet tried in this one. Only a pass
    /// that ends early leaves any here for the next pass.
    due: HashSet<MessageId>,
    /// The part of `waiting` that this pass has come across. The others were
    /// deleted or indexed.
    seen: HashSet<MessageId>,
    /// `None` until a pass of the current round is complete.
    retry_at: Option<Instant>,
    /// The delay that led to `retry_at`.
    delay: Duration,
    /// Whether a message from an earlier round was indexed in this one.
    recovered: bool,
    /// Whether a message from an earlier round failed in this one too.
    failed_again: bool,
    /// Failures in this round.
    failures: usize,
}

impl Skipped {
    /// Call before each pass. Starts a new round if the retry time has come.
    fn start_pass(&mut self, now: Instant) {
        self.seen.clear();
        if self.retry_at.is_some_and(|at| at <= now) {
            *self = Self {
                due: std::mem::take(&mut self.waiting),
                delay: self.delay,
                ..Self::default()
            };
        }
    }

    /// Whether to leave this message alone in this pass.
    fn is_waiting(&mut self, id: MessageId) -> bool {
        let waiting = self.waiting.contains(&id);
        if waiting {
            self.seen.insert(id);
        }
        waiting
    }

    /// Remember a message that couldn't be read.
    fn failed(&mut self, message: &Message, error: &Error) {
        self.failures += 1;
        if self.failures <= LOGGED_FAILURES {
            tracing::warn!(
                message_id = message.id,
                account_id = message.account_id,
                error = %error,
                "can't read message to index it; will try again later",
            );
        } else {
            tracing::debug!(
                message_id = message.id,
                account_id = message.account_id,
                error = %error,
                "can't read message to index it; will try again later",
            );
        }
        self.failed_again |= self.due.remove(&message.id);
        self.waiting.insert(message.id);
        self.seen.insert(message.id);
    }

    /// Note that these messages are now marked as indexed.
    fn indexed(&mut self, ids: &[MessageId]) {
        for id in ids {
            self.recovered |= self.due.remove(id);
        }
    }

    /// Call after a pass that went through all pending messages. Forgets those
    /// that are gone, and sets the retry time if the round has none yet.
    fn finish_pass(&mut self, now: Instant) {
        self.waiting = std::mem::take(&mut self.seen);
        self.due.clear();
        if self.waiting.is_empty() {
            *self = Self::default();
        } else if self.retry_at.is_none() {
            self.delay = if self.failed_again && !self.recovered {
                (self.delay * 2).min(MAX_RETRY_DELAY)
            } else {
                MIN_RETRY_DELAY
            };
            debug_assert!(self.delay >= MIN_RETRY_DELAY, "a delay of {:?} would retry in a tight loop", self.delay);
            self.retry_at = Some(now + self.delay);
            tracing::warn!(
                skipped = self.waiting.len(),
                retry_in_secs = self.delay.as_secs(),
                next_retry = %(Utc::now() + self.delay).format("%Y-%m-%dT%H:%M:%SZ"),
                "some messages can't be read and are missing from search until a retry succeeds",
            );
        }
    }

    /// When to start the next pass, given when the last one started.
    fn next_pass(&self, last: Instant) -> Instant {
        let interval = if self.waiting.len() > MANY_SKIPPED {
            SLOW_POLL_INTERVAL
        } else {
            POLL_INTERVAL
        };
        let poll = last + interval;
        self.retry_at.map_or(poll, |at| at.min(poll))
    }
}

/// Background indexer that keeps the Tantivy index in sync with the database.
pub struct SearchSubsystem {
    index: Arc<SearchIndex>,
    repository_service: Arc<RepositoryService>,
    raw_storage_service: Arc<dyn RawStorageService>,
}

impl std::fmt::Debug for SearchSubsystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchSubsystem").field("index", &self.index).finish_non_exhaustive()
    }
}

impl SearchSubsystem {
    /// Construct the subsystem over the shared index and core services.
    #[must_use]
    pub fn new(index: Arc<SearchIndex>, repository_service: Arc<RepositoryService>, raw_storage_service: Arc<dyn RawStorageService>) -> Self {
        Self {
            index,
            repository_service,
            raw_storage_service,
        }
    }

    /// Startup reconcile: rebuild the index from source when the on-disk schema
    /// version is missing or stale.
    ///
    /// On a version mismatch this resets every message row to `indexed =
    /// false`, clears every document, and rewrites the version sidecar —
    /// leaving the entire corpus queued for the drain. When the version already
    /// matches it is a no-op; the pending `indexed = false` rows are the only
    /// work.
    async fn reconcile_on_startup(&self) -> Result<(), Error> {
        if self.rebuild_needed() {
            self.rebuild(&mut false).await?;
        }
        Ok(())
    }

    /// Like [`reconcile_on_startup`](Self::reconcile_on_startup), but tries
    /// again after an error until it works.
    async fn keep_reconciling(&self) {
        if !self.rebuild_needed() {
            return;
        }
        let mut rows_reset = false;
        while let Err(e) = self.rebuild(&mut rows_reset).await {
            tracing::error!(error = %e, "search startup reconcile failed");
            tokio::time::sleep(REBUILD_RETRY_DELAY).await;
        }
    }

    fn rebuild_needed(&self) -> bool {
        let needed = needs_rebuild(self.index.dir());
        if needed {
            tracing::info!("search schema version changed; rebuilding index from source");
        }
        needed
    }

    /// Queue every message for indexing and empty the index. `rows_reset` keeps
    /// a retry from resetting the rows again. That is safe while no message is
    /// indexed between the tries.
    async fn rebuild(&self, rows_reset: &mut bool) -> Result<(), Error> {
        // Before the index is cleared, so that the old one can be searched
        // until this has worked.
        if !*rows_reset {
            let repo = self.repository_service.repository().clone();
            let msg_repo = self.repository_service.message_repository().clone();
            let reset = transaction(&*repo, |tx| Box::pin(async move { msg_repo.reset_all_indexed(tx).await })).await?;
            tracing::info!(rows = reset, "reset all messages to unindexed for rebuild");
            *rows_reset = true;
        }

        self.clear_index()?;

        // Last, so that a rebuild that was interrupted starts over at the next
        // start.
        write_version(self.index.dir()).map_err(|e| index_error(&e))
    }

    /// Go through all pending messages once, in batches by ascending id, and
    /// index those that can be read. Returns how many were marked as indexed.
    ///
    /// The pass ends at the first batch that isn't full, so mail that keeps
    /// arriving can't prolong it for ever. A message whose id was already
    /// passed waits for the next pass.
    async fn index_pass(&self, skipped: &mut Skipped) -> Result<usize, Error> {
        skipped.start_pass(Instant::now());
        let mut marked = 0;
        let mut after = 0;
        loop {
            let messages = self.list_unindexed(after).await?;
            marked += self.index_batch(&messages, skipped).await?;
            match messages.last() {
                Some(last) if messages.len() == BATCH as usize => after = last.id,
                _ => break,
            }
        }
        skipped.finish_pass(Instant::now());
        Ok(marked)
    }

    /// The next batch of pending messages with an id greater than `after`.
    async fn list_unindexed(&self, after: MessageId) -> Result<Vec<Message>, Error> {
        let repo = self.repository_service.repository().clone();
        let msg_repo = self.repository_service.message_repository().clone();
        read_only_transaction(&*repo, |tx| Box::pin(async move { msg_repo.list_unindexed(tx, after, BATCH).await })).await
    }

    /// Index one batch, passing over messages that can't be read. Returns how
    /// many were marked as indexed.
    async fn index_batch(&self, messages: &[Message], skipped: &mut Skipped) -> Result<usize, Error> {
        // ---- Fetch phase: decrypt + extract each body (async, no lock). ----
        let fields = *self.index.fields();
        let mut ids: Vec<MessageId> = Vec::with_capacity(messages.len());
        let mut docs: Vec<(MessageId, tantivy::TantivyDocument)> = Vec::with_capacity(messages.len());
        for msg in messages {
            if skipped.is_waiting(msg.id) {
                continue;
            }
            match self.raw_storage_service.get(msg.account_id, &msg.content_hash).await {
                Ok(raw) => {
                    if let Some(body) = extract_body(&raw) {
                        docs.push((msg.id, to_document(&fields, msg, &body)));
                    } else {
                        // The bytes are intact, so trying again can't help:
                        // mark the row without adding a document.
                        tracing::warn!(
                            message_id = msg.id,
                            account_id = msg.account_id,
                            "skipping unparseable message; marking indexed to avoid trying it again",
                        );
                    }
                    ids.push(msg.id);
                }
                // Nothing of this batch has been written or marked yet, so
                // ending the pass here leaves no partial state.
                Err(e) if e.is_transient() => return Err(e),
                Err(e) => skipped.failed(msg, &e),
            }
        }
        if ids.is_empty() {
            return Ok(0);
        }

        // ---- Write phase: delete-then-add per doc, one commit (sync). ----
        self.write_batch(docs)?;

        // ---- Mark phase: flip the watermark only after the commit succeeds.
        // ----
        let repo = self.repository_service.repository().clone();
        let msg_repo = self.repository_service.message_repository().clone();
        let marked = ids.clone();
        transaction(&*repo, |tx| Box::pin(async move { msg_repo.mark_indexed(tx, &marked).await })).await?;
        skipped.indexed(&ids);
        Ok(ids.len())
    }

    /// Run passes for ever. An error ends only its pass; the next one retries.
    async fn keep_indexing(&self) {
        let mut skipped = Skipped::default();
        loop {
            let started = Instant::now();
            if let Err(e) = self.index_pass(&mut skipped).await {
                tracing::warn!(error = %e, "search index pass failed; retrying at the next one");
            }
            tokio::time::sleep_until(skipped.next_pass(started)).await;
        }
    }

    /// Delete every document from the index.
    fn clear_index(&self) -> Result<(), Error> {
        self.index
            .write(|writer| writer.delete_all_documents().map(|_| ()))
            .map_err(|e| index_error(&e))
    }

    /// Write one batch of documents — `delete_term(message_id)` then
    /// `add_document` for each, in a single commit. The delete makes
    /// re-indexing idempotent: a message committed but not yet marked (e.g.
    /// after a crash) replaces its prior document instead of duplicating it.
    fn write_batch(&self, docs: Vec<(MessageId, tantivy::TantivyDocument)>) -> Result<(), Error> {
        let message_id_field = self.index.fields().message_id;
        self.index
            .write(|writer| {
                for (id, doc) in docs {
                    writer.delete_term(Term::from_field_u64(message_id_field, id));
                    writer.add_document(doc)?;
                }
                Ok(())
            })
            .map_err(|e| index_error(&e))
    }

    /// Run the startup reconcile, then index until no message is pending except
    /// those that can't be read, propagating any other error. Unlike the
    /// background [`run`](Self::run) loop this does not poll.
    /// Intended for tests and a future one-shot reindex command.
    pub async fn reindex_to_idle(&self) -> Result<(), Error> {
        self.reconcile_on_startup().await?;
        let mut skipped = Skipped::default();
        while self.index_pass(&mut skipped).await? > 0 {}
        Ok(())
    }
}

impl IntoSubsystem<Error> for SearchSubsystem {
    async fn run(self, subsys: &mut SubsystemHandle) -> Result<(), Error> {
        tracing::info!("SearchSubsystem starting...");

        tracing::info!("SearchSubsystem started");

        // Shutdown cancels the work wherever it waits, so even a first-boot
        // full rebuild or a long pass of failures stops promptly rather than
        // running past the graceful-shutdown timeout. Cancelling is safe: an
        // interrupted reconcile starts over at the next start, and the
        // delete-before-add write makes indexing a batch again idempotent.
        let work = async {
            self.keep_reconciling().await;
            self.keep_indexing().await;
        };
        tokio::select! {
            () = subsys.on_shutdown_requested() => {}
            () = work => {}
        }

        tracing::info!("SearchSubsystem stopped");
        Ok(())
    }
}

/// Extract the searchable text from raw `.eml` bytes: all text parts of the
/// body, and the HTML where there is no text version of it. So words that are
/// only in the HTML aren't found if there is a shorter text version.
///
/// Returns `Some(body)` when the message parses — the body is an empty string
/// when it parses but has no text part, which is a valid (searchable) document.
/// Returns `None` only when the bytes do not parse as a message at all, which
/// the caller marks as indexed without a document.
fn extract_body(raw: &[u8]) -> Option<String> {
    let msg = MessageParser::default().parse(raw)?;
    let mut body = String::new();
    let mut add = |part: &MessagePart<'_>| {
        let Some(text) = part.text() else { return false };
        let text = if is_html(part) { Cow::Owned(html_to_text(&text)) } else { text };
        let has_text = !text.trim().is_empty();
        if has_text {
            if !body.is_empty() {
                body.push('\n');
            }
            body.push_str(&text);
        }
        has_text
    };

    let mut only_html = Vec::new();
    // How many plain texts there are inside of each multipart.
    let mut texts_inside = HashMap::<_, usize>::new();
    for part in msg.root().parts().filter(MessagePart::is_text) {
        if part.in_text_body() {
            if add(&part) && !is_html(&part) {
                for multipart in multiparts_around(&part) {
                    *texts_inside.entry(multipart.id()).or_default() += 1;
                }
            }
        } else if part.in_html_body() {
            only_html.push(part);
        } else if part.role() == PartRole::Dropped || is_html_after_images(&part) {
            add(&part);
        }
    }
    let texts = |part: MessagePart<'_>| texts_inside.get(&part.id()).copied().unwrap_or_default();
    for part in only_html {
        let branches = iter::once(part).chain(multiparts_around(&part));
        let has_text_version = multiparts_around(&part)
            .zip(branches)
            .any(|(multipart, branch)| multipart.is_content_type("multipart", "alternative") && texts(multipart) > texts(branch));
        if !has_text_version {
            add(&part);
        }
    }
    Some(body)
}

fn is_html(part: &MessagePart<'_>) -> bool {
    matches!(part.kind(), PartKind::Html)
}

/// The multiparts that a part is in, from the inside out.
fn multiparts_around<'m>(part: &MessagePart<'m>) -> impl Iterator<Item = MessagePart<'m>> + use<'m> {
    iter::successors(part.parent(), MessagePart::parent)
}

/// Whether this is HTML that comes after its images in a `multipart/related`,
/// of which `mail-parser` takes only the first part for the body.
fn is_html_after_images(part: &MessagePart<'_>) -> bool {
    let is_attached = part.content_disposition().is_some_and(|disposition| disposition.is_attachment());
    let first = part
        .parent()
        .filter(|parent| parent.is_content_type("multipart", "related"))
        .and_then(|parent| parent.children().next());
    is_html(part) && !is_attached && first.is_some_and(|first| !first.is_text())
}

/// Map an index-management failure to a core error.
fn index_error(e: &crate::SearchIndexError) -> Error {
    Error::Infrastructure(format!("search index: {e}"))
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        fmt::Write as _,
        sync::{
            Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    // `Arc` comes in via `use super::*`.
    use async_trait::async_trait;
    // `Arc`, `Error`, `Message`, `RepositoryService`, `read_only_transaction`,
    // `transaction`, `RawStorageService`, `SearchIndex`, `write_version`, and
    // `to_document` all come in via `use super::*`.
    use mk_core::{
        RepositoryError,
        account::{AccountId, AccountToken, NewAccount},
        crypto::Ciphertext,
        folder::FolderId,
        imap::{ImapServerConfig, TlsMode},
        message::{MessageRepository, MessageToken, NewMessageRow},
        repository::{Transaction, testing::default_repository_service_builder},
        types::{ContentHash, EmailAddress},
        user::{NewUser, UserId},
    };
    use mk_database::create_repository_service;
    use sea_orm::Database;
    use tantivy::{collector::TopDocs, query::QueryParser};
    use tempfile::TempDir;
    use tokio::{sync::oneshot, task::JoinHandle};
    use tokio_graceful_shutdown::{SubsystemBuilder, Toplevel};
    use tracing::{
        Event, Metadata, Subscriber,
        field::{Field, Visit},
        span::{Attributes, Id, Record},
        subscriber::DefaultGuard,
    };

    use super::*;
    use crate::{create_search_service, test_support::WriteFailure};

    /// A hand-rolled in-memory `RawStorageService`: canned plaintext keyed by
    /// `(account_id, content-hash hex)`. `get` returns the stored bytes,
    /// `Error::BlobNotFound` when absent, or the error set with
    /// [`FakeRawStorage::fail`]. Only `get` is exercised meaningfully.
    #[derive(Default)]
    struct FakeRawStorage {
        blobs: Mutex<HashMap<(u64, String), Vec<u8>>>,
        errors: Mutex<HashMap<(u64, String), Error>>,
        /// While set, nothing can be found, as when the volume isn't mounted.
        offline: AtomicBool,
        /// How long each `get` takes.
        latency: Duration,
        /// When each blob was asked for.
        reads: Mutex<HashMap<(u64, String), Vec<Instant>>>,
    }

    impl FakeRawStorage {
        fn put(&self, account_id: u64, bytes: &[u8]) -> ContentHash {
            let hash = ContentHash::compute(bytes);
            self.blobs.lock().unwrap().insert((account_id, hash.as_hex()), bytes.to_vec());
            hash
        }

        /// Make `get` return `error` for this key until
        /// [`FakeRawStorage::repair`] is called.
        fn fail(&self, account_id: u64, hash: &ContentHash, error: Error) {
            self.errors.lock().unwrap().insert((account_id, hash.as_hex()), error);
        }

        fn repair(&self, account_id: u64, hash: &ContentHash) {
            self.errors.lock().unwrap().remove(&(account_id, hash.as_hex()));
        }
    }

    #[async_trait]
    impl RawStorageService for FakeRawStorage {
        async fn put_if_absent(&self, account_id: u64, plaintext: &[u8]) -> Result<ContentHash, Error> {
            Ok(self.put(account_id, plaintext))
        }

        async fn get(&self, account_id: u64, key: &ContentHash) -> Result<Vec<u8>, Error> {
            let blob = (account_id, key.as_hex());
            self.reads.lock().unwrap().entry(blob.clone()).or_default().push(Instant::now());
            if !self.latency.is_zero() {
                tokio::time::sleep(self.latency).await;
            }
            if let Some(error) = self.errors.lock().unwrap().get(&blob) {
                return Err(error.clone());
            }
            let found = if self.offline.load(Ordering::SeqCst) {
                None
            } else {
                self.blobs.lock().unwrap().get(&blob).cloned()
            };
            found.ok_or_else(|| Error::BlobNotFound {
                account_id,
                hash: key.as_hex(),
            })
        }

        async fn exists(&self, account_id: u64, key: &ContentHash) -> Result<bool, Error> {
            Ok(self.blobs.lock().unwrap().contains_key(&(account_id, key.as_hex())))
        }

        async fn delete_account(&self, _account_id: u64) -> Result<(), Error> {
            Ok(())
        }
    }

    /// A fixture bundling a real in-memory repo, a temp-dir Tantivy index, a
    /// fake raw store, and a wired-up [`SearchSubsystem`].
    struct Fixture {
        _dir: TempDir,
        index: Arc<SearchIndex>,
        repo: Arc<RepositoryService>,
        storage: Arc<FakeRawStorage>,
        subsystem: SearchSubsystem,
    }

    async fn fixture() -> Fixture {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        let repo = create_repository_service(db).await.unwrap();
        let dir = TempDir::new().unwrap();
        let index = Arc::new(SearchIndex::open_or_create(dir.path()).unwrap());
        let storage = Arc::new(FakeRawStorage::default());
        let subsystem = SearchSubsystem::new(Arc::clone(&index), Arc::clone(&repo), storage.clone() as Arc<dyn RawStorageService>);
        Fixture {
            _dir: dir,
            index,
            repo,
            storage,
            subsystem,
        }
    }

    async fn make_user(repo: &RepositoryService, username: &str, email: &str) -> u64 {
        let tx = repo.repository().begin().await.unwrap();
        let new_user = NewUser::new(username, "hash", email, std::collections::HashSet::new(), "Test", false).unwrap();
        let user = repo.user_repository().add_user(&*tx, new_user).await.unwrap();
        tx.commit().await.unwrap();
        user.id
    }

    async fn make_account(repo: &RepositoryService, user_id: u64, display_name: &str) -> u64 {
        let tx = repo.repository().begin().await.unwrap();
        let token = AccountToken::generate();
        let na = NewAccount {
            user_id,
            display_name: display_name.to_string(),
            email_address: EmailAddress::new(format!("user-{}@example.com", token.id())).unwrap(),
            server: ImapServerConfig {
                host: "imap.example.com".to_string(),
                port: 993,
                tls: TlsMode::Tls,
            },
            username: "user@example.com".to_string(),
            credentials: Ciphertext::from_raw(vec![0u8; 28]),
            token,
        };
        let acct = repo.account_repository().insert(&*tx, na).await.unwrap();
        tx.commit().await.unwrap();
        acct.id
    }

    /// A raw `.eml` with `subject` in the header and `body` as the plain-text
    /// body.
    fn eml(subject: &str, body: &str) -> Vec<u8> {
        format!(
            "Message-ID: <{subject}@example.com>\r\nFrom: Alice <alice@example.com>\r\nTo: bob@example.com\r\nSubject: {subject}\r\nDate: Tue, 1 Nov 2022 \
             10:00:00 +0000\r\n\r\n{body}\r\n"
        )
        .into_bytes()
    }

    /// Persist a message row whose `content_hash` matches `raw`, returning its
    /// id. The stored subject mirrors the header so index docs are
    /// searchable.
    async fn seed_message(repo: &RepositoryService, account_id: u64, subject: &str, raw: &[u8]) -> u64 {
        let tx = repo.repository().begin().await.unwrap();
        let row = NewMessageRow {
            token: MessageToken::generate(),
            account_id,
            rfc822_message_id: format!("<{subject}@example.com>"),
            content_hash: ContentHash::compute(raw),
            subject: Some(subject.to_string()),
            from_address: EmailAddress::new("alice@example.com").unwrap(),
            from_name: None,
            to_addresses: vec![],
            cc_addresses: vec![],
            bcc_addresses: vec![],
            reply_to_addresses: vec![],
            sent_date: None,
            in_reply_to: None,
            references: vec![],
            snippet: "snippet".to_string(),
            size_bytes: raw.len() as i64,
            has_attachments: false,
            attachment_count: 0,
        };
        let msg = repo.message_repository().create(&*tx, row).await.unwrap();
        tx.commit().await.unwrap();
        msg.id
    }

    /// Ids of every message still flagged `indexed = false`.
    async fn unindexed_ids(repo: &RepositoryService) -> Vec<u64> {
        let r = repo.repository().clone();
        let mr = repo.message_repository().clone();
        read_only_transaction(&*r, |tx| Box::pin(async move { mr.list_unindexed(tx, 0, 1000).await }))
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.id)
            .collect()
    }

    /// Add a raw document straight to the index and commit, bypassing the
    /// drain. Used to plant a doc that must survive (or be wiped by) a
    /// later operation.
    fn add_raw_doc(index: &SearchIndex, msg: &Message, body: &str) {
        index
            .write(|writer| writer.add_document(to_document(index.fields(), msg, body)).map(|_| ()))
            .unwrap();
    }

    /// Count of index documents whose `body`/`subject` matches `term`.
    fn count_body_hits(index: &SearchIndex, field: tantivy::schema::Field, term: &str) -> usize {
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let parser = QueryParser::for_index(index.index(), vec![field]);
        let query = parser.parse_query(term).unwrap();
        searcher.search(&query, &TopDocs::with_limit(1000).order_by_score()).unwrap().len()
    }

    impl SearchSubsystem {
        /// Index the first batch of pending messages.
        async fn drain_once(&self) -> Result<usize, Error> {
            let messages = self.list_unindexed(0).await?;
            self.index_batch(&messages, &mut Skipped::default()).await
        }
    }

    #[tokio::test]
    async fn drain_indexes_all_unindexed_messages() {
        let fx = fixture().await;
        let user = make_user(&fx.repo, "alice", "alice@example.com").await;
        let account = make_account(&fx.repo, user, "Primary").await;

        let raw1 = eml("alpha", "the running quarterly report");
        let raw2 = eml("beta", "monthly financials overview");
        fx.storage.put(account, &raw1);
        fx.storage.put(account, &raw2);
        let id1 = seed_message(&fx.repo, account, "alpha", &raw1).await;
        let id2 = seed_message(&fx.repo, account, "beta", &raw2).await;

        // Both are pending before the drain.
        let mut before = unindexed_ids(&fx.repo).await;
        before.sort_unstable();
        let mut expected = vec![id1, id2];
        expected.sort_unstable();
        assert_eq!(before, expected);

        let drained = fx.subsystem.drain_once().await.unwrap();
        assert_eq!(drained, 2, "both messages processed in one pass");

        // Rows are now flagged indexed and the docs are searchable by body.
        assert!(unindexed_ids(&fx.repo).await.is_empty(), "no rows remain unindexed");
        let fields = fx.index.fields();
        assert_eq!(count_body_hits(&fx.index, fields.body, "running"), 1);
        assert_eq!(count_body_hits(&fx.index, fields.body, "financials"), 1);
    }

    #[tokio::test]
    async fn reindexing_a_message_produces_no_duplicate() {
        let fx = fixture().await;
        let user = make_user(&fx.repo, "alice", "alice@example.com").await;
        let account = make_account(&fx.repo, user, "Primary").await;

        let raw = eml("gamma", "the running quarterly report");
        fx.storage.put(account, &raw);
        let id = seed_message(&fx.repo, account, "gamma", &raw).await;

        // First drain indexes it.
        assert_eq!(fx.subsystem.drain_once().await.unwrap(), 1);
        let fields = fx.index.fields();
        assert_eq!(count_body_hits(&fx.index, fields.body, "running"), 1);

        // Reset the row's flag and drain again — delete-before-add must replace
        // the doc rather than add a second one. (Only one row exists here.)
        let r = fx.repo.repository().clone();
        let mr = fx.repo.message_repository().clone();
        let reset = transaction(&*r, |tx| Box::pin(async move { mr.reset_all_indexed(tx).await })).await.unwrap();
        assert_eq!(reset, 1);
        assert_eq!(unindexed_ids(&fx.repo).await, vec![id]);

        assert_eq!(fx.subsystem.drain_once().await.unwrap(), 1);
        assert_eq!(
            count_body_hits(&fx.index, fields.body, "running"),
            1,
            "re-index must not duplicate the document"
        );
    }

    #[tokio::test]
    async fn unreadable_message_stays_pending_and_the_others_are_indexed() {
        for error in [
            Error::BlobNotFound {
                account_id: 1,
                hash: "missing".into(),
            },
            Error::DecryptionFailed,
            Error::Infrastructure("permission denied".into()),
        ] {
            let fx = fixture().await;
            let user = make_user(&fx.repo, "alice", "alice@example.com").await;
            let account = make_account(&fx.repo, user, "Primary").await;
            // More than two batches. The ids are random, so the bad message
            // can be in any of them.
            let good = 2 * usize::try_from(BATCH).unwrap() + 10;
            for i in 0..good {
                let subject = format!("msg{i}");
                let raw = eml(&subject, "widget");
                fx.storage.put(account, &raw);
                seed_message(&fx.repo, account, &subject, &raw).await;
            }
            let raw = eml("bad", "widget");
            let hash = fx.storage.put(account, &raw);
            let bad = seed_message(&fx.repo, account, "bad", &raw).await;
            fx.storage.fail(account, &hash, error.clone());

            fx.subsystem.reindex_to_idle().await.unwrap();

            assert_eq!(count_body_hits(&fx.index, fx.index.fields().body, "widget"), good, "{error}");
            assert_eq!(unindexed_ids(&fx.repo).await, vec![bad], "{error}");

            // Once it can be read, a new indexer finds it at once.
            fx.storage.repair(account, &hash);
            fx.subsystem.reindex_to_idle().await.unwrap();
            assert_eq!(count_body_hits(&fx.index, fx.index.fields().body, "widget"), good + 1, "{error}");
            assert_eq!(unindexed_ids(&fx.repo).await, [] as [u64; 0], "{error}");
        }
    }

    #[tokio::test]
    async fn startup_rebuild_clears_index_and_requeues_all_rows() {
        let fx = fixture().await;
        let user = make_user(&fx.repo, "alice", "alice@example.com").await;
        let account = make_account(&fx.repo, user, "Primary").await;

        // Seed two messages and index them so the index and DB agree, then mark
        // them indexed to simulate a fully-drained prior run.
        let raw1 = eml("epsilon", "the running quarterly report");
        let raw2 = eml("zeta", "monthly financials overview");
        fx.storage.put(account, &raw1);
        fx.storage.put(account, &raw2);
        let id1 = seed_message(&fx.repo, account, "epsilon", &raw1).await;
        let id2 = seed_message(&fx.repo, account, "zeta", &raw2).await;
        assert_eq!(fx.subsystem.drain_once().await.unwrap(), 2);
        assert_eq!(unindexed_ids(&fx.repo).await, [] as [u64; 0]);

        // Put a stale doc directly in the index that no longer has a DB row, to
        // prove the rebuild wipes the whole index, not just known rows.
        let ghost = Message {
            id: 999_999,
            version: 1,
            token: MessageToken::new(999_999),
            account_id: account,
            rfc822_message_id: "<ghost@example.com>".to_string(),
            content_hash: ContentHash::compute(b"ghost"),
            subject: Some("ghost".to_string()),
            from_address: EmailAddress::new("alice@example.com").unwrap(),
            from_name: None,
            to_addresses: vec![],
            cc_addresses: vec![],
            bcc_addresses: vec![],
            reply_to_addresses: vec![],
            sent_date: None,
            in_reply_to: None,
            references: vec![],
            snippet: "ghost".to_string(),
            size_bytes: 1,
            has_attachments: false,
            attachment_count: 0,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        };
        add_raw_doc(&fx.index, &ghost, "haunting the index");

        // Force a version mismatch by writing a stale sidecar version.
        std::fs::write(fx.index.dir().join("schema_version"), (crate::SCHEMA_VERSION + 1).to_string()).unwrap();
        assert!(needs_rebuild(fx.index.dir()));

        // Rebuild: index cleared, all rows re-queued, sidecar restored.
        fx.subsystem.reconcile_on_startup().await.unwrap();

        let fields = fx.index.fields();
        assert_eq!(count_body_hits(&fx.index, fields.body, "haunting"), 0, "ghost doc must be wiped");
        assert_eq!(count_body_hits(&fx.index, fields.body, "running"), 0, "real docs cleared pending re-drain");
        let mut requeued = unindexed_ids(&fx.repo).await;
        requeued.sort_unstable();
        let mut expected = vec![id1, id2];
        expected.sort_unstable();
        assert_eq!(requeued, expected, "every row reset to unindexed");
        assert_eq!(
            crate::index::read_version(fx.index.dir()),
            Some(crate::SCHEMA_VERSION),
            "sidecar now equals current version"
        );
        assert!(!needs_rebuild(fx.index.dir()));

        // Re-drain rebuilds the documents from source.
        assert_eq!(fx.subsystem.drain_once().await.unwrap(), 2);
        assert_eq!(count_body_hits(&fx.index, fields.body, "running"), 1);
        assert_eq!(count_body_hits(&fx.index, fields.body, "financials"), 1);
    }

    /// `write_version` alone makes `needs_rebuild` false, so reconcile is a
    /// no-op and leaves the existing index and flags untouched.
    #[tokio::test]
    async fn reconcile_is_noop_when_version_matches() {
        let fx = fixture().await;
        let user = make_user(&fx.repo, "alice", "alice@example.com").await;
        let account = make_account(&fx.repo, user, "Primary").await;

        let raw = eml("eta", "the running quarterly report");
        fx.storage.put(account, &raw);
        let id = seed_message(&fx.repo, account, "eta", &raw).await;
        assert_eq!(fx.subsystem.drain_once().await.unwrap(), 1);

        write_version(fx.index.dir()).unwrap();
        assert!(!needs_rebuild(fx.index.dir()));

        fx.subsystem.reconcile_on_startup().await.unwrap();

        // Row stays indexed (not re-queued) and the doc stays searchable.
        assert!(unindexed_ids(&fx.repo).await.is_empty(), "matching version must not re-queue rows");
        let fields = fx.index.fields();
        assert_eq!(count_body_hits(&fx.index, fields.body, "running"), 1);
        let _ = id;
    }

    #[tokio::test]
    async fn pass_covers_multiple_batches() {
        let fx = fixture().await;
        let user = make_user(&fx.repo, "alice", "alice@example.com").await;
        let account = make_account(&fx.repo, user, "Primary").await;

        // Seed more than one BATCH (128) so the pass needs at least two.
        let total = usize::try_from(BATCH).unwrap() + 2;
        for i in 0..total {
            let subject = format!("msg{i}");
            let raw = eml(&subject, &format!("widget report number {i}"));
            fx.storage.put(account, &raw);
            seed_message(&fx.repo, account, &subject, &raw).await;
        }
        assert_eq!(unindexed_ids(&fx.repo).await.len(), total, "all seeded rows start unindexed");

        // A single drain_once only clears one batch...
        assert_eq!(fx.subsystem.drain_once().await.unwrap(), usize::try_from(BATCH).unwrap());
        assert_eq!(unindexed_ids(&fx.repo).await.len(), total - usize::try_from(BATCH).unwrap());

        // ...but a pass goes on until nothing is left.
        assert_eq!(fx.subsystem.index_pass(&mut Skipped::default()).await.unwrap(), 2);
        assert!(unindexed_ids(&fx.repo).await.is_empty(), "every batch drained");
        let fields = fx.index.fields();
        assert_eq!(count_body_hits(&fx.index, fields.body, "widget"), total, "all {total} docs are searchable");
    }

    fn part(content_type: &str, content: &str) -> String {
        format!("Content-Type: {content_type}\n\n{content}")
    }

    fn multipart(subtype: &str, parts: &[String]) -> String {
        // Different for each multipart in the tests below.
        let boundary = format!("{subtype}{}", parts.concat().len());
        let parts = parts.join(&format!("\n--{boundary}\n"));
        format!("Content-Type: multipart/{subtype}; boundary={boundary}\n\n--{boundary}\n{parts}\n--{boundary}--\n")
    }

    fn body_of(message: &str) -> String {
        extract_body(format!("From: a@example.com\n{message}").as_bytes()).unwrap()
    }

    #[test]
    fn body_has_the_text_of_all_parts() {
        let text = |text: &str| part("text/plain", text);
        let html = |text: &str| part("text/html", &format!("<p>{text}</p><script>code</script>"));
        let image = || part("image/png", "png");
        let mixed = |parts: &[String]| multipart("mixed", parts);
        let alternative = |parts: &[String]| multipart("alternative", parts);
        let related = |parts: &[String]| multipart("related", parts);
        let attached = |part: String| part.replacen('\n', "\nContent-Disposition: attachment\n", 1);
        for (message, expected) in [
            (text("a"), "a"),
            (html("a"), "a"),
            (html("a</p><p>b &amp; c"), "a b & c"),
            (image(), ""),
            (mixed(&[text("a"), image(), text("b"), html("c"), text("d")]), "a b c d"),
            (mixed(&[image(), text("a")]), "a"),
            (mixed(&[text(" "), text("a")]), "a"),
            (mixed(&[text("a"), attached(text("b")), attached(html("c"))]), "a"),
            // The HTML only if there is no text.
            (alternative(&[text("a"), html("b")]), "a"),
            (alternative(&[text("a"), mixed(&[html("b"), image(), html("c")])]), "a"),
            (alternative(&[text(" "), html("a")]), "a"),
            (mixed(&[alternative(&[text(""), html("b")]), text("a")]), "a b"),
            (alternative(&[text("a"), image()]), "a"),
            // "b" is next to the text, not another version of it.
            (alternative(&[mixed(&[mixed(&[text("a")]), html("b")])]), "a b"),
            // `mail-parser` leaves these out of both lists.
            (alternative(&[text("a"), mixed(&[html("b"), text("c")])]), "a c"),
            (alternative(&[text("a"), mixed(&[text("b"), html("c")])]), "a b c"),
            // It takes only the first part of these.
            (mixed(&[related(&[image(), html("a")]), text("b")]), "a b"),
            (related(&[image(), attached(html("a"))]), ""),
            (related(&[html("a"), html("b")]), "a"),
        ] {
            let body = body_of(&message);
            assert_eq!(body.split_whitespace().collect::<Vec<_>>().join(" "), expected, "{message}");
        }
    }

    #[test]
    fn body_of_very_many_parts_is_complete() {
        for version in ["text/plain", "text/html"] {
            let parts: Vec<_> = (0..9_000).map(|i| part(version, &format!("word{i}"))).collect();
            let body = body_of(&multipart("mixed", &parts));
            assert_eq!(body.split_whitespace().count(), parts.len());
            assert!(body.trim_end().ends_with("word8999"));
        }
    }

    #[tokio::test]
    async fn last_part_and_text_after_an_image_are_searchable() {
        let fx = fixture().await;
        let user = make_user(&fx.repo, "alice", "alice@example.com").await;
        let account = make_account(&fx.repo, user, "Primary").await;
        let body = multipart(
            "mixed",
            &[
                part("image/png", "png"),
                part("text/plain", "walrus"),
                part("image/png", "png"),
                part("text/plain", "ostrich"),
            ],
        );
        let raw = format!("From: alice@example.com\n{body}").into_bytes();
        fx.storage.put(account, &raw);
        seed_message(&fx.repo, account, "photos", &raw).await;

        assert_eq!(fx.subsystem.drain_once().await.unwrap(), 1);
        assert_eq!((hits(&fx, "walrus"), hits(&fx, "ostrich")), (1, 1));
    }

    #[tokio::test]
    async fn html_only_message_body_is_searchable_without_script_text() {
        let fx = fixture().await;
        let user = make_user(&fx.repo, "alice", "alice@example.com").await;
        let account = make_account(&fx.repo, user, "Primary").await;

        // A text/html-only message: the visible text must be indexed; the
        // <script> content must not.
        let raw = b"Message-ID: <htmlonly@example.com>\r\nFrom: Alice <alice@example.com>\r\nTo: bob@example.com\r\nSubject: newsletter\r\nContent-Type: text/html; charset=utf-8\r\nDate: Tue, 1 Nov 2022 10:00:00 +0000\r\n\r\n<html><body><p>quarterlreport highlights</p><script>var trackerword = 42;</script></body></html>\r\n".to_vec();
        fx.storage.put(account, &raw);
        seed_message(&fx.repo, account, "newsletter", &raw).await;

        assert_eq!(fx.subsystem.drain_once().await.unwrap(), 1);
        let fields = fx.index.fields();
        assert_eq!(count_body_hits(&fx.index, fields.body, "quarterlreport"), 1, "html body text is searchable");
        assert_eq!(count_body_hits(&fx.index, fields.body, "trackerword"), 0, "script content is not indexed");
    }

    // ─── Failed index writes ──────────────────────────────────────────────

    const WRITE_FAILURES: [fn(&std::path::Path) -> WriteFailure; 2] = [WriteFailure::read_only, WriteFailure::gone];

    /// Adds `count` readable messages whose body is `word`.
    async fn add_messages(fx: &Fixture, account: u64, word: &str, count: usize) {
        for i in 0..count {
            let subject = format!("{word}{i}");
            let raw = eml(&subject, word);
            fx.storage.put(account, &raw);
            seed_message(&fx.repo, account, &subject, &raw).await;
        }
    }

    fn hits(fx: &Fixture, word: &str) -> usize {
        count_body_hits(&fx.index, fx.index.fields().body, word)
    }

    #[tokio::test]
    async fn failed_batch_is_indexed_once_writes_work_again() {
        for fail in WRITE_FAILURES {
            let fx = fixture().await;
            let user = make_user(&fx.repo, "alice", "alice@example.com").await;
            let account = make_account(&fx.repo, user, "Primary").await;
            write_version(fx.index.dir()).unwrap();
            add_messages(&fx, account, "early", 5).await;
            fx.subsystem.reindex_to_idle().await.unwrap();
            add_messages(&fx, account, "widget", 300).await;

            let mut skipped = Skipped::default();
            let failure = fail(fx.index.dir());
            for _ in 0..3 {
                fx.subsystem.index_pass(&mut skipped).await.unwrap_err();
                assert_eq!(unindexed_ids(&fx.repo).await.len(), 300, "nothing is marked");
            }
            drop(failure);

            assert_eq!(fx.subsystem.index_pass(&mut skipped).await.unwrap(), 300);
            assert_eq!(hits(&fx, "widget"), 300, "every marked message is searchable");
            assert_eq!(hits(&fx, "early"), 5);
            add_messages(&fx, account, "late", 1).await;
            fx.subsystem.index_pass(&mut skipped).await.unwrap();
            assert_eq!(hits(&fx, "late"), 1);
        }
    }

    #[tokio::test]
    async fn failed_clear_keeps_the_index_until_a_rebuild_succeeds() {
        for fail in WRITE_FAILURES {
            let fx = fixture().await;
            let user = make_user(&fx.repo, "alice", "alice@example.com").await;
            let account = make_account(&fx.repo, user, "Primary").await;
            let deleted = make_account(&fx.repo, user, "Deleted").await;
            add_messages(&fx, account, "widget", 5).await;
            fx.subsystem.reindex_to_idle().await.unwrap();
            std::fs::write(fx.index.dir().join("schema_version"), "0").unwrap();

            let failure = fail(fx.index.dir());
            fx.subsystem.reconcile_on_startup().await.unwrap_err();
            drop(failure);

            // Accounts can be deleted before the next try.
            let service = create_search_service(fx.index.clone(), fx.repo.clone());
            service.delete_account(deleted).await.unwrap();
            assert_eq!(hits(&fx, "widget"), 5, "the failed clear must not be committed with a later write");

            add_messages(&fx, account, "late", 5).await;
            assert!(needs_rebuild(fx.index.dir()));
            fx.subsystem.reindex_to_idle().await.unwrap();
            assert_eq!((hits(&fx, "widget"), hits(&fx, "late")), (5, 5));
            assert!(!needs_rebuild(fx.index.dir()));
        }
    }

    #[tokio::test]
    async fn failed_account_deletion_loses_no_later_message() {
        for fail in WRITE_FAILURES {
            for pass_fails_first in [false, true] {
                let fx = fixture().await;
                let user = make_user(&fx.repo, "alice", "alice@example.com").await;
                let account = make_account(&fx.repo, user, "Primary").await;
                let deleted = make_account(&fx.repo, user, "Deleted").await;
                write_version(fx.index.dir()).unwrap();
                add_messages(&fx, deleted, "obsolete", 5).await;
                fx.subsystem.reindex_to_idle().await.unwrap();
                add_messages(&fx, account, "widget", 100).await;
                let service = create_search_service(fx.index.clone(), fx.repo.clone());

                let failure = fail(fx.index.dir());
                if pass_fails_first {
                    fx.subsystem.index_pass(&mut Skipped::default()).await.unwrap_err();
                }
                service.delete_account(deleted).await.unwrap_err();
                drop(failure);

                assert_eq!(fx.subsystem.index_pass(&mut Skipped::default()).await.unwrap(), 100);
                assert_eq!(hits(&fx, "widget"), 100, "every marked message is searchable");
                assert_eq!(hits(&fx, "obsolete"), 5, "the caller was told that the deletion failed");
                service.delete_account(deleted).await.unwrap();
                assert_eq!((hits(&fx, "widget"), hits(&fx, "obsolete")), (100, 0));
            }
        }
    }

    // ─── The running subsystem, in paused time ────────────────────────────
    //
    // SQLite works on its own thread. Paused time doesn't wait for it and jumps
    // to the next timer, such as the connection pool's timeout, so the rows are
    // kept in memory here.

    const ACCOUNT: AccountId = 7;

    /// `MessageRepository` with the rows and their index flag in memory. Only
    /// what the indexer calls is implemented.
    #[derive(Default)]
    struct FakeMessages {
        rows: Mutex<BTreeMap<MessageId, (Message, bool)>>,
        list_fails: AtomicBool,
        mark_fails: AtomicBool,
        reset_fails: AtomicBool,
        /// While set, a reset doesn't end.
        reset_hangs: AtomicBool,
        /// How many resets succeeded.
        resets: AtomicUsize,
        /// When each pass started.
        passes: Mutex<Vec<Instant>>,
        /// While set, listing messages adds one with the next higher id.
        mail_keeps_arriving: AtomicBool,
    }

    fn database_error() -> Error {
        Error::RepositoryError(RepositoryError::Database("disk I/O error".into()))
    }

    #[async_trait]
    impl MessageRepository for FakeMessages {
        async fn list_unindexed(&self, _: &dyn Transaction, after: MessageId, limit: u32) -> Result<Vec<Message>, Error> {
            if after == 0 {
                self.passes.lock().unwrap().push(Instant::now());
            }
            if self.list_fails.load(Ordering::SeqCst) {
                return Err(database_error());
            }
            let mut rows = self.rows.lock().unwrap();
            let listed: Vec<_> = rows
                .range(after + 1..)
                .filter(|(_, (_, indexed))| !indexed)
                .take(limit as usize)
                .map(|(_, (message, _))| message.clone())
                .collect();
            // Stops at some point, so that a pass that doesn't end fails the
            // test instead of hanging it.
            if self.mail_keeps_arriving.load(Ordering::SeqCst) && rows.len() < 1000 {
                let id = rows.keys().last().unwrap() + 1;
                rows.insert(id, (message(id), false));
            }
            Ok(listed)
        }

        async fn mark_indexed(&self, _: &dyn Transaction, ids: &[MessageId]) -> Result<(), Error> {
            if self.mark_fails.load(Ordering::SeqCst) {
                return Err(database_error());
            }
            let mut rows = self.rows.lock().unwrap();
            for id in ids {
                rows.get_mut(id).unwrap().1 = true;
            }
            Ok(())
        }

        async fn reset_all_indexed(&self, _: &dyn Transaction) -> Result<u64, Error> {
            if self.reset_hangs.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            if self.reset_fails.load(Ordering::SeqCst) {
                return Err(database_error());
            }
            self.resets.fetch_add(1, Ordering::SeqCst);
            let mut rows = self.rows.lock().unwrap();
            rows.values_mut().for_each(|row| row.1 = false);
            Ok(rows.len() as u64)
        }

        async fn find_by_account_and_content_hash(&self, _: &dyn Transaction, _: AccountId, _: ContentHash) -> Result<Option<Message>, Error> {
            unimplemented!()
        }

        async fn create(&self, _: &dyn Transaction, _: NewMessageRow) -> Result<Message, Error> {
            unimplemented!()
        }

        async fn find_by_id_for_account(&self, _: &dyn Transaction, _: AccountId, _: MessageId) -> Result<Option<Message>, Error> {
            unimplemented!()
        }

        async fn list_for_account(&self, _: &dyn Transaction, _: AccountId, _: u32, _: u32) -> Result<Vec<Message>, Error> {
            unimplemented!()
        }

        async fn list_oldest_content_hashes(&self, _: &dyn Transaction, _: AccountId, _: u32) -> Result<Vec<ContentHash>, Error> {
            unimplemented!()
        }

        async fn list_by_ids_for_user(&self, _: &dyn Transaction, _: UserId, _: &[MessageId]) -> Result<Vec<Message>, Error> {
            unimplemented!()
        }

        async fn find_by_id_for_user(&self, _: &dyn Transaction, _: UserId, _: MessageId) -> Result<Option<Message>, Error> {
            unimplemented!()
        }

        async fn list_and_count_by_folders_for_user(
            &self,
            _: &dyn Transaction,
            _: UserId,
            _: &[Vec<FolderId>],
            _: &[FolderId],
            _: u32,
            _: u32,
        ) -> Result<(u64, Vec<Message>), Error> {
            unimplemented!()
        }
    }

    /// The stored bytes of message `id`, found by searching for `mail<id>`.
    fn raw(id: MessageId) -> Vec<u8> {
        eml(&format!("subject{id}"), &format!("mail{id}"))
    }

    fn message(id: MessageId) -> Message {
        Message {
            id,
            version: 1,
            token: MessageToken::new(id),
            account_id: ACCOUNT,
            rfc822_message_id: format!("<{id}@example.com>"),
            content_hash: ContentHash::compute(&raw(id)),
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
            has_attachments: false,
            attachment_count: 0,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    /// Runs the subsystem as the server does. Times are in seconds since the
    /// server was set up.
    struct Server {
        _dir: TempDir,
        index: Arc<SearchIndex>,
        messages: Arc<FakeMessages>,
        storage: Arc<FakeRawStorage>,
        set_up: Instant,
    }

    /// The subsystem while it runs.
    struct Running {
        stop: oneshot::Sender<()>,
        task: JoinHandle<()>,
    }

    impl Running {
        async fn stop(self) {
            self.stop.send(()).unwrap();
            self.task.await.unwrap();
        }
    }

    impl Server {
        fn new() -> Self {
            Self::with_storage(FakeRawStorage::default())
        }

        fn with_storage(storage: FakeRawStorage) -> Self {
            let dir = TempDir::new().unwrap();
            let index = Arc::new(SearchIndex::open_or_create(dir.path()).unwrap());
            write_version(index.dir()).unwrap();
            Self {
                _dir: dir,
                index,
                messages: Arc::default(),
                storage: Arc::new(storage),
                set_up: Instant::now(),
            }
        }

        fn start(&self) -> Running {
            let repos = default_repository_service_builder().message_repository(self.messages.clone()).build().unwrap();
            let subsystem = SearchSubsystem::new(self.index.clone(), Arc::new(repos), self.storage.clone());
            let (stop, stopped) = oneshot::channel::<()>();
            let task = tokio::spawn(async move {
                Toplevel::new(async move |s: &mut SubsystemHandle| {
                    s.start(SubsystemBuilder::new("Search", subsystem.into_subsystem()));
                    s.start(SubsystemBuilder::new("Stop", async move |s: &mut SubsystemHandle| {
                        let _ = stopped.await;
                        s.request_shutdown();
                        Ok::<(), Error>(())
                    }));
                })
                .handle_shutdown_requests(Duration::from_secs(5))
                .await
                .unwrap();
            });
            Running { stop, task }
        }

        async fn at(&self, seconds: u64) {
            // Half a second later, so that everything due then has happened.
            tokio::time::sleep_until(self.set_up + Duration::from_secs(seconds) + Duration::from_millis(500)).await;
        }

        /// Adds a message that can be read.
        fn add(&self, id: MessageId) {
            self.storage.put(ACCOUNT, &raw(id));
            self.messages.rows.lock().unwrap().insert(id, (message(id), false));
        }

        /// Adds a message whose file is damaged.
        fn add_bad(&self, id: MessageId) {
            self.add(id);
            self.fail(id, Error::DecryptionFailed);
        }

        fn fail(&self, id: MessageId, error: Error) {
            self.storage.fail(ACCOUNT, &message(id).content_hash, error);
        }

        fn repair(&self, id: MessageId) {
            self.storage.repair(ACCOUNT, &message(id).content_hash);
        }

        /// When message `id` was read.
        fn reads(&self, id: MessageId) -> Vec<u64> {
            let blob = (ACCOUNT, message(id).content_hash.as_hex());
            let reads = self.storage.reads.lock().unwrap();
            reads.get(&blob).into_iter().flatten().map(|at| self.seconds(*at)).collect()
        }

        fn passes(&self) -> Vec<u64> {
            self.messages.passes.lock().unwrap().iter().map(|at| self.seconds(*at)).collect()
        }

        fn seconds(&self, at: Instant) -> u64 {
            at.duration_since(self.set_up).as_secs()
        }

        /// The messages marked as indexed. Each must also be searchable.
        fn indexed(&self) -> Vec<MessageId> {
            let ids = self.marked();
            for id in &ids {
                assert!(self.searchable(*id), "message {id} is marked but can't be found");
            }
            ids
        }

        fn marked(&self) -> Vec<MessageId> {
            let rows = self.messages.rows.lock().unwrap();
            rows.iter().filter(|(_, (_, indexed))| *indexed).map(|(id, _)| *id).collect()
        }

        fn searchable(&self, id: MessageId) -> bool {
            count_body_hits(&self.index, self.index.fields().body, &format!("mail{id}")) == 1
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retry_delay_doubles_up_to_an_hour_and_a_restart_retries_at_once() {
        let server = Server::new();
        server.add_bad(1);
        let running = server.start();

        server.at(11_000).await;
        assert_eq!(server.reads(1), [0, 60, 180, 420, 900, 1860, 3780, 7380, 10_980]);

        running.stop().await;
        let running = server.start();
        server.at(11_065).await;
        assert_eq!(server.reads(1)[9..], [11_000, 11_060]);
        assert_eq!(server.marked(), [] as [u64; 0]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn retry_delay_starts_over_when_a_retry_indexes_something() {
        let server = Server::new();
        server.add_bad(1);
        server.add_bad(2);
        let running = server.start();

        server.at(200).await;
        server.repair(1);
        server.at(419).await;
        assert_eq!(server.indexed(), [] as [u64; 0], "not read before its retry time");
        server.at(420).await;
        assert_eq!(server.indexed(), [1]);
        server.at(700).await;
        assert_eq!(server.reads(2), [0, 60, 180, 420, 480, 600]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn retry_delay_starts_over_when_nothing_is_left_to_skip() {
        let server = Server::new();
        server.add_bad(1);
        let running = server.start();

        // Message 1 becomes readable.
        server.at(200).await;
        server.repair(1);
        server.at(500).await;
        assert_eq!(server.indexed(), [1]);
        server.add_bad(2);
        server.at(1000).await;
        assert_eq!(server.reads(2), [502, 562, 682, 922]);

        // Message 2's account is deleted. The next retry was due at 1402.
        server.messages.rows.lock().unwrap().remove(&2);
        server.at(1100).await;
        server.add_bad(3);
        server.at(1170).await;
        assert_eq!(server.reads(3), [1102, 1162]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn new_mail_is_indexed_at_once_and_leaves_the_retry_time_alone() {
        let server = Server::new();
        server.add_bad(10);
        let running = server.start();

        // Good mail, before and after the bad message.
        server.at(61).await;
        server.add(9);
        server.add(11);
        server.at(63).await;
        assert_eq!(server.indexed(), [9, 11]);

        // Another bad message is tried once and then waits for the others.
        server.at(191).await;
        server.add_bad(12);
        server.at(1000).await;
        assert_eq!(server.reads(10), [0, 60, 180, 420, 900]);
        assert_eq!(server.reads(12), [192, 420, 900]);
        assert_eq!(server.reads(9).len(), 1);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn new_mail_indexed_during_a_retry_doesnt_reset_the_delay() {
        let server = Server::new();
        server.add_bad(1);
        let running = server.start();

        server.at(59).await;
        server.add(2);
        server.at(500).await;
        assert_eq!(server.reads(2), [60]);
        assert_eq!(server.reads(1), [0, 60, 180, 420]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn many_bad_messages_in_a_row_dont_hide_a_good_one() {
        let server = Server::new();
        (1..=300).for_each(|id| server.add_bad(id));
        server.add(301);
        let running = server.start();

        server.at(10).await;
        assert_eq!(server.indexed(), [301]);
        assert!((1..=300).all(|id| server.reads(id) == [0]));
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn everything_is_indexed_after_storage_returns() {
        let server = Server::new();
        (1..=300).for_each(|id| server.add(id));
        server.storage.offline.store(true, Ordering::SeqCst);
        let running = server.start();

        server.at(30).await;
        assert_eq!(server.marked(), [] as [u64; 0]);
        server.storage.offline.store(false, Ordering::SeqCst);
        server.at(60).await;
        assert_eq!(server.indexed().len(), 300);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn polls_less_often_while_many_messages_are_skipped() {
        let server = Server::new();
        (1..=1000).for_each(|id| server.add_bad(id));
        let running = server.start();
        server.at(5).await;
        assert_eq!(server.passes(), [0, 2, 4], "1,000 is not too many");

        server.add_bad(1001);
        server.at(65).await;
        // A slow poll would come at 66. The retry is due first.
        assert_eq!(server.passes()[3..], [6, 60]);

        server.add(1002);
        server.at(119).await;
        assert_eq!(server.marked(), [] as [u64; 0]);
        server.at(120).await;
        assert_eq!(server.indexed(), [1002]);

        // Fast again once enough of them are readable.
        server.repair(1);
        server.at(185).await;
        assert_eq!(server.passes()[5..], [120, 180, 182, 184]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn bytes_that_arent_a_message_are_marked() {
        let server = Server::new();
        server.add(1);
        let not_a_message = Message {
            content_hash: server.storage.put(ACCOUNT, b""),
            ..message(2)
        };
        server.messages.rows.lock().unwrap().insert(2, (not_a_message, false));
        let running = server.start();

        server.at(1).await;
        assert_eq!(server.marked(), [1, 2]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn database_error_marks_nothing_and_skips_nothing() {
        let server = Server::new();
        server.add_bad(1);
        server.add(2);
        server.messages.list_fails.store(true, Ordering::SeqCst);
        let running = server.start();

        server.at(3).await;
        assert_eq!(server.reads(2), [] as [u64; 0]);
        server.messages.list_fails.store(false, Ordering::SeqCst);
        server.messages.mark_fails.store(true, Ordering::SeqCst);
        server.at(7).await;
        assert_eq!(server.marked(), [] as [u64; 0]);
        assert_eq!(server.reads(2), [4, 6], "tried again at the next poll");
        assert_eq!(server.reads(1), [4], "known to be bad, whatever happened later in the pass");

        server.messages.mark_fails.store(false, Ordering::SeqCst);
        server.at(8).await;
        assert_eq!(server.indexed(), [2]);
        server.at(70).await;
        assert_eq!(server.reads(1), [4, 68]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn running_indexer_recovers_from_failed_writes_without_a_restart() {
        for fail in WRITE_FAILURES {
            let server = Server::new();
            let running = server.start();
            server.at(0).await;
            let failure = fail(server.index.dir());
            (1..=300).for_each(|id| server.add(id));

            server.at(5).await;
            assert_eq!(server.marked(), [] as [u64; 0]);
            drop(failure);
            server.at(7).await;
            assert_eq!(server.indexed().len(), 300);
            running.stop().await;
        }
    }

    /// Makes a step of the rebuild fail until the returned closure is called.
    type RebuildFailure = fn(&Server) -> Box<dyn FnOnce()>;

    const REBUILD_FAILURES: [(&str, RebuildFailure); 4] = [
        ("reset", |server| {
            let messages = server.messages.clone();
            messages.reset_fails.store(true, Ordering::SeqCst);
            Box::new(move || messages.reset_fails.store(false, Ordering::SeqCst))
        }),
        ("clear, read-only", |server| {
            let failure = WriteFailure::read_only(server.index.dir());
            Box::new(move || drop(failure))
        }),
        ("clear, gone", |server| {
            let failure = WriteFailure::gone(server.index.dir());
            Box::new(move || drop(failure))
        }),
        ("version file", |server| {
            // A directory can't be written as a file.
            let path = server.index.dir().join("schema_version");
            std::fs::remove_file(&path).unwrap();
            std::fs::create_dir(&path).unwrap();
            Box::new(move || std::fs::remove_dir(path).unwrap())
        }),
    ];

    /// A stopped server with messages 1 to 5 in an index of an older version.
    /// Takes the first second.
    async fn upgraded_server() -> Server {
        let server = Server::new();
        (1..=5).for_each(|id| server.add(id));
        let running = server.start();
        server.at(0).await;
        assert_eq!(server.indexed(), [1, 2, 3, 4, 5]);
        running.stop().await;
        std::fs::write(server.index.dir().join("schema_version"), "0").unwrap();
        server
    }

    #[tokio::test(start_paused = true)]
    async fn failed_rebuild_is_tried_again_without_a_restart() {
        for (step, fail) in REBUILD_FAILURES {
            let server = upgraded_server().await;
            let repair = fail(&server);
            let running = server.start();
            server.add(6);

            server.at(50).await;
            assert_eq!(server.reads(6), [] as [u64; 0], "{step}: indexing waits for the rebuild");
            repair();
            server.at(61).await;
            assert_eq!(server.indexed(), [1, 2, 3, 4, 5, 6], "{step}");
            assert!(!needs_rebuild(server.index.dir()), "{step}");
            assert_eq!(server.messages.resets.load(Ordering::SeqCst), 1, "{step}: a reset that worked isn't repeated");
            running.stop().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn failed_rebuild_is_done_after_a_restart() {
        for (step, fail) in REBUILD_FAILURES {
            let server = upgraded_server().await;
            let repair = fail(&server);
            let running = server.start();
            server.add(6);
            server.at(3).await;
            running.stop().await;
            assert!(needs_rebuild(server.index.dir()), "{step}");

            repair();
            let running = server.start();
            server.at(4).await;
            assert_eq!(server.indexed(), [1, 2, 3, 4, 5, 6], "{step}");
            assert!(!needs_rebuild(server.index.dir()), "{step}");
            running.stop().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn old_index_can_be_searched_while_the_reset_fails() {
        let (logs, _guard) = Logs::capture();
        let server = upgraded_server().await;
        server.messages.reset_fails.store(true, Ordering::SeqCst);
        logs.0.lock().unwrap().clear();
        let running = server.start();

        server.at(150).await;
        assert!((1..=5).all(|id| server.searchable(id)));
        running.stop().await;

        let lines = logs.0.lock().unwrap();
        let count = |text: &str| lines.iter().filter(|line| line.starts_with(text)).count();
        let failed = "ERROR search startup reconcile failed error=Database error: disk I/O error";
        assert_eq!(lines.iter().filter(|line| *line == failed).count(), 3, "once a minute: {lines:#?}");
        assert_eq!(count("INFO search schema version changed"), 1, "{lines:#?}");
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_interrupts_a_rebuild() {
        for (state, hangs) in [("pause", false), ("reset", true)] {
            let server = upgraded_server().await;
            server.messages.reset_fails.store(true, Ordering::SeqCst);
            server.messages.reset_hangs.store(hangs, Ordering::SeqCst);
            let running = server.start();

            server.at(10).await;
            let asked = Instant::now();
            running.stop().await;
            assert!(asked.elapsed() < Duration::from_secs(1), "{state}: took {:?}", asked.elapsed());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn index_error_marks_nothing_and_skips_nothing() {
        let server = Server::new();
        server.add(1);
        let _failure = WriteFailure::read_only(server.index.dir());
        let running = server.start();

        server.at(5).await;
        assert_eq!(server.marked(), [] as [u64; 0]);
        assert_eq!(server.reads(1), [0, 2, 4]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn transient_storage_error_ends_the_pass_and_skips_nothing() {
        let server = Server::new();
        server.add(1);
        server.add(2);
        server.add(3);
        server.fail(2, Error::StorageUnavailable("gone".into()));
        let running = server.start();

        server.at(3).await;
        assert_eq!(server.marked(), [] as [u64; 0]);
        assert_eq!(server.reads(2), [0, 2]);
        assert_eq!(server.reads(3), [] as [u64; 0]);
        server.repair(2);
        server.at(4).await;
        assert_eq!(server.indexed(), [1, 2, 3]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_retry_goes_on_without_rereading_what_failed() {
        let server = Server::new();
        server.add_bad(1);
        server.add_bad(2);
        let running = server.start();

        server.at(100).await;
        server.fail(2, Error::StorageUnavailable("gone".into()));
        server.at(183).await;
        server.repair(2);
        server.at(300).await;
        assert_eq!(server.reads(2), [0, 60, 180, 182, 184]);
        assert_eq!(server.indexed(), [2]);
        // The round ended at 184, and indexed something.
        assert_eq!(server.reads(1), [0, 60, 180, 244]);
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn pass_ends_while_mail_keeps_arriving() {
        let server = Server::new();
        server.add_bad(1);
        server.messages.mail_keeps_arriving.store(true, Ordering::SeqCst);
        let running = server.start();

        server.at(5).await;
        assert_eq!(server.passes(), [0, 2, 4]);
        assert_eq!(server.messages.rows.lock().unwrap().len(), 4, "one arrived in each pass");
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_interrupts_a_long_pass_of_failures() {
        let server = Server::with_storage(FakeRawStorage {
            latency: Duration::from_secs(1),
            ..FakeRawStorage::default()
        });
        (1..=500).for_each(|id| server.add_bad(id));
        let running = server.start();

        server.at(200).await;
        assert_eq!(server.reads(201), [200], "the pass is still going on");
        let asked = Instant::now();
        running.stop().await;
        assert!(asked.elapsed() < Duration::from_secs(1), "took {:?}", asked.elapsed());
    }

    /// The log lines of this module, such as `WARN stopped message_id=1`,
    /// written while the guard from [`Logs::capture`] exists.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<String>>>);

    impl Logs {
        fn capture() -> (Self, DefaultGuard) {
            let logs = Self::default();
            let guard = tracing::subscriber::set_default(logs.clone());
            (logs, guard)
        }

        /// The warnings since the last call.
        fn take_warnings(&self) -> Vec<String> {
            let mut lines = std::mem::take(&mut *self.0.lock().unwrap());
            lines.retain(|line| line.starts_with("WARN"));
            lines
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
            metadata.target().starts_with("mk_search")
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

    #[tokio::test(start_paused = true)]
    async fn each_round_logs_ten_failures_and_a_total() {
        let (logs, _guard) = Logs::capture();
        let server = Server::new();
        (1..=12).for_each(|id| server.add_bad(id));
        let running = server.start();

        for (at, retry_in) in [(59, 60), (179, 120)] {
            server.at(at).await;
            let warnings = logs.take_warnings();
            assert_eq!(warnings.len(), 11, "{warnings:#?}");
            for (line, id) in warnings.iter().zip(1..=10) {
                assert!(
                    line.contains(&format!("message_id={id} account_id={ACCOUNT} error=Decryption failed")),
                    "{line}"
                );
            }
            assert!(
                warnings[10].contains(&format!("skipped=12 retry_in_secs={retry_in} next_retry=")),
                "{}",
                warnings[10]
            );
        }
        running.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn failure_between_retries_is_logged_once() {
        let (logs, _guard) = Logs::capture();
        let server = Server::new();
        server.add_bad(1);
        let running = server.start();
        server.at(10).await;
        assert_eq!(logs.take_warnings().len(), 2);

        server.add_bad(2);
        server.at(59).await;
        let warnings = logs.take_warnings();
        assert_eq!(warnings.len(), 1, "{warnings:#?}");
        assert!(warnings[0].contains("message_id=2"), "{}", warnings[0]);
        running.stop().await;
    }
}

//! On-disk Tantivy index lifecycle: open/create, reader/writer handles, and the
//! schema-version sidecar that drives rebuilds.

use std::{
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
};

use tantivy::{
    Index, IndexReader, IndexWriter, ReloadPolicy, TantivyError,
    directory::{MmapDirectory, error::OpenDirectoryError},
};

use crate::schema::{Fields, SCHEMA_VERSION, build_schema, en_stem_analyzer};

/// Name of the plain-text sidecar file holding the on-disk [`SCHEMA_VERSION`].
const VERSION_FILE: &str = "schema_version";

/// Arena memory budget for the single shared [`IndexWriter`], in bytes.
///
/// Tantivy permits exactly one writer per index directory (a filesystem lock),
/// so the budget is fixed at construction rather than per-call.
const WRITER_MEM_BUDGET_BYTES: usize = 15_000_000;

/// Index-management errors for the search adapter.
///
/// These never cross a `mk_core` port. The binary converts those of the factory
/// via `?`; the adapter maps those of reads and writes to core errors.
#[derive(thiserror::Error, Debug)]
pub enum SearchIndexError {
    #[error("creating search index directory {dir}: {source}")]
    CreateDir { dir: PathBuf, source: std::io::Error },

    #[error("clearing stale search index directory {dir}: {source}")]
    ResetDir { dir: PathBuf, source: std::io::Error },

    #[error("opening search index directory {dir}: {source}")]
    OpenDir { dir: PathBuf, source: OpenDirectoryError },

    #[error("opening search index at {dir}: {source}")]
    OpenIndex { dir: PathBuf, source: TantivyError },

    #[error("creating index writer: {source}")]
    Writer { source: TantivyError },

    #[error("writing to the index: {source}")]
    Write { source: TantivyError },

    #[error("creating index reader: {source}")]
    Reader { source: TantivyError },

    #[error("writing schema version sidecar {path}: {source}")]
    WriteVersion { path: PathBuf, source: std::io::Error },
}

/// A handle to the on-disk Tantivy index plus its resolved [`Fields`].
///
/// Owns the **single shared [`IndexWriter`]** for the index directory. Tantivy
/// allows only one writer per directory (a lock), and multiple subsystems need
/// to write — the indexer and the search service's `delete_account`. Both go
/// through [`SearchIndex::write`], which serializes them and recovers the
/// writer after an error. Readers, by contrast, are cheap and created on demand
/// via [`SearchIndex::reader`].
///
/// The `en_stem` tokenizer is registered on the underlying [`Index`] at open
/// time, so any reader/writer/query built from it tokenizes the stemmed fields
/// correctly.
pub struct SearchIndex {
    index: Index,
    fields: Fields,
    dir: PathBuf,
    /// The one writer permitted for this directory. `None` after a failed
    /// rollback or a panic, until the next write opens it again.
    writer: Mutex<Option<IndexWriter>>,
}

impl std::fmt::Debug for SearchIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchIndex").field("dir", &self.dir).finish_non_exhaustive()
    }
}

impl SearchIndex {
    /// Open the index at `dir`, creating the directory and a fresh index with
    /// the current schema when none exists. Registers the `en_stem` tokenizer.
    ///
    /// # Errors
    ///
    /// Returns [`SearchIndexError`] if the directory cannot be created/opened
    /// or the index cannot be opened or created.
    pub fn open_or_create(dir: &Path) -> Result<Self, SearchIndexError> {
        std::fs::create_dir_all(dir).map_err(|source| SearchIndexError::CreateDir {
            dir: dir.to_path_buf(),
            source,
        })?;

        let (schema, fields) = build_schema();

        // `Index::open_or_create` REFUSES to open an existing index whose
        // on-disk schema differs from the one we pass (a hard
        // `SchemaError`). So if a previous `SCHEMA_VERSION` persisted
        // an incompatible field set, we must discard it *here*, before
        // opening — otherwise the process can't even start. Clearing
        // the directory lets a fresh index be created with the
        // current schema; the indexer's startup reconcile then re-queues and
        // re-indexes every row. The index is rebuildable derived data, so
        // wiping it is always safe. (A same-schema but stale-*version*
        // bump is handled separately by the reconcile's `delete_all`
        // path — the on-disk schema still matches there, so this open
        // succeeds.)
        let schema_incompatible = matches!(
            MmapDirectory::open(dir).ok().and_then(|d| Index::open(d).ok()),
            Some(existing) if existing.schema() != schema
        );
        if schema_incompatible {
            clear_dir_contents(dir).map_err(|source| SearchIndexError::ResetDir {
                dir: dir.to_path_buf(),
                source,
            })?;
        }

        let mmap = MmapDirectory::open(dir).map_err(|source| SearchIndexError::OpenDir {
            dir: dir.to_path_buf(),
            source,
        })?;
        let index = Index::open_or_create(mmap, schema).map_err(|source| SearchIndexError::OpenIndex {
            dir: dir.to_path_buf(),
            source,
        })?;

        index.tokenizers().register(crate::schema::EN_STEM, en_stem_analyzer());

        // Construct the one-and-only writer up front so the directory lock is
        // held for the life of this handle and shared by every writer.
        let writer = open_writer(&index)?;

        Ok(Self {
            index,
            fields,
            dir: dir.to_path_buf(),
            writer: Mutex::new(Some(writer)),
        })
    }

    /// Resolved field handles for this index.
    #[must_use]
    pub fn fields(&self) -> &Fields {
        &self.fields
    }

    /// The underlying Tantivy index (for building query parsers, etc.).
    #[must_use]
    pub fn index(&self) -> &Index {
        &self.index
    }

    /// The directory backing this index.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Build a near-real-time reader that reloads shortly after each commit.
    ///
    /// # Errors
    ///
    /// Returns [`SearchIndexError::Reader`] if the reader cannot be
    /// constructed.
    pub fn reader(&self) -> Result<IndexReader, SearchIndexError> {
        self.index
            .reader_builder()
            .reload_policy(ReloadPolicy::OnCommitWithDelay)
            .try_into()
            .map_err(|source| SearchIndexError::Reader { source })
    }

    /// Make `change` and commit it. The only way to write to the index.
    ///
    /// On an error nothing of the change is kept. Tantivy reports the failure
    /// of its indexing thread only once: after that it accepts documents and
    /// commits, but throws the documents away. So the writer is rolled back,
    /// which starts a new thread. If that fails too, the writer is closed, and
    /// opened again before the next write. A panic in `change` closes it too.
    ///
    /// Blocks while another write is in progress. Keep `change` short.
    ///
    /// # Errors
    ///
    /// Returns [`SearchIndexError::Write`] if the change or its commit fails,
    /// and [`SearchIndexError::Writer`] if a closed writer can't be opened.
    pub fn write(&self, change: impl FnOnce(&IndexWriter) -> tantivy::Result<()>) -> Result<(), SearchIndexError> {
        // A write that panicked left the slot empty, so the lock can be used.
        let mut slot = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let mut writer = match slot.take() {
            Some(writer) => writer,
            None => open_writer(&self.index)?,
        };
        let result = change(&writer).and_then(|()| writer.commit());
        // A writer that can't be rolled back must not be used again, not even
        // for another rollback, which would panic.
        if result.is_err()
            && let Err(e) = writer.rollback()
        {
            tracing::warn!(error = %e, "can't roll back the search index after a failed write; will open it again for the next one");
        } else {
            *slot = Some(writer);
        }
        result.map(|_| ()).map_err(|source| SearchIndexError::Write { source })
    }
}

fn open_writer(index: &Index) -> Result<IndexWriter, SearchIndexError> {
    index.writer(WRITER_MEM_BUDGET_BYTES).map_err(|source| SearchIndexError::Writer { source })
}

/// Remove every entry inside `dir` (files and subdirectories) while leaving the
/// directory itself in place. Used to discard a stale/incompatible on-disk
/// index before creating a fresh one. A missing directory is treated as already
/// clear.
fn clear_dir_contents(dir: &Path) -> std::io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let path = entry?.path();
        if path.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    Ok(())
}

/// Path to the schema-version sidecar within `dir`.
fn version_path(dir: &Path) -> PathBuf {
    dir.join(VERSION_FILE)
}

/// Read the persisted schema version from `<dir>/schema_version`, if present
/// and parseable.
#[must_use]
pub fn read_version(dir: &Path) -> Option<u32> {
    std::fs::read_to_string(version_path(dir)).ok()?.trim().parse().ok()
}

/// Persist the current [`SCHEMA_VERSION`] to `<dir>/schema_version`.
///
/// # Errors
///
/// Returns [`SearchIndexError::WriteVersion`] if the sidecar cannot be written.
pub fn write_version(dir: &Path) -> Result<(), SearchIndexError> {
    let path = version_path(dir);
    std::fs::write(&path, SCHEMA_VERSION.to_string()).map_err(|source| SearchIndexError::WriteVersion { path, source })
}

/// Whether the index at `dir` must be rebuilt from source.
///
/// True when the sidecar is missing, unreadable, unparseable, or does not equal
/// the current [`SCHEMA_VERSION`].
#[must_use]
pub fn needs_rebuild(dir: &Path) -> bool {
    read_version(dir) != Some(SCHEMA_VERSION)
}

#[cfg(test)]
mod tests {
    use mk_core::{
        message::{Message, MessageBuilder, MessageToken},
        types::{ContentHash, EmailAddress},
    };
    use tantivy::{
        TantivyDocument,
        collector::{Count, TopDocs},
        query::QueryParser,
        schema::Value,
    };
    use tempfile::TempDir;

    use super::*;
    use crate::{
        schema::{EN_STEM, to_document},
        test_support::WriteFailure,
    };

    fn message(id: u64, subject: &str, snippet: &str) -> Message {
        MessageBuilder::default()
            .id(id)
            .version(1u64)
            .token(MessageToken::generate())
            .account_id(1u64)
            .rfc822_message_id(format!("<{id}@example.com>"))
            .content_hash(ContentHash::compute(subject.as_bytes()))
            .subject(Some(subject.to_string()))
            .from_address(EmailAddress::new("alice@example.com").unwrap())
            .snippet(snippet.to_string())
            .size_bytes(1)
            .build()
            .unwrap()
    }

    fn add(si: &SearchIndex, msg: &Message, body: &str) -> Result<(), SearchIndexError> {
        si.write(|writer| writer.add_document(to_document(si.fields(), msg, body)).map(|_| ()))
    }

    fn num_docs(si: &SearchIndex) -> u64 {
        si.reader().unwrap().searcher().num_docs()
    }

    #[test]
    fn failed_write_leaves_nothing_behind() {
        let dir = TempDir::new().unwrap();
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        add(&si, &message(1, "first", ""), "body").unwrap();

        let error = si
            .write(|writer| {
                writer.delete_all_documents()?;
                writer.add_document(to_document(si.fields(), &message(2, "second", ""), "body"))?;
                Err(TantivyError::SystemError("simulated".into()))
            })
            .unwrap_err();

        assert!(error.to_string().contains("simulated"), "the original error is returned: {error}");
        assert!(si.writer.lock().unwrap().is_some(), "rolled back, not closed");
        add(&si, &message(3, "third", ""), "body").unwrap();
        assert_eq!(num_docs(&si), 2, "the first and the third");
    }

    #[test]
    fn writer_is_opened_again_after_a_failed_rollback() {
        let dir = TempDir::new().unwrap();
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        add(&si, &message(1, "first", ""), "body").unwrap();

        let failure = WriteFailure::gone(si.dir());
        let error = add(&si, &message(2, "second", ""), "body").unwrap_err();
        assert!(matches!(error, SearchIndexError::Write { .. }), "{error:?}");
        assert!(si.writer.lock().unwrap().is_none(), "the rollback failed too");
        for _ in 0..3 {
            let error = add(&si, &message(2, "second", ""), "body").unwrap_err();
            assert!(matches!(error, SearchIndexError::Writer { .. }), "{error:?}");
        }
        drop(failure);

        add(&si, &message(3, "third", ""), "body").unwrap();
        assert_eq!(num_docs(&si), 2, "the first and the third");
    }

    #[test]
    fn a_write_that_panics_leaves_nothing_behind_and_the_next_one_works() {
        let dir = TempDir::new().unwrap();
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        add(&si, &message(1, "first", ""), "body").unwrap();

        for id in [3, 4] {
            let crash = || {
                si.write(|writer| {
                    writer.delete_all_documents()?;
                    writer.add_document(to_document(si.fields(), &message(2, "second", ""), "body"))?;
                    panic!("simulated")
                })
            };
            std::thread::scope(|scope| scope.spawn(crash).join().unwrap_err());
            add(&si, &message(id, "later", ""), "body").unwrap();
        }

        let searcher = si.reader().unwrap().searcher();
        let parser = QueryParser::for_index(si.index(), vec![si.fields().subject]);
        let count = |word| searcher.search(&parser.parse_query(word).unwrap(), &Count).unwrap();
        assert_eq!((count("first"), count("second"), count("later")), (1, 0, 2));
    }

    #[test]
    fn open_or_create_fresh_then_reopen() {
        let dir = TempDir::new().unwrap();
        let first = SearchIndex::open_or_create(dir.path());
        assert!(first.is_ok(), "fresh open failed: {first:?}");
        // The eager shared writer holds the directory's writer lock, so only
        // one live `SearchIndex` may exist per directory. Drop the
        // first before reopening — the realistic single-handle
        // lifecycle.
        drop(first);
        let second = SearchIndex::open_or_create(dir.path());
        assert!(second.is_ok(), "reopen after drop failed: {second:?}");
    }

    #[test]
    fn open_or_create_registers_en_stem_tokenizer() {
        let dir = TempDir::new().unwrap();
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        assert!(si.index().tokenizers().get(EN_STEM).is_some());
    }

    #[test]
    fn version_sidecar_round_trips() {
        let dir = TempDir::new().unwrap();
        assert_eq!(read_version(dir.path()), None);
        write_version(dir.path()).unwrap();
        assert_eq!(read_version(dir.path()), Some(SCHEMA_VERSION));
    }

    #[test]
    fn needs_rebuild_true_when_missing_and_mismatched() {
        let dir = TempDir::new().unwrap();
        // Missing sidecar.
        assert!(needs_rebuild(dir.path()));
        // Mismatched version.
        std::fs::write(version_path(dir.path()), (SCHEMA_VERSION + 1).to_string()).unwrap();
        assert!(needs_rebuild(dir.path()));
        // Garbage that fails to parse.
        std::fs::write(version_path(dir.path()), "not-a-number").unwrap();
        assert!(needs_rebuild(dir.path()));
    }

    #[test]
    fn needs_rebuild_false_when_equal() {
        let dir = TempDir::new().unwrap();
        write_version(dir.path()).unwrap();
        assert!(!needs_rebuild(dir.path()));
    }

    #[test]
    fn index_a_document_and_search_it_back() {
        let dir = TempDir::new().unwrap();
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        let fields = *si.fields();

        let msg = message(42, "Quarterly running report", "preview text");
        add(&si, &msg, "the body content").unwrap();

        let reader = si.reader().unwrap();
        let searcher = reader.searcher();
        let parser = QueryParser::for_index(si.index(), vec![fields.subject]);
        let query = parser.parse_query("running").unwrap();

        let hits = searcher.search(&query, &TopDocs::with_limit(10).order_by_score()).unwrap();
        assert_eq!(hits.len(), 1);

        let (_score, addr) = hits[0];
        let doc: TantivyDocument = searcher.doc(addr).unwrap();
        assert_eq!(doc.get_first(fields.message_id).and_then(|v| v.as_u64()), Some(42));
        assert_eq!(doc.get_first(fields.snippet).and_then(|v| v.as_str()), Some("preview text"));
    }

    #[test]
    fn committed_documents_persist_across_reopen() {
        let dir = TempDir::new().unwrap();

        // Session 1: index and commit a document, then drop everything.
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        let msg = message(77, "Persisted quarterly report", "durable preview");
        add(&si, &msg, "on-disk body").unwrap();
        drop(si);

        // Session 2: a fresh open of the same directory must see the committed
        // doc.
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        let fields = *si.fields();
        let reader = si.reader().unwrap();
        let searcher = reader.searcher();
        let parser = QueryParser::for_index(si.index(), vec![fields.subject]);
        let query = parser.parse_query("quarterly").unwrap();

        let hits = searcher.search(&query, &TopDocs::with_limit(10).order_by_score()).unwrap();
        assert_eq!(hits.len(), 1, "committed doc did not survive drop + reopen");

        let (_score, addr) = hits[0];
        let doc: TantivyDocument = searcher.doc(addr).unwrap();
        assert_eq!(doc.get_first(fields.message_id).and_then(|v| v.as_u64()), Some(77));
        assert_eq!(doc.get_first(fields.snippet).and_then(|v| v.as_str()), Some("durable preview"));
    }

    #[test]
    fn open_or_create_replaces_index_with_incompatible_schema() {
        use tantivy::{
            Index,
            schema::{STORED, Schema, TEXT},
        };

        let dir = TempDir::new().unwrap();

        // Simulate an index written by a previous SCHEMA_VERSION with a
        // DIFFERENT field set. `Index::open_or_create` with the current
        // schema would reject this on-disk schema with a hard error.
        // Drop the writer + index to release the directory lock before
        // reopening.
        let mut sb = Schema::builder();
        let legacy = sb.add_text_field("legacy_only", TEXT | STORED);
        let stale = Index::create_in_dir(dir.path(), sb.build()).unwrap();
        let mut writer: tantivy::IndexWriter = stale.writer(15_000_000).unwrap();
        let mut doc = TantivyDocument::default();
        doc.add_text(legacy, "stale content");
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        drop(writer);
        drop(stale);

        // Opening with the current schema must NOT error — it discards the
        // incompatible index and builds fresh (the index is rebuildable data).
        let si = SearchIndex::open_or_create(dir.path()).expect("incompatible on-disk schema is wiped, not a hard error");

        // The rebuilt index carries the current schema and is empty, ready for
        // the indexer to repopulate.
        let fields = *si.fields();
        let searcher = si.reader().unwrap().searcher();
        assert_eq!(searcher.num_docs(), 0, "stale docs are discarded on rebuild");
        let _ = QueryParser::for_index(si.index(), vec![fields.subject]);
    }

    #[test]
    fn stemmer_matches_word_variants() {
        let dir = TempDir::new().unwrap();
        let si = SearchIndex::open_or_create(dir.path()).unwrap();
        let fields = *si.fields();

        let msg = message(1, "irrelevant", "snip");
        add(&si, &msg, "running quickly through the park").unwrap();

        let reader = si.reader().unwrap();
        let searcher = reader.searcher();
        let parser = QueryParser::for_index(si.index(), vec![fields.body]);
        // "run" stems the same as the indexed "running".
        let query = parser.parse_query("run").unwrap();

        let hits = searcher.search(&query, &TopDocs::with_limit(10).order_by_score()).unwrap();
        assert_eq!(hits.len(), 1);
    }
}

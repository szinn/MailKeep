use std::{
    ffi::{OsStr, OsString},
    fs::{DirEntry, FileType},
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use mk_core::{
    Error,
    storage::{AccountFiles, StorageScan, StorageScanService, UnexpectedItem},
    types::ContentHash,
};
use tokio::{fs, task};

use crate::{
    ATTACHMENTS_DIR, RAW_DIR, StorageOpenError, WRITE_TEST_FILE,
    atomic::TMP_RANDOM_LEN,
    path::{is_shard_name, parse_account_dir, parse_blob_name},
};

/// Open existing storage at `data_dir` to list what it holds.
///
/// Needs no key and creates nothing, so storage that isn't mounted is
/// `StorageOpenError::NotFound`.
pub async fn open_filesystem_storage_scan(data_dir: &Path) -> Result<Arc<dyn StorageScanService>, StorageOpenError> {
    ensure_storage(data_dir).await?;
    Ok(Arc::new(FilesystemStorageScan {
        data_dir: data_dir.to_path_buf(),
    }))
}

/// Fails unless `data_dir` has the two main folders. Creates nothing.
pub(crate) async fn ensure_storage(data_dir: &Path) -> Result<(), StorageOpenError> {
    for name in [RAW_DIR, ATTACHMENTS_DIR] {
        let path = data_dir.join(name);
        let found = match fs::metadata(&path).await {
            Ok(metadata) => metadata.is_dir(),
            Err(e) if matches!(e.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory) => false,
            Err(source) => return Err(StorageOpenError::Unreadable { path, source }),
        };
        if !found {
            return Err(StorageOpenError::NotFound { path: data_dir.to_path_buf() });
        }
    }
    Ok(())
}

struct FilesystemStorageScan {
    data_dir: PathBuf,
}

#[async_trait]
impl StorageScanService for FilesystemStorageScan {
    async fn scan(&self) -> Result<StorageScan, Error> {
        let data_dir = self.data_dir.clone();
        // One blocking task for the whole scan: tokio's own `fs` would start
        // one for every file.
        task::spawn_blocking(move || {
            let mut scan = StorageScan::default();
            scan_root(&data_dir, RAW_DIR, |files| &mut files.messages, &mut scan)?;
            scan_root(&data_dir, ATTACHMENTS_DIR, |files| &mut files.attachments, &mut scan)?;
            scan.unexpected.sort();
            Ok(scan)
        })
        .await
        .map_err(|e| Error::Infrastructure(format!("storage scan stopped: {e}")))?
    }
}

/// Which of an account's counts the files being read add to.
type Counter = fn(&mut AccountFiles) -> &mut u64;

/// Add what is under `<data_dir>/<root_name>` to `scan`.
fn scan_root(data_dir: &Path, root_name: &str, counter: Counter, scan: &mut StorageScan) -> Result<(), Error> {
    let root = Folder::root(data_dir.join(root_name));
    root.read(|entry, file_type| {
        let name = entry.file_name();
        let account_id = parse_account_dir(&name);
        if let Some(account_id) = account_id
            && file_type.is_dir()
        {
            // Kept only if the folder is still there after reading it.
            let mut files = scan.accounts.get(&account_id).cloned().unwrap_or_default();
            if count_files(&root.child(&name), counter, &mut files)? {
                scan.accounts.insert(account_id, files);
            }
        } else if name != WRITE_TEST_FILE || !file_type.is_file() {
            scan.unexpected.push(UnexpectedItem {
                name: format!("{root_name}/{}", printable(&name)),
                is_link: file_type.is_symlink(),
                account_id,
            });
        }
        Ok(())
    })?;
    Ok(())
}

/// Add the content of an account's folder to `files`. Returns `false` if the
/// folder is gone.
fn count_files(account: &Folder, counter: Counter, files: &mut AccountFiles) -> Result<bool, Error> {
    walk_account(account, |folder, found| {
        let (entry, item) = found.map_err(|e| folder.unreadable(&e))?;
        match item {
            AccountItem::Blob(_) => match entry.metadata().and_then(|m| Ok((m.len(), m.modified()?))) {
                Ok((bytes, saved_at)) => {
                    *counter(files) += 1;
                    files.add_file(bytes, saved_at);
                }
                Err(e) => folder.unless_entry_gone(&e)?,
            },
            AccountItem::PartlyWritten(file_type) => {
                if let Some(bytes) = folder.size(entry, file_type)? {
                    files.add_bytes(bytes);
                }
            }
            AccountItem::OtherFolder => count_other_folder(folder.child(&entry.file_name()), files)?,
            AccountItem::Other(file_type) => count_other_item(folder, entry, file_type, files)?,
        }
        Ok(())
    })
}

/// Something in an account's folder, other than the shard folders.
pub(crate) enum AccountItem {
    /// A message or attachment, by its name and place.
    Blob(ContentHash),
    PartlyWritten(FileType),
    /// A folder that MailKeep didn't make. The walk doesn't enter it.
    OtherFolder,
    /// Anything else that MailKeep didn't put there, such as a link.
    Other(FileType),
}

/// Call `visit` for each item in an account's folder and its shard folders,
/// with the folder that it's in. Returns `false` if the account's folder is
/// gone.
///
/// A folder that can't be read, or not completely, is an error for `visit`. The
/// walk goes on unless `visit` fails.
pub(crate) fn walk_account(account: &Folder, mut visit: impl FnMut(&Folder, io::Result<(&DirEntry, AccountItem)>) -> Result<(), Error>) -> Result<bool, Error> {
    walk_shards(account, &mut Vec::new(), &mut visit)
}

/// The same for the folder at `shards` inside the account's folder.
fn walk_shards(
    folder: &Folder,
    shards: &mut Vec<String>,
    visit: &mut impl FnMut(&Folder, io::Result<(&DirEntry, AccountItem)>) -> Result<(), Error>,
) -> Result<bool, Error> {
    folder.try_read(|found| {
        let (entry, file_type) = match found {
            Ok(found) => found,
            Err(e) => return visit(folder, Err(e)),
        };
        let name = entry.file_name();
        let name = name.to_str().unwrap_or_default();
        let item = match shards.as_slice() {
            [] | [_] if file_type.is_dir() && is_shard_name(name) => {
                shards.push(name.to_owned());
                walk_shards(&folder.child(&entry.file_name()), shards, visit)?;
                shards.pop();
                return Ok(());
            }
            _ if file_type.is_dir() => AccountItem::OtherFolder,
            [ab, cd] if file_type.is_file() => match parse_blob_name(ab, cd, name) {
                Some(hash) => AccountItem::Blob(hash),
                None if is_partly_written(ab, cd, name) => AccountItem::PartlyWritten(file_type),
                None => AccountItem::Other(file_type),
            },
            _ => AccountItem::Other(file_type),
        };
        visit(folder, Ok((entry, item)))
    })
}

/// Add everything in `top`, a folder that MailKeep didn't make, to `files`.
///
/// It can be nested very deeply. So this keeps only one folder open at a time,
/// and remembers the names of the folders still to be read, but not of files.
fn count_other_folder(top: Folder, files: &mut AccountFiles) -> Result<(), Error> {
    let mut folder = top;
    // For the folder being read and each one above it, down from `top`: the
    // folders in it that are still to be read.
    let mut unread: Vec<Vec<OsString>> = Vec::new();
    loop {
        let (mut inside, mut is_empty) = (Vec::new(), true);
        let still_there = folder.read(|entry, file_type| {
            is_empty = false;
            if file_type.is_dir() {
                inside.push(entry.file_name());
                return Ok(());
            }
            count_other_item(&folder, entry, file_type, files)
        })?;
        if still_there && is_empty {
            files.other_items += 1;
        }
        unread.push(inside);

        let next = loop {
            let Some(names) = unread.last_mut() else {
                return Ok(());
            };
            if let Some(name) = names.pop() {
                break name;
            }
            unread.pop();
            folder.leave();
        };
        folder = folder.child(&next);
    }
}

/// Count something that isn't a folder and that MailKeep didn't put there.
fn count_other_item(folder: &Folder, entry: &DirEntry, file_type: FileType, files: &mut AccountFiles) -> Result<(), Error> {
    if let Some(bytes) = folder.size(entry, file_type)? {
        files.other_items += 1;
        files.add_bytes(bytes);
    }
    Ok(())
}

/// Whether this is the temporary file of an `atomic_write_all` that is running
/// or was cut off by a crash.
///
/// Older versions named it `.<hash>.bin.tmp`, without the random part. Nothing
/// overwrites those files any more, so they can still be there.
pub(crate) fn is_partly_written(ab: &str, cd: &str, name: &str) -> bool {
    name.strip_prefix('.').and_then(|name| name.strip_suffix(".tmp")).is_some_and(|name| {
        let blob_name = match name.rsplit_once('.') {
            Some((blob_name, random)) if is_tmp_random(random) => blob_name,
            _ => name,
        };
        parse_blob_name(ab, cd, blob_name).is_some()
    })
}

fn is_tmp_random(text: &str) -> bool {
    text.len() == TMP_RANDOM_LEN && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A folder to read: `raw/` or `attachments/`, or one at any depth below.
pub(crate) struct Folder {
    pub(crate) path: PathBuf,
    /// How far below `raw/` or `attachments/` it is. Those two have 0, must
    /// exist and may be links.
    depth: usize,
}

impl Folder {
    /// `raw/` or `attachments/`.
    pub(crate) fn root(path: PathBuf) -> Self {
        Self { path, depth: 0 }
    }

    pub(crate) fn child(&self, name: &OsStr) -> Self {
        Self {
            path: self.path.join(name),
            depth: self.depth + 1,
        }
    }

    /// Go to the folder that this one is in.
    fn leave(&mut self) {
        self.path.pop();
        self.depth -= 1;
    }

    /// The size of an item that isn't a folder, which is 0 unless it's a file.
    /// Returns `None` if it's gone.
    fn size(&self, entry: &DirEntry, file_type: FileType) -> Result<Option<u64>, Error> {
        if !file_type.is_file() {
            return Ok(Some(0));
        }
        match entry.metadata() {
            Ok(metadata) => Ok(Some(metadata.len())),
            Err(e) => self.unless_entry_gone(&e).map(|()| None),
        }
    }

    /// Call `visit` for each item. Returns `false` if the folder is gone. Fails
    /// if something can't be read.
    pub(crate) fn read(&self, mut visit: impl FnMut(&DirEntry, FileType) -> Result<(), Error>) -> Result<bool, Error> {
        self.try_read(|found| {
            let (entry, file_type) = found.map_err(|e| self.unreadable(&e))?;
            visit(entry, file_type)
        })
    }

    /// The same, but what can't be read is an error for `visit`, which decides
    /// whether to go on.
    ///
    /// The standard library can't open a folder without following a link, so
    /// this checks for links before opening it and again after reading it. A
    /// folder that was swapped for a link can't be read.
    fn try_read(&self, mut visit: impl FnMut(io::Result<(&DirEntry, FileType)>) -> Result<(), Error>) -> Result<bool, Error> {
        let entries = match self.check_no_links().and_then(|()| self.path.read_dir()) {
            Ok(entries) => entries,
            Err(e) if self.is_gone(&e) => return Ok(false),
            Err(e) => return visit(Err(e)).map(|()| true),
        };
        for entry in entries {
            match entry.and_then(|entry| Ok((entry.file_type()?, entry))) {
                Ok((file_type, entry)) => visit(Ok((&entry, file_type)))?,
                // Whether the folder itself is gone is checked below.
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => visit(Err(e))?,
            }
        }
        match self.check_no_links() {
            Ok(()) => Ok(true),
            Err(e) if self.is_gone(&e) => Ok(false),
            Err(e) => visit(Err(e)).map(|()| true),
        }
    }

    /// Fails unless this and every folder above it, up to `raw/` or
    /// `attachments/`, is still a folder and not a link to one.
    fn check_no_links(&self) -> io::Result<()> {
        for (above, path) in self.path.ancestors().take(self.depth + 1).enumerate() {
            let metadata = if above < self.depth { path.symlink_metadata()? } else { path.metadata()? };
            if !metadata.is_dir() {
                return Err(io::Error::other("it was replaced during the scan"));
            }
        }
        Ok(())
    }

    /// An error that names this folder, unless `e` says that an item in it has
    /// disappeared. Whether the folder itself has is checked after reading it.
    fn unless_entry_gone(&self, e: &io::Error) -> Result<(), Error> {
        if e.kind() == io::ErrorKind::NotFound {
            return Ok(());
        }
        Err(self.unreadable(e))
    }

    /// Whether `e` says that this folder has disappeared. `raw/` and
    /// `attachments/` themselves never may: that would make every account look
    /// gone.
    fn is_gone(&self, e: &io::Error) -> bool {
        e.kind() == io::ErrorKind::NotFound && self.depth > 0
    }

    pub(crate) fn unreadable(&self, e: &io::Error) -> Error {
        Error::StorageUnavailable(format!("reading {}: {e}", self.path.display()))
    }
}

/// `name` with control characters, invisible characters and bytes that aren't
/// UTF-8 escaped, so that it can't garble a terminal.
fn printable(name: &OsStr) -> String {
    let mut text = String::new();
    for chunk in name.as_encoded_bytes().utf8_chunks() {
        // Quotes are harmless here.
        text += &chunk.valid().escape_debug().to_string().replace(r"\'", "'").replace(r#"\""#, "\"");
        text += &chunk.invalid().escape_ascii().to_string();
    }
    text
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, File},
        hint,
        os::unix::{
            ffi::OsStrExt,
            fs::{PermissionsExt, symlink},
        },
        thread,
        time::{Duration, Instant, UNIX_EPOCH},
    };

    use mk_core::storage::ACCEPT_FILE;
    use tempfile::TempDir;

    use super::*;
    use crate::{path::blob_path, setup::testing::prepared_storage};

    /// Storage with empty `raw/` and `attachments/`.
    fn storage() -> TempDir {
        let dir = TempDir::new().unwrap();
        fs::create_dir(dir.path().join("raw")).unwrap();
        fs::create_dir(dir.path().join("attachments")).unwrap();
        dir
    }

    async fn try_scan(dir: &Path) -> Result<StorageScan, Error> {
        open_filesystem_storage_scan(dir).await.unwrap().scan().await
    }

    async fn scan(dir: &Path) -> StorageScan {
        try_scan(dir).await.unwrap()
    }

    /// Save `content` as storage would, unencrypted and dated `secs`.
    fn save(root: &Path, account_id: u64, content: &[u8], secs: u64) -> PathBuf {
        let path = blob_path(root, account_id, &ContentHash::compute(content));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, content).unwrap();
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(secs))
            .unwrap();
        path
    }

    fn names(scan: &StorageScan) -> Vec<String> {
        scan.unexpected.iter().map(ToString::to_string).collect()
    }

    /// Every path below `dir`, without following links.
    fn tree(dir: &Path) -> Vec<PathBuf> {
        let mut paths = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                paths.extend(tree(&entry.path()));
            }
            paths.push(entry.path());
        }
        paths.sort();
        paths
    }

    #[tokio::test]
    async fn counts_what_storage_writes() {
        let dir = TempDir::new().unwrap();
        let storage = prepared_storage(&dir).await;
        storage.raw_storage_service.put_if_absent(7, b"one").await.unwrap();
        storage.raw_storage_service.put_if_absent(7, b"two").await.unwrap();
        storage.attachment_storage_service.put_if_absent(7, b"three").await.unwrap();
        let on_disk: u64 = tree(dir.path())
            .iter()
            .map(|p| fs::metadata(p).unwrap())
            .filter(fs::Metadata::is_file)
            .map(|m| m.len())
            .sum();
        let before = tree(dir.path());

        let scan = scan(dir.path()).await;

        assert_eq!(scan.accounts.len(), 1);
        let files = &scan.accounts[&7];
        assert_eq!((files.messages, files.attachments, files.bytes, files.other_items), (2, 1, on_disk, 0));
        assert!(files.first_saved_at.is_some());
        assert_eq!(names(&scan), Vec::<String>::new());
        assert_eq!(tree(dir.path()), before, "scanning changes nothing");
    }

    /// It isn't mail, so it's neither a leftover nor unexpected.
    #[tokio::test]
    async fn accept_file_is_ignored_and_stays() {
        let dir = storage();
        fs::write(dir.path().join(ACCEPT_FILE), "").unwrap();

        assert_eq!(scan(dir.path()).await, StorageScan::default());

        assert!(dir.path().join(ACCEPT_FILE).is_file());
    }

    #[tokio::test]
    async fn totals_cover_both_folders_of_each_account() {
        let dir = storage();
        let (raw, attachments) = (dir.path().join("raw"), dir.path().join("attachments"));
        save(&raw, 7, b"four", 2_000);
        save(&raw, 7, b"seventy", 3_000);
        save(&attachments, 7, b"ab", 1_000);
        save(&raw, 8, b"only raw", 5_000);
        save(&attachments, 9, b"only attachment", 6_000);

        let scan = scan(dir.path()).await;

        let files = |messages, attachments, bytes, first, last| AccountFiles {
            messages,
            attachments,
            bytes,
            first_saved_at: Some((UNIX_EPOCH + Duration::from_secs(first)).into()),
            last_saved_at: Some((UNIX_EPOCH + Duration::from_secs(last)).into()),
            other_items: 0,
        };
        assert_eq!(
            scan.accounts.into_iter().collect::<Vec<_>>(),
            [
                (7, files(2, 1, 13, 1_000, 3_000)),
                (8, files(1, 0, 8, 5_000, 5_000)),
                (9, files(0, 1, 15, 6_000, 6_000)),
            ]
        );
    }

    #[tokio::test]
    async fn empty_storage_has_no_accounts() {
        assert_eq!(scan(storage().path()).await, StorageScan::default());
    }

    #[tokio::test]
    async fn an_account_folder_is_listed_whatever_it_holds() {
        let dir = storage();
        let raw = dir.path().join("raw");
        fs::create_dir(raw.join("1")).unwrap();
        let crashed = save(&raw, 2, b"partly written", 1_000);
        let tmp = crashed.with_file_name(format!(".{}.tmp", crashed.file_name().unwrap().to_str().unwrap()));
        fs::rename(&crashed, tmp).unwrap();
        fs::write(raw.join("1").join("notes.txt"), "x").unwrap();
        fs::create_dir(dir.path().join("attachments").join("3")).unwrap();

        let scan = scan(dir.path()).await;

        let others = |other_items, bytes| AccountFiles {
            other_items,
            bytes,
            ..Default::default()
        };
        // The partly written file has a size, but isn't counted or dated.
        assert_eq!(
            scan.accounts.into_iter().collect::<Vec<_>>(),
            [(1, others(1, 1)), (2, others(0, 14)), (3, others(0, 0))]
        );
        assert_eq!(scan.unexpected, []);
    }

    #[tokio::test]
    async fn only_the_exact_names_of_temporary_files_are_accepted() {
        let blob = ContentHash::compute(b"hello").as_hex() + ".bin";
        let hash = blob.trim_end_matches(".bin");
        let hex = "0123456789abcdef0123456789abcdef";
        let old = format!(".{blob}.tmp");
        let new = format!(".{blob}.{hex}.tmp");
        let other_items = async |folder: &str, name: &str| {
            let dir = storage();
            let folder = dir.path().join("raw/7").join(folder);
            fs::create_dir_all(&folder).unwrap();
            fs::write(folder.join(name), "12345").unwrap();
            let files = scan(dir.path()).await.accounts.remove(&7).unwrap();
            assert_eq!((files.messages, files.bytes), (0, 5), "{name}");
            files.other_items
        };

        for name in [&old, &new] {
            assert_eq!(other_items("2c/f2", name).await, 0, "{name}");
            for folder in ["2c/f3", "2d/f2", "2c", "2c/f2/2c"] {
                assert_eq!(other_items(folder, name).await, 1, "{folder}/{name}");
            }
        }
        for name in [
            format!(".{blob}.{}.tmp", &hex[1..]),
            format!(".{blob}.{hex}0.tmp"),
            format!(".{blob}.1a2b3c.tmp"),
            format!(".{blob}.{}.tmp", hex.to_uppercase()),
            format!(".{blob}.{}.tmp", hex.replace('f', "g")),
            // 32 bytes, but not 32 digits.
            format!(".{blob}.{}é.tmp", &hex[2..]),
            format!(".{blob}.+{}.tmp", &hex[1..]),
            format!(".{blob}..tmp"),
            format!(".{blob}..{hex}.tmp"),
            format!(".{blob}.{hex}..tmp"),
            format!(".{blob}.{hex}.{hex}.tmp"),
            format!("..{blob}.{hex}.tmp"),
            format!("{blob}.{hex}.tmp"),
            format!(".{blob}.{hex}"),
            format!(".{blob}.{hex}.TMP"),
            format!(".{blob}.{hex}.tmp.tmp"),
            format!(".{hash}.{hex}.tmp"),
            format!(".{}.bin.{hex}.tmp", hash.to_uppercase()),
            format!(".{}.bin.{hex}.tmp", &hash[..63]),
        ] {
            assert_eq!(other_items("2c/f2", &name).await, 1, "{name}");
        }
    }

    #[tokio::test]
    async fn odd_items_inside_an_account_are_counted_apart() {
        let dir = storage();
        let raw = dir.path().join("raw");
        let good = save(&raw, 7, b"hello", 1_000);
        let name = good.file_name().unwrap();
        let (cd, account) = (good.parent().unwrap(), raw.join("7"));
        // In each folder: a stray file, and a message in the wrong place.
        fs::write(account.join(name), "x").unwrap();
        fs::write(account.join("2c").join(name), "x").unwrap();
        fs::write(cd.join(ContentHash::compute(b"other").as_hex() + ".bin"), "x").unwrap();
        // A temporary file where storage doesn't write one.
        fs::write(account.join(format!(".{}.tmp", name.to_str().unwrap())), "x").unwrap();
        // Folders where they don't belong.
        fs::create_dir_all(account.join("2g").join("f2")).unwrap();
        fs::write(account.join("2g").join("f2").join(name), "x").unwrap();
        fs::create_dir(cd.join("00")).unwrap();
        fs::create_dir(cd.join(ContentHash::compute(b"folder").as_hex() + ".bin")).unwrap();

        let scan = scan(dir.path()).await;

        let files = &scan.accounts[&7];
        assert_eq!((files.messages, files.bytes, files.other_items), (1, 10, 7));
        assert_eq!(names(&scan), Vec::<String>::new());
    }

    /// Deleting the account's mail deletes all of these.
    #[tokio::test]
    async fn everything_in_other_folders_is_counted() {
        let dir = storage();
        let raw = dir.path().join("raw");
        let blob = save(&raw, 7, b"hello", 1_000);
        let account = raw.join("7");
        fs::write(account.join("backup.tar"), [0; 2_000]).unwrap();
        let photos = account.join("photos");
        fs::create_dir_all(photos.join("2026/empty/empty")).unwrap();
        fs::write(photos.join("a.jpg"), [0; 300]).unwrap();
        fs::write(photos.join("2026/b.jpg"), [0; 40]).unwrap();
        // Neither a message nor a partly written one here.
        save(&photos, 7, b"message", 9_000);
        fs::write(photos.join("2026/.x.bin.tmp"), "x").unwrap();
        // Links have no size, and what they lead to isn't counted.
        symlink(&account, photos.join("2026/link")).unwrap();
        symlink(&blob, photos.join("file-link")).unwrap();
        // Also deeper than messages are.
        fs::create_dir(blob.with_file_name("notes")).unwrap();
        fs::write(blob.with_file_name("notes").join("n.txt"), "note").unwrap();

        let scan = scan(dir.path()).await;

        let day = Some((UNIX_EPOCH + Duration::from_secs(1_000)).into());
        assert_eq!(
            scan.accounts[&7],
            AccountFiles {
                messages: 1,
                attachments: 0,
                bytes: 5 + 2_000 + 300 + 40 + 7 + 1 + 4,
                first_saved_at: day,
                last_saved_at: day,
                other_items: 9,
            }
        );
        assert_eq!(scan.unexpected, []);
    }

    /// As deep as a path can be on macOS. Folders must not all be open at once:
    /// a program may have only 256 open files there.
    #[tokio::test]
    async fn other_folders_may_be_very_deep() {
        let dir = storage();
        let mut deepest = dir.path().join("raw/7/deep");
        while deepest.as_os_str().len() < 1_000 {
            deepest.push("d");
        }
        fs::create_dir_all(&deepest).unwrap();
        fs::write(deepest.join("f"), "deep").unwrap();
        for folder in deepest.ancestors().skip(1).step_by(50).take(5) {
            fs::create_dir(folder.join("e")).unwrap();
        }

        let scan = scan(dir.path()).await;

        assert_eq!((scan.accounts[&7].other_items, scan.accounts[&7].bytes), (6, 4));
    }

    #[tokio::test]
    async fn names_that_are_not_account_folders_are_unexpected() {
        let dir = storage();
        let raw = dir.path().join("raw");
        for name in ["007", "+7", "0", "9223372036854775808", "old\n\x1b[2Jbackup"] {
            save(&raw.join(name), 7, b"hello", 1_000);
        }
        fs::write(raw.join("8"), "a file").unwrap();
        fs::write(dir.path().join("attachments").join("notes.txt"), "a file").unwrap();
        // Beside the two folders isn't looked at: it can hold the database.
        fs::create_dir(dir.path().join("7")).unwrap();

        let scan = scan(dir.path()).await;

        assert!(scan.accounts.is_empty(), "{:?}", scan.accounts);
        assert_eq!(
            names(&scan),
            [
                "attachments/notes.txt",
                "raw/+7",
                "raw/0",
                "raw/007",
                "raw/8",
                "raw/9223372036854775808",
                r"raw/old\n\u{1b}[2Jbackup",
            ]
        );
    }

    #[tokio::test]
    async fn the_write_test_is_expected_only_as_a_file_beside_the_accounts() {
        let dir = storage();
        let (raw, attachments) = (dir.path().join("raw"), dir.path().join("attachments"));
        for root in [&raw, &attachments] {
            fs::write(root.join(".mailkeep-write-test"), "ok").unwrap();
        }
        assert_eq!(scan(dir.path()).await, StorageScan::default());

        fs::remove_file(attachments.join(".mailkeep-write-test")).unwrap();
        fs::create_dir(attachments.join(".mailkeep-write-test")).unwrap();
        assert_eq!(names(&scan(dir.path()).await), ["attachments/.mailkeep-write-test"]);
    }

    #[tokio::test]
    async fn links_are_never_followed() {
        let elsewhere = TempDir::new().unwrap();
        let target = save(elsewhere.path(), 7, b"hello", 1_000);
        let dir = storage();
        let raw = dir.path().join("raw");
        let hash = target.file_name().unwrap();
        symlink(elsewhere.path().join("7"), raw.join("1")).unwrap();
        symlink(elsewhere.path(), raw.join("old-backup")).unwrap();
        symlink(elsewhere.path().join("gone"), raw.join("dangling")).unwrap();
        fs::create_dir_all(raw.join("2")).unwrap();
        symlink(elsewhere.path().join("7/2c"), raw.join("2/2c")).unwrap();
        fs::create_dir_all(raw.join("3/2c")).unwrap();
        symlink(elsewhere.path().join("7/2c/f2"), raw.join("3/2c/f2")).unwrap();
        fs::create_dir_all(raw.join("4/2c/f2")).unwrap();
        symlink(&target, raw.join("4/2c/f2").join(hash)).unwrap();

        let scan = scan(dir.path()).await;

        assert_eq!(names(&scan), ["raw/1 (link)", "raw/dangling (link)", "raw/old-backup (link)"]);
        assert_eq!(scan.accounts.keys().copied().collect::<Vec<_>>(), [2, 3, 4]);
        for files in scan.accounts.values() {
            assert_eq!((files.messages, files.bytes, files.other_items), (0, 0, 1));
        }
        assert!(target.is_file());
    }

    #[tokio::test]
    async fn an_item_in_the_place_of_an_account_folder_names_the_account() {
        let elsewhere = TempDir::new().unwrap();
        let dir = storage();
        let (raw, attachments) = (dir.path().join("raw"), dir.path().join("attachments"));
        symlink(elsewhere.path(), raw.join("7")).unwrap();
        save(&attachments, 7, b"hello", 1_000);
        fs::write(attachments.join("8"), "a file").unwrap();
        symlink(elsewhere.path(), raw.join("007")).unwrap();
        fs::write(raw.join("notes.txt"), "a file").unwrap();

        let scan = scan(dir.path()).await;

        assert_eq!(scan.accounts.keys().copied().collect::<Vec<_>>(), [7]);
        let found: Vec<_> = scan.unexpected.iter().map(|item| (item.to_string(), item.account_id)).collect();
        let expected = [
            ("attachments/8", Some(8)),
            ("raw/007 (link)", None),
            ("raw/7 (link)", Some(7)),
            ("raw/notes.txt", None),
        ];
        assert_eq!(found, expected.map(|(name, id)| (name.to_owned(), id)));
    }

    #[tokio::test]
    async fn the_storage_folder_and_its_two_folders_may_be_links() {
        let dir = storage();
        let elsewhere = TempDir::new().unwrap();
        fs::remove_dir(dir.path().join("attachments")).unwrap();
        symlink(elsewhere.path(), dir.path().join("attachments")).unwrap();
        save(elsewhere.path(), 7, b"hello", 1_000);
        let link = TempDir::new().unwrap();
        symlink(dir.path(), link.path().join("library")).unwrap();

        let scan = scan(&link.path().join("library")).await;

        assert_eq!(scan.accounts[&7].attachments, 1);
    }

    #[tokio::test]
    async fn opening_fails_and_creates_nothing_when_a_folder_is_missing() {
        for present in [None, Some("raw"), Some("attachments")] {
            let dir = TempDir::new().unwrap();
            if let Some(name) = present {
                fs::create_dir(dir.path().join(name)).unwrap();
            }
            let before = tree(dir.path());

            let err = open_filesystem_storage_scan(dir.path()).await.err().unwrap();

            assert!(matches!(err, StorageOpenError::NotFound { .. }), "{err:?}");
            assert_eq!(err.to_string(), format!("Storage not found at {}", dir.path().display()));
            assert_eq!(tree(dir.path()), before);
        }
    }

    #[tokio::test]
    async fn opening_fails_when_there_is_no_storage_folder() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("library");
        let err = open_filesystem_storage_scan(&missing).await.err().unwrap();
        assert!(matches!(err, StorageOpenError::NotFound { .. }), "{err:?}");
        assert!(!missing.exists());

        fs::write(&missing, "a file").unwrap();
        let err = open_filesystem_storage_scan(&missing).await.err().unwrap();
        assert!(matches!(err, StorageOpenError::NotFound { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn opening_fails_when_raw_is_a_file() {
        let dir = storage();
        fs::remove_dir(dir.path().join("raw")).unwrap();
        fs::write(dir.path().join("raw"), "a file").unwrap();
        let err = open_filesystem_storage_scan(dir.path()).await.err().unwrap();
        assert!(matches!(err, StorageOpenError::NotFound { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn storage_that_disappears_after_opening_is_an_error() {
        let dir = storage();
        let scanner = open_filesystem_storage_scan(dir.path()).await.unwrap();
        let attachments = dir.path().join("attachments");
        fs::remove_dir(&attachments).unwrap();

        let err = scanner.scan().await.unwrap_err();

        assert!(matches!(err, Error::StorageUnavailable(_)), "{err}");
        assert!(err.to_string().contains(attachments.to_str().unwrap()), "{err}");
    }

    #[tokio::test]
    async fn an_unreadable_folder_is_an_error_that_names_it() {
        let dir = storage();
        let raw = dir.path().join("raw");
        let blob = save(&raw, 7, b"hello", 1_000);
        let photos = raw.join("7/photos/2026");
        fs::create_dir_all(&photos).unwrap();
        fs::write(photos.join("a.jpg"), "a").unwrap();
        // Unreadable, then readable but without access to what it lists.
        for mode in [0o000, 0o444] {
            for folder in blob.ancestors().skip(1).take(4).chain([&*photos]) {
                fs::set_permissions(folder, fs::Permissions::from_mode(mode)).unwrap();
                let result = try_scan(dir.path()).await;
                fs::set_permissions(folder, fs::Permissions::from_mode(0o755)).unwrap();

                let err = result.unwrap_err();
                assert!(matches!(err, Error::StorageUnavailable(_)), "{err}");
                assert!(err.to_string().contains(folder.to_str().unwrap()), "{err}");
                assert!(err.to_string().contains("Permission denied"), "{err}");
            }
        }
    }

    /// `raw/` in this storage.
    fn raw_folder(dir: &TempDir) -> Folder {
        Folder::root(dir.path().join("raw"))
    }

    fn child(folder: &Folder, name: &str) -> Folder {
        folder.child(OsStr::new(name))
    }

    /// An account whose only message is in a folder at `raw/7/2c/f2`, and a
    /// copy of it elsewhere.
    fn storage_and_copy() -> (TempDir, TempDir) {
        let (dir, copy) = (storage(), TempDir::new().unwrap());
        save(&dir.path().join("raw"), 7, b"hello", 1_000);
        save(copy.path(), 7, b"hello", 1_000);
        (dir, copy)
    }

    #[test]
    fn a_folder_replaced_by_a_link_before_it_is_opened_is_an_error() {
        // The folder being read itself, then one above it.
        for replaced in ["7/2c", "7"] {
            let (dir, copy) = storage_and_copy();
            let root = raw_folder(&dir);
            let shard = child(&child(&root, "7"), "2c");
            fs::remove_dir_all(root.path.join(replaced)).unwrap();
            symlink(copy.path().join(replaced), root.path.join(replaced)).unwrap();

            let err = shard.read(|_, _| panic!("read through a link")).unwrap_err();

            assert!(matches!(err, Error::StorageUnavailable(_)), "{err}");
            assert!(err.to_string().contains("raw/7"), "{err}");
            assert!(err.to_string().contains("replaced during the scan"), "{err}");
        }
    }

    #[test]
    fn a_folder_replaced_by_a_link_while_it_is_read_is_an_error() {
        let (dir, copy) = storage_and_copy();
        let root = raw_folder(&dir);
        let account = child(&root, "7");

        let err = account
            .read(|_, _| {
                fs::remove_dir_all(&account.path).unwrap();
                symlink(copy.path().join("7"), &account.path).unwrap();
                Ok(())
            })
            .unwrap_err();

        assert!(err.to_string().contains("replaced during the scan"), "{err}");
    }

    #[test]
    fn folders_that_vanish_are_gone_but_not_an_error() {
        let (dir, _copy) = storage_and_copy();
        let root = raw_folder(&dir);
        let account = child(&root, "7");

        // While it's read, then before it's opened.
        let still_there = account.read(|_, _| {
            fs::remove_dir_all(&account.path).unwrap();
            Ok(())
        });
        assert!(!still_there.unwrap());
        assert!(!account.read(|_, _| panic!("nothing to read")).unwrap());
    }

    #[test]
    fn a_file_that_vanishes_is_not_counted_and_not_an_error() {
        let dir = storage();
        let root = raw_folder(&dir);
        let blob = save(&root.path, 7, b"hello", 1_000);
        let shard = child(&child(&child(&root, "7"), "2c"), "f2");
        assert_eq!(blob.parent(), Some(&*shard.path));

        let still_there = shard.read(|entry, _| {
            fs::remove_file(entry.path()).unwrap();
            shard.unless_entry_gone(&entry.metadata().unwrap_err())
        });

        assert!(still_there.unwrap());
    }

    #[test]
    fn an_item_directly_under_a_root_may_vanish_but_not_be_unreadable() {
        let dir = storage();
        let root = raw_folder(&dir);

        root.unless_entry_gone(&io::ErrorKind::NotFound.into()).unwrap();

        let err = root.unless_entry_gone(&io::ErrorKind::PermissionDenied.into()).unwrap_err();
        assert!(err.to_string().contains(root.path.to_str().unwrap()), "{err}");
    }

    /// Each round removes account 7 at a different moment of a scan. When the
    /// removal misses the scan the round still passes, so timing can't fail it.
    #[tokio::test]
    async fn removing_an_account_during_a_scan_never_disturbs_the_result() {
        const FILES: u64 = 200;
        const ROUNDS: u32 = 20;
        let (dir, elsewhere) = (storage(), TempDir::new().unwrap());
        let raw = dir.path().join("raw");
        let account = raw.join("7");
        // All in one folder, so that many are listed before they're looked at.
        let fill = || {
            let shard = account.join("2c").join("f2");
            fs::create_dir_all(&shard).unwrap();
            for i in 0..FILES {
                fs::write(shard.join(format!("2cf2{i:060x}.bin")), "x").unwrap();
            }
        };
        fill();
        save(&raw, 8, b"hello", 1_000);
        save(&dir.path().join("attachments"), 8, b"attached", 2_000);
        let start = Instant::now();
        let undisturbed = scan(dir.path()).await;
        let scan_time = start.elapsed();
        assert_eq!(undisturbed.accounts[&7].messages, FILES);

        for round in 0..ROUNDS {
            // Moved away whole, or deleted file by file. The files go in the
            // opposite order to the scan's, so that the two must meet.
            let whole = round % 2 == 0;
            let delay = scan_time * round / ROUNDS;
            let (from, to) = (account.clone(), elsewhere.path().join("7"));
            let mut files: Vec<_> = fs::read_dir(account.join("2c/f2")).unwrap().map(|entry| entry.unwrap().path()).collect();
            files.reverse();
            let remover = thread::spawn(move || {
                let start = Instant::now();
                while start.elapsed() < delay {
                    hint::spin_loop();
                }
                if whole {
                    return fs::rename(from, to);
                }
                files.iter().try_for_each(fs::remove_file)?;
                fs::remove_dir_all(from)
            });
            let result = try_scan(dir.path()).await;
            remover.join().unwrap().unwrap();

            let scan = result.unwrap();
            assert_eq!(scan.accounts[&8], undisturbed.accounts[&8]);
            assert_eq!(scan.unexpected, []);
            // Still there after it was read, so read in full; otherwise left
            // out.
            if whole && let Some(files) = scan.accounts.get(&7) {
                assert_eq!(files.messages, FILES);
            }
            if whole {
                fs::rename(elsewhere.path().join("7"), &account).unwrap();
            } else {
                fill();
            }
        }
    }

    #[test]
    fn a_root_that_vanishes_while_it_is_read_is_an_error() {
        let (dir, _copy) = storage_and_copy();
        let root = raw_folder(&dir);

        let err = root
            .read(|_, _| {
                fs::remove_dir_all(&root.path).unwrap();
                Ok(())
            })
            .unwrap_err();

        assert!(matches!(err, Error::StorageUnavailable(_)), "{err}");
        assert!(err.to_string().contains(root.path.to_str().unwrap()), "{err}");
    }

    #[test]
    fn printable_escapes_what_could_garble_the_output() {
        for name in ["old-backup", "it's \"mine\"", "Größe 📬"] {
            assert_eq!(printable(OsStr::new(name)), name);
        }
        assert_eq!(printable(OsStr::new("a\r\n\t\x1b[31m\u{7f}\u{9b}")), r"a\r\n\t\u{1b}[31m\u{7f}\u{9b}");
        assert_eq!(printable(OsStr::new("\u{202e}txt\u{2028}")), r"\u{202e}txt\u{2028}");
        assert_eq!(printable(OsStr::new(r"a\'b")), r"a\\'b");
        assert_eq!(printable(OsStr::from_bytes(b"caf\xe9\xff.txt")), r"caf\xe9\xff.txt");
    }
}

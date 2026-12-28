use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use mk_core::{Error, crypto::Ciphertext};
use tokio::task;

use crate::path::missing_root;

/// Atomic durable write protocol, for a `path` below `root`:
///
/// 1. create the missing folders below `root`, then `.<name>.<random hex>.tmp`
///    next to `path`, and write all bytes
/// 2. `sync_all()` the tmp file (contents durable)
/// 3. atomic `rename(tmp, path)`
/// 4. `sync_all()` the parent dir (dirent durable)
///
/// If a step up to the rename fails, the tmp file is deleted. If only the last
/// one does, the complete file stays at `path`, but this still fails.
///
/// Several writers of one `path`, also in other processes, each rename their
/// own complete file into place. The last one stays.
///
/// The write also runs to its end if the caller is dropped. Only one that still
/// waits for a thread when the runtime stops never starts.
///
/// `root` itself is never created: without it, the storage isn't mounted, and
/// this returns `Error::StorageUnavailable(_)`. Any other io failure is an
/// `Error::Infrastructure(_)`.
pub(crate) async fn atomic_write_all(root: PathBuf, path: PathBuf, content: Ciphertext) -> Result<(), Error> {
    write_in_background(DiskSteps, root, path, content).await
}

/// How many hex digits [`tmp_name`] adds.
pub(crate) const TMP_RANDOM_LEN: usize = 32;

/// `scan::is_partly_written` must accept this.
fn tmp_name(file_name: &str) -> String {
    format!(".{file_name}.{:0TMP_RANDOM_LEN$x}.tmp", rand::random::<u128>())
}

/// The steps of a write that tests can make fail.
trait Steps: Send + 'static {
    fn write(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        file.write_all(bytes)
    }

    fn sync(&self, file: &File) -> io::Result<()> {
        file.sync_all()
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        File::open(dir)?.sync_all()
    }
}

struct DiskSteps;

impl Steps for DiskSteps {}

async fn write_in_background(steps: impl Steps, root: PathBuf, path: PathBuf, content: Ciphertext) -> Result<(), Error> {
    // Not tokio's `fs::File`: its `write_all` returns before the last part is
    // written, and its `sync_all` hides that part's error.
    task::spawn_blocking(move || write(&steps, &root, &path, content.as_bytes()))
        .await
        .map_err(|e| Error::Infrastructure(format!("file write stopped: {e}")))?
}

fn write(steps: &impl Steps, root: &Path, path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::Infrastructure(format!("path has no parent: {}", path.display())))?;
    let file_name = path
        .file_name()
        .ok_or_else(|| Error::Infrastructure(format!("path has no file name: {}", path.display())))?;
    let tmp = parent.join(tmp_name(&file_name.to_string_lossy()));

    create_folders(root, parent)
        .and_then(|()| write_via(steps, &tmp, path, parent, bytes))
        .map_err(|e| match e.kind() {
            io::ErrorKind::NotFound if matches!(root.try_exists(), Ok(false)) => missing_root(root),
            _ => Error::Infrastructure(e.to_string()),
        })
}

/// Creates `folder` and those above it, up to but not including `root`.
///
/// One at a time from the top, so that this fails if `root` disappears
/// meanwhile. `create_dir_all` would create that too.
fn create_folders(root: &Path, folder: &Path) -> io::Result<()> {
    if folder.is_dir() {
        return Ok(());
    }
    let mut path = root.to_path_buf();
    for name in folder.strip_prefix(root).map_err(io::Error::other)? {
        path.push(name);
        match fs::create_dir(&path) {
            Err(e) if !path.is_dir() => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

fn write_via(steps: &impl Steps, tmp: &Path, path: &Path, parent: &Path, bytes: &[u8]) -> io::Result<()> {
    // If this fails because `tmp` exists, it belongs to another writer.
    let mut file = File::create_new(tmp)?;
    let written = steps.write(&mut file, bytes).and_then(|()| steps.sync(&file));
    drop(file);
    if let Err(e) = written.and_then(|()| steps.rename(tmp, path)) {
        // The first error is the one to report, also if this fails.
        let _ = fs::remove_file(tmp);
        return Err(e);
    }
    steps.sync_dir(parent)
}

#[cfg(test)]
mod tests {
    use std::{io::Read, sync::mpsc, time::Duration};

    use mk_core::types::ContentHash;
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    use super::*;
    use crate::scan::is_partly_written;

    const CONTENT: &[u8] = b"an encrypted message";

    fn content() -> Ciphertext {
        Ciphertext::from_raw(CONTENT.to_vec())
    }

    fn names(dir: &TempDir) -> Vec<String> {
        let name = |e: io::Result<fs::DirEntry>| e.unwrap().file_name().into_string().unwrap();
        fs::read_dir(dir.path()).unwrap().map(name).collect()
    }

    #[derive(Clone, Copy, Debug)]
    enum FailAt {
        /// After this many bytes are written.
        Write(usize),
        Sync,
        Rename,
        /// The same, but the tmp file is gone, so deleting it fails too.
        RenameAndDelete,
        SyncDir,
    }

    impl Steps for FailAt {
        fn write(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
            match *self {
                Self::Write(count) => {
                    file.write_all(&bytes[..count])?;
                    Err(io::Error::other("write failed"))
                }
                _ => file.write_all(bytes),
            }
        }

        fn sync(&self, file: &File) -> io::Result<()> {
            match self {
                Self::Sync => Err(io::Error::other("sync failed")),
                _ => file.sync_all(),
            }
        }

        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            match self {
                Self::Rename => Err(io::Error::other("rename failed")),
                Self::RenameAndDelete => {
                    fs::remove_file(from)?;
                    Err(io::Error::other("rename failed"))
                }
                _ => fs::rename(from, to),
            }
        }

        fn sync_dir(&self, dir: &Path) -> io::Result<()> {
            match self {
                Self::SyncDir => Err(io::Error::other("folder sync failed")),
                _ => File::open(dir)?.sync_all(),
            }
        }
    }

    #[tokio::test]
    async fn failed_step_is_reported_and_changes_nothing() {
        for (step, message) in [
            (FailAt::Write(0), "write failed"),
            (FailAt::Write(CONTENT.len() / 2), "write failed"),
            (FailAt::Write(CONTENT.len() - 1), "write failed"),
            (FailAt::Sync, "sync failed"),
            (FailAt::Rename, "rename failed"),
            (FailAt::RenameAndDelete, "rename failed"),
        ] {
            let dir = TempDir::new().unwrap();

            let result = write_in_background(step, dir.path().into(), dir.path().join("a.bin"), content()).await;

            assert!(matches!(&result, Err(Error::Infrastructure(e)) if e == message), "{step:?}: {result:?}");
            assert!(names(&dir).is_empty(), "{step:?}: {:?}", names(&dir));

            let path = dir.path().join("a.bin");
            fs::write(&path, "cut off").unwrap();

            write_in_background(step, dir.path().into(), path.clone(), content()).await.unwrap_err();

            assert_eq!(names(&dir), ["a.bin"], "{step:?}");
            assert_eq!(fs::read(path).unwrap(), b"cut off", "{step:?}");
        }
    }

    #[tokio::test]
    async fn failed_folder_sync_is_reported_but_keeps_the_complete_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("a.bin");

        let result = write_in_background(FailAt::SyncDir, dir.path().into(), path.clone(), content()).await;

        assert!(matches!(&result, Err(Error::Infrastructure(e)) if e == "folder sync failed"), "{result:?}");
        assert_eq!(names(&dir), ["a.bin"]);
        assert_eq!(fs::read(path).unwrap(), CONTENT);
    }

    /// The storage is unmounted after the write, which leaves an empty folder.
    struct Disappears(PathBuf);

    impl Steps for Disappears {
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            fs::remove_dir_all(&self.0)?;
            fs::create_dir(&self.0)?;
            fs::rename(from, to)
        }
    }

    #[tokio::test]
    async fn storage_that_disappears_during_a_write_is_reported_and_not_filled() {
        let dir = TempDir::new().unwrap();
        let (steps, root) = (Disappears(dir.path().into()), dir.path().join("raw"));
        fs::create_dir(&root).unwrap();

        let result = write_in_background(steps, root.clone(), root.join("7/2c/f2/a.bin"), content()).await;

        assert!(matches!(result, Err(Error::StorageUnavailable(_))), "{result:?}");
        assert_eq!(names(&dir), [""; 0]);
    }

    #[test]
    fn only_folders_below_the_root_are_created() {
        let dir = TempDir::new().unwrap();
        let root = dir.path().join("raw");
        let folder = root.join("7/2c/f2");

        assert_eq!(create_folders(&root, &folder).unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(names(&dir), [""; 0]);

        fs::create_dir_all(root.join("7")).unwrap();
        for _ in 0..2 {
            create_folders(&root, &folder).unwrap();
            assert!(folder.is_dir());
        }
    }

    struct Panics;

    impl Steps for Panics {
        fn write(&self, _file: &mut File, _bytes: &[u8]) -> io::Result<()> {
            panic!("a bug");
        }
    }

    #[tokio::test]
    async fn panic_is_reported_as_an_error() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("a.bin");

        let result = write_in_background(Panics, dir.path().into(), path.clone(), content()).await;

        assert!(matches!(result, Err(Error::Infrastructure(_))), "{result:?}");
        assert!(!path.exists());
    }

    /// Stops halfway through the write until it is released.
    struct Halfway {
        reached: mpsc::Sender<()>,
        released: mpsc::Receiver<()>,
    }

    impl Steps for Halfway {
        fn write(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
            let (first, rest) = bytes.split_at(bytes.len() / 2);
            file.write_all(first)?;
            self.reached.send(()).unwrap();
            self.released.recv().unwrap();
            file.write_all(rest)
        }
    }

    #[test]
    fn two_writers_of_one_file_both_succeed_and_it_is_always_complete() {
        let dir = TempDir::new().unwrap();
        let name = format!("{}.bin", ContentHash::compute(b"hello").as_hex());
        let path = dir.path().join(&name);
        // Dropped after `release`, or a failure here would wait forever.
        let runtime = Runtime::new().unwrap();
        let (reached, halfway) = mpsc::channel();
        let (release, released) = mpsc::channel();
        // As with encryption: the same content, but other bytes.
        let other = vec![b'x'; CONTENT.len()];

        let slow = runtime.spawn(write_in_background(Halfway { reached, released }, dir.path().into(), path.clone(), content()));
        halfway.recv().unwrap();
        let tmp = names(&dir);
        assert!(tmp.len() == 1 && is_partly_written("2c", "f2", &tmp[0]), "{tmp:?}");

        runtime
            .block_on(atomic_write_all(dir.path().into(), path.clone(), Ciphertext::from_raw(other.clone())))
            .unwrap();
        assert_eq!(fs::read(&path).unwrap(), other);
        let mut open = File::open(&path).unwrap();

        release.send(()).unwrap();
        runtime.block_on(slow).unwrap().unwrap();
        assert_eq!(fs::read(&path).unwrap(), CONTENT);
        assert_eq!(names(&dir), [name]);

        // A reader that opened the first file still gets all of it.
        let mut read = Vec::new();
        open.read_to_end(&mut read).unwrap();
        assert_eq!(read, other);
    }

    #[test]
    fn tmp_file_of_another_writer_is_neither_used_nor_deleted() {
        let dir = TempDir::new().unwrap();
        let (tmp, path) = (dir.path().join(".a.bin.tmp"), dir.path().join("a.bin"));
        fs::write(&tmp, "another writer's").unwrap();

        let err = write_via(&DiskSteps, &tmp, &path, dir.path(), CONTENT).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(names(&dir), [".a.bin.tmp"]);
        assert_eq!(fs::read(&tmp).unwrap(), b"another writer's");
    }

    #[test]
    fn real_write_reports_an_error() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("a");
        fs::write(&path, "").unwrap();
        let mut read_only = File::open(&path).unwrap();

        DiskSteps.write(&mut read_only, CONTENT).unwrap_err();
    }

    /// `/dev/null` accepts every write but can't be synced, on Linux and macOS.
    #[test]
    fn real_sync_reports_an_error() {
        let mut null = File::options().write(true).open("/dev/null").unwrap();

        DiskSteps.write(&mut null, CONTENT).unwrap();
        DiskSteps.sync(&null).unwrap_err();
    }

    #[test]
    fn call_dropped_halfway_still_finishes_the_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("a.bin");
        // Dropped after `release`, or a failure here would wait forever.
        let runtime = Runtime::new().unwrap();
        let (reached, halfway) = mpsc::channel();
        let (release, released) = mpsc::channel();

        let call = runtime.spawn(write_in_background(Halfway { reached, released }, dir.path().into(), path.clone(), content()));
        halfway.recv().unwrap();
        call.abort();
        assert!(runtime.block_on(call).unwrap_err().is_cancelled());
        release.send(()).unwrap();
        // Waits for the write.
        drop(runtime);

        assert_eq!(names(&dir), ["a.bin"]);
        assert_eq!(fs::read(path).unwrap(), CONTENT);
    }

    #[test]
    fn call_dropped_at_any_time_leaves_a_complete_file_or_nothing() {
        let bytes = vec![7; 1_900_000];
        for round in 0..40 {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("a.bin");
            let content = Ciphertext::from_raw(bytes.clone());
            let runtime = Runtime::new().unwrap();

            runtime.block_on(async {
                let _ = tokio::time::timeout(Duration::from_micros(round * 100), atomic_write_all(dir.path().into(), path.clone(), content)).await;
            });
            // Waits for a write that has started.
            drop(runtime);

            let names = names(&dir);
            assert!(names.is_empty() || names == ["a.bin"], "round {round}: {names:?}");
            assert!(names.is_empty() || fs::read(&path).unwrap() == bytes, "round {round}");
        }
    }
}

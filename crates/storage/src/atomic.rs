use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

use mk_core::{Error, crypto::Ciphertext};
use tokio::task;

/// Atomic durable write protocol:
///
/// 1. open `.<name>.tmp` next to `path`, write all bytes
/// 2. `sync_all()` the tmp file (contents durable)
/// 3. atomic `rename(tmp, path)`
/// 4. `sync_all()` the parent dir (dirent durable)
///
/// If a step up to the rename fails, the tmp file is deleted. If only the last
/// one does, the complete file stays at `path`, but this still fails.
///
/// A write that has started runs to its end, also if the caller is dropped.
///
/// Returns `Error::Infrastructure(_)` on any io failure.
pub(crate) async fn atomic_write_all(path: PathBuf, content: Ciphertext) -> Result<(), Error> {
    write_in_background(DiskSteps, path, content).await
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

async fn write_in_background(steps: impl Steps, path: PathBuf, content: Ciphertext) -> Result<(), Error> {
    // Not tokio's `fs::File`: its `write_all` returns before the last part is
    // written, and its `sync_all` hides that part's error.
    task::spawn_blocking(move || write(&steps, &path, content.as_bytes()))
        .await
        .map_err(|e| Error::Infrastructure(format!("file write stopped: {e}")))?
}

fn write(steps: &impl Steps, path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let parent = path
        .parent()
        .ok_or_else(|| Error::Infrastructure(format!("path has no parent: {}", path.display())))?;
    let file_name = path
        .file_name()
        .ok_or_else(|| Error::Infrastructure(format!("path has no file name: {}", path.display())))?;
    let tmp = parent.join(format!(".{}.tmp", file_name.to_string_lossy()));

    write_via(steps, &tmp, path, parent, bytes).map_err(|e| Error::Infrastructure(e.to_string()))
}

fn write_via(steps: &impl Steps, tmp: &Path, path: &Path, parent: &Path, bytes: &[u8]) -> io::Result<()> {
    fs::create_dir_all(parent)?;
    let mut file = File::create(tmp)?;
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
    use std::{sync::mpsc, time::Duration};

    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    use super::*;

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
    async fn failed_step_is_reported_and_leaves_nothing() {
        for (step, message) in [
            (FailAt::Write(0), "write failed"),
            (FailAt::Write(CONTENT.len() / 2), "write failed"),
            (FailAt::Write(CONTENT.len() - 1), "write failed"),
            (FailAt::Sync, "sync failed"),
            (FailAt::Rename, "rename failed"),
            (FailAt::RenameAndDelete, "rename failed"),
        ] {
            let dir = TempDir::new().unwrap();

            let result = write_in_background(step, dir.path().join("a.bin"), content()).await;

            assert!(matches!(&result, Err(Error::Infrastructure(e)) if e == message), "{step:?}: {result:?}");
            assert!(names(&dir).is_empty(), "{step:?}: {:?}", names(&dir));
        }
    }

    #[tokio::test]
    async fn failed_folder_sync_is_reported_but_keeps_the_complete_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("a.bin");

        let result = write_in_background(FailAt::SyncDir, path.clone(), content()).await;

        assert!(matches!(&result, Err(Error::Infrastructure(e)) if e == "folder sync failed"), "{result:?}");
        assert_eq!(names(&dir), ["a.bin"]);
        assert_eq!(fs::read(path).unwrap(), CONTENT);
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

        let result = write_in_background(Panics, path.clone(), content()).await;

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
    fn call_dropped_halfway_still_finishes_the_file() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("a.bin");
        let (reached, halfway) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let runtime = Runtime::new().unwrap();

        let call = runtime.spawn(write_in_background(Halfway { reached, released }, path.clone(), content()));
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
                let _ = tokio::time::timeout(Duration::from_micros(round * 100), atomic_write_all(path.clone(), content)).await;
            });
            // Waits for a write that has started.
            drop(runtime);

            let names = names(&dir);
            assert!(names.is_empty() || names == ["a.bin"], "round {round}: {names:?}");
            assert!(names.is_empty() || fs::read(&path).unwrap() == bytes, "round {round}");
        }
    }
}

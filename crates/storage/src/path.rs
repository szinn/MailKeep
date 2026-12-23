use std::path::{Path, PathBuf};

use mk_core::{Error, account::AccountId, types::ContentHash};
use tokio::fs;

/// Build the per-account shard path for a given content hash:
/// `<root>/<account_id>/<ab>/<cd>/<hex>.bin`.
pub(crate) fn blob_path(root: &Path, account_id: AccountId, hash: &ContentHash) -> PathBuf {
    let (ab, cd) = hash.shard_dirs();
    root.join(account_id.to_string()).join(ab).join(cd).join(format!("{}.bin", hash.as_hex()))
}

/// Build the per-account root directory: `<root>/<account_id>`.
pub(crate) fn account_root(root: &Path, account_id: AccountId) -> PathBuf {
    root.join(account_id.to_string())
}

/// Remove everything under `<root>/<account_id>`.
///
/// An account with nothing stored is a success, but only while `root` itself
/// still exists. Without it (e.g. the volume is gone) the account's files can't
/// be shown to be removed, so this returns `Error::StorageUnavailable`.
pub(crate) async fn remove_account_root(root: &Path, account_id: AccountId) -> Result<(), Error> {
    match fs::remove_dir_all(account_root(root, account_id)).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => match fs::try_exists(root).await {
            Ok(true) => Ok(()),
            Ok(false) => Err(Error::StorageUnavailable(format!("storage directory {} is missing", root.display()))),
            Err(e) => Err(Error::StorageUnavailable(format!("checking storage directory {}: {e}", root.display()))),
        },
        Err(e) => Err(Error::Infrastructure(e.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_path_uses_two_level_shard_lowercase() {
        let hash = ContentHash::compute(b"hello");
        let path = blob_path(Path::new("/data/raw"), 42, &hash);
        let s = path.to_string_lossy();
        assert!(s.starts_with("/data/raw/42/2c/f2/"));
        assert!(s.ends_with(".bin"));
        assert!(s.contains(&hash.as_hex()));
    }

    #[test]
    fn account_root_is_root_slash_id() {
        let p = account_root(Path::new("/data/raw"), 7);
        assert_eq!(p, Path::new("/data/raw/7"));
    }
}

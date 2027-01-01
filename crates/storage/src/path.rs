use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
};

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

/// The account whose folder has this name, if it's exactly the name
/// [`account_root`] gives it. Rust also parses `007` and `+7` as 7, but those
/// folders aren't account 7's.
pub(crate) fn parse_account_dir(name: &OsStr) -> Option<AccountId> {
    let id: AccountId = name.to_str()?.parse().ok()?;
    let valid = (1..=i64::MAX as AccountId).contains(&id) && name == id.to_string().as_str();
    valid.then_some(id)
}

/// The hash for which [`blob_path`] names a file `name` in the folder
/// `<ab>/<cd>`, if there is one.
pub(crate) fn parse_blob_name(ab: &str, cd: &str, name: &str) -> Option<ContentHash> {
    let hex = name.strip_suffix(".bin")?;
    let hash = ContentHash::from_hex(hex).ok()?;
    // Parsing also accepts uppercase, which storage never writes.
    (hash.as_hex() == hex && hash.shard_dirs() == (ab.to_owned(), cd.to_owned())).then_some(hash)
}

/// Whether this can be the `<ab>` or `<cd>` of a [`blob_path`].
pub(crate) fn is_shard_name(name: &str) -> bool {
    name.len() == 2 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The error if `root`, which is `raw/` or `attachments/`, is missing. Names it
/// without the server's own path, because account owners see this.
pub(crate) fn missing_root(root: &Path) -> Error {
    let name = root.file_name().unwrap_or_default().display();
    Error::StorageUnavailable(format!("the folder {name} is missing. Check that the mail storage is mounted."))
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
            Ok(false) => Err(missing_root(root)),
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

    #[test]
    fn account_dir_is_accepted_only_as_storage_writes_it() {
        for id in [1, 7, i64::MAX as u64] {
            let root = account_root(Path::new("raw"), id);
            assert_eq!(parse_account_dir(root.file_name().unwrap()), Some(id));
        }
        for name in [
            "",
            "0",
            "007",
            "+7",
            "-7",
            " 7",
            "7 ",
            "7.0",
            "0x7",
            "٧",
            "A_7",
            "text",
            "9223372036854775808",
            "18446744073709551615",
            "99999999999999999999",
        ] {
            assert_eq!(parse_account_dir(OsStr::new(name)), None, "{name:?}");
        }
    }

    #[test]
    fn shard_name_is_two_lowercase_hex_digits() {
        for name in ["00", "2c", "ff"] {
            assert!(is_shard_name(name), "{name:?}");
        }
        for name in ["", "2", "2cf", "2C", "2g", "+2", "é"] {
            assert!(!is_shard_name(name), "{name:?}");
        }
    }

    #[test]
    fn blob_name_is_accepted_only_as_storage_writes_it() {
        let hash = ContentHash::compute(b"hello");
        let path = blob_path(Path::new("raw"), 7, &hash);
        let name = path.file_name().unwrap().to_str().unwrap();
        assert_eq!(parse_blob_name("2c", "f2", name), Some(hash));

        assert_eq!(parse_blob_name("2c", "f3", name), None, "wrong folder");
        assert_eq!(parse_blob_name("2d", "f2", name), None, "wrong folder");
        assert_eq!(parse_blob_name("2c", "f2", &name.to_uppercase()), None);
        assert_eq!(parse_blob_name("2c", "f2", &name.replace("2cf", "2CF")), None);
        assert_eq!(parse_blob_name("2c", "f2", name.trim_end_matches(".bin")), None);
        assert_eq!(parse_blob_name("2c", "f2", &format!("{name}.bak")), None);
        assert_eq!(parse_blob_name("2c", "f2", &format!(".{name}.tmp")), None);
        assert_eq!(parse_blob_name("2c", "f2", "2cf2.bin"), None);
    }
}

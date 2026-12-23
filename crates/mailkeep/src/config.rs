use std::{
    env,
    ffi::OsString,
    path::{Path, PathBuf},
};

use mk_frontend::{FrontendConfig, OidcConfig};
use serde::{Deserialize, de::DeserializeOwned};

use crate::error::Error;

#[derive(Debug, Deserialize)]
pub struct Config {
    pub metadata_path: PathBuf,
    pub storage_path: PathBuf,
    pub encryption_secret: String,
    #[serde(default)]
    pub frontend: FrontendConfig,
    #[serde(default)]
    pub oidc: OidcConfig,
    #[serde(default = "default_job_concurrency")]
    pub job_concurrency: usize,
    /// Interval (seconds) between IMAP poll passes over non-IDLE folders.
    /// Env: `MAILKEEP__IMAP_POLL_INTERVAL_SECS`.
    #[serde(default = "default_imap_poll_interval_secs")]
    pub imap_poll_interval_secs: u64,
}

fn default_job_concurrency() -> usize {
    1
}

fn default_imap_poll_interval_secs() -> u64 {
    300
}

impl Config {
    pub fn load() -> Result<Self, Error> {
        load(config::Environment::default())
    }
}

/// Where MailKeep keeps its data. The same settings as in [`Config`], for a
/// command that needs no others and must work whatever those are.
#[derive(Debug, Deserialize)]
pub struct DataPaths {
    pub metadata_path: PathBuf,
    pub storage_path: PathBuf,
}

impl DataPaths {
    pub fn load() -> Result<Self, Error> {
        Self::from_variables(env::vars_os())
    }

    fn from_variables(variables: impl Iterator<Item = (OsString, OsString)>) -> Result<Self, Error> {
        // Text only: any other value is an error, which would show the value,
        // and that may be the encryption secret.
        let text = variables.filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)));
        load(config::Environment::default().source(Some(text.collect())))
    }
}

fn load<T: DeserializeOwned>(environment: config::Environment) -> Result<T, Error> {
    let config = config::Config::builder()
        .add_source(environment.prefix("MAILKEEP").try_parsing(true).separator("__"))
        .build()?;

    Ok(config.try_deserialize()?)
}

/// The connection string of MailKeep's database. The server and every command
/// must use this one, so that they open the same file.
#[must_use]
pub fn database_url(metadata_path: &Path) -> String {
    format!("sqlite:///{}/mailkeep.db?mode=rwc", metadata_path.to_string_lossy())
}

#[cfg(test)]
mod tests {
    use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

    use super::*;

    fn paths(settings: &[(&str, &[u8])]) -> Result<DataPaths, Error> {
        DataPaths::from_variables(settings.iter().map(|(name, value)| (name.into(), OsStr::from_bytes(value).into())))
    }

    #[test]
    fn data_paths_need_no_other_setting() {
        let needed: [(&str, &[u8]); 2] = [("MAILKEEP__METADATA_PATH", b"/config"), ("MAILKEEP__STORAGE_PATH", b"/library")];
        let wrong: [(&str, &[u8]); 3] = [
            ("MAILKEEP__ENCRYPTION_SECRET", b"not UTF-8: \xff"),
            ("MAILKEEP__FRONTEND__LISTEN_PORT", b"none"),
            ("MAILKEEP__JOB_CONCURRENCY", b"-1"),
        ];
        for settings in [needed.to_vec(), [&needed[..], &wrong[..]].concat()] {
            let paths = paths(&settings).unwrap();
            assert_eq!((paths.metadata_path, paths.storage_path), ("/config".into(), "/library".into()));
        }
        assert!(paths(&needed[..1]).unwrap_err().to_string().contains("storage_path"));
    }

    #[test]
    fn the_database_is_in_the_metadata_folder() {
        assert_eq!(database_url(Path::new("/config")), "sqlite:////config/mailkeep.db?mode=rwc");
    }
}

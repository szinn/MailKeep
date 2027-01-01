use std::{
    env,
    ffi::OsString,
    path::{Path, PathBuf},
};

use mk_frontend::{FrontendConfig, OidcConfig};
use secrecy::SecretString;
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

/// What is needed to read the stored mail.
///
/// Has no `Debug`, so that the secret can't get into an output by mistake.
pub struct ArchiveSettings {
    pub paths: DataPaths,
    /// As the server uses it, which may not be as it was written: the loader
    /// takes `0012345` for a number, and makes it `12345`.
    pub encryption_secret: SecretString,
}

impl ArchiveSettings {
    pub fn load() -> Result<Self, Error> {
        Self::from_variables(env::vars_os())
    }

    fn from_variables(variables: impl Iterator<Item = (OsString, OsString)>) -> Result<Self, Error> {
        let variables: Vec<_> = variables.collect();
        Ok(Self {
            encryption_secret: load_secret(&variables)?,
            paths: DataPaths::from_variables(variables.into_iter())?,
        })
    }
}

fn load_secret(variables: &[(OsString, OsString)]) -> Result<SecretString, Error> {
    #[derive(Deserialize)]
    struct Setting {
        encryption_secret: String,
    }

    // The loader ignores case too.
    let values = variables.iter().filter(|(name, _)| name.eq_ignore_ascii_case("MAILKEEP__ENCRYPTION_SECRET"));
    let text = values.map(|(_, value)| Some(("MAILKEEP__ENCRYPTION_SECRET".to_owned(), value.to_str()?.to_owned())));
    let text = text.collect::<Option<_>>().ok_or(Error::EncryptionSecretNotText)?;
    // It accepts any text, so the only possible error is that there is none.
    let setting: Setting = load(config::Environment::default().source(Some(text))).map_err(|_| Error::EncryptionSecretNotSet)?;
    Ok(setting.encryption_secret.into())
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

    use secrecy::ExposeSecret;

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

    type Variable<'a> = (&'a str, &'a [u8]);

    fn archive_settings(secret: Option<Variable>) -> Result<ArchiveSettings, Error> {
        let paths: [(&str, &[u8]); 2] = [("MAILKEEP__METADATA_PATH", b"/config"), ("MAILKEEP__STORAGE_PATH", b"/library")];
        let settings = paths.iter().chain(&secret);
        ArchiveSettings::from_variables(settings.map(|(name, value)| (name.into(), OsStr::from_bytes(value).into())))
    }

    /// The loader changes some of them, and mail is encrypted with the result.
    #[test]
    fn the_secret_is_the_one_that_the_server_uses() {
        let changed = [("0012345", "12345"), ("1e5", "100000"), ("TRUE", "true")];
        for (secret, used) in changed {
            assert_eq!(
                archive_settings(Some(("MAILKEEP__ENCRYPTION_SECRET", secret.as_bytes())))
                    .unwrap()
                    .encryption_secret
                    .expose_secret(),
                used
            );
        }
        let others = [
            "correct horse",
            " 7 ",
            "-0",
            "+5",
            "1_000",
            "0.10",
            "NaN",
            "inf",
            "1e400",
            "99999999999999999999",
            "a,b",
            "pass\u{e9}",
            "\"7\"",
            "",
        ];
        for secret in changed.map(|(secret, _)| secret).iter().chain(&others) {
            for name in ["MAILKEEP__ENCRYPTION_SECRET", "mailkeep__Encryption_Secret"] {
                let variables = [("MAILKEEP__METADATA_PATH", "/config"), ("MAILKEEP__STORAGE_PATH", "/library"), (name, secret)];
                let variables = variables.map(|(name, value)| (name.to_owned(), value.to_owned()));
                let server: Config = load(config::Environment::default().source(Some(variables.into()))).unwrap();

                let settings = archive_settings(Some((name, secret.as_bytes()))).unwrap();

                assert_eq!(settings.encryption_secret.expose_secret(), server.encryption_secret, "{secret:?}");
                assert_eq!(
                    (settings.paths.metadata_path, settings.paths.storage_path),
                    (server.metadata_path, server.storage_path)
                );
            }
        }
    }

    #[test]
    fn a_secret_that_cannot_be_used_is_never_shown() {
        let not_set = "MAILKEEP__ENCRYPTION_SECRET is not set. Use the same secret as the server. Nothing was checked.";
        let not_text = "MAILKEEP__ENCRYPTION_SECRET is not valid text. Use the same secret as the server. Nothing was checked.";
        let cases: [(Option<Variable>, &str); 4] = [
            (None, not_set),
            (Some(("MAILKEEP__ENCRYPTION_SECRET__X", b"horse")), not_set),
            (Some(("MAILKEEP__ENCRYPTION_SECRET", b"horse \xff")), not_text),
            (Some(("mailkeep__encryption_secret", b"horse \xff")), not_text),
        ];
        for (secret, expected) in cases {
            let error = archive_settings(secret).err().unwrap();
            assert_eq!(error.to_string(), expected);
            assert!(!format!("{error:?}").contains("horse"), "{error:?}");
        }
    }

    #[test]
    fn an_error_about_the_paths_does_not_show_the_secret() {
        let secret = ("MAILKEEP__ENCRYPTION_SECRET", "horse");
        let error = ArchiveSettings::from_variables([secret].iter().map(|(name, value)| (name.into(), value.into())))
            .err()
            .unwrap();
        let shown = format!("{error} {error:?}");
        assert!(shown.contains("metadata_path") && !shown.contains("horse"), "{shown}");
    }

    #[test]
    fn the_database_is_in_the_metadata_folder() {
        assert_eq!(database_url(Path::new("/config")), "sqlite:////config/mailkeep.db?mode=rwc");
    }
}

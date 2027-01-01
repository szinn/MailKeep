use mk_core::account::{AccountId, AccountToken};

#[derive(Debug, clap::Parser)]
#[command(
    name = "MailKeep",
    help_template = r#"
{before-help}{name} {version} - {about}

{usage-heading} {usage}

{all-args}{after-help}

AUTHORS:
    {author}
"#,
    version,
    author
)]
#[command(about, long_about = None)]
#[command(propagate_version = true, arg_required_else_help = true)]
pub struct CommandLine {
    #[clap(subcommand)]
    pub command: Commands,
}

#[derive(Debug, clap::Subcommand)]
pub enum Commands {
    #[command(about = "Start server", display_order = 10)]
    Server,

    #[command(
        display_order = 20,
        about = "Inspect an IMAP server (connect + list folders)",
        long_about = "Connect to an IMAP server, authenticate, and list its folders with their special-use flags. Prompts for the password without echoing \
                      it.\n\nNote: Gmail and Fastmail require an app-specific password for IMAP."
    )]
    Imap(ImapArgs),

    #[command(
        display_order = 30,
        about = "List or delete mail left behind by deleted accounts",
        help_template = LEFTOVERS_HELP,
        disable_version_flag = true
    )]
    Leftovers(LeftoversArgs),

    #[command(
        display_order = 40,
        about = "Check stored mail for damaged and missing files",
        help_template = CHECK_HELP,
        disable_version_flag = true
    )]
    Check,
}

// A template and not `long_about`, with which clap would put each option's
// description on a line of its own.
const LEFTOVERS_HELP: &str = "\
List mail files left behind by deleted accounts, and delete them if asked.

Without options this only lists and changes nothing. It's safe to run while
the server is running.

Only mail from accounts that this database shows were deleted can be deleted
here. Anything else is listed as unrecognized and left alone.

{usage-heading} {usage}

{all-args}";

const CHECK_HELP: &str = "\
Check that every stored message and attachment can be read, and list those
that are damaged or missing.

This repairs nothing and changes nothing. It's safe to run while the server is
running. It reads all stored mail, so it can take hours on a large archive.
Press Ctrl+C to stop and see what was found so far.

Use the same settings as the server, including MAILKEEP__ENCRYPTION_SECRET.

{usage-heading} {usage}

{all-args}

Exit codes:
  0  No problems found
  1  The check couldn't start or didn't finish
  2  Wrong arguments
  3  Problems found";

#[derive(Debug, clap::Args)]
pub struct ImapArgs {
    /// IMAP server hostname, e.g. imap.gmail.com
    pub server: String,
    /// Login username (often your full email address)
    pub username: String,
    /// Server port
    #[arg(long, default_value_t = 993)]
    pub port: u16,
    /// Connection security
    #[arg(long, value_enum, default_value_t = TlsArg::Implicit)]
    pub tls: TlsArg,
    /// Print each raw IMAP LIST entry (folder name + attributes) to stderr
    #[arg(short, long)]
    pub verbose: bool,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum TlsArg {
    /// Implicit TLS from the first byte (typically port 993)
    Implicit,
    /// Upgrade a plaintext connection via STARTTLS (typically port 143)
    Starttls,
}

#[derive(Debug, clap::Args)]
pub struct LeftoversArgs {
    /// Permanently delete the mail of these deleted accounts
    #[arg(long, value_name = "ID", num_args = 1.., value_parser = parse_account_id)]
    pub delete: Vec<AccountId>,
    /// Don't ask for confirmation
    #[arg(short, long, requires = "delete")]
    pub yes: bool,
}

/// Reads an account ID, given as a token (`A_...`) or as the number that names
/// its folder.
///
/// It must be written exactly as MailKeep writes it, also in capitals. The
/// token decoder drops bits that don't fit, so a mistyped token could name
/// another account.
fn parse_account_id(text: &str) -> Result<AccountId, String> {
    let from_token = AccountToken::parse(text).ok().filter(|token| token.to_string() == text).map(|token| token.id());
    let from_number = || text.parse().ok().filter(|id: &AccountId| id.to_string() == text);
    from_token
        .or_else(from_number)
        .filter(|id| (1..=i64::MAX as u64).contains(id))
        .ok_or_else(|| "not an account ID. Copy it from the list, either the A_... form or the folder number".into())
}

#[cfg(test)]
mod tests {
    use clap::{Parser, error::ErrorKind};

    use super::*;

    const TOKEN: &str = "A_KYW2RCUH7U6FW";
    const NUMBER: &str = "3482910577120948213";
    const ID: AccountId = 3_482_910_577_120_948_213;

    fn parse(args: &[&str]) -> Result<LeftoversArgs, clap::Error> {
        let command_line = CommandLine::try_parse_from(["mailkeep", "leftovers"].iter().chain(args))?;
        match command_line.command {
            Commands::Leftovers(args) => Ok(args),
            other => panic!("{other:?}"),
        }
    }

    fn assert_rejected(args: &[&str], kind: ErrorKind) -> String {
        let error = parse(args).expect_err(&format!("{args:?} must be rejected"));
        assert_eq!((error.kind(), error.exit_code()), (kind, 2), "{args:?}");
        error.to_string()
    }

    #[test]
    fn leftovers_has_the_approved_help() {
        for flag in ["--help", "-h"] {
            let help = parse(&[flag]).unwrap_err();
            assert_eq!(help.exit_code(), 0);
            insta::allow_duplicates! {
                insta::assert_snapshot!(help, @"
                List mail files left behind by deleted accounts, and delete them if asked.

                Without options this only lists and changes nothing. It's safe to run while
                the server is running.

                Only mail from accounts that this database shows were deleted can be deleted
                here. Anything else is listed as unrecognized and left alone.

                Usage: mailkeep leftovers [OPTIONS]

                Options:
                      --delete <ID>...  Permanently delete the mail of these deleted accounts
                  -y, --yes             Don't ask for confirmation
                  -h, --help            Print help
                ");
            }
        }
    }

    #[test]
    fn leftovers_is_in_the_command_list() {
        let help = CommandLine::try_parse_from(["mailkeep", "--help"]).unwrap_err().to_string();
        assert!(help.contains("\n  leftovers  List or delete mail left behind by deleted accounts\n"), "{help}");
    }

    #[test]
    fn check_has_the_approved_help() {
        for flag in ["--help", "-h"] {
            let help = CommandLine::try_parse_from(["mailkeep", "check", flag]).unwrap_err();
            assert_eq!(help.exit_code(), 0);
            insta::allow_duplicates! {
                insta::assert_snapshot!(help, @"
                Check that every stored message and attachment can be read, and list those
                that are damaged or missing.

                This repairs nothing and changes nothing. It's safe to run while the server is
                running. It reads all stored mail, so it can take hours on a large archive.
                Press Ctrl+C to stop and see what was found so far.

                Use the same settings as the server, including MAILKEEP__ENCRYPTION_SECRET.

                Usage: mailkeep check

                Options:
                  -h, --help  Print help

                Exit codes:
                  0  No problems found
                  1  The check couldn't start or didn't finish
                  2  Wrong arguments
                  3  Problems found
                ");
            }
        }
    }

    #[test]
    fn check_is_in_the_command_list() {
        let help = CommandLine::try_parse_from(["mailkeep", "--help"]).unwrap_err().to_string();
        assert!(help.contains("\n  check      Check stored mail for damaged and missing files\n"), "{help}");
    }

    #[test]
    fn check_has_no_arguments() {
        // A secret on the command line could be seen by other users.
        for argument in ["all", "--repair", "--secret=x"] {
            let error = CommandLine::try_parse_from(["mailkeep", "check", argument]).unwrap_err();
            assert_eq!((error.kind(), error.exit_code()), (ErrorKind::UnknownArgument, 2), "{argument}");
        }
    }

    #[test]
    fn leftovers_only_lists_unless_told_to_delete() {
        let args = parse(&[]).unwrap();
        assert_eq!((args.delete, args.yes), (vec![], false));
    }

    #[test]
    fn an_id_is_a_token_or_a_number() {
        for args in [
            &["--delete", TOKEN, "7", "-y"][..],
            &["--delete", NUMBER, "--delete", "7", "--yes"],
            &["-y", "--delete", TOKEN, "7"],
        ] {
            let args = parse(args).unwrap();
            assert_eq!((args.delete, args.yes), (vec![ID, 7], true));
        }
        assert!(!parse(&["--delete", TOKEN]).unwrap().yes);
        assert_eq!(parse(&["--delete", "9223372036854775807"]).unwrap().delete, [i64::MAX as u64]);
    }

    #[test]
    fn delete_needs_an_id_and_yes_needs_delete() {
        assert_rejected(&["--delete"], ErrorKind::InvalidValue);
        assert_rejected(&["--delete", "--yes"], ErrorKind::InvalidValue);
        assert_rejected(&["--delete="], ErrorKind::ValueValidation);
        assert_rejected(&["--yes"], ErrorKind::MissingRequiredArgument);
        // Not taken for something to delete.
        assert_rejected(&[TOKEN], ErrorKind::UnknownArgument);
    }

    #[test]
    fn an_id_must_be_written_as_mailkeep_writes_it() {
        // The decoder drops the bits of the first letter that don't fit, so
        // this one names the same account as `TOKEN`.
        let mistyped = "A_SYW2RCUH7U6FW";
        assert_eq!(AccountToken::parse(mistyped).unwrap().id(), ID);

        for id in [
            mistyped,
            "a_kyw2rcuh7u6fw",
            "A_kyw2rcuh7u6fw",
            "KYW2RCUH7U6FW",
            "A_KYW2RCUH7U6F",
            "A_KYW2RCUH7U6FWW",
            "A_",
            "A_YYYYYYYYYYYYY",
            "U_KYW2RCUH7U6FW",
            " 7",
            "7 ",
            "007",
            "+7",
            "0",
            "7,000",
            "9223372036854775808",
            "18446744073709551623",
            "raw/7",
            "\u{0667}",
        ] {
            let error = assert_rejected(&["--delete", "8", id], ErrorKind::ValueValidation);
            assert!(error.contains("not an account ID"), "{error}");
        }
        // Would be an option of its own.
        assert_rejected(&["--delete", "-7"], ErrorKind::UnknownArgument);
    }
}

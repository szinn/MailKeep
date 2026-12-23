//! How long to wait for a mail server.

use std::time::Duration;

/// Constants, except in tests.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Connecting and signing in, in total: from looking up the server's name
    /// to its answer to `LOGIN`.
    pub connect: Duration,
    /// The TCP connection to each of the server's addresses, so that one that
    /// never answers leaves time for the others. TLS and signing in aren't part
    /// of it.
    pub address: Duration,
    /// How long a signed-in connection may be silent while waiting for the
    /// server, except in IDLE. Longer than `connect` and `listing`, so those
    /// end first. See [`SilenceLimit`](crate::silence::SilenceLimit).
    pub silence: Duration,
    /// Listing the folders, once signed in.
    pub listing: Duration,
    /// Logging out, or leaving IDLE and logging out, in total.
    pub goodbye: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(30),
            address: Duration::from_secs(10),
            silence: Duration::from_secs(60),
            listing: Duration::from_secs(30),
            goodbye: Duration::from_secs(3),
        }
    }
}

/// A limit as error messages show it, such as `10 seconds` or `7.5 seconds`.
/// Never 0.
pub(crate) fn in_seconds(limit: Duration) -> String {
    let seconds = ((limit.as_secs_f64() * 10.0).round() / 10.0).max(0.1).to_string();
    if seconds == "1" { "1 second".into() } else { format!("{seconds} seconds") }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_are_shown_in_seconds() {
        for (limit, shown) in [
            (Duration::from_secs(30), "30 seconds"),
            (Duration::from_millis(9_999), "10 seconds"),
            (Duration::from_millis(7_500), "7.5 seconds"),
            (Duration::from_millis(1_001), "1 second"),
            (Duration::from_millis(3), "0.1 seconds"),
            (Duration::ZERO, "0.1 seconds"),
        ] {
            assert_eq!(in_seconds(limit), shown);
        }
    }
}

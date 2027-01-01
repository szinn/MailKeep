//! The line that shows how far a check has come.

use std::{
    io::{self, Write},
    time::Duration,
};

use mk_core::archive_check::{CheckProgress, FileCounts};
use tokio::time::Instant;

use super::text;

/// Return to the start of the line, and erase from the cursor to its end.
const START: &str = "\r";
const ERASE: &str = "\x1b[K";

#[derive(Default)]
pub(super) struct ProgressLine {
    estimate: Estimate,
    is_shown: bool,
}

impl ProgressLine {
    /// Show `progress` in place of what was shown before, on a line of this
    /// many columns. Once the check is stopping, show that instead.
    pub(super) fn show(&mut self, errors: &mut dyn Write, columns: usize, progress: &CheckProgress, is_stopping: bool) -> io::Result<()> {
        let parts = if is_stopping {
            text::STOPPING.map(ToOwned::to_owned).to_vec()
        } else if progress.total.files() == 0 {
            vec![]
        } else {
            let seconds_left = self.estimate.seconds_left(progress, Instant::now());
            text::progress(progress).into_iter().chain(seconds_left.map(text::time_left)).collect()
        };

        // A longer line would go on below, where it can't be replaced. And part
        // of a number would be another number.
        let mut line = String::new();
        for part in parts {
            if line.len() + part.len() >= columns {
                break;
            }
            line += &part;
        }
        if line.is_empty() {
            return self.clear(errors);
        }
        self.is_shown = true;
        write!(errors, "{START}{line}{ERASE}")?;
        errors.flush()
    }

    /// Anything else may be printed only after this.
    pub(super) fn clear(&mut self, errors: &mut dyn Write) -> io::Result<()> {
        if !self.is_shown {
            return Ok(());
        }
        self.is_shown = false;
        write!(errors, "{START}{ERASE}")?;
        errors.flush()
    }
}

/// Before this time has passed, too little is known to tell how long the rest
/// takes.
const TOO_EARLY: Duration = Duration::from_secs(5);

/// How many bytes can be read in the time it takes to open one more file.
/// Between a hard disk, where it's about 1 MB, and an SSD, where it's about
/// 30 KB.
const BYTES_PER_FILE: u64 = 200_000;

/// Tells how long the rest takes, by the speed so far.
#[derive(Default)]
struct Estimate {
    /// When the first file had been read, and how much was done by then.
    start: Option<(Instant, u64)>,
}

impl Estimate {
    /// The seconds left, if that can be told.
    fn seconds_left(&mut self, progress: &CheckProgress, now: Instant) -> Option<u64> {
        // Missing files are looked for first, which is quick.
        if progress.checked.bytes == 0 {
            return None;
        }
        let done = work(&progress.checked);
        let (started, done_before) = *self.start.get_or_insert((now, done));
        let elapsed = now.duration_since(started);
        let done_since = done.saturating_sub(done_before);
        let left = work(&progress.total).saturating_sub(done);
        if elapsed < TOO_EARLY || done_since == 0 || left == 0 {
            return None;
        }
        u64::try_from(u128::from(elapsed.as_secs()) * u128::from(left) / u128::from(done_since)).ok()
    }
}

/// In bytes.
fn work(files: &FileCounts) -> u64 {
    files.bytes.saturating_add(files.files().saturating_mul(BYTES_PER_FILE))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress(checked: (u64, u64), total: (u64, u64)) -> CheckProgress {
        let counts = |(messages, bytes)| FileCounts {
            messages,
            attachments: 0,
            bytes,
        };
        CheckProgress {
            checked: counts(checked),
            total: counts(total),
        }
    }

    /// The seconds left after each step, given as the seconds since the first
    /// one and the files and bytes checked by then.
    fn estimates(total: (u64, u64), steps: &[(u64, (u64, u64))]) -> Vec<Option<u64>> {
        let start = Instant::now();
        let mut estimate = Estimate::default();
        let at = |seconds| start + Duration::from_secs(seconds);
        steps
            .iter()
            .map(|&(seconds, checked)| estimate.seconds_left(&progress(checked, total), at(seconds)))
            .collect()
    }

    #[test]
    fn the_time_left_follows_from_the_speed_so_far() {
        let found = estimates(
            (101, 101_000_000),
            &[
                (0, (1, 1_000_000)),
                (4, (11, 11_000_000)),
                (10, (21, 21_000_000)),
                (60, (51, 51_000_000)),
                (90, (101, 101_000_000)),
            ],
        );
        assert_eq!(found, [None, None, Some(40), Some(60), None]);
    }

    /// That a file is missing is found much faster than one is read.
    #[test]
    fn missing_files_do_not_count_for_the_speed() {
        let found = estimates(
            (2_000, 1_000_000_000),
            &[(0, (0, 0)), (5, (900, 0)), (6, (1_000, 1_000_000)), (16, (1_100, 101_000_000))],
        );
        assert_eq!(found[..3], [None; 3]);
        // 1,079 MB at 12 MB a second, with 0.2 MB for opening a file.
        assert_eq!(found[3], Some(89));
    }

    #[test]
    fn many_small_files_take_time_too() {
        // Nearly all bytes are in the first file.
        let found = estimates((1_000, 101_000_000), &[(0, (1, 100_000_000)), (10, (112, 100_112_000))]);
        assert!((75..=85).contains(&found[1].unwrap()), "{found:?}");
    }

    #[test]
    fn there_is_no_estimate_while_nothing_moves_or_is_known() {
        assert_eq!(estimates((0, 0), &[(0, (0, 0)), (60, (0, 0))]), [None; 2]);
        assert_eq!(estimates((9, 900), &[(0, (1, 100)), (600, (1, 100))]), [None; 2]);
        assert_eq!(estimates((u64::MAX, u64::MAX), &[(0, (1, 1)), (u64::from(u32::MAX), (1, 2))]).len(), 2);
    }

    fn shown(steps: impl FnOnce(&mut ProgressLine, &mut Vec<u8>)) -> String {
        let mut errors = vec![];
        steps(&mut ProgressLine::default(), &mut errors);
        String::from_utf8(errors).unwrap()
    }

    #[test]
    fn it_is_one_line_that_is_updated_and_cleared() {
        let total = (1_000, 3_000_000);
        let text = shown(|line, errors| {
            line.clear(errors).unwrap();
            line.show(errors, 80, &progress((0, 0), (0, 0)), false).unwrap();
            assert!(errors.is_empty(), "nothing is known yet");
            line.show(errors, 80, &progress((9, 1_000_000), total), false).unwrap();
            line.show(errors, 80, &progress((10, 1_100_000), total), false).unwrap();
            line.show(errors, 80, &progress((10, 1_100_000), total), true).unwrap();
            line.clear(errors).unwrap();
            line.clear(errors).unwrap();
        });
        assert_eq!(
            text,
            "\rChecked 9 of 1,000 files (1.0 of 3.0 MB)\x1b[K\rChecked 10 of 1,000 files (1.1 of 3.0 MB)\x1b[K\rStopping. Press Ctrl+C again to quit without \
             results.\x1b[K\r\x1b[K"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn only_whole_parts_that_fit_are_shown() {
        let total = (1_000, 1_000_000_000);
        let mut line = ProgressLine::default();
        line.show(&mut io::sink(), 80, &progress((100, 100_000_000), total), false).unwrap();
        tokio::time::advance(Duration::from_secs(60)).await;
        let mut at = |columns, is_stopping| {
            let mut errors = vec![];
            line.show(&mut errors, columns, &progress((200, 200_000_000), total), is_stopping).unwrap();
            String::from_utf8(errors).unwrap().replace(START, "").replace(ERASE, "")
        };

        let long = "Checked 200 of 1,000 files (0.2 of 1.0 GB), about 8 minutes left";
        let short = "Checked 200 of 1,000 files (0.2 of 1.0 GB)";
        let files = "Checked 200 of 1,000 files";
        let stopping = "Stopping. Press Ctrl+C again to quit without results.";
        // The last column stays free, or some terminals start a new line.
        assert_eq!(at(long.len() + 1, false), long);
        assert_eq!(at(long.len(), false), short);
        assert_eq!(at(short.len(), false), files);
        assert_eq!(at(files.len() + 1, false), files);
        // A part of a number would be wrong.
        assert_eq!(at(files.len(), false), "");
        assert_eq!(at(0, false), "");
        assert_eq!(at(stopping.len() + 1, true), stopping);
        assert_eq!(at(stopping.len(), true), "Stopping.");
        assert_eq!(at(9, true), "");
    }

    #[test]
    fn stopping_is_shown_even_if_nothing_is_known_yet() {
        let text = shown(|line, errors| line.show(errors, 80, &progress((0, 0), (0, 0)), true).unwrap());
        assert_eq!(text, "\rStopping. Press Ctrl+C again to quit without results.\x1b[K");
    }
}

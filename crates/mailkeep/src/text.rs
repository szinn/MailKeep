//! Text that the commands have in common.

/// Most characters shown of a text from elsewhere, such as an error, a subject
/// or a file's name. Any can be as long as it likes.
pub(crate) const MAX_SHOWN: usize = 200;

/// `text` on one line of at most about `limit` characters, with everything
/// escaped that could garble a terminal: control and invisible characters, line
/// breaks and marks that change the direction of text.
///
/// Leaves `\` alone, so text that is escaped already stays as it is.
pub(crate) fn printable(text: &str, limit: usize) -> String {
    let mut shown = String::new();
    let mut length = 0;
    for c in text.chars() {
        let escaped = match c {
            '\\' | '\'' | '"' => c.to_string(),
            _ => c.escape_debug().to_string(),
        };
        length += escaped.chars().count();
        if length > limit {
            shown.push('…');
            break;
        }
        shown += &escaped;
    }
    shown
}

/// `1 message` or `12,408 messages`.
pub(crate) fn count(number: u64, noun: &str) -> String {
    let plural = if number == 1 { "" } else { "s" };
    format!("{} {noun}{plural}", thousands(number))
}

pub(crate) fn thousands(number: u64) -> String {
    let digits = number.to_string();
    let mut text = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// In the units that the web pages use: 1 KB is 1,000 bytes.
pub(crate) fn size(bytes: u64) -> String {
    let unit = Unit::of(bytes);
    format!("{} {}", unit.number(bytes), unit.name)
}

/// `4.1 of 31.2 GB`, both in the unit that suits `total`.
pub(crate) fn size_of(part: u64, total: u64) -> String {
    let unit = Unit::of(total);
    format!("{} of {} {}", unit.number(part), unit.number(total), unit.name)
}

struct Unit {
    name: &'static str,
    bytes: u64,
}

impl Unit {
    /// The one in which `bytes` is less than 1,000, if there is any.
    fn of(bytes: u64) -> Self {
        let mut unit = Self { name: "B", bytes: 1 };
        for name in ["KB", "MB", "GB", "TB"] {
            // Rounded, so that 999,999 bytes are 1.0 MB and not 1000.0 KB.
            let is_enough = if unit.bytes == 1 { bytes < 1000 } else { unit.tenths(bytes) < 10_000 };
            if is_enough {
                break;
            }
            unit = Self {
                name,
                bytes: unit.bytes * 1000,
            };
        }
        unit
    }

    fn tenths(&self, bytes: u64) -> u128 {
        let unit = u128::from(self.bytes);
        (u128::from(bytes) * 10 + unit / 2) / unit
    }

    fn number(&self, bytes: u64) -> String {
        if self.bytes == 1 {
            return bytes.to_string();
        }
        let tenths = self.tenths(bytes);
        format!("{}.{}", tenths / 10, tenths % 10)
    }
}

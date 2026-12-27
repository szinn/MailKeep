//! What may be told about a panic that was caught.

use std::any::Any;

/// The panic's message if it was fixed when the code was built. One that was
/// put together while running is left out, because it may contain mail or a
/// password.
#[must_use]
pub fn crash_text(panic: &(dyn Any + Send)) -> &'static str {
    panic.downcast_ref::<&'static str>().copied().unwrap_or("(left out, since it may be private)")
}

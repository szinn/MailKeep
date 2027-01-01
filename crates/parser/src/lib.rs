mod body;
mod complexity;
mod handler;
mod html_text;
mod parse;
mod render;

pub use handler::{ParseMessageHandler, register_handlers};
pub use mk_core::message::SENTINEL_FROM;
pub use parse::{ExtractedAttachment, ParsedEml, parse_eml};
pub use render::{RenderedBody, render_message_for_display};

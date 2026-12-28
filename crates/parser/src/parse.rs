use std::{borrow::Cow, iter};

use chrono::{DateTime, Utc};
use mail_parser::{MessageParser, MessagePart};
use mk_core::{
    Error,
    message::NamedAddress,
    types::{ContentHash, EmailAddress},
};

use crate::body::{Body, plain_text};

/// Sentinel address used when a message has no parseable `From:` header.
pub const SENTINEL_FROM: &str = "unknown@mailkeep.invalid";
const SNIPPET_MAX_CHARS: usize = 200;

/// One extracted attachment: decoded bytes + metadata. The handler writes the
/// bytes to `AttachmentStore` and pairs the returned hash with this metadata.
#[derive(Debug)]
pub struct ExtractedAttachment {
    /// Decoded attachment bytes.
    pub bytes: Vec<u8>,
    /// Filename from `Content-Disposition` or `Content-Type` `name` parameter.
    pub filename: Option<String>,
    /// MIME content type string (e.g. `application/pdf`).
    pub content_type: String,
    /// Whether this part has a `Content-ID` (i.e. is inline).
    pub is_inline: bool,
    /// The `Content-ID` value, if present.
    pub content_id: Option<String>,
}

/// Fully parsed message minus attachment content hashes.
///
/// The handler uses this to write attachment blobs and record the message.
#[derive(Debug)]
pub struct ParsedEml {
    /// RFC 822 `Message-ID` header, or a synthesized
    /// `<{hex}@mailkeep.invalid>`.
    pub rfc822_message_id: String,
    /// `Subject` header, if present.
    pub subject: Option<String>,
    /// First `From` address (or sentinel `unknown@mailkeep.invalid`).
    pub from_address: EmailAddress,
    /// Display name of the first `From` address, if present.
    pub from_name: Option<String>,
    /// All `To` recipients.
    pub to_addresses: Vec<NamedAddress>,
    /// All `Cc` recipients.
    pub cc_addresses: Vec<NamedAddress>,
    /// All `Bcc` recipients.
    pub bcc_addresses: Vec<NamedAddress>,
    /// All `Reply-To` addresses.
    pub reply_to_addresses: Vec<NamedAddress>,
    /// Parsed `Date` header converted to UTC, if present and valid.
    pub sent_date: Option<DateTime<Utc>>,
    /// `In-Reply-To` header value, if present.
    pub in_reply_to: Option<String>,
    /// `References` header values.
    pub references: Vec<String>,
    /// Whitespace-collapsed start of the text of all parts, ≤ 200 chars.
    pub snippet: String,
    /// Size of the raw bytes.
    pub size_bytes: i64,
    /// Decoded attachments with metadata.
    pub attachments: Vec<ExtractedAttachment>,
}

/// Canonicalize a Message-ID to the bracketed `<id>` form used across the
/// codebase. `mail-parser` strips the angle brackets from `message_id()`.
fn canonical_message_id(id: &str) -> String {
    let trimmed = id.trim();
    if trimmed.starts_with('<') && trimmed.ends_with('>') {
        trimmed.to_string()
    } else {
        format!("<{trimmed}>")
    }
}

/// Parse raw `.eml` bytes. `content_hash` is used to synthesize a stable
/// `Message-ID` when the header is absent.
///
/// Returns `Err(Error::Validation)`, which the job doesn't retry, if the bytes
/// are not a parseable message.
pub fn parse_eml(content_hash: ContentHash, raw: &[u8]) -> Result<ParsedEml, Error> {
    let msg = MessageParser::default()
        .parse(raw)
        .ok_or_else(|| Error::Validation("mail-parser could not parse message".into()))?;

    let rfc822_message_id = msg
        .message_id()
        .map_or_else(|| format!("<{}@mailkeep.invalid>", content_hash.as_hex()), canonical_message_id);

    let (from_address, from_name) = first_address(msg.from()).unwrap_or_else(|| (EmailAddress::new(SENTINEL_FROM).expect("sentinel is valid"), None));

    let snippet = build_snippet(&msg);

    // Also the images, audio and video of the body, so that they can be
    // downloaded.
    let is_listed = |part: &MessagePart<'_>| part.is_attachment() || (!part.is_text() && (part.in_text_body() || part.in_html_body()));
    let attachments = msg
        .root()
        .parts()
        .filter(is_listed)
        .map(|part| ExtractedAttachment {
            bytes: part.decoded().into_owned(),
            filename: part.attachment_name().map(str::to_string),
            content_type: content_type_string(&part),
            content_id: part.content_id().map(str::to_string),
            is_inline: part.content_id().is_some(),
        })
        .collect();

    Ok(ParsedEml {
        rfc822_message_id,
        subject: msg.subject().map(str::to_string),
        from_address,
        from_name,
        to_addresses: address_list(msg.to()),
        cc_addresses: address_list(msg.cc()),
        bcc_addresses: address_list(msg.bcc()),
        reply_to_addresses: address_list(msg.reply_to()),
        sent_date: msg.date().as_ref().and_then(mail_dt_to_chrono),
        in_reply_to: msg.in_reply_to().and_then(|ids| ids.first().map(str::to_string)),
        references: header_text_list(msg.references()),
        snippet,
        size_bytes: raw.len() as i64,
        attachments,
    })
}

/// First address of an address header as `(EmailAddress, name)`.
fn first_address(addr: Option<mail_parser::AddressList<'_>>) -> Option<(EmailAddress, Option<String>)> {
    let a = addr?.first()?;
    let email = a.address()?;
    Some((EmailAddress::new(email).ok()?, a.name().map(str::to_string)))
}

/// All addresses of an address header as `NamedAddress`, skipping unparseable
/// ones.
fn address_list(addr: Option<mail_parser::AddressList<'_>>) -> Vec<NamedAddress> {
    let Some(list) = addr else {
        return Vec::new();
    };
    list.mailboxes()
        .filter_map(|a| {
            let email = a.address()?;
            Some(NamedAddress {
                address: EmailAddress::new(email).ok()?,
                name: a.name().map(str::to_string),
            })
        })
        .collect()
}

pub(crate) fn content_type_string(part: &MessagePart<'_>) -> String {
    part.content_type().map_or_else(
        || "application/octet-stream".to_string(),
        |ct| match ct.subtype() {
            Some(sub) => format!("{}/{}", ct.ctype(), sub),
            None => ct.ctype().to_string(),
        },
    )
}

fn header_text_list(value: Option<mail_parser::TextList<'_>>) -> Vec<String> {
    value.map(|list| list.iter().map(str::to_string).collect()).unwrap_or_default()
}

/// Convert a `mail_parser::DateTime` to a chrono `DateTime<Utc>`.
///
/// Returns `None` if the timestamp is out of range for chrono.
fn mail_dt_to_chrono(dt: &mail_parser::DateTime) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp(dt.to_timestamp(), 0)
}

/// The start of the body's text. Later parts are not even decoded.
fn build_snippet(msg: &mail_parser::Message<'_>) -> String {
    let body = Body::new(msg);
    let texts = body.preview_parts().filter_map(|part| plain_text(&part));
    normalize_snippet(texts.flat_map(|text| chars_of(text).chain(['\n'])))
}

fn chars_of(text: Cow<'_, str>) -> impl Iterator<Item = char> {
    let mut start = 0;
    iter::from_fn(move || {
        let c = text[start..].chars().next()?;
        start += c.len_utf8();
        Some(c)
    })
}

/// Reads no more of `text` than the snippet needs.
fn normalize_snippet(text: impl Iterator<Item = char>) -> String {
    let mut after_space = false;
    text.filter_map(|c| {
        let word_starts = after_space && !c.is_whitespace();
        after_space = c.is_whitespace();
        (!after_space).then_some([word_starts.then_some(' '), Some(c)])
    })
    .flatten()
    .flatten()
    .skip_while(|c| *c == ' ')
    .take(SNIPPET_MAX_CHARS)
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash() -> ContentHash {
        ContentHash::compute(b"fixture")
    }

    #[test]
    fn unparseable_is_terminal_validation_error() {
        let err = parse_eml(hash(), b"").unwrap_err();
        assert!(matches!(err, Error::Validation(_)), "{err:?}");
    }

    #[test]
    fn missing_message_id_is_synthesized_from_hash() {
        let raw = include_bytes!("../fixtures/no_message_id.eml");
        let parsed = parse_eml(hash(), raw).unwrap();
        assert_eq!(parsed.rfc822_message_id, format!("<{}@mailkeep.invalid>", hash().as_hex()));
    }

    #[test]
    fn snippet_collapses_whitespace_and_is_cut_at_200_chars() {
        for (text, expected) in [
            ("", String::new()),
            (" \r\n\t", String::new()),
            ("  a \u{a0}\n b  ", "a b".into()),
            (&"é".repeat(201), "é".repeat(200)),
            (&format!("{} b", "a".repeat(199)), format!("{} ", "a".repeat(199))),
            (&format!("{} ", "a".repeat(199)), "a".repeat(199)),
        ] {
            assert_eq!(normalize_snippet(text.chars()), expected, "{text:?}");
        }
    }

    #[test]
    fn snippet_stops_reading_once_it_is_full() {
        let endless_text = "a<b>b</b> \n".chars().cycle();
        assert_eq!(normalize_snippet(endless_text).chars().count(), 200);
    }

    const PHOTO: &str = "Content-Type: image/png; name=a.png\nContent-Transfer-Encoding: base64\n\nYWJj";
    const TEXT: &str = "Content-Type: text/plain\n\n";
    const HTML: &str = "Content-Type: text/html\n\n";

    fn multipart(subtype: &str, parts: &[String]) -> String {
        // Different for each multipart in the tests below.
        let boundary = format!("{subtype}{}", parts.concat().len());
        let parts = parts.join(&format!("\n--{boundary}\n"));
        format!("Content-Type: multipart/{subtype}; boundary={boundary}\n\n--{boundary}\n{parts}\n--{boundary}--\n")
    }

    fn parse(body: &str) -> ParsedEml {
        parse_eml(hash(), format!("From: a@example.com\n{body}").as_bytes()).unwrap()
    }

    #[test]
    fn snippet_has_the_text_of_all_parts_in_one_version() {
        let text = |text: &str| format!("{TEXT}{text}");
        let html = |text: &str| format!("{HTML}<p>{text}</p>");
        let photo = || PHOTO.to_string();
        let mixed = |parts: &[String]| multipart("mixed", parts);
        let alternative = |parts: &[String]| multipart("alternative", parts);
        for (body, expected) in [
            (mixed(&[photo(), text("a")]), "a"),
            (mixed(&[text(" \n"), text("a")]), "a"),
            (mixed(&[text("a"), photo(), html("b"), text("c")]), "a b c"),
            (
                mixed(&[text(&"é".repeat(150)), text(&"b".repeat(150))]),
                &format!("{} {}", "é".repeat(150), "b".repeat(49)),
            ),
            (alternative(&[text("a"), html("b")]), "a"),
            (alternative(&[text(" "), html("b")]), "b"),
            (alternative(&[text("a"), mixed(&[html("b"), text("c")])]), "a"),
            (
                mixed(&[alternative(&[text("a"), html("b")]), alternative(&[text(""), html("c")]), text("d")]),
                "a c d",
            ),
            (photo(), ""),
        ] {
            assert_eq!(parse(&body).snippet, expected, "{body}");
        }
    }

    #[test]
    fn images_audio_and_video_of_the_body_are_attachments() {
        let named = |headers: &str| format!("{headers}\nContent-Transfer-Encoding: base64\n\nYWJj");
        let body = multipart(
            "mixed",
            &[
                PHOTO.into(),
                format!("{TEXT}a"),
                named("Content-Type: video/mp4\nContent-Disposition: inline; filename=b.mp4\nContent-ID: <b>"),
                named("Content-Type: application/pdf; name=c.pdf"),
                // In only one version, where `mail-parser` lists it by itself.
                multipart(
                    "alternative",
                    &[
                        format!("{TEXT}b"),
                        multipart("related", &[format!("{HTML}b"), named("Content-Type: image/gif")]),
                    ],
                ),
                multipart("alternative", &[format!("{TEXT}b"), named("Content-Type: image/webp")]),
                named("Content-Type: audio/mpeg"),
            ],
        );

        let attachments = parse(&body).attachments;

        assert!(attachments.iter().all(|attachment| attachment.bytes == b"abc"));
        let listed: Vec<_> = attachments
            .iter()
            .map(|a| (a.content_type.as_str(), a.filename.as_deref(), a.content_id.as_deref(), a.is_inline))
            .collect();
        assert_eq!(
            listed,
            [
                ("image/png", Some("a.png"), None, false),
                ("video/mp4", Some("b.mp4"), Some("b"), true),
                ("application/pdf", Some("c.pdf"), None, false),
                ("image/gif", None, None, false),
                ("image/webp", None, None, false),
                ("audio/mpeg", None, None, false),
            ]
        );
        assert_eq!(parse(PHOTO).attachments.len(), 1);
    }

    #[test]
    fn missing_from_uses_sentinel() {
        let raw = include_bytes!("../fixtures/no_from.eml");
        let parsed = parse_eml(hash(), raw).unwrap();
        assert_eq!(parsed.from_address.as_str(), "unknown@mailkeep.invalid");
    }

    #[test]
    fn alternative_snippet_prefers_plain_text() {
        let raw = include_bytes!("../fixtures/alternative.eml");
        let parsed = parse_eml(hash(), raw).unwrap();
        assert!(parsed.snippet.len() <= 200);
        assert!(!parsed.snippet.contains('<'), "snippet must not contain HTML tags");
    }

    #[test]
    fn html_only_snippet_strips_tags() {
        let raw = include_bytes!("../fixtures/html_only.eml");
        let parsed = parse_eml(hash(), raw).unwrap();
        assert!(parsed.snippet.len() <= 200);
        assert!(!parsed.snippet.contains('<'), "snippet must not contain HTML tags");
    }

    #[test]
    fn real_message_id_is_canonicalized_with_brackets() {
        let raw = include_bytes!("../fixtures/mixed_attachment.eml");
        let parsed = parse_eml(hash(), raw).unwrap();
        assert_eq!(
            parsed.rfc822_message_id, "<mixed001@example.com>",
            "message id must be bracketed, got {}",
            parsed.rfc822_message_id
        );
    }

    #[test]
    fn mixed_extracts_attachment() {
        let raw = include_bytes!("../fixtures/mixed_attachment.eml");
        let parsed = parse_eml(hash(), raw).unwrap();
        assert_eq!(parsed.attachments.len(), 1);
        assert!(parsed.attachments[0].filename.is_some());
        assert_ne!(parsed.attachments[0].bytes, [] as [u8; 0]);
    }

    #[test]
    fn snapshot_parsed_shape() {
        let raw = include_bytes!("../fixtures/mixed_attachment.eml");
        let parsed = parse_eml(ContentHash::compute(b"snapshot-fixture"), raw).unwrap();
        // Render a stable, snapshot-friendly view (avoid raw bytes).
        let view = format!(
            "message_id: {}\nsubject: {:?}\nfrom: {} ({:?})\nto: {:?}\nsnippet: {}\nsize_bytes: {}\nattachments: {:?}",
            parsed.rfc822_message_id,
            parsed.subject,
            parsed.from_address.as_str(),
            parsed.from_name,
            parsed.to_addresses.iter().map(|a| a.address.as_str().to_string()).collect::<Vec<_>>(),
            parsed.snippet,
            parsed.size_bytes,
            parsed
                .attachments
                .iter()
                .map(|a| (a.filename.clone(), a.content_type.clone(), a.is_inline))
                .collect::<Vec<_>>(),
        );
        insta::assert_snapshot!(view);
    }
}

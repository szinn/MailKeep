use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    iter,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use mail_parser::{
    MessageParser, MessagePart, PartId, PartKind, PartRole,
    decoders::html::{html_to_text, text_to_html},
};
use mk_core::Error;

use crate::{
    complexity::{self, Checked, HtmlLimits},
    parse::content_type_string,
};

/// The most bytes that inline images may take up in one page, as written there.
const MAX_INLINE_IMAGE_BYTES: usize = 40 * 1024 * 1024;

/// Display-ready message body produced from raw `.eml` bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RenderedBody {
    /// Sanitized HTML ready for the iframe srcdoc, when the message has a
    /// usable HTML body.
    pub html: Option<String>,
    /// The body as text, when there is no usable HTML or it is too complex.
    /// Made from the HTML where the message has no text version.
    pub text: Option<String>,
    /// True when the render stripped at least one remote resource because
    /// `load_remote` was false — drives the "Load remote content" affordance.
    pub has_remote_content: bool,
    /// True when inline images were left out because the page would be too
    /// large.
    pub images_left_out: bool,
    /// True when the HTML is too complex to show, so that `text` stands in for
    /// it.
    pub only_text_shown: bool,
}

/// Re-parse the raw `.eml` and produce a display-ready body.
///
/// Every part of the body is shown, in order and each sanitized on its own.
/// Images between them are added afterwards.
///
/// Total contract on content: sanitization never errors (ammonia can't). The
/// only `Err` is an unparseable message. `load_remote=false` blocks remote
/// resources (dropping their `src`) and sets `has_remote_content`; `true`
/// keeps the real remote `src`. Inline `cid:` images are always resolved to
/// `data:` URIs and are never gated, but one that no longer fits in the page
/// is left out and sets `images_left_out`. HTML that would take too much memory
/// or time to sanitize is replaced by its text, which sets `only_text_shown`.
pub fn render_message_for_display(raw: &[u8], load_remote: bool) -> Result<RenderedBody, Error> {
    render_with_limits(raw, load_remote, MAX_INLINE_IMAGE_BYTES, HtmlLimits::PAGE)
}

fn render_with_limits(raw: &[u8], load_remote: bool, max_image_bytes: usize, html_limits: HtmlLimits) -> Result<RenderedBody, Error> {
    let msg = MessageParser::default()
        .parse(raw)
        .ok_or_else(|| Error::Validation("mail-parser could not parse message".into()))?;

    let body = Body::new(&msg);
    let mut text_versions = body.alternatives_without_html_text();
    let mut used = HtmlLimits::default();
    loop {
        let parts = body.parts_with(&text_versions);
        if !parts.iter().any(|part| is_html(&part.part) || photo_type(&part.part).is_some()) {
            return Ok(RenderedBody {
                text: join_texts(parts.iter().map(|part| part.part)),
                ..RenderedBody::default()
            });
        }
        let Some(sources) = html_sources(&parts, html_limits, used) else {
            return Ok(RenderedBody {
                text: join_texts(body.parts_with(&body.alternatives_with_text()).iter().map(|part| part.part)),
                only_text_shown: true,
                ..RenderedBody::default()
            });
        };

        used = sources.checked.used;
        let images = Arc::new(Mutex::new(InlineImages::new(&msg, max_image_bytes)));
        let in_html = images.lock().expect("not poisoned").parts_with(&sources.checked.cids);
        let removed_remote = Arc::new(AtomicBool::new(false));
        let cleaner = cleaner(load_remote, &images, &removed_remote);
        let mut pieces = Vec::new();
        let mut shown_alternatives = HashSet::new();
        let mut photos_left_out = false;
        for (part, source) in parts.iter().zip(sources.html) {
            if let Some(source) = source {
                let sanitized = sanitize_html(&cleaner, &source);
                // Whitespace-only, for example if it was entirely script/style.
                if !sanitized.trim().is_empty() {
                    pieces.push(sanitized);
                    if is_html(&part.part) {
                        shown_alternatives.extend(part.alternative);
                    }
                }
            } else if let Some(photo_type) = photo_type(&part.part)
                && !in_html.contains(&part.part.id())
            {
                let photo = images.lock().expect("not poisoned").place_photo(&part.part, photo_type);
                photos_left_out |= photo.is_none();
                pieces.extend(photo);
            }
        }

        // An alternative with nothing in its HTML is shown as text instead.
        // That happens at most once, since the others stay as they are. Both
        // pages count towards the limits, so it doesn't take twice as long.
        let mut only_in_text = body.alternatives_with_text();
        only_in_text.retain(|alternative| !shown_alternatives.contains(alternative) && !text_versions.contains(alternative));
        if !only_in_text.is_empty() {
            text_versions.extend(only_in_text);
            continue;
        }
        if pieces.is_empty() {
            return Ok(RenderedBody {
                text: join_texts(body.parts.iter().filter(|part| part.in_text).map(|part| part.part)),
                images_left_out: photos_left_out,
                ..RenderedBody::default()
            });
        }

        let images = images.lock().expect("not poisoned");
        return Ok(RenderedBody {
            html: Some(build_page(pieces, &msg, &images.placed)),
            text: None,
            has_remote_content: removed_remote.load(Ordering::Relaxed),
            images_left_out: images.left_out,
            only_text_shown: false,
        });
    }
}

/// The parts of the body in both versions, in order. A part outside of any
/// `multipart/alternative` is in both. For each outermost alternative, the page
/// shows one version, so it never has the HTML and the text of the same
/// content.
struct Body<'m> {
    parts: Vec<BodyPart<'m>>,
}

struct BodyPart<'m> {
    part: MessagePart<'m>,
    /// The outermost `multipart/alternative` that this part is in.
    alternative: Option<PartId>,
    in_html: bool,
    in_text: bool,
}

impl<'m> Body<'m> {
    fn new(msg: &'m mail_parser::Message<'_>) -> Self {
        let root = msg.root();
        // `mail-parser` leaves a text out of both of its lists if it follows
        // HTML inside of an alternative, and HTML if it follows a text.
        let is_in_body = |part: &MessagePart<'_>| part.in_html_body() || part.in_text_body() || (part.is_text() && part.role() == PartRole::Dropped);
        let body_parts = || root.parts().filter(is_in_body);
        let related = RelatedHtml {
            texts: count_inside(body_parts().filter(MessagePart::is_text)),
            media: count_inside(body_parts().filter(|part| !part.is_text())),
            body_has_text: root.html_body().any(|part| part.is_text()),
        };
        let mut found = HashSet::new();
        let parts: Vec<_> = root
            .parts()
            .filter(|part| is_in_body(part) || related.parent_of(part).is_some_and(|parent| found.insert(parent)))
            .collect();

        // Decided here, because `mail-parser` can put both versions of the same
        // content in one list if alternatives are nested.
        let html = count_inside(parts.iter().copied().filter(is_html));
        let text = count_inside(parts.iter().copied().filter(is_plain_text));
        let with_text_branch: HashSet<_> = parts
            .iter()
            .filter(|part| is_plain_text(part))
            .flat_map(alternatives_around)
            .filter(|(_, branch)| !html.contains_key(&branch.id()))
            .map(|(alternative, _)| alternative.id())
            .collect();
        // Whether `part` is a piece of an HTML version that has a text version.
        let is_piece_of_html =
            |part: &_| alternatives_around(part).any(|(alternative, branch)| with_text_branch.contains(&alternative.id()) && html.contains_key(&branch.id()));

        let parts = parts
            .into_iter()
            .map(|part| {
                let (in_html, in_text) = if is_html(&part) {
                    (true, !is_other_version(&part, &text))
                } else if is_plain_text(&part) {
                    (!is_other_version(&part, &html), !is_piece_of_html(&part))
                } else {
                    (part.in_html_body(), part.in_text_body())
                };
                BodyPart {
                    part,
                    alternative: alternatives_around(&part).last().map(|(alternative, _)| alternative.id()),
                    in_html,
                    in_text,
                }
            })
            .collect();
        Self { parts }
    }

    /// The parts to show, where these alternatives are shown as text and all
    /// others as HTML.
    fn parts_with(&self, text_versions: &HashSet<PartId>) -> Vec<&BodyPart<'m>> {
        let is_text_version = |part: &BodyPart<'_>| part.alternative.is_some_and(|alternative| text_versions.contains(&alternative));
        self.parts
            .iter()
            .filter(|part| if is_text_version(part) { part.in_text } else { part.in_html })
            .collect()
    }

    fn alternatives(&self, with: impl Fn(&BodyPart<'_>) -> bool) -> HashSet<PartId> {
        self.parts.iter().filter(|part| with(part)).filter_map(|part| part.alternative).collect()
    }

    /// Alternatives whose HTML version has only images, unlike the other.
    fn alternatives_without_html_text(&self) -> HashSet<PartId> {
        let with_html_text = self.alternatives(|part| part.in_html && part.part.is_text());
        let mut without = self.alternatives(|part| part.in_text && part.part.is_text());
        without.retain(|alternative| !with_html_text.contains(alternative));
        without
    }

    /// Alternatives with a text version that isn't blank. An empty text part
    /// next to the HTML is common.
    fn alternatives_with_text(&self) -> HashSet<PartId> {
        self.alternatives(|part| part.in_text && !part.in_html && part.part.text().is_some_and(|text| !text.trim().is_empty()))
    }
}

fn is_html(part: &MessagePart<'_>) -> bool {
    matches!(part.kind(), PartKind::Html)
}

fn is_plain_text(part: &MessagePart<'_>) -> bool {
    matches!(part.kind(), PartKind::Text)
}

/// The multiparts that a part is in, from the inside out. `mail-parser` allows
/// no more than 64.
fn multiparts_around<'m>(part: &MessagePart<'m>) -> impl Iterator<Item = MessagePart<'m>> + use<'m> {
    iter::successors(part.parent(), MessagePart::parent)
}

/// The alternatives that a part is in, from the inside out, each with its
/// branch that has the part.
fn alternatives_around<'m>(part: &MessagePart<'m>) -> impl Iterator<Item = (MessagePart<'m>, MessagePart<'m>)> + use<'m> {
    multiparts_around(part)
        .zip(iter::once(*part).chain(multiparts_around(part)))
        .filter(|(multipart, _)| multipart.is_content_type("multipart", "alternative"))
}

/// How many of these parts there are inside of each multipart, or 1 for the
/// part itself.
fn count_inside<'m>(parts: impl Iterator<Item = MessagePart<'m>>) -> HashMap<PartId, usize> {
    let mut counts = HashMap::new();
    for part in parts.flat_map(|part| iter::once(part).chain(multiparts_around(&part))) {
        *counts.entry(part.id()).or_default() += 1;
    }
    counts
}

/// Whether one of the counted parts is in another branch of an alternative that
/// `part` is in.
fn is_other_version(part: &MessagePart<'_>, counts: &HashMap<PartId, usize>) -> bool {
    let count = |part: MessagePart<'_>| counts.get(&part.id()).copied().unwrap_or_default();
    alternatives_around(part).any(|(alternative, branch)| count(alternative) > count(branch))
}

/// `mail-parser` takes only the first part of a `multipart/related` for the
/// body. If that is an image, the HTML is among the others.
struct RelatedHtml {
    /// How many texts of the body each multipart has inside.
    texts: HashMap<PartId, usize>,
    /// How many images, audio and video parts of the body.
    media: HashMap<PartId, usize>,
    body_has_text: bool,
}

impl RelatedHtml {
    /// The `multipart/related` that has this part as its HTML, if no text of it
    /// is in the body.
    fn parent_of(&self, part: &MessagePart<'_>) -> Option<PartId> {
        let is_attached = part.content_disposition().is_some_and(|disposition| disposition.is_attachment());
        let parent = part.parent().filter(|parent| parent.is_content_type("multipart", "related"))?.id();
        let starts_with_media = self.media.contains_key(&parent) || !self.body_has_text;
        (is_html(part) && !is_attached && starts_with_media && !self.texts.contains_key(&parent)).then_some(parent)
    }
}

/// The text of all these parts that have one, each starting on a new line.
fn join_texts<'m>(parts: impl Iterator<Item = MessagePart<'m>>) -> Option<String> {
    let mut texts = parts.filter_map(|part| {
        let text = part.text()?;
        Some(if is_html(&part) { Cow::Owned(html_to_text(&text)) } else { text })
    });
    let mut joined = texts.next()?.into_owned();
    for text in texts {
        if !(text.is_empty() || joined.is_empty() || joined.ends_with('\n')) {
            joined.push('\n');
        }
        joined.push_str(&text);
    }
    Some(joined)
}

struct Sources<'m> {
    /// The HTML of each part, before it is sanitized. `None` for images and
    /// blank texts.
    html: Vec<Option<Cow<'m, str>>>,
    checked: Checked,
}

/// `None` if the parts are together too complex. See `complexity::check`.
fn html_sources<'m>(parts: &[&BodyPart<'m>], mut limits: HtmlLimits, used: HtmlLimits) -> Option<Sources<'m>> {
    // The HTML of a text can be several times as long, so stop before making
    // too much of it.
    let mut room_for_text = limits.text;
    let mut html = Vec::with_capacity(parts.len());
    for BodyPart { part, .. } in parts {
        let text = part.text();
        html.push(if is_html(part) {
            text
        } else if let Some(text) = text {
            room_for_text = room_for_text.checked_sub(text.len())?;
            (!text.trim().is_empty()).then(|| Cow::Owned(text_to_html(&keep_spaces(&text))))
        } else {
            None
        });
    }
    // What is added for photos, and by `build_page` for each part.
    let photos = parts.iter().filter(|part| photo_type(&part.part).is_some()).count();
    let wrappers = if parts.len() > 1 { parts.len() } else { 0 };
    limits.elements = limits.elements.checked_sub(photos + wrappers)?;
    let checked = complexity::check(html.iter().flatten().map(|source| &**source), limits, used).ok()?;
    Some(Sources { html, checked })
}

/// Replace the spaces that a browser would leave out.
fn keep_spaces(text: &str) -> String {
    let mut kept = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    let mut starts_line = true;
    while let Some(c) = chars.next() {
        let is_followed = matches!(chars.peek(), Some(' ' | '\t'));
        kept.push(if c == ' ' && (starts_line || is_followed) { '\u{a0}' } else { c });
        starts_line = c == '\n';
    }
    kept
}

/// Strip angle brackets and surrounding whitespace from a Content-ID / `cid:`
/// reference so the two forms compare equal.
fn normalize_cid(id: &str) -> String {
    id.trim().trim_start_matches('<').trim_end_matches('>').to_string()
}

/// The normalized Content-ID in the address of an image, if it is a `cid:` one.
/// The `cid` URI scheme is case-insensitive (RFC 2392).
pub(crate) fn cid_in_address(value: &str) -> Option<String> {
    strip_prefix_any_case(value.trim(), "cid:").map(normalize_cid)
}

/// The type to show an image of the body with, or `None` if it isn't shown.
/// Fixed, so that nothing the sender wrote gets into the page.
fn photo_type(part: &MessagePart<'_>) -> Option<&'static str> {
    let content_type = part.content_type().filter(|content_type| content_type.ctype() == "image")?;
    // In lowercase, however it is written.
    match content_type.subtype()? {
        "png" => Some("image/png"),
        "jpeg" | "jpg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        _ => None,
    }
}

/// Marks the images that `place_photo` adds. Senders can't use it, because the
/// sanitizer removes every `class`.
const PHOTO_CLASS: &str = "mk-photo";

/// Encloses an index into `InlineImages::placed` where a `cid:` image goes once
/// the HTML is sanitized. The HTML parser never lets this character through, so
/// a sender can't write it.
const PLACEHOLDER: char = '\0';

/// Decides which inline images a page gets. Works with sizes only: the images
/// are encoded once, straight into the finished page.
struct InlineImages {
    by_cid: HashMap<String, InlineImage>,
    /// Bytes still free for images in the page.
    room: usize,
    /// The images that got room. ammonia may still drop the place of one, for
    /// example in an SVG `<animate>`. Its room is not given back.
    placed: Vec<InlineImage>,
    left_out: bool,
}

#[derive(Clone, Copy)]
struct InlineImage {
    part: PartId,
    /// See `photo_type`. `None` for a `cid:` image, which has the type that the
    /// sender wrote.
    photo_type: Option<&'static str>,
    /// Length of its `data:` URI in the page.
    len: usize,
}

impl InlineImages {
    fn new(msg: &mail_parser::Message<'_>, max_bytes: usize) -> Self {
        // An `<img>` can refer to any attachment and to the images of the body.
        // Of several with the same name, it gets the last.
        let parts: HashMap<_, _> = msg
            .root()
            .parts()
            .filter(|part| part.is_attachment() || part.content_type().is_some_and(|content_type| content_type.ctype() == "image"))
            .filter_map(|part| Some((normalize_cid(part.content_id()?), part)))
            .collect();
        let by_cid = parts
            .into_iter()
            .map(|(cid, part)| {
                let image = InlineImage {
                    part: part.id(),
                    photo_type: None,
                    len: data_uri_len(&part, &content_type_string(&part)),
                };
                (cid, image)
            })
            .collect();
        Self {
            by_cid,
            room: max_bytes,
            placed: Vec::new(),
            left_out: false,
        }
    }

    /// The parts that these Content-IDs stand for.
    fn parts_with(&self, cids: &HashSet<String>) -> HashSet<PartId> {
        cids.iter().filter_map(|cid| self.by_cid.get(cid)).map(|image| image.part).collect()
    }

    /// Whether `len` more bytes fit in the page. If so, they are used up.
    fn take_room(&mut self, len: usize) -> bool {
        if let Some(room) = self.room.checked_sub(len) {
            self.room = room;
            return true;
        }
        self.left_out = true;
        false
    }

    /// The `src` for a `cid:` image, or `None` if it is unknown or doesn't fit.
    fn place_cid(&mut self, cid: &str) -> Option<String> {
        self.place(*self.by_cid.get(cid)?)
    }

    /// The element for an image of the body, or `None` if it doesn't fit.
    fn place_photo(&mut self, part: &MessagePart<'_>, photo_type: &'static str) -> Option<String> {
        let src = self.place(InlineImage {
            part: part.id(),
            photo_type: Some(photo_type),
            len: data_uri_len(part, photo_type),
        })?;
        Some(format!("<img class=\"{PHOTO_CLASS}\" src=\"{src}\">"))
    }

    fn place(&mut self, image: InlineImage) -> Option<String> {
        self.take_room(image.len).then(|| {
            self.placed.push(image);
            format!("{PLACEHOLDER}{}{PLACEHOLDER}", self.placed.len() - 1)
        })
    }
}

/// Length of what `push_data_uri` writes.
fn data_uri_len(part: &MessagePart<'_>, content_type: &str) -> usize {
    let encoded = base64::encoded_len(part.decoded_len(), true).unwrap_or(usize::MAX);
    "data:;base64,".len().saturating_add(escaped_len(content_type)).saturating_add(encoded)
}

fn push_data_uri(page: &mut String, part: &MessagePart<'_>, content_type: &str) {
    page.push_str("data:");
    for c in content_type.chars() {
        match escape(c) {
            Some(escaped) => page.push_str(escaped),
            None => page.push(c),
        }
    }
    page.push_str(";base64,");
    BASE64.encode_string(part.decoded(), page);
    #[cfg(test)]
    ENCODED.with_borrow_mut(|encoded| encoded.push(normalize_cid(part.content_id().unwrap_or_default())));
}

#[cfg(test)]
thread_local! {
    /// Content-IDs of the images that `push_data_uri` encoded.
    static ENCODED: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// How ammonia writes a character in an attribute value, if not as itself.
fn escape(c: char) -> Option<&'static str> {
    match c {
        '&' => Some("&amp;"),
        '"' => Some("&quot;"),
        '<' => Some("&lt;"),
        '>' => Some("&gt;"),
        '\u{a0}' => Some("&nbsp;"),
        _ => None,
    }
}

/// Length of an attribute value in the page.
fn escaped_len(value: &str) -> usize {
    value.chars().map(|c| escape(c).map_or(c.len_utf8(), str::len)).sum()
}

/// Join the sanitized parts, and put the images in place of their placeholders.
/// If there are several parts, each gets its own `<div>`.
fn build_page(mut pieces: Vec<String>, msg: &mail_parser::Message<'_>, placed: &[InlineImage]) -> String {
    const START: &str = "<div>";
    const END: &str = "</div>";

    let is_alone = pieces.len() == 1;
    if is_alone && placed.is_empty() {
        return pieces.remove(0);
    }
    let len = pieces.iter().map(|piece| START.len() + piece.len() + END.len()).sum::<usize>() + placed.iter().map(|image| image.len).sum::<usize>();
    let mut page = String::with_capacity(len);
    let mut written: HashMap<_, Range<usize>> = HashMap::new();
    for piece in pieces {
        if !is_alone {
            page.push_str(START);
        }
        // Text and indexes take turns.
        for (n, text) in piece.split(PLACEHOLDER).enumerate() {
            if n % 2 == 0 {
                page.push_str(text);
                continue;
            }
            let Some(image) = text.parse().ok().and_then(|index: usize| placed.get(index)) else {
                continue;
            };
            let key = (image.part, image.photo_type);
            if let Some(copy) = written.get(&key) {
                page.extend_from_within(copy.clone());
            } else {
                let start = page.len();
                let part = msg.part(image.part).expect("an id from this message");
                let content_type = image.photo_type.map_or_else(|| content_type_string(&part), str::to_string);
                push_data_uri(&mut page, &part, &content_type);
                written.insert(key, start..page.len());
            }
        }
        if !is_alone {
            page.push_str(END);
        }
    }
    page
}

/// `str::strip_prefix`, ignoring ASCII case.
fn strip_prefix_any_case<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    let (start, rest) = value.split_at_checked(prefix.len())?;
    start.eq_ignore_ascii_case(prefix).then_some(rest)
}

/// Whether a browser would read this address as a `data:` URI. Browsers skip
/// control characters and spaces before it, and tabs and line breaks anywhere.
pub(crate) fn is_data_uri(value: &str) -> bool {
    value
        .trim_start_matches(|c| c <= ' ')
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .take(5)
        .map(|c| c.to_ascii_lowercase())
        .eq("data:".chars())
}

/// Rewrite an `<img src>` value: put a placeholder for a `cid:` image; block or
/// keep remote URLs per `load_remote`; keep `data:` URIs that fit; pass
/// everything else through.
fn rewrite_img_src<'a>(value: &'a str, load_remote: bool, images: &Mutex<InlineImages>, removed_remote: &AtomicBool) -> Option<Cow<'a, str>> {
    let trimmed = value.trim();
    if let Some(cid) = cid_in_address(value) {
        // None drops the src (neutral broken-image placeholder).
        return images.lock().expect("not poisoned").place_cid(&cid).map(Cow::Owned);
    }
    if is_data_uri(value) {
        let fits = images.lock().expect("not poisoned").take_room(escaped_len(value));
        return fits.then_some(Cow::Borrowed(value));
    }
    let is_remote = ["http://", "https://", "//"]
        .iter()
        .any(|prefix| strip_prefix_any_case(trimmed, prefix).is_some());
    if is_remote && !load_remote {
        removed_remote.store(true, Ordering::Relaxed);
        return None; // block: drop src
    }
    // Anything else the scheme filter allows.
    Some(Cow::Borrowed(value))
}

/// Sanitize with ammonia: tighten URL schemes, force link hardening, delete
/// `<style>`/`<script>` content, and rewrite `<img src>` via the attribute
/// filter. The default ammonia allowlist already excludes `script`, `style`,
/// `iframe`, `object`, `embed`, `form`, `input`, `svg`, `math` and the inline
/// `style=` attribute, so we do not re-add them. `build_page` completes the
/// result.
fn cleaner(load_remote: bool, images: &Arc<Mutex<InlineImages>>, removed_remote: &Arc<AtomicBool>) -> ammonia::Builder<'static> {
    let images = Arc::clone(images);
    let removed_remote = Arc::clone(removed_remote);
    // `data`/`cid` are included so the attribute filter can resolve inline
    // images to data: URIs regardless of ammonia's scheme-check ordering.
    let schemes: HashSet<&str> = ["http", "https", "mailto", "tel", "data", "cid"].into_iter().collect();
    let clean_content: HashSet<&str> = ["script", "style"].into_iter().collect();

    let mut builder = ammonia::Builder::default();
    builder
        .url_schemes(schemes)
        .clean_content_tags(clean_content)
        .link_rel(Some("noopener noreferrer"))
        .add_tag_attributes("a", &["target"])
        .set_tag_attribute_value("a", "target", "_blank")
        .attribute_filter(move |element, attribute, value| {
            if element == "img" && attribute == "src" {
                return rewrite_img_src(value, load_remote, &images, &removed_remote);
            }
            Some(Cow::Borrowed(value))
        });
    builder
}

fn sanitize_html(cleaner: &ammonia::Builder<'_>, html: &str) -> String {
    // `to_string` would hold the page twice.
    let mut sanitized = Vec::with_capacity(html.len());
    cleaner.clean(html).write_to(&mut sanitized).expect("writing to memory can't fail");
    String::from_utf8(sanitized).expect("ammonia writes UTF-8")
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use super::*;

    fn render(fixture: &[u8], load_remote: bool) -> RenderedBody {
        render_message_for_display(fixture, load_remote).unwrap()
    }

    #[test]
    fn unparseable_is_err() {
        render_message_for_display(b"", false).unwrap_err();
    }

    #[test]
    fn text_only_message_has_no_html() {
        let out = render(include_bytes!("../fixtures/render_text_only.eml"), false);
        assert!(out.html.is_none());
        assert!(out.text.as_deref().unwrap().contains("plain body"));
        assert!(!out.has_remote_content);
    }

    #[test]
    fn script_and_handlers_are_stripped() {
        let out = render(include_bytes!("../fixtures/render_script.eml"), false);
        let html = out.html.unwrap();
        assert!(!html.contains("<script"), "script tag removed");
        assert!(!html.to_ascii_lowercase().contains("alert("), "script text removed");
        assert!(!html.to_ascii_lowercase().contains("onclick"), "event handler removed");
        assert!(!html.to_ascii_lowercase().contains("javascript:"), "javascript: URL removed");
    }

    #[test]
    fn remote_image_blocked_by_default_and_flagged() {
        let out = render(include_bytes!("../fixtures/render_html_remote.eml"), false);
        let html = out.html.unwrap();
        assert!(!html.contains("http://track.example.com"), "remote src stripped");
        assert!(out.has_remote_content, "remote content flag set");
    }

    #[test]
    fn remote_image_kept_when_load_remote() {
        let out = render(include_bytes!("../fixtures/render_html_remote.eml"), true);
        let html = out.html.unwrap();
        assert!(html.contains("http://track.example.com"), "remote src retained on opt-in");
    }

    #[test]
    fn cid_image_rewritten_to_data_uri() {
        let out = render(include_bytes!("../fixtures/render_html_cid.eml"), false);
        let html = out.html.unwrap();
        assert!(html.contains("data:image/png;base64,"), "cid rewritten to data URI");
        assert!(!html.contains("cid:"), "no cid: reference remains");
        assert!(!out.has_remote_content, "inline cid images are not remote content");
    }

    #[test]
    fn unknown_cid_drops_src() {
        // Reference a cid with no matching inline part: the src is dropped
        // entirely rather than leaking a cid: or fabricating a data: URI.
        let raw = b"From: alice@example.com\n\
                    To: bob@example.com\n\
                    Subject: Missing inline\n\
                    Content-Type: text/html; charset=utf-8\n\
                    \n\
                    <html><body><img src=\"cid:missing@x\" alt=\"gone\"></body></html>\n";
        let out = render(raw, false);
        let html = out.html.unwrap();
        assert!(!html.contains("cid:"), "unresolved cid: must not leak");
        assert!(!html.contains("data:"), "no data: URI fabricated for unknown cid");
        assert!(!out.has_remote_content, "dropped inline cid is not remote content");
    }

    #[test]
    fn protocol_relative_src_is_blocked_and_flagged() {
        let raw = b"From: alice@example.com\n\
                    To: bob@example.com\n\
                    Subject: Protocol relative\n\
                    Content-Type: text/html; charset=utf-8\n\
                    \n\
                    <html><body><img src=\"//track.example.com/p.gif\"></body></html>\n";
        let blocked = render(raw, false);
        let html = blocked.html.unwrap();
        assert!(!html.contains("track.example.com"), "protocol-relative src stripped");
        assert!(blocked.has_remote_content, "protocol-relative remote flagged");

        let kept = render(raw, true);
        assert!(kept.html.unwrap().contains("track.example.com"), "protocol-relative src retained on opt-in");
    }

    #[test]
    fn whitespace_only_html_falls_back_to_text() {
        // multipart/alternative: the HTML part is entirely a <script>, which
        // ammonia strips to empty, so we must fall back to the text/plain part.
        let raw = b"From: alice@example.com\n\
                    To: bob@example.com\n\
                    Subject: Script-only html\n\
                    Content-Type: multipart/alternative; boundary=\"b1\"\n\
                    \n\
                    --b1\n\
                    Content-Type: text/plain; charset=utf-8\n\
                    \n\
                    fallback plain text\n\
                    --b1\n\
                    Content-Type: text/html; charset=utf-8\n\
                    \n\
                    <html><body><script>alert('x')</script></body></html>\n\
                    --b1--\n";
        let out = render(raw, false);
        assert!(out.html.is_none(), "empty sanitized html falls back to none");
        assert!(out.text.as_deref().unwrap().contains("fallback plain text"), "text/plain body surfaced");
        assert!(!out.has_remote_content);
    }

    /// A message with only an HTML part.
    fn html_message(html: &str) -> Vec<u8> {
        format!("From: alice@example.com\nContent-Type: text/html; charset=utf-8\nContent-Transfer-Encoding: 8bit\n\n{html}\n").into_bytes()
    }

    #[test]
    fn non_latin_image_names_are_kept() {
        for name in ["é", "日", "🙂"] {
            for before in 0..=5 {
                for after in ["", ".png"] {
                    let img = format!("<img src=\"{}{name}{after}\">", &"image"[..before]);
                    let html = render(&html_message(&img), false).html.unwrap();
                    assert_eq!(html.trim(), img);
                }
            }
        }
    }

    #[test]
    fn cid_prefix_matches_in_any_case() {
        let raw = include_str!("../fixtures/render_html_cid.eml");
        for prefix in ["cid:", "CID:", "Cid:"] {
            let html = render(raw.replace("cid:", prefix).as_bytes(), false).html.unwrap();
            assert!(html.contains("data:image/png;base64,"), "{prefix}");
        }
        let html = render(&html_message("<img src=\"CID:日本\" alt=\"x\">"), false).html.unwrap();
        assert_eq!(html.trim(), "<img alt=\"x\">");
    }

    /// An HTML message with inline parts, given as Content-ID, type and bytes.
    fn related_message(html: &str, images: &[(&str, &str, &[u8])]) -> Vec<u8> {
        let mut raw = format!(
            "From: alice@example.com\nContent-Type: multipart/related; boundary=\"b1\"\n\n--b1\nContent-Type: text/html; \
             charset=utf-8\nContent-Transfer-Encoding: 8bit\n\n{html}\n"
        );
        for (cid, content_type, bytes) in images {
            let body = BASE64.encode(bytes);
            let _ = write!(
                raw,
                "--b1\nContent-Type: {content_type}\nContent-ID: <{cid}>\nContent-Transfer-Encoding: base64\n\n{body}\n"
            );
        }
        raw.push_str("--b1--\n");
        raw.into_bytes()
    }

    #[test]
    fn ordinary_message_gives_the_same_page_as_before_the_limit() {
        let raw = related_message(
            "<p>Hi &amp; bye\u{a0}日本</p><img src=\"cid:a\" alt=\"A\" width=\"10\"><img alt=\"B\" src=\" CID:&lt;b&gt; \">\
             <img src=\"cid:a\"><img src='data:image/svg+xml,<svg a=\"1\">&amp;\u{a0}'><img src=\"pic.png\"><img src=\"cid:none\" alt=\"N\">\
             <img src=\"https://x.example/i.png\"><a href=\"https://x.example/\">x</a>",
            &[("a", "image/png", b"first"), ("b", "image/x&y", b"second"), ("unused", "image/png", b"unused")],
        );
        let page = |remote: &str| {
            format!(
                "<p>Hi &amp; bye&nbsp;日本</p><img src=\"data:image/png;base64,Zmlyc3Q=\" alt=\"A\" width=\"10\">\
                 <img alt=\"B\" src=\"data:image/x&amp;y;base64,c2Vjb25k\"><img src=\"data:image/png;base64,Zmlyc3Q=\">\
                 <img src=\"data:image/svg+xml,&lt;svg a=&quot;1&quot;&gt;&amp;&nbsp;\"><img src=\"pic.png\"><img alt=\"N\">\
                 <img{remote}><a href=\"https://x.example/\" target=\"_blank\" rel=\"noopener noreferrer\">x</a>"
            )
        };
        assert_eq!(render(&raw, false).html.unwrap().trim(), page(""));
        assert_eq!(render(&raw, true).html.unwrap().trim(), page(" src=\"https://x.example/i.png\""));
    }

    #[test]
    fn images_stay_in_their_places_in_unusual_html() {
        let raw = related_message(
            "x\0y&#0;<p title=\"\0&#0;\">\0</p><svg><![CDATA[\0]]><a><img src=\"cid:b\" alt=\"b\"></a><foreignObject>\0<img src=\"cid:a\" \
             alt=\"a\"></foreignObject></svg><math><mi>\0<img src=\"cid:b\" alt=\"b\"></mi></math><table>\0<img src=\"cid:a\" alt=\"a\"><tr><td><img \
             src=\"cid:b\" alt=\"b\"></td></tr></table><select><option selected><img src=\"cid:a\" alt=\"a\"></option></select><form><img src=\"cid:b\" \
             alt=\"b\"></form><template><img src=\"cid:a\" alt=\"a\"></template><textarea>\0<img src=\"cid:a\"></textarea><img src=\"cid:a\" alt=\"a\">",
            &[("a", "image/png", b"first"), ("b", "image/png", b"second")],
        );
        let html = render(&raw, false).html.unwrap();
        assert!(!html.contains('\0'), "{html:?}");
        let images: Vec<_> = html.split("<img ").skip(1).map(|img| img.split('>').next().unwrap()).collect();
        assert!(images.len() >= 7, "{html}");
        for img in images {
            assert!(
                img == "src=\"data:image/png;base64,Zmlyc3Q=\" alt=\"a\"" || img == "src=\"data:image/png;base64,c2Vjb25k\" alt=\"b\"",
                "{img} in {html}"
            );
        }
    }

    #[test]
    fn an_image_dropped_with_its_element_does_not_shift_the_others() {
        // ammonia asks for the `values` of the `<animate>`, then drops it.
        let raw = related_message(
            "<img id=q src=cid:b><svg><animate href=\"#q\" attributeName=src values=\"cid:a;cid:a\"></animate></svg><img src=cid:b>",
            &[("a", "image/png", b"first"), ("b", "image/png", b"second")],
        );
        let image = "<img src=\"data:image/png;base64,c2Vjb25k\">";
        assert_eq!(render(&raw, false).html.unwrap().trim(), format!("{image}{image}"));
    }

    #[test]
    fn an_image_is_encoded_once_and_only_if_the_page_shows_it() {
        let raw = related_message(
            "<img src=\"cid:shown\"><img src=\"cid:shown\"><img src=\"cid:large\">",
            &[
                ("unused", "image/png", b"unused"),
                ("shown", "image/png", b"shown"),
                ("large", "image/png", &[0; 300]),
            ],
        );
        ENCODED.take();
        let (html, left_out) = page_with_room(&raw, 100);
        assert_eq!(html.matches("data:").count(), 2);
        assert!(left_out);
        // `page_with_room` renders twice.
        assert_eq!(ENCODED.take(), ["shown", "shown"]);
    }

    /// The page with room for `max` bytes of inline images, and whether images
    /// were left out. Must be the same with remote images loaded.
    fn page_with_room(raw: &[u8], max: usize) -> (String, bool) {
        let out = render_with_limits(raw, false, max, HtmlLimits::PAGE).unwrap();
        assert_eq!(render_with_limits(raw, true, max, HtmlLimits::PAGE).unwrap(), out);
        assert!(!out.has_remote_content);
        (out.html.unwrap().trim().to_string(), out.images_left_out)
    }

    #[test]
    fn copies_of_an_image_stop_at_the_limit_and_smaller_ones_still_appear() {
        let raw = related_message(
            &format!("{}<img src=\"cid:small\" alt=\"s\">", "<img src=\"cid:big\" alt=\"b\">".repeat(1000)),
            &[("big", "image/png", &[0; 300]), ("small", "image/png", b"abc")],
        );
        let big = format!("data:image/png;base64,{}", "A".repeat(400));
        let small = "data:image/png;base64,YWJj";
        let (html, left_out) = page_with_room(&raw, 3 * big.len() + small.len());
        assert_eq!(
            html,
            format!(
                "{}{}<img src=\"{small}\" alt=\"s\">",
                format!("<img src=\"{big}\" alt=\"b\">").repeat(3),
                "<img alt=\"b\">".repeat(997)
            )
        );
        assert!(left_out);
    }

    #[test]
    fn the_limit_counts_every_byte_that_ends_up_in_the_page() {
        for (html, content_type) in [
            ("<img src=\"cid:a\">", "image/png"),
            ("<img src=\"cid:a\">", "image/x&y"),
            ("<img src='data:image/svg+xml,<svg a=\"1\">&amp;\u{a0}日本'>", "image/png"),
        ] {
            let raw = related_message(html, &[("a", content_type, b"ab")]);
            let full = render(&raw, false).html.unwrap().trim().to_string();
            let size = full.len() - "<img src=\"\">".len();
            assert_eq!(page_with_room(&raw, size), (full, false), "{html}");
            assert_eq!(page_with_room(&raw, size - 1), ("<img>".to_string(), true), "{html}");
        }
    }

    #[test]
    fn images_written_into_the_html_share_the_limit_in_page_order() {
        let data = "data:image/png;base64,YWJj";
        let raw = related_message(
            &format!("<img src=\"{data}\"><img src=\"cid:a\"><img src=\"{data}\"><img src=\"cid:a\">"),
            &[("a", "image/png", b"xyz")],
        );
        let (html, left_out) = page_with_room(&raw, 2 * data.len());
        assert_eq!(html, format!("<img src=\"{data}\"><img src=\"data:image/png;base64,eHl6\"><img><img>"));
        assert!(left_out);
    }

    #[test]
    fn a_data_address_is_recognized_as_browsers_do() {
        for src in [
            "DATA:image/png;base64,YWJj",
            " \u{1}data:image/png;base64,YWJj",
            "da\tt\na:image/png;base64,YWJj",
        ] {
            let (html, left_out) = page_with_room(&html_message(&format!("<img src=\"{src}\" alt=\"x\">")), 10);
            assert_eq!((html.as_str(), left_out), ("<img alt=\"x\">", true), "{src:?}");
        }
    }

    #[test]
    fn only_images_over_the_limit_are_reported_as_left_out() {
        let raw = related_message(
            "<img src=\"cid:none\" alt=\"gone\"><img src=\"https://x.example/i.png\"><img src=\"pic.png\">",
            &[("unused", "image/png", &[0; 300])],
        );
        let out = render_with_limits(&raw, false, 0, HtmlLimits::PAGE).unwrap();
        assert_eq!(out.html.unwrap().trim(), "<img alt=\"gone\"><img><img src=\"pic.png\">");
        assert!(out.has_remote_content);
        assert!(!out.images_left_out);
    }

    /// Limits low enough for small tests.
    const LOW: HtmlLimits = HtmlLimits {
        elements: 50,
        depth: 10,
        text: 1000,
        ..HtmlLimits::PAGE
    };

    /// HTML that is over one of the `LOW` limits, each with the word "hello".
    fn too_complex() -> [String; 4] {
        [
            format!("<p><b title=1><b title=2><b title=3><b title=4>{}hello", "<p>x".repeat(10)),
            format!("<p title='{}'>hello", "x".repeat(1000)),
            format!("{}hello", "<div>".repeat(11)),
            format!("{}hello", "<br>".repeat(51)),
        ]
    }

    #[test]
    fn too_complex_html_is_replaced_by_its_text() {
        for html in too_complex() {
            let raw = html_message(&format!("{html} &lt;b&gt;<img src=\"https://x.example/i.png\">"));
            for load_remote in [false, true] {
                let out = render_with_limits(&raw, load_remote, 1000, LOW).unwrap();
                assert!(out.text.as_ref().unwrap().trim().ends_with("hello <b>"), "{out:?}");
                let expected = RenderedBody {
                    text: out.text.clone(),
                    only_text_shown: true,
                    ..RenderedBody::default()
                };
                assert_eq!(out, expected);
            }
        }
    }

    #[test]
    fn too_complex_html_is_replaced_by_the_text_part_unless_that_is_empty() {
        for (own_text, expected) in [("own text", "own text"), (" ", "hello")] {
            for html in too_complex() {
                let raw = format!(
                    "From: alice@example.com\nContent-Type: multipart/alternative; boundary=\"b1\"\n\n--b1\nContent-Type: \
                     text/plain\n\n{own_text}\n--b1\nContent-Type: text/html\n\n{html}\n--b1--\n"
                );
                let out = render_with_limits(raw.as_bytes(), false, 1000, LOW).unwrap();
                assert!(out.only_text_shown);
                assert_eq!(out.html, None);
                assert!(out.text.as_ref().unwrap().trim().ends_with(expected), "{out:?}");
            }
        }
    }

    #[test]
    fn a_large_image_in_the_html_does_not_make_it_too_complex() {
        let raw = html_message(&format!("<p>hello</p><img alt=\"x\" src=\"data:image/png;base64,{}\">", "A".repeat(2000)));
        let shown = render_with_limits(&raw, false, 3000, LOW).unwrap();
        assert_eq!(shown, render(&raw, false));
        let left_out = render_with_limits(&raw, false, 1000, LOW).unwrap();
        assert_eq!(left_out.html.unwrap().trim(), "<p>hello</p><img alt=\"x\">");
        assert!(left_out.images_left_out);
        assert!(!left_out.only_text_shown);
    }

    #[test]
    fn html_at_a_limit_gives_the_same_page_as_without_limits() {
        for (html, limits) in [
            (
                "<p><b title=1><b title=2>a<p>b",
                HtmlLimits {
                    elements: 6,
                    ..HtmlLimits::PAGE
                },
            ),
            ("<div><div><div>a</div></div></div>", HtmlLimits { depth: 3, ..HtmlLimits::PAGE }),
            ("<p title=abc>0123456789", HtmlLimits { text: 19, ..HtmlLimits::PAGE }),
        ] {
            // Without the line break after the HTML.
            let raw = related_message(html, &[]);
            assert_eq!(render_with_limits(&raw, false, 1000, limits).unwrap(), render(&raw, false), "{html}");
        }
    }

    fn part(content_type: &str, body: &str) -> String {
        format!("Content-Type: {content_type}; charset=utf-8\nContent-Transfer-Encoding: 8bit\n\n{body}")
    }

    fn html(body: &str) -> String {
        part("text/html", body)
    }

    fn text(body: &str) -> String {
        part("text/plain", body)
    }

    /// A PNG, unless `headers` say otherwise, with "abc" as its content.
    fn image(headers: &str) -> String {
        let content_type = if headers.contains("Content-Type") { "" } else { "Content-Type: image/png\n" };
        format!("{content_type}{headers}Content-Transfer-Encoding: base64\n\nYWJj")
    }

    /// The parts of a `multipart/` part. The parts can be multiparts too.
    fn multipart(subtype: &str, parts: &[String]) -> String {
        // Longer for the outer ones, so another one for each level.
        let boundary = format!("b{:08}", parts.iter().map(String::len).sum::<usize>());
        let parts = parts.iter().map(|part| format!("--{boundary}\n{part}\n")).collect::<Vec<_>>().concat();
        format!("Content-Type: multipart/{subtype}; boundary=\"{boundary}\"\n\n{parts}--{boundary}--\n")
    }

    fn message(part: &str) -> Vec<u8> {
        format!("From: alice@example.com\n{part}").into_bytes()
    }

    fn mixed_message(parts: &[String]) -> Vec<u8> {
        message(&multipart("mixed", parts))
    }

    #[test]
    fn all_parts_are_shown_in_order() {
        let pdf = "Content-Type: application/pdf\n\nPDF".to_string();
        let raw = mixed_message(&[html("<p>one</p>"), pdf, text("two <b onclick=1>\nthree"), html("<i>four</i>")]);
        assert_eq!(
            render(&raw, false),
            RenderedBody {
                html: Some("<div><p>one</p></div><div>two &lt;b onclick=1&gt;<br>three</div><div><i>four</i></div>".into()),
                ..RenderedBody::default()
            }
        );
    }

    #[test]
    fn texts_are_joined_and_stay_plain_text() {
        let raw = mixed_message(&[text("one"), text("two\n"), text(""), text("  <three>  \n\n"), text("four")]);
        assert_eq!(
            render(&raw, false),
            RenderedBody {
                text: Some("one\ntwo\n  <three>  \n\nfour".into()),
                ..RenderedBody::default()
            }
        );
    }

    #[test]
    fn a_text_next_to_html_keeps_its_spaces() {
        let raw = mixed_message(&[html("x"), text(" a  b   c d\r\n\r\n   e \u{a0} \tf")]);
        assert_eq!(
            render(&raw, false).html.unwrap(),
            "<div>x</div><div>&nbsp;a&nbsp; b&nbsp;&nbsp; c d<br><br>&nbsp;&nbsp; e &nbsp;&nbsp;\tf</div>"
        );
    }

    #[test]
    fn parts_without_content_do_not_change_the_page() {
        let alone = render(&message(&html("<p>one</p>")), false);
        let raw = mixed_message(&[html("<script>x</script>"), text(" \n"), html("<p>one</p>"), text("")]);
        assert_eq!(render(&raw, false), alone);
    }

    #[test]
    fn html_and_text_versions_never_appear_together() {
        let (h, t) = (|name: &str| html(&format!("<p>H{name}")), |name: &str| text(&format!("T{name}")));
        let (mixed, related) = (|parts: &[_]| multipart("mixed", parts), |parts: &[_]| multipart("related", parts));
        let alternative = |parts: &[_]| multipart("alternative", parts);
        let empty = || html("<script>x</script>");
        for (body, expected) in [
            (alternative(&[t("1"), h("1")]), "H1"),
            (alternative(&[h("1"), t("1")]), "H1"),
            (mixed(&[t("a"), alternative(&[t("1"), h("1")]), t("b")]), "Ta H1 Tb"),
            (mixed(&[alternative(&[t("1"), h("1")]), alternative(&[t("2"), h("2")])]), "H1 H2"),
            (alternative(&[t("1"), related(&[h("1"), image("")])]), "H1"),
            (related(&[alternative(&[t("1"), h("1")]), image("")]), "H1"),
            (alternative(&[t("1"), mixed(&[h("1"), image(""), h("2")])]), "H1 H2"),
            (alternative(&[mixed(&[t("1"), image(""), t("2")]), h("1")]), "H1"),
            (alternative(&[t("1"), mixed(&[h("1"), alternative(&[t("2"), h("2")])])]), "H1 H2"),
            (alternative(&[t("1"), alternative(&[t("2"), h("2")]), h("3")]), "H2 H3"),
            // `mail-parser` puts a lone version in both lists.
            (alternative(&[alternative(&[t("1")]), h("1")]), "H1"),
            (alternative(&[mixed(&[alternative(&[t("1")])]), related(&[h("1"), image("")])]), "H1"),
            (alternative(&[t("1"), alternative(&[h("1")])]), "H1"),
            (alternative(&[t("1"), alternative(&[empty()])]), "T1"),
            (alternative(&[t("1"), mixed(&[alternative(&[t("2")]), h("2")])]), "T2 H2"),
            // `mail-parser` leaves some of these texts out of both lists.
            (alternative(&[t("1"), mixed(&[h("1"), t("2")])]), "H1 T2"),
            (alternative(&[t("1"), mixed(&[t("2"), h("2")])]), "T2 H2"),
            (alternative(&[t("1"), mixed(&[t("2"), h("2"), t("3"), h("3")])]), "T2 H2 T3 H3"),
            (alternative(&[mixed(&[h("1"), t("1")]), t("2")]), "H1 T1"),
            (alternative(&[mixed(&[t("1"), h("1")])]), "T1 H1"),
            (alternative(&[t("1"), mixed(&[h("1"), alternative(&[h("2"), t("2")]), t("3")])]), "H1 H2 T3"),
            // The text version then, without the pieces of the other one.
            (alternative(&[t("1"), mixed(&[empty(), t("2")])]), "T1"),
            (alternative(&[t("1"), mixed(&[t("2"), empty()])]), "T1"),
            // Only one version has text.
            (alternative(&[t("1"), related(&[image("")])]), "T1"),
            (alternative(&[t("1"), "Content-Type: text/calendar\n\nx".into()]), "T1"),
            (mixed(&[alternative(&[t("1"), related(&[image("")])]), h("2")]), "T1 H2"),
            (alternative(&[t("1"), empty()]), "T1"),
            (mixed(&[alternative(&[t("1"), empty()]), t("footer")]), "T1 Tfooter"),
            (mixed(&[alternative(&[t("1"), empty()]), alternative(&[t("2"), h("2")])]), "T1 H2"),
            (alternative(&[t("1"), mixed(&[empty(), h("2")])]), "H2"),
            (alternative(&[t("1"), alternative(&[t("2"), empty()]), h("3")]), "H3"),
        ] {
            let out = render(&message(&body), false);
            let shown = out.html.or(out.text).unwrap();
            let shown: Vec<_> = shown
                .split(|c: char| !c.is_ascii_alphanumeric())
                .filter(|word| word.starts_with(['H', 'T']))
                .collect();
            assert_eq!(shown.join(" "), expected, "{body}");
        }
    }

    #[test]
    fn html_after_its_images_is_shown_if_there_is_no_other_text() {
        let logo = || image("Content-ID: <logo>\n");
        let related = || multipart("related", &[logo(), html("<img src=\"cid:logo\"><p>hello</p>")]);
        let page = "<img src=\"data:image/png;base64,YWJj\"><p>hello</p>";
        for body in [related(), multipart("alternative", &[text("own"), related()]), multipart("mixed", &[related()])] {
            assert_eq!(render(&message(&body), false).html.as_deref(), Some(page), "{body}");
        }
        // A text elsewhere doesn't matter.
        let raw = mixed_message(&[related(), text("footer"), related().replace("logo", "other")]);
        assert_eq!(
            render(&raw, false).html.unwrap(),
            format!("<div>{page}</div><div>footer</div><div>{page}</div>")
        );

        let attached = html("<p>hello</p>").replace("\n\n", "\nContent-Disposition: attachment\n\n");
        let pdf = "Content-Type: application/pdf\n\nPDF".to_string();
        for (body, elsewhere) in [
            (vec![logo(), attached], ""),
            (vec![text("own"), html("<p>hello</p>")], ""),
            (vec![pdf, html("<p>hello</p>")], "footer"),
        ] {
            let raw = mixed_message(&[multipart("related", &body), text(elsewhere)]);
            assert!(!format!("{:?}", render(&raw, false)).contains("hello"), "{body:?}");
        }
    }

    #[test]
    fn a_too_complex_page_shows_the_pieces_of_one_version() {
        let long = html(&"<br>".repeat(51));
        for (own, expected) in [("own", "own\nfooter"), (" ", "\npiece\nfooter")] {
            let body = multipart("alternative", &[text(own), multipart("mixed", &[long.clone(), text("piece")])]);
            let out = render_with_limits(&mixed_message(&[body, text("footer")]), false, 1000, LOW).unwrap();
            assert!(out.only_text_shown);
            assert!(out.text.as_ref().unwrap().ends_with(expected), "{out:?}");
            assert_eq!(out.text.unwrap().contains("piece"), own == " ");
        }
    }

    #[test]
    fn a_page_that_is_built_twice_has_the_same_limits() {
        let blank = multipart("alternative", &[text("own"), html("<script>x</script>")]);
        let raw = mixed_message(&[html(&"a".repeat(20)), blank]);
        // The first part both times, "x" and "own".
        let used = 2 * 20 + 1 + 3;
        for (limit, too_complex) in [(used, false), (used - 1, true)] {
            let limits = HtmlLimits {
                text: limit,
                ..HtmlLimits::PAGE
            };
            assert_eq!(render_with_limits(&raw, false, 1000, limits).unwrap().only_text_shown, too_complex);
        }
    }

    #[test]
    fn embedded_images_are_found_among_all_parts() {
        for place in ["", "Content-Disposition: inline\n", "Content-Disposition: attachment\n"] {
            let photo = image(&format!("Content-ID: <a>\n{place}"));
            let raw = mixed_message(&[html("<img src=\"cid:a\" alt=\"A\">"), photo, html("<img src=\"cid:a\">")]);
            let data = "data:image/png;base64,YWJj";
            assert_eq!(
                render(&raw, false).html.unwrap(),
                format!("<div><img src=\"{data}\" alt=\"A\"></div><div><img src=\"{data}\"></div>")
            );
        }
        // Only images, as before.
        let raw = mixed_message(&[html("<img src=\"cid:t\">").replace("\n\n", "\nContent-ID: <t>\n\n")]);
        assert_eq!(render(&raw, false).html.unwrap(), "<img>");
    }

    /// HTML that would swallow what follows it.
    const UNCLOSED: [&str; 8] = [
        "x<!--",
        "x<textarea>",
        "x<script>",
        "x<table><tr><td>",
        "<a href=\"https://x.example/\">x",
        "x<plaintext>",
        "<b><i><font size=7>x",
        "x</div></div></body></html>",
    ];

    #[test]
    fn an_unclosed_tag_does_not_change_the_next_part() {
        for unclosed in UNCLOSED {
            for load_remote in [false, true] {
                let raw = mixed_message(&[html(unclosed), html("<p>next</p>"), text("<i>last")]);
                let page = render(&raw, load_remote).html.unwrap();
                let end = "</div><div><p>next</p></div><div>&lt;i&gt;last</div>";
                assert!(page.ends_with(end), "{page}");
                // The same after a browser has read it.
                let read_again = ammonia::Builder::default().link_rel(None).clean(&page).to_string();
                assert!(read_again.ends_with(end), "{read_again}");
            }
        }
    }

    #[test]
    fn a_later_part_is_cleaned_like_the_first() {
        let raw = mixed_message(&[
            html("<p>one</p>"),
            html("<script>alert(1)</script><p onclick=\"x\" class=\"c\" style=\"s\">two</p><img src=\"https://x.example/i.png\">"),
        ]);
        let page = |img: &str| Some(format!("<div><p>one</p></div><div><p>two</p>{img}</div>"));
        let blocked = render(&raw, false);
        assert_eq!((blocked.html, blocked.has_remote_content), (page("<img>"), true));
        let loaded = render(&raw, true);
        assert_eq!((loaded.html, loaded.has_remote_content), (page("<img src=\"https://x.example/i.png\">"), false));
    }

    #[test]
    fn all_parts_share_the_limit_for_images() {
        let data = "data:image/png;base64,YWJj";
        let img = "<img src=\"cid:a\">";
        let raw = mixed_message(&[html(img), html(&format!("<img src=\"{data}\">")), html(img), image("Content-ID: <a>\n")]);
        let (page, left_out) = page_with_room(&raw, 2 * data.len());
        assert_eq!(page, format!("<div><img src=\"{data}\"></div><div><img src=\"{data}\"></div><div><img></div>"));
        assert!(left_out);
        assert!(!page_with_room(&raw, 3 * data.len()).1);
    }

    #[test]
    fn if_the_parts_are_too_complex_together_the_text_of_all_is_shown() {
        for (first, second) in [
            (html(&"<br>".repeat(30)), html(&format!("{}hello", "<br>".repeat(30)))),
            (html("one"), text(&format!("{}hello", "\n".repeat(60)))),
            (html(&"x".repeat(600)), html(&format!("<p title='{}'>hello", "x".repeat(600)))),
            (html("one"), text(&format!("{}hello", "x".repeat(2000)))),
        ] {
            for alone in [&first, &second] {
                let out = render_with_limits(&message(alone), false, 1000, LOW).unwrap();
                assert!(!out.only_text_shown || out.text.unwrap().contains("xxxhello"));
            }
            let last = multipart("alternative", &[text("own"), html("<p>other version")]);
            let empty = multipart("alternative", &[text(" "), html("<p>only version")]);
            let raw = mixed_message(&[first, second, last, empty]);
            let out = render_with_limits(&raw, false, 1000, LOW).unwrap();
            let shown = out.text.clone().unwrap();
            assert!(shown.ends_with("hello\nown\nonly version"), "{shown:?}");
            assert_eq!(
                out,
                RenderedBody {
                    text: Some(shown),
                    only_text_shown: true,
                    ..RenderedBody::default()
                }
            );
        }
    }

    #[test]
    fn each_part_adds_an_element_to_a_page_of_several() {
        let limits = |elements| HtmlLimits { elements, ..HtmlLimits::PAGE };
        let raw = mixed_message(&[html("<p>one"), html("<p>two")]);
        assert!(!render_with_limits(&raw, false, 1000, limits(4)).unwrap().only_text_shown);
        assert!(render_with_limits(&raw, false, 1000, limits(3)).unwrap().only_text_shown);
    }

    /// What the page has for a photo of the body.
    fn photo(image_type: &str) -> String {
        format!("<img class=\"mk-photo\" src=\"data:image/{image_type};base64,YWJj\">")
    }

    #[test]
    fn images_of_the_body_appear_in_their_place() {
        let png = photo("png");
        for (parts, expected) in [
            (vec![image("")], png.clone()),
            (vec![image(""), text("a")], format!("<div>{png}</div><div>a</div>")),
            (vec![text("a"), image(""), text("b")], format!("<div>a</div><div>{png}</div><div>b</div>")),
            (
                vec![html("<b>a"), image(""), image("")],
                format!("<div><b>a</b></div><div>{png}</div><div>{png}</div>"),
            ),
            (vec![text(" "), image("Content-Disposition: inline\n"), text("")], png.clone()),
            // The HTML version has only the image.
            (
                vec![multipart("alternative", &[text("a"), multipart("related", &[image("")])])],
                format!("<div>a</div><div>{png}</div>"),
            ),
        ] {
            let expected = RenderedBody {
                html: Some(expected),
                ..RenderedBody::default()
            };
            assert_eq!(render(&mixed_message(&parts), false), expected, "{parts:?}");
        }
        assert_eq!(render(&message(&image("")), false).html, Some(png));
    }

    #[test]
    fn images_of_the_body_get_a_fixed_type() {
        for (written, expected) in [
            ("image/png", "png"),
            ("IMAGE/PNG", "png"),
            ("Image/Jpeg; name=\"x.html\"", "jpeg"),
            ("image/jpg", "jpeg"),
            ("image/GIF", "gif"),
            ("image/webp", "webp"),
        ] {
            let headers =
                format!("Content-Type: {written}\nContent-ID: <secret>\nContent-Description: secret\nContent-Disposition: inline; filename=\"secret\"\n");
            assert_eq!(render(&message(&image(&headers)), false).html, Some(photo(expected)), "{written}");
        }
    }

    #[test]
    fn other_types_and_attached_images_are_not_shown() {
        for headers in [
            "Content-Type: image/heic\n",
            "Content-Type: image/svg+xml\n",
            "Content-Type: image/png\"><script>\n",
            "Content-Type: image\n",
            "Content-Type: video/mp4\n",
            "Content-Type: audio/mpeg\n",
            "Content-Disposition: attachment\n",
        ] {
            let raw = mixed_message(&[text("a"), image(headers), text("b")]);
            let expected = RenderedBody {
                text: Some("a\nb".into()),
                ..RenderedBody::default()
            };
            assert_eq!(render(&raw, false), expected, "{headers}");
        }
    }

    #[test]
    fn an_image_that_the_html_shows_appears_once() {
        let (a, b) = (image("Content-ID: <a>\n"), image("Content-ID: <b>\nContent-Type: image/gif\n"));
        let img = |image_type: &str| format!("<div><img src=\"data:image/{image_type};base64,YWJj\"></div>");
        for src in ["cid:a", " CID:a ", "cid:&lt;a>", "&#99;id:a"] {
            // The HTML can come later, or in several parts.
            let raw = mixed_message(&[a.clone(), b.clone(), html(&format!("<img src=\"{src}\">")), html("<img src=cid:a>")]);
            assert_eq!(
                render(&raw, false).html.unwrap(),
                format!("<div>{}</div>{}{}", photo("gif"), img("png"), img("png")),
                "{src}"
            );
        }
        // Only shown by the HTML if it is an image there.
        let raw = mixed_message(&[html("<!--<img src=cid:a>--><a title='cid:a'>x</a>cid:a"), a.clone()]);
        assert!(render(&raw, false).html.unwrap().ends_with(&format!("<div>{}</div>", photo("png"))));
        // Of two with the same name, the HTML shows the last.
        let first = a.replace("image/png", "image/webp");
        let raw = mixed_message(&[first, a, html("<img src=cid:a>")]);
        assert_eq!(render(&raw, false).html.unwrap(), format!("<div>{}</div>{}", photo("webp"), img("png")));
    }

    #[test]
    fn images_of_the_body_share_the_limit_in_page_order() {
        let data = "data:image/png;base64,YWJj";
        // The type as written is longer than the one in the page.
        let png = image("Content-Type: image/PNG; name=\"a long name\"\n");
        let raw = mixed_message(&[
            png.clone(),
            html(&format!("<img src=\"{data}\" alt=\"1\">")),
            png,
            html(&format!("<img src=\"{data}\" alt=\"2\">")),
        ]);
        let expected = [
            format!("<div>{}</div>", photo("png")),
            format!("<div><img src=\"{data}\" alt=\"1\"></div>"),
            format!("<div>{}</div>", photo("png")),
            format!("<div><img src=\"{data}\" alt=\"2\"></div>"),
        ];
        assert_eq!(page_with_room(&raw, 4 * data.len()), (expected.concat(), false));
        let without_src = "<div><img alt=\"2\"></div>".to_string();
        assert_eq!(page_with_room(&raw, 4 * data.len() - 1), (expected[..3].concat() + &without_src, true));
        let (page, left_out) = page_with_room(&raw, 3 * data.len() - 1);
        assert_eq!((page, left_out), (expected[..2].concat() + &without_src, true));
    }

    #[test]
    fn an_image_that_does_not_fit_is_reported_even_if_nothing_else_is_shown() {
        for (parts, text) in [(vec![image("")], None), (vec![text(" "), image("")], Some(" ".to_string()))] {
            let expected = RenderedBody {
                text,
                images_left_out: true,
                ..RenderedBody::default()
            };
            assert_eq!(render_with_limits(&mixed_message(&parts), false, 10, HtmlLimits::PAGE).unwrap(), expected);
        }
    }

    #[test]
    fn if_the_page_is_too_complex_its_images_are_not_shown() {
        let raw = mixed_message(&[text("a"), image(""), html(&format!("{}b", "<br>".repeat(51)))]);
        let out = render_with_limits(&raw, false, 10, LOW).unwrap();
        assert_eq!((out.html, out.only_text_shown, out.images_left_out), (None, true, false));
        assert!(out.text.unwrap().starts_with('a'));
        // Two for each image, and one for the text.
        let raw = mixed_message(&[text("a"), image(""), image("")]);
        for (elements, too_complex) in [(5, false), (4, true)] {
            let limits = HtmlLimits { elements, ..HtmlLimits::PAGE };
            assert_eq!(render_with_limits(&raw, false, 1000, limits).unwrap().only_text_shown, too_complex);
        }
    }

    #[test]
    fn senders_cannot_use_the_class_of_the_added_images() {
        let raw = mixed_message(&[
            html("<img class=\"mk-photo\" src=\"pic.png\"><p class=mk-photo style=\"x\">a</p>"),
            text("<img class=\"mk-photo\">"),
        ]);
        let page = "<div><img src=\"pic.png\"><p>a</p></div><div>&lt;img class=\"mk-photo\"&gt;</div>";
        assert_eq!(render(&raw, false).html.unwrap(), page);
    }

    #[test]
    fn a_message_with_very_many_parts_is_shown() {
        let parts: Vec<_> = (0..3000)
            .flat_map(|n| [image(&format!("Content-ID: <{n}>\n")), text("a"), html(&format!("<img src=cid:{n}>"))])
            .collect();
        let page = render(&mixed_message(&parts), false).html.unwrap();
        assert_eq!((page.matches("<div>").count(), page.matches("<img").count()), (6000, 3000));
    }
}

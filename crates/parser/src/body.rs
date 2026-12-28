//! Which parts of a message are its body.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    iter,
};

use mail_parser::{MessagePart, PartId, PartKind, PartRole, decoders::html::html_to_text};

/// The parts of the body in both versions, in order. A part outside of any
/// `multipart/alternative` is in both. For each outermost alternative, the page
/// shows one version, so it never has the HTML and the text of the same
/// content.
pub(crate) struct Body<'m> {
    pub parts: Vec<BodyPart<'m>>,
}

pub(crate) struct BodyPart<'m> {
    pub part: MessagePart<'m>,
    /// The outermost `multipart/alternative` that this part is in.
    pub alternative: Option<PartId>,
    pub in_html: bool,
    pub in_text: bool,
}

impl<'m> Body<'m> {
    pub fn new(msg: &'m mail_parser::Message<'_>) -> Self {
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
    pub fn parts_with(&self, text_versions: &HashSet<PartId>) -> Vec<&BodyPart<'m>> {
        let is_text_version = |part: &BodyPart<'_>| part.alternative.is_some_and(|alternative| text_versions.contains(&alternative));
        self.parts
            .iter()
            .filter(|part| if is_text_version(part) { part.in_text } else { part.in_html })
            .collect()
    }

    fn alternatives(&self, with: impl Fn(&BodyPart<'m>) -> bool) -> HashSet<PartId> {
        self.parts.iter().filter(|part| with(part)).filter_map(|part| part.alternative).collect()
    }

    /// Alternatives whose HTML version has only images, unlike the other.
    pub fn alternatives_without_html_text(&self) -> HashSet<PartId> {
        let with_html_text = self.alternatives(|part| part.in_html && part.part.is_text());
        let mut without = self.alternatives(|part| part.in_text && part.part.is_text());
        without.retain(|alternative| !with_html_text.contains(alternative));
        without
    }

    /// Alternatives with a text version that isn't blank. An empty text part
    /// next to the HTML is common.
    pub fn alternatives_with_text(&self) -> HashSet<PartId> {
        self.alternatives(BodyPart::is_text_of_html)
    }

    /// The parts for a preview: the text version of each alternative, or the
    /// HTML if that is blank. Reads only what is asked for.
    pub fn preview_parts(&self) -> impl Iterator<Item = MessagePart<'m>> {
        self.parts
            // An alternative has its parts next to each other.
            .chunk_by(|a, b| a.alternative.is_some() && a.alternative == b.alternative)
            .flat_map(|version| {
                let as_text = version.iter().any(BodyPart::is_text_of_html);
                version.iter().filter(move |part| if as_text { part.in_text } else { part.in_html })
            })
            .map(|part| part.part)
    }
}

impl BodyPart<'_> {
    /// Whether it is only in the text version and not blank.
    fn is_text_of_html(&self) -> bool {
        self.in_text && !self.in_html && self.part.text().is_some_and(|text| !text.trim().is_empty())
    }
}

pub(crate) fn is_html(part: &MessagePart<'_>) -> bool {
    matches!(part.kind(), PartKind::Html)
}

fn is_plain_text(part: &MessagePart<'_>) -> bool {
    matches!(part.kind(), PartKind::Text)
}

/// The text of a part that has one, made from the HTML if it is that.
pub(crate) fn plain_text<'m>(part: &MessagePart<'m>) -> Option<Cow<'m, str>> {
    let text = part.text()?;
    Some(if is_html(part) { Cow::Owned(html_to_text(&text)) } else { text })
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

//! Checks whether HTML is simple enough to sanitize.
//!
//! A small message can turn into a huge tree, because the HTML rules repeat
//! unclosed formatting tags. So this runs the parser that ammonia uses, with
//! the same options, but only counts what it would create.

use std::{
    borrow::Cow,
    cell::{Cell, RefCell},
    collections::HashSet,
    ops::Range,
    rc::{Rc, Weak},
};

use html5ever::{
    Attribute, LocalName, ParseOpts, QualName, TokenizerResult, expanded_name, local_name, ns,
    tendril::StrTendril,
    tokenizer::{self, BufferQueue, StartTag, Token, TokenSink, TokenSinkResult, Tokenizer, TokenizerOpts},
    tree_builder::{ElementFlags, NodeOrText, QuirksMode, Tracer, TreeBuilder, TreeSink, create_element},
};

use crate::render::{cid_in_address, is_data_uri};

/// The most a page's HTML may contain. A message at a limit is still shown
/// with its formatting.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct HtmlLimits {
    /// Elements in the tree, with every repeated formatting element.
    pub elements: usize,
    /// Levels of nesting.
    pub depth: usize,
    /// Bytes of text, comments and attributes in the tree, without the `data:`
    /// URIs of images. A single text, comment or tag may also not be longer
    /// than this as written.
    pub text: usize,

    // The rest only stops input that is cheap to write but expensive to parse.
    /// Tags and comments as written, most of which may create no element.
    pub tags: usize,
    pub attributes: usize,
    pub attributes_per_tag: usize,
    /// ammonia keeps a list of them.
    pub parse_errors: usize,
    /// Attributes copied and sorted, see `Watch::compare`.
    pub comparisons: usize,
    /// Steps through the table of names, see `Reader::note_name`.
    pub name_steps: usize,
    /// Steps through the open elements, see `Watch::walk`.
    pub stack_steps: usize,
    /// Bytes read while escaping, see `escape_reads`.
    pub escape_reads: usize,
}

impl HtmlLimits {
    pub(crate) const PAGE: Self = Self {
        elements: 100_000,
        depth: 1000,
        text: 10 * 1024 * 1024,
        tags: 300_000,
        attributes: 1_000_000,
        attributes_per_tag: 1000,
        parse_errors: 1_000_000,
        comparisons: 10_000_000,
        name_steps: 50_000_000,
        stack_steps: 160_000_000,
        escape_reads: 20_000_000_000,
    };

    fn allow(&self, used: &Self) -> bool {
        used.elements <= self.elements
            && used.depth <= self.depth
            && used.text <= self.text
            && used.tags <= self.tags
            && used.attributes <= self.attributes
            && used.attributes_per_tag <= self.attributes_per_tag
            && used.parse_errors <= self.parse_errors
            && used.comparisons <= self.comparisons
            && used.name_steps <= self.name_steps
            && used.stack_steps <= self.stack_steps
            && used.escape_reads <= self.escape_reads
    }
}

pub(crate) struct Checked {
    /// The normalized Content-IDs that images refer to.
    pub cids: HashSet<String>,
    /// What the parts contain, and what was already used before.
    pub used: HtmlLimits,
}

/// Checks the parts of a page, which are sanitized one by one, against the
/// limits for all of them together and what is already `used`.
pub(crate) fn check<'a>(parts: impl IntoIterator<Item = &'a str>, limits: HtmlLimits, used: HtmlLimits) -> Result<Checked, TooComplex> {
    let mut before = Before { used, ..Before::default() };
    for html in parts {
        let mut reader = Reader::new(html, limits, before);
        reader.read()?;
        before = Before {
            used: reader.used(),
            long_names: reader.long_names,
            cids: reader.tokenizer.sink.tree.sink.cids.into_inner(),
        };
    }
    Ok(Checked {
        cids: before.cids,
        used: before.used,
    })
}

/// What is known from the parts before.
#[derive(Default)]
struct Before<'a> {
    used: HtmlLimits,
    long_names: HashSet<&'a str>,
    cids: HashSet<String>,
}

#[derive(Debug)]
pub(crate) struct TooComplex;

/// Longest piece given to the parser at once.
const PIECE: usize = 64 * 1024;

/// Feeds the parser tag by tag, so that every limit is checked in time. The
/// parser itself hands over a tag or comment only when it is complete.
struct Reader<'a> {
    rest: &'a str,
    limits: HtmlLimits,
    /// What the parts before this one contain.
    before: HtmlLimits,
    tokenizer: Tokenizer<Watch>,
    input: BufferQueue,
    attributes: usize,
    /// All different names in tags of the page so far, except short ones.
    long_names: HashSet<&'a str>,
    name_steps: usize,
    /// At least as many as in what the parser doesn't get.
    skipped_errors: usize,
    image_escape_reads: usize,
}

impl<'a> Reader<'a> {
    fn new(html: &'a str, limits: HtmlLimits, before: Before<'a>) -> Self {
        // As in ammonia's `make_parser` and html5ever's `parse_fragment`.
        let opts = ParseOpts::default();
        let sink = Counter {
            cids: RefCell::new(before.cids),
            ..Counter::default()
        };
        let context = create_element(&sink, QualName::new(None, ns!(html), local_name!("div")), vec![]);
        let tree = TreeBuilder::new_for_fragment(sink, context, None, opts.tree_builder);
        let initial_state = Some(tree.tokenizer_state_for_context_elem(false));
        // The elements made so far aren't part of the HTML.
        tree.sink.elements.set(0);
        let watch = Watch {
            tree,
            tags: Cell::new(0),
            comparisons: Cell::new(0),
            stack_steps: Cell::new(0),
            open: Cell::new(0),
            elements_at_count: Cell::new(0),
            steps_at_count: Cell::new(0),
            counts: Cell::new(0),
            mode: RefCell::new(Mode::Data),
        };
        Self {
            rest: html,
            limits,
            before: before.used,
            tokenizer: Tokenizer::new(
                watch,
                TokenizerOpts {
                    initial_state,
                    ..opts.tokenizer
                },
            ),
            input: BufferQueue::default(),
            attributes: 0,
            long_names: before.long_names,
            name_steps: before.used.name_steps,
            skipped_errors: 0,
            image_escape_reads: 0,
        }
    }

    fn read(&mut self) -> Result<(), TooComplex> {
        while !self.rest.is_empty() {
            let mode = self.tokenizer.sink.mode.borrow().clone();
            match mode {
                Mode::Data => self.read_data()?,
                Mode::Raw(name) => {
                    let end = find_end_tag(self.rest, &name);
                    self.feed(end.unwrap_or(self.rest.len()))?;
                    if end.is_some() {
                        if name == local_name!("script") {
                            self.read_script_end()?;
                        } else {
                            self.read_tag()?;
                        }
                    }
                }
                Mode::Plaintext => self.feed(self.rest.len())?,
            }
        }
        self.tokenizer.end();
        self.check()
    }

    /// Read some text and what follows it.
    fn read_data(&mut self) -> Result<(), TooComplex> {
        self.feed(self.rest.find('<').unwrap_or(self.rest.len()))?;
        let next = self.rest.as_bytes();
        match (next.get(1), next.get(2)) {
            (Some(b'/'), Some(b'>')) => self.feed(3),
            (Some(c), _) if c.is_ascii_alphabetic() => self.read_tag_in_data(),
            (Some(b'/'), Some(c)) if c.is_ascii_alphabetic() => self.read_tag_in_data(),
            (Some(b'!'), _) if self.rest.starts_with("<![CDATA[") && self.tokenizer.sink.adjusted_current_node_present_but_not_in_html_namespace() => {
                self.feed(self.rest.find("]]>").map_or(self.rest.len(), |end| end + 3))
            }
            (Some(b'!' | b'?'), _) | (Some(b'/'), Some(_)) => self.read_to_token(0),
            (None, _) => self.feed(self.rest.len()),
            _ => self.feed(1),
        }
    }

    fn read_tag_in_data(&mut self) -> Result<(), TooComplex> {
        let tags = self.tokenizer.sink.tags.get();
        self.read_tag()?;
        // Only if the parser sees the end of the tag elsewhere than
        // `Tag::scan`.
        if self.tokenizer.sink.tags.get() == tags {
            self.read_to_token(0)
        } else {
            Ok(())
        }
    }

    fn read_tag(&mut self) -> Result<(), TooComplex> {
        let tag = self.scan_tag()?;
        // An image can be much larger than everything else. Only its first
        // bytes matter here.
        if let Some(image) = tag.image {
            let after = tag.end - image.end;
            self.feed(image.start)?;
            let (address, rest) = self.rest.split_at(image.len());
            let is_quoted = rest.starts_with(['"', '\'']);
            self.skipped_errors += possible_errors(address, is_quoted);
            self.image_escape_reads += escape_reads(address, &mut 0);
            self.rest = rest;
            return self.feed(after);
        }
        self.feed(tag.end)
    }

    /// Read `</script` and what belongs to it. After `<!--<script>` it is only
    /// text, and then the tag that ends the script can be where `Tag::scan`
    /// sees an attribute. So first find out, with an end tag that has none.
    fn read_script_end(&mut self) -> Result<(), TooComplex> {
        let name_end = "</script".len();
        if self.rest.len() == name_end {
            return self.feed(name_end);
        }
        let written = self.rest;
        let tags = self.tokenizer.sink.tags.get();
        self.rest = "</script>";
        self.feed(self.rest.len())?;
        self.rest = written;
        if self.tokenizer.sink.tags.get() == tags {
            self.rest = &written[name_end + 1..];
            return Ok(());
        }
        let tag = self.scan_tag()?;
        if tag.end > self.limits.text {
            return Err(TooComplex);
        }
        let (skipped, rest) = written.split_at(tag.end);
        self.skipped_errors += 2 + tag.attributes + possible_errors(skipped, false);
        self.rest = rest;
        self.check()
    }

    /// Find the end of the tag that comes next, and count its names.
    fn scan_tag(&mut self) -> Result<Tag, TooComplex> {
        let html = self.rest;
        let most = self.limits.attributes_per_tag;
        let mut names = 0;
        let tag = Tag::scan(html, |name| {
            // The tag's own name comes first.
            if names <= most {
                self.note_name(name);
            }
            names += 1;
        });
        self.attributes += tag.attributes;
        if tag.attributes > most || self.attributes > self.limits.attributes {
            return Err(TooComplex);
        }
        Ok(tag)
    }

    /// The parser looks up each name of more than 7 bytes in a table made of
    /// lists. The sender can choose names that all go into the same list, so
    /// each lookup counts as going through all names so far.
    fn note_name(&mut self, name: &'a str) {
        // The parser replaces NUL with a character of three bytes.
        if name.len() + 2 * name.matches('\0').count() > 7 {
            self.name_steps += self.long_names.len();
            self.long_names.insert(name);
        }
    }

    /// Feed until a tag or comment is complete, which is always at a `>`.
    fn read_to_token(&mut self, mut len: usize) -> Result<(), TooComplex> {
        let tags = self.tokenizer.sink.tags.get();
        while !self.rest.is_empty() && self.tokenizer.sink.tags.get() == tags {
            let end = self.rest.find('>').map_or(self.rest.len(), |end| end + 1);
            len += end;
            if len > self.limits.text {
                return Err(TooComplex);
            }
            self.feed(end)?;
        }
        Ok(())
    }

    /// Give the next `len` bytes to the parser.
    fn feed(&mut self, len: usize) -> Result<(), TooComplex> {
        if len > self.limits.text {
            return Err(TooComplex);
        }
        let (mut text, rest) = self.rest.split_at(len);
        self.rest = rest;
        while !text.is_empty() {
            let (piece, rest) = text.split_at(text.floor_char_boundary(PIECE));
            text = rest;
            self.input.push_back(StrTendril::from_slice(piece));
            while !matches!(self.tokenizer.feed(&self.input), TokenizerResult::Done) {}
            self.check()?;
        }
        Ok(())
    }

    fn check(&self) -> Result<(), TooComplex> {
        if self.limits.allow(&self.used()) { Ok(()) } else { Err(TooComplex) }
    }

    /// What the page contains so far.
    fn used(&self) -> HtmlLimits {
        let before = &self.before;
        let watch = &self.tokenizer.sink;
        let counter = &watch.tree.sink;
        HtmlLimits {
            elements: before.elements + counter.elements.get(),
            depth: before.depth.max(counter.depth.get()),
            text: before.text + counter.text.get(),
            tags: before.tags + watch.tags.get(),
            // The parser doesn't get all attributes, and repeats others.
            attributes: before.attributes + counter.attributes.get().max(self.attributes),
            attributes_per_tag: before.attributes_per_tag.max(counter.root_attributes.borrow().len()),
            parse_errors: before.parse_errors + counter.parse_errors.get() + self.skipped_errors,
            comparisons: before.comparisons + watch.comparisons.get() + counter.comparisons.get(),
            name_steps: self.name_steps,
            stack_steps: before.stack_steps + watch.stack_steps.get(),
            escape_reads: before.escape_reads + counter.escape_reads.get() + self.image_escape_reads,
        }
    }
}

/// Where the next end tag for `name` starts.
fn find_end_tag(text: &str, name: &str) -> Option<usize> {
    text.match_indices("</").map(|(start, _)| start).find(|start| {
        let after = &text.as_bytes()[start + 2..];
        after.get(..name.len()).is_some_and(|found| found.eq_ignore_ascii_case(name.as_bytes())) && after.get(name.len()).is_none_or(|&c| ends_name(c))
    })
}

/// At least as many parse errors as this part of a tag can cause.
fn possible_errors(text: &str, is_quoted: bool) -> usize {
    text.bytes()
        .filter(|c| matches!(c, b'&' | b'\0') || (!is_quoted && matches!(c, b'"' | b'\'' | b'<' | b'=' | b'`' | b'/')))
        .count()
}

fn is_space(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r' | b'\x0c')
}

fn ends_name(c: u8) -> bool {
    is_space(c) || matches!(c, b'/' | b'>')
}

/// A start or end tag as written.
struct Tag {
    end: usize,
    attributes: usize,
    /// What follows `data:` in the `src` of an `<img>`.
    image: Option<Range<usize>>,
}

impl Tag {
    /// Read the tag that `html` starts with, by the rules of the HTML standard.
    /// If it isn't complete, it ends where `html` ends. `on_name` gets the name
    /// of the tag and of each attribute.
    fn scan<'a>(html: &'a str, mut on_name: impl FnMut(&'a str)) -> Self {
        let bytes = html.as_bytes();
        let skip = |from: usize, matching: fn(u8) -> bool| bytes[from..].iter().position(|&c| !matching(c)).map_or(bytes.len(), |n| from + n);

        let mut pos = skip(1, |c| c == b'/');
        let name = pos..skip(pos, |c| !ends_name(c));
        let is_img = html[name.clone()].eq_ignore_ascii_case("img");
        pos = name.end;
        on_name(&html[name]);
        let mut tag = Self {
            end: bytes.len(),
            attributes: 0,
            image: None,
        };
        let mut has_src = false;
        loop {
            pos = skip(pos, |c| is_space(c) || c == b'/');
            match bytes.get(pos) {
                None => return tag,
                Some(b'>') => {
                    tag.end = pos + 1;
                    return tag;
                }
                Some(_) => {}
            }
            tag.attributes += 1;
            // A `=` at the start belongs to the name.
            let name = pos..skip(pos + 1, |c| !ends_name(c) && c != b'=');
            on_name(&html[name.clone()]);
            pos = skip(name.end, is_space);
            if bytes.get(pos) != Some(&b'=') {
                continue;
            }
            pos = skip(pos + 1, is_space);
            let value = match bytes.get(pos) {
                None | Some(b'>') => pos..pos,
                Some(&quote @ (b'"' | b'\'')) => {
                    let end = html[pos + 1..].find(char::from(quote)).map_or(bytes.len(), |n| pos + 1 + n);
                    pos + 1..end
                }
                Some(_) => pos..skip(pos, |c| !is_space(c) && c != b'>'),
            };
            let is_quoted = value.start > pos;
            pos = if is_quoted { bytes.len().min(value.end + 1) } else { value.end };
            // The parser drops a second `src`.
            if is_img && !has_src && html[name].eq_ignore_ascii_case("src") {
                has_src = true;
                let scheme = html[value.clone()].split_inclusive(':').next().unwrap_or_default();
                // The parser replaces NUL, and then it isn't a `data:` URI.
                if is_data_uri(scheme) && !scheme.contains('\0') {
                    tag.image = Some(value.start + scheme.len()..value.end);
                }
            }
        }
    }
}

/// How the parser reads what comes next.
#[derive(Clone)]
enum Mode {
    Data,
    /// Nothing but the end tag with this name is a tag.
    Raw(LocalName),
    Plaintext,
}

/// Passes everything on to the tree builder and notes how it goes on.
struct Watch {
    tree: TreeBuilder<Rc<Node>, Counter>,
    /// Tags and comments so far.
    tags: Cell<usize>,
    comparisons: Cell<usize>,
    stack_steps: Cell<usize>,
    /// Open elements at the last count, and what has happened since.
    open: Cell<usize>,
    elements_at_count: Cell<usize>,
    steps_at_count: Cell<usize>,
    counts: Cell<usize>,
    mode: RefCell<Mode>,
}

impl Watch {
    /// The parser copies and sorts the attributes of a formatting tag and of
    /// each open one with the same name, to compare them.
    fn compare(&self, tag: &tokenizer::Tag) {
        let sort_effort = sort_effort(&tag.attrs);
        self.count_open(|node| {
            if node.name.as_ref().is_some_and(|name| name.local == tag.name) {
                let effort = (sort_effort + node.sort_effort).max(1);
                self.comparisons.set(self.comparisons.get() + effort);
            }
        });
    }

    /// For most tags and pieces of text, the parser goes through the open
    /// elements. `effort` is what it takes for each. Between two counts, the
    /// number can only be too high: it includes every element made since.
    fn walk(&self, effort: usize) {
        let open = self.open.get() + self.tree.sink.elements.get() - self.elements_at_count.get();
        self.stack_steps.set(self.stack_steps.get() + open * effort);
        // So counting takes only a small part of the time.
        if self.stack_steps.get() - self.steps_at_count.get() >= 4 * open {
            self.count_open(|_| ());
        }
    }

    /// Go through the elements that are open or that the parser would open
    /// again.
    fn count_open(&self, each: impl Fn(&Node)) {
        self.counts.set(self.counts.get() + 1);
        let open = OpenElements {
            each,
            count: self.counts.get(),
            open: Cell::new(0),
        };
        self.tree.trace_handles(&open);
        self.open.set(open.open.get());
        self.elements_at_count.set(self.tree.sink.elements.get());
        self.steps_at_count.set(self.stack_steps.get());
    }
}

struct OpenElements<F> {
    each: F,
    /// Another number for each count.
    count: usize,
    open: Cell<usize>,
}

impl<F: Fn(&Node)> Tracer for OpenElements<F> {
    type Handle = Rc<Node>;

    /// Called twice for an element that is in both of the parser's lists.
    fn trace_handle(&self, node: &Rc<Node>) {
        if node.last_count.replace(self.count) != self.count {
            self.open.set(self.open.get() + 1);
            (self.each)(node);
        }
    }
}

/// The number of attributes, where one with a very long name counts as several.
fn sort_effort(attributes: &[Attribute]) -> usize {
    attributes.iter().map(|attribute| 1 + attribute.name.local.len() / 32).sum()
}

impl TokenSink for Watch {
    type Handle = Rc<Node>;

    fn process_token(&self, token: Token, line_number: u64) -> TokenSinkResult<Rc<Node>> {
        if matches!(token, Token::TagToken(_) | Token::CommentToken(_) | Token::DoctypeToken(_)) {
            self.tags.set(self.tags.get() + 1);
        }
        let Token::TagToken(tag) = token else {
            let is_text = matches!(token, Token::CharacterTokens(_));
            let result = self.tree.process_token(token, line_number);
            if is_text {
                self.walk(1);
            }
            return result;
        };
        if tag.kind == StartTag && is_formatting(&tag.name) {
            self.compare(&tag);
        }
        let name = tag.name.clone();
        // Inside SVG and MathML, the parser compares names letter by letter.
        let effort = if self.adjusted_current_node_present_but_not_in_html_namespace() {
            1 + name.len() / 3
        } else {
            1
        };
        let result = self.tree.process_token(Token::TagToken(tag), line_number);
        self.walk(effort);
        *self.mode.borrow_mut() = match result {
            TokenSinkResult::RawData(_) => Mode::Raw(name),
            TokenSinkResult::Plaintext => Mode::Plaintext,
            _ => Mode::Data,
        };
        result
    }

    fn end(&self) {
        self.tree.end();
    }

    fn adjusted_current_node_present_but_not_in_html_namespace(&self) -> bool {
        self.tree.adjusted_current_node_present_but_not_in_html_namespace()
    }
}

/// The elements that the parser repeats if they aren't closed.
fn is_formatting(name: &str) -> bool {
    matches!(
        name,
        "a" | "b" | "big" | "code" | "em" | "font" | "i" | "nobr" | "s" | "small" | "strike" | "strong" | "tt" | "u"
    )
}

/// What the parser needs to know about a node, and its place in the tree.
#[derive(Default)]
struct Node {
    /// `None` for the document and comments.
    name: Option<QualName>,
    is_integration_point: bool,
    sort_effort: usize,
    /// See `OpenElements`.
    last_count: Cell<usize>,
    parent: RefCell<Option<Rc<Self>>>,
    /// May also list nodes that have moved elsewhere since.
    children: RefCell<Vec<Weak<Self>>>,
    /// `pending` of `escape_reads` for the text at the end of this node.
    text_at_end: Cell<usize>,
    /// The same for the text right before this node.
    text_before: Cell<usize>,
    /// The sibling that this node was put before.
    next: RefCell<Weak<Self>>,
}

impl Node {
    fn move_to(self: &Rc<Self>, parent: Option<Rc<Self>>) {
        if let Some(parent) = &parent {
            parent.children.borrow_mut().push(Rc::downgrade(self));
        }
        self.parent.replace(parent);
    }

    /// Levels of nesting, not counting the document and its root element.
    fn depth(&self) -> usize {
        let mut depth = 0_usize;
        let mut parent = self.parent.borrow().clone();
        while let Some(node) = parent {
            depth += 1;
            parent = node.parent.borrow().as_ref().map(Rc::clone);
        }
        depth.saturating_sub(1)
    }
}

/// Bytes that html5ever reads to escape some text of a page. For each `&` (and
/// each first byte of a no-break space) it searches the text up to the next `<`
/// or `>` again, so a long text with many of them can take many minutes.
/// `pending` is their number since then, and goes on with the text.
fn escape_reads(text: &str, pending: &mut usize) -> usize {
    let mut reads = 0;
    for c in text.bytes() {
        match c {
            b'&' | 0xC2 => *pending += 1,
            b'<' | b'>' => *pending = 0,
            _ => {}
        }
        // In an image address as written, NUL stands for three bytes.
        reads += if c == b'\0' { 3 * *pending } else { *pending };
    }
    reads
}

/// Counts what the tree would contain, and keeps only its shape.
#[derive(Default)]
struct Counter {
    document: Rc<Node>,
    elements: Cell<usize>,
    /// The deepest level so far.
    depth: Cell<usize>,
    text: Cell<usize>,
    attributes: Cell<usize>,
    /// Names of the attributes that repeated `<html>` tags add to the root.
    root_attributes: RefCell<HashSet<QualName>>,
    parse_errors: Cell<usize>,
    /// For the attributes of the root.
    comparisons: Cell<usize>,
    escape_reads: Cell<usize>,
    /// Content-IDs that images refer to, also those of the parts before.
    cids: RefCell<HashSet<String>>,
}

impl Counter {
    fn add_escape_reads(&self, text: &str, pending: &mut usize) {
        self.escape_reads.set(self.escape_reads.get() + escape_reads(text, pending));
    }

    fn add_text(&self, len: usize) {
        self.text.set(self.text.get() + len);
    }

    fn add_attribute(&self, attribute: &Attribute, is_img: bool) {
        self.attributes.set(self.attributes.get() + 1);
        self.add_text(attribute.name.local.len());
        let is_image = is_img && attribute.name.local == local_name!("src");
        if is_image && let Some(cid) = cid_in_address(&attribute.value) {
            self.cids.borrow_mut().insert(cid);
        }
        // These count as images instead.
        if !(is_image && is_data_uri(&attribute.value)) {
            self.add_text(attribute.value.len());
            self.add_escape_reads(&attribute.value, &mut 0);
        }
    }

    /// Add `child` to `parent`, right before `next` or at the end.
    fn insert(&self, parent: Rc<Node>, next: Option<&Rc<Node>>, child: NodeOrText<Rc<Node>>) {
        let place = next.map_or(&parent.text_at_end, |next| &next.text_before);
        match child {
            NodeOrText::AppendText(text) => {
                self.add_text(text.len());
                let mut pending = place.get();
                self.add_escape_reads(&text, &mut pending);
                place.set(pending);
            }
            NodeOrText::AppendNode(node) => {
                node.text_before.set(place.take());
                if node.name.is_some() {
                    node.next.replace(next.map(Rc::downgrade).unwrap_or_default());
                    node.move_to(Some(parent));
                    let depth = node.depth();
                    self.depth.set(self.depth.get().max(depth));
                }
            }
        }
    }
}

impl TreeSink for Counter {
    type ElemName<'a> = html5ever::ExpandedName<'a>;
    type Handle = Rc<Node>;
    type Output = Self;

    fn finish(self) -> Self {
        self
    }

    fn parse_error(&self, _msg: Cow<'static, str>) {
        self.parse_errors.set(self.parse_errors.get() + 1);
    }

    fn get_document(&self) -> Rc<Node> {
        Rc::clone(&self.document)
    }

    fn elem_name<'a>(&'a self, target: &'a Rc<Node>) -> Self::ElemName<'a> {
        target.name.as_ref().expect("only asked for elements").expanded()
    }

    fn create_element(&self, name: QualName, attrs: Vec<Attribute>, flags: ElementFlags) -> Rc<Node> {
        self.elements.set(self.elements.get() + 1);
        let is_img = name.expanded() == expanded_name!(html "img");
        for attribute in &attrs {
            self.add_attribute(attribute, is_img);
        }
        Rc::new(Node {
            name: Some(name),
            is_integration_point: flags.mathml_annotation_xml_integration_point,
            sort_effort: sort_effort(&attrs),
            ..Node::default()
        })
    }

    fn create_comment(&self, text: StrTendril) -> Rc<Node> {
        self.add_text(text.len());
        Rc::default()
    }

    fn create_pi(&self, _target: StrTendril, data: StrTendril) -> Rc<Node> {
        self.create_comment(data)
    }

    fn append(&self, parent: &Rc<Node>, child: NodeOrText<Rc<Node>>) {
        self.insert(Rc::clone(parent), None, child);
    }

    fn append_before_sibling(&self, sibling: &Rc<Node>, new_node: NodeOrText<Rc<Node>>) {
        let parent = sibling.parent.borrow().clone().expect("the parser only names siblings with a parent");
        self.insert(parent, Some(sibling), new_node);
    }

    fn append_based_on_parent_node(&self, element: &Rc<Node>, prev_element: &Rc<Node>, child: NodeOrText<Rc<Node>>) {
        if element.parent.borrow().is_some() {
            self.append_before_sibling(element, child);
        } else {
            self.append(prev_element, child);
        }
    }

    fn append_doctype_to_document(&self, _name: StrTendril, _public_id: StrTendril, _system_id: StrTendril) {}

    /// The template stands for its contents, so that they count as nested.
    fn get_template_contents(&self, target: &Rc<Node>) -> Rc<Node> {
        Rc::clone(target)
    }

    fn same_node(&self, x: &Rc<Node>, y: &Rc<Node>) -> bool {
        Rc::ptr_eq(x, y)
    }

    fn set_quirks_mode(&self, _mode: QuirksMode) {}

    fn add_attrs_if_missing(&self, _target: &Rc<Node>, attrs: Vec<Attribute>) {
        let mut names = self.root_attributes.borrow_mut();
        for attribute in attrs {
            if names.insert(attribute.name.clone()) {
                self.add_attribute(&attribute, false);
            }
        }
        // ammonia copies all names every time, which takes about ten times as
        // long as comparing them.
        self.comparisons.set(self.comparisons.get() + 10 * names.len());
    }

    fn remove_from_parent(&self, target: &Rc<Node>) {
        // More text may now follow the text that was before this node.
        let text = target.text_before.take();
        if let Some(next) = target.next.take().upgrade() {
            next.text_before.set(next.text_before.get().max(text));
        } else if let Some(parent) = &*target.parent.borrow() {
            parent.text_at_end.set(parent.text_at_end.get().max(text));
        }
        target.move_to(None);
    }

    fn reparent_children(&self, node: &Rc<Node>, new_parent: &Rc<Node>) {
        let children = node.children.take();
        for child in children.iter().filter_map(Weak::upgrade) {
            let is_child = child.parent.borrow().as_ref().is_some_and(|parent| Rc::ptr_eq(parent, node));
            if is_child {
                child.move_to(Some(Rc::clone(new_parent)));
            }
        }
    }

    fn is_mathml_annotation_xml_integration_point(&self, handle: &Rc<Node>) -> bool {
        handle.is_integration_point
    }
}

#[cfg(test)]
mod tests {
    use html5ever::{parse_fragment, tendril::TendrilSink};

    use super::*;

    fn counts(html: &str) -> Counter {
        let mut reader = Reader::new(html, HtmlLimits::PAGE, Before::default());
        reader.read().unwrap();
        let counter = reader.tokenizer.sink.tree.sink;
        counter.parse_errors.set(counter.parse_errors.get() + reader.skipped_errors);
        counter
    }

    fn is_too_complex(html: &str, limits: HtmlLimits) -> bool {
        check([html], limits, HtmlLimits::default()).is_err()
    }

    #[test]
    fn ammonia_uses_the_same_parser() {
        let lock = include_str!("../../../Cargo.lock");
        assert_eq!(
            lock.matches("name = \"html5ever\"\n").count(),
            1,
            "html5ever in the root Cargo.toml must be the version that ammonia uses"
        );
    }

    /// Elements and deepest level in what ammonia makes of the HTML.
    fn in_ammonia(html: &str) -> (usize, usize) {
        let mut ammonia = ammonia::Builder::empty();
        ammonia
            .tags(["a", "b", "div", "font", "i", "p", "span", "table", "tbody", "td", "tr"].into())
            .generic_attributes(["title"].into())
            .link_rel(None);
        let clean = ammonia.clean(html).to_string();
        let (mut elements, mut depth, mut deepest) = (0, 0_usize, 0);
        for tag in clean.split('<').skip(1) {
            if tag.starts_with('/') {
                depth -= 1;
            } else {
                elements += 1;
                depth += 1;
                deepest = deepest.max(depth);
            }
        }
        (elements, deepest)
    }

    #[test]
    fn counts_the_elements_that_ammonia_creates() {
        for html in [
            "text",
            "<div><p>a<p>b</div>",
            "<p><b title=1><b title=2><i title=3>a<p>b<p>c",
            "<b title=1><i>a</b>b</i>c",
            "<b><div><span>a</b>b</div>c",
            "<table><b>a<tr><td>b<a title=x>c<a>d</table>e",
            "<div title='<b>'><!-- <b> --><font>x</font></div>",
        ] {
            let counter = counts(html);
            assert_eq!((counter.elements.get(), counter.depth.get()), in_ammonia(html), "{html}");
        }
    }

    /// The same numbers for every run, for making up HTML.
    fn pick<'a>(seed: &mut u64, from: &[&'a str]) -> &'a str {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        from[(*seed % from.len() as u64) as usize]
    }

    #[test]
    fn counts_the_elements_that_ammonia_creates_from_broken_html() {
        let pieces = [
            "<b>",
            "</b>",
            "<b title=1>",
            "<i>",
            "</i>",
            "<a>",
            "</a>",
            "<font title=2>",
            "</font>",
            "<p>",
            "</p>",
            "<div>",
            "</div>",
            "<span>",
            "</span>",
            "<table>",
            "</table>",
            "<tr>",
            "<td>",
            "</td>",
            "x",
            "&amp;",
        ];
        let mut seed = 62;
        for _ in 0..2000 {
            let html: String = (0..25).map(|_| pick(&mut seed, &pieces)).collect();
            assert_eq!(counts(&html).elements.get(), in_ammonia(&html).0, "{html}");
        }
    }

    #[test]
    fn reading_tag_by_tag_gives_the_same_counts_as_reading_at_once() {
        let pieces = [
            "<b>",
            "</b>",
            "<p title=\"",
            "<img src='",
            "<img alt=x src=",
            "<IMG/src = \"",
            "<img =src=",
            "data:image/png,",
            "data:",
            "\"",
            "'",
            ">",
            "/>",
            "<",
            "</",
            "<div",
            " ",
            "/",
            "=",
            "src",
            "\r\n",
            "\0",
            "é",
            "x",
            "&amp",
            "&#100;",
            "<!--",
            "-->",
            "--!>",
            "<!",
            "<?",
            "</>",
            "</ x>",
            "<!doctype html>",
            "<title>",
            "</title>",
            "</titl",
            "<script>",
            "</script >",
            "<!--<script>",
            "<style>",
            "</style",
            "<svg>",
            "</svg>",
            "<![CDATA[",
            "]]>",
            "<math><mi>",
            "<foreignObject>",
            "<template>",
            "</template>",
            "<table>",
            "<select><option>",
            "<textarea>",
            "</textarea/>",
            "<html lang=x>",
            "<image src=data:x>",
        ];
        let mut seed = 26;
        for _ in 0..20_000 {
            let html: String = (0..14).map(|_| pick(&mut seed, &pieces)).collect();
            let context = QualName::new(None, ns!(html), local_name!("div"));
            let at_once = parse_fragment(Counter::default(), ParseOpts::default(), context, vec![], false).one(&*html);
            let by_tag = counts(&html);
            let numbers = |counter: &Counter| [&counter.depth, &counter.text, &counter.attributes].map(Cell::get);
            assert_eq!(numbers(&by_tag), numbers(&at_once), "{html:?}");
            assert!(by_tag.parse_errors >= at_once.parse_errors, "{html:?}");
            // The context and the root are made in any case.
            assert_eq!(by_tag.elements.get() + 2, at_once.elements.get(), "{html:?}");
        }
    }

    #[test]
    fn each_limit_allows_exactly_as_much_as_it_says() {
        fn tight(html: &str, limit: fn(&mut HtmlLimits) -> &mut usize, value: usize) {
            let mut limits = HtmlLimits::PAGE;
            *limit(&mut limits) = value;
            assert!(!is_too_complex(html, limits), "{html}");
            *limit(&mut limits) = value - 1;
            assert!(is_too_complex(html, limits), "{html}");
        }
        // Two paragraphs with three elements each.
        tight("<p><b title=1><b title=2>a<p>b", |limits| &mut limits.elements, 6);
        tight("<div><div><div></div></div></div><div>", |limits| &mut limits.depth, 3);
        tight("<template><template><b>x", |limits| &mut limits.depth, 3);
        tight("<p title=abc>é&amp;<!--xy-->", |limits| &mut limits.text, 13);
        tight("</x><!----></x></x>", |limits| &mut limits.tags, 4);
        tight("<p a b></p c><br d>", |limits| &mut limits.attributes, 4);
        tight("<p><b a>1<p>2<p>3", |limits| &mut limits.attributes, 3);
        tight("<p a b c>", |limits| &mut limits.attributes_per_tag, 3);
        tight("<html a><html b><html b c>", |limits| &mut limits.attributes_per_tag, 3);
        tight("\0\0\0\0", |limits| &mut limits.parse_errors, 8);
        tight("<img src='data:&;&'><img src=data:=>", |limits| &mut limits.parse_errors, 3);
        tight("a&b&c", |limits| &mut limits.escape_reads, 4 + 2);
        tight("&&<b>&&&&lt;&", |limits| &mut limits.escape_reads, (2 + 1) + (3 + 2 + 1) + 1);
        tight("<p title='&&'><img src='data:&&'>", |limits| &mut limits.escape_reads, 2 * (2 + 1));
        tight("<img src='data:&\0'>", |limits| &mut limits.escape_reads, 1 + 3);
        // Text that ends up in one piece, before the table.
        tight("&<table>&<tr>&", |limits| &mut limits.escape_reads, 3 + 2 + 1);
        tight("<b><b>", |limits| &mut limits.comparisons, 1);
        tight("<b a b c><i d></i><b></b><b e>", |limits| &mut limits.comparisons, 3 + 4);
        // Not open any more, but the parser would open it again.
        tight("<p><b a b c></p><b>", |limits| &mut limits.comparisons, 3);
        tight(&format!("<b {}><b>", "x".repeat(64)), |limits| &mut limits.comparisons, 3);
        // Moved out of the table.
        tight("<table><b a b c><b>", |limits| &mut limits.comparisons, 3);
        tight(
            "<p data-one data-two><custom-tag data-one data-one>",
            |limits| &mut limits.name_steps,
            1 + 2 + 3 + 3,
        );
        // The end tags follow a count, which includes the document and the two
        // elements that every parse starts with.
        tight("<div><div>a&lt;b</div></div>", |limits| &mut limits.stack_steps, (1 + 2) + 3 * 2 + 2 * (2 + 3));
        tight("<svg><g></foo>", |limits| &mut limits.stack_steps, 1 + 2 + 2 * 2);
    }

    #[test]
    fn the_parts_of_a_page_share_the_limits() {
        fn tight(parts: [&str; 3], limit: fn(&mut HtmlLimits) -> &mut usize, value: usize) {
            let mut limits = HtmlLimits::PAGE;
            *limit(&mut limits) = value;
            assert!(check(parts, limits, HtmlLimits::default()).is_ok(), "{parts:?}");
            *limit(&mut limits) = value - 1;
            assert!(check(parts, limits, HtmlLimits::default()).is_err(), "{parts:?}");
        }
        tight(["<p>", "", "<p><b>"], |limits| &mut limits.elements, 3);
        // Each is shorter than the limit as written.
        tight(["abc", "é&amp;", "defg"], |limits| &mut limits.text, 3 + 3 + 4);
        tight(["</x>", "<!---->", "</x>"], |limits| &mut limits.tags, 3);
        tight(["<p a b>", "</p c>", "<br d>"], |limits| &mut limits.attributes, 4);
        // Written once and repeated, then only written.
        tight(["<p><b a>1<p>2<p>3", "x", "</p a b>"], |limits| &mut limits.attributes, 5);
        tight(["\0", "<img src='data:&'>", "\0"], |limits| &mut limits.parse_errors, 5);
        tight(["a&b", "&&", "<img src='data:&&'>"], |limits| &mut limits.escape_reads, 2 + 3 + 3);
        tight(["<b><b>", "<b>", "<b><b>"], |limits| &mut limits.comparisons, 2);
        // A name counts once for the page.
        tight(
            ["<p data-one>", "<p data-one>", "<p data-two data-one>"],
            |limits| &mut limits.name_steps,
            1 + 1 + 2,
        );
        tight(["<div>", "<div><div>", "<div>"], |limits| &mut limits.stack_steps, 1 + (1 + 2) + 1);
        // These two are for each part.
        tight(["<div><div>", "<div>", "<div><div>"], |limits| &mut limits.depth, 2);
        tight(["<p a b>", "<html a>", "<html b>"], |limits| &mut limits.attributes_per_tag, 2);
    }

    #[test]
    fn finds_the_content_ids_of_the_images_in_all_parts() {
        let parts = [
            "<img src=cid:a><p title=cid:x><!--<img src=cid:x>--><img src=x alt=cid:x>",
            "<image src=' CID:&lt;b> ' src=cid:x><img src=cid:a>",
            "<textarea><img src=cid:x>",
        ];
        let checked = check(parts, HtmlLimits::PAGE, HtmlLimits::default()).unwrap();
        assert_eq!(checked.cids, ["a".to_string(), "b".to_string()].into());
    }

    #[test]
    fn a_long_chain_of_replies_is_not_too_complex() {
        let line = "<div><font face=Arial size=2 color=black>a&nbsp;<a href=x target=_blank title=y>b</a></font><br></div>";
        let reply = format!("<div class=quote>{}<blockquote type=cite>", line.repeat(45));
        let html = format!("{}{}", reply.repeat(400), "</blockquote></div>".repeat(400));
        let counter = counts(&html);
        assert_eq!((counter.elements.get(), counter.depth.get()), (400 * (45 * 4 + 2), 400 * 2 + 2));
    }

    #[test]
    fn tags_without_attributes_are_compared_with_the_open_ones() {
        let attributes = |tag: usize| (0..999).map(|n| format!(" a{tag}-{n}")).collect::<Vec<_>>().concat();
        let open = (0..50).map(|tag| format!("<b{}>", attributes(tag % 5))).collect::<Vec<_>>().concat();
        assert!(!is_too_complex(&open, HtmlLimits::PAGE));
        for html in [format!("{open}{}", "<b></b>".repeat(2000)), format!("<table>{open}{}", "<b></b>".repeat(2000))] {
            assert!(is_too_complex(&html, HtmlLimits::PAGE));
        }
    }

    #[test]
    fn too_many_different_names_are_too_complex() {
        let names = |count| (0..count).map(|n| format!("<p data-{n:05}>")).collect::<Vec<_>>().concat();
        assert!(!is_too_complex(&names(10_000), HtmlLimits::PAGE));
        assert!(is_too_complex(&names(10_100), HtmlLimits::PAGE));
    }

    #[test]
    fn a_name_that_grows_beyond_seven_bytes_counts_as_long() {
        // The parser turns NUL into three bytes.
        let limits = HtmlLimits {
            name_steps: 5,
            ..HtmlLimits::PAGE
        };
        assert!(is_too_complex("<p \0abcde1 \0abcde2 \0abcde3 \0abcde4>", limits));
        assert!(is_too_complex("<a\0bcdef></a\0bcdeg></a\0bcdeh></a\0bcdei>", limits));
    }

    #[test]
    fn elements_stay_open_when_a_misnested_tag_is_closed() {
        let (divs, groups) = ("<div>".repeat(900), "<g>".repeat(900));
        for html in [
            format!("<b>{}<svg>{groups}</b>", "<div>".repeat(9)),
            format!("{divs}</body>"),
            format!("{divs}<table><b>x</b>x</table>"),
            format!("<svg>{groups}<foreignObject></p></foreignObject>"),
        ] {
            let html = html + &"</x>".repeat(1000);
            assert!(
                is_too_complex(
                    &html,
                    HtmlLimits {
                        stack_steps: 1_200_000,
                        ..HtmlLimits::PAGE
                    }
                ),
                "{}",
                &html[html.len() - 4040..]
            );
        }
    }

    #[test]
    fn attributes_after_a_script_in_a_comment_are_counted() {
        // The first `</script` is text, so that the second one ends the script.
        let html = format!("<script><!--<script></script a=\"</script{}>", " b".repeat(2000));
        assert!(is_too_complex(&html, HtmlLimits::PAGE));
        let html = format!("<script><!--<script></script a=\"</script b='\">{0}'{0}>", " b".repeat(2000));
        assert!(is_too_complex(&html, HtmlLimits::PAGE));
    }

    #[test]
    fn long_tokens_stop_the_check_before_they_are_complete() {
        let limits = HtmlLimits { text: 100, ..HtmlLimits::PAGE };
        let long = "x".repeat(200);
        for start in [
            "",
            "<p title='",
            "<p title=",
            "<p ",
            "<",
            "</",
            "<!--",
            "<!",
            "<?",
            "<title>",
            "<script></script a='",
            "<plaintext>",
            "<svg><![CDATA[",
            "<table>",
        ] {
            assert!(is_too_complex(&format!("{start}{long}"), limits), "{start}");
        }
    }

    #[test]
    fn only_the_data_uri_of_an_image_does_not_count_as_text() {
        let long = "x".repeat(200);
        let limits = HtmlLimits { text: 100, ..HtmlLimits::PAGE };
        for html in ["<img src=\"data:LONG\">", "<img alt=a SRC=data:LONG>", "<img src=' da\nta:LONG' src='x'>"] {
            assert!(!is_too_complex(&html.replace("LONG", &long), limits), "{html}");
        }
        for html in [
            "<img src=\"data:x\">LONG",
            "<img src=\"data:x\" alt=\"LONG\">",
            "<img alt=\"data:LONG\">",
            "<img src=\"LONG\">",
            "<img src=\"x\" src=\"data:LONG\">",
            "<p src=\"data:LONG\">",
            "<a href=\"data:LONG\">",
            "<svg><image src=\"data:LONG\">",
            "<p title='<img src=\"data:LONG\">'>",
            "<!--<img src=\"data:LONG\">-->",
            "<title><img src=\"data:LONG\"></title>",
        ] {
            assert!(is_too_complex(&html.replace("LONG", &long), limits), "{html}");
        }
    }

    #[test]
    fn levels_added_by_moving_elements_are_seen() {
        // Closing the `<b>` moves the open `<span>` into a copy of it.
        let html = format!("<b>{}<span></b><span>", "<div>".repeat(8));
        assert_eq!((counts(&html).depth.get(), in_ammonia(&html).1), (11, 11));
    }
}

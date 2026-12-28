//! Turns HTML into text. The same file is in `mk-search` and `mk-parser`, which
//! don't depend on each other.

use std::borrow::Cow;

use mail_parser::decoders::html;

pub(crate) fn html_to_text(html: &str) -> String {
    html::html_to_text(&without_head(html))
}

/// Leaves out each head and the content of scripts and styles.
///
/// `mail-parser` hides everything from `<head>` to `</head>`, but HTML may
/// leave out the closing tag. The head then ends at the first thing that can't
/// be in it. In scripts and styles, `mail-parser` looks for tags and comments.
fn without_head(html: &str) -> Cow<'_, str> {
    let mut kept = String::new();
    // Everything before this is in `kept` or left out.
    let mut done = 0;
    let mut head = None;
    let mut pos = 0;
    while let Some(tag) = html[pos..].find('<').map(|found| pos + found) {
        if let Some(start) = head
            && has_text(&html[pos..tag])
        {
            kept.push_str(&html[done..start]);
            done = pos;
            head = None;
        }
        if !starts_markup(&html[tag..]) {
            if let Some(start) = head.take() {
                kept.push_str(&html[done..start]);
                done = tag;
            }
            pos = tag + 1;
            continue;
        }
        let name = tag_name(&html[tag..]);
        let next = match &*name {
            _ if html[tag..].starts_with("<!--") => comment_end(html, tag),
            "script" | "style" => closing_tag(html, tag, &name).and_then(|closing| {
                if head.is_none() {
                    kept.push_str(&html[done..tag]);
                    done = closing;
                }
                tag_end(html, closing)
            }),
            "title" | "noscript" | "noframes" | "template" if head.is_some() => closing_tag(html, tag, &name).and_then(|closing| tag_end(html, closing)),
            "head" => {
                head.get_or_insert(tag);
                tag_end(html, tag)
            }
            "html" | "meta" | "link" | "base" | "basefont" | "bgsound" => tag_end(html, tag),
            _ => {
                let stays_in_head = name.starts_with(['/', '!', '?']) && name != "/head";
                if let Some(start) = head.take_if(|_| !stays_in_head) {
                    kept.push_str(&html[done..start]);
                    done = tag;
                }
                tag_end(html, tag)
            }
        };
        // Something isn't closed, so there is nothing more to leave out.
        let Some(next) = next else {
            pos = html.len();
            break;
        };
        pos = next;
    }
    if let Some(start) = head
        && has_text(&html[pos..])
    {
        kept.push_str(&html[done..start]);
        done = pos;
    }
    if done == 0 {
        return html.into();
    }
    kept.push_str(&html[done..]);
    kept.into()
}

fn has_text(between_tags: &str) -> bool {
    !between_tags.trim_ascii().is_empty()
}

/// Whether the `<` at the start is more than text. The same rule as in
/// `mail-parser` and the HTML standard.
fn starts_markup(html: &str) -> bool {
    html[1..].starts_with(|c: char| c.is_ascii_alphabetic() || matches!(c, '/' | '!' | '?'))
}

/// The name in lowercase, with the `/` of a closing tag. Like `mail-parser`,
/// allows spaces after the `/`.
fn tag_name(tag: &str) -> String {
    let inside = &tag[1..];
    let (slash, name) = inside.strip_prefix('/').map_or(("", inside), |name| ("/", name.trim_ascii_start()));
    let end = name
        .find(|c: char| c.is_ascii_whitespace() || matches!(c, '/' | '<' | '>'))
        .unwrap_or(name.len());
    slash.to_owned() + &name[..end].to_ascii_lowercase()
}

/// Where the tag at `tag` ends, or another one starts inside of it.
fn tag_end(html: &str, tag: usize) -> Option<usize> {
    let mut pos = tag + 1;
    loop {
        pos += html[pos..].find(['<', '>', '='])?;
        match html.as_bytes()[pos] {
            b'<' => return Some(pos),
            b'>' => return Some(pos + 1),
            _ => {
                let value = html[pos + 1..].trim_ascii_start();
                pos = html.len() - value.len();
                if let Some(quote @ ('"' | '\'')) = value.chars().next() {
                    pos += value[1..].find(quote)? + 2;
                }
            }
        }
    }
}

fn comment_end(html: &str, comment: usize) -> Option<usize> {
    let dashes = comment + "<!".len();
    let mut pos = dashes + "--".len();
    loop {
        pos += html[pos..].find('>')?;
        // `<!-->` is a whole comment.
        if html[dashes..pos].ends_with("--") || html[dashes + 2..pos].ends_with("--!") {
            return Some(pos + 1);
        }
        pos += 1;
    }
}

/// Where the next closing tag with this name starts. Everything before it is
/// content, even if it looks like a tag.
fn closing_tag(html: &str, tag: usize, name: &str) -> Option<usize> {
    let content = tag_end(html, tag)?;
    html[content..].match_indices("</").map(|(found, _)| content + found).find(|closing| {
        let after = &html.as_bytes()[closing + 2..];
        after.get(..name.len()).is_some_and(|start| start.eq_ignore_ascii_case(name.as_bytes()))
            && after.get(name.len()).is_none_or(|c| c.is_ascii_whitespace() || matches!(c, b'/' | b'>'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_crates_have_the_same_file() {
        assert_eq!(include_str!("../../parser/src/html_text.rs"), include_str!("../../search/src/html_text.rs"));
    }

    #[test]
    fn text_after_any_kind_of_head_is_found() {
        for head in [
            "",
            "<head></head>",
            "<head><title>hidden</title></head>",
            "<HEAD\n lang='>'><TITLE>hidden</TITLE></HEAD >",
            "<head/>",
            "<head>",
            "<head><title>hidden</title>",
            "<head><title>hidden <b> </head></title><meta name=a content='<p>'></meta>\n<link><base>",
            "<head><!-- <p>hidden --><!--[if mso]><p>hidden</p><![endif]--><![if !mso]><![endif]>",
            "<head><style>p > a {}</style ><script>'<p>hidden</p>' </scripted></script>",
            "<head><noscript><p>hidden</p></noscript><template><p>hidden</p></template>",
            "<head><head><title>hidden</title>",
            // These hide what follows, even outside of a head.
            "<style><!-- hidden</style>",
            "<script>'<head>'</script>",
        ] {
            for body in [
                "<body class=a><p>Real words</p></body>",
                "<p>Real words",
                "<div>Real words</div></html>",
                "Real words",
                "</head><header>Real words</header>",
            ] {
                let html = format!("<!DOCTYPE html>\n<html>{head}{body}");
                assert_eq!(html_to_text(&html).trim(), "Real words", "{html}");
            }
        }
    }

    #[test]
    fn text_around_a_head_stays() {
        for (html, expected) in [
            ("a<head><title>x</title></head> b", "a b"),
            ("a <head>b<head>c", "a bc"),
            ("a<head><title>x</title>b</head>c", "abc"),
            ("a<!-- <head> -->b<i title='<head>'>c</i>", "abc"),
            ("a<header>b</header>", "a\nb\n"),
            // Hidden in a browser too.
            ("a<head><title>b", "a"),
            ("a<head><!-- b", "a"),
            ("a<script>b", "a"),
            ("é<head>日本", "é日本"),
            // Not a tag, so it is text.
            ("a<", "a<"),
            ("a<head>< b", "a< b"),
            ("a < b = 'c<head>d", "a < b = 'cd"),
            ("a< script >b</script>c", "a< script >bc"),
        ] {
            assert_eq!(html_to_text(html), expected, "{html}");
        }
    }

    /// Takes minutes if each tag makes it go through the rest of the HTML.
    #[test]
    fn hostile_html_is_fast() {
        for part in [
            "<head>",
            "<head>x",
            "<head><title>",
            "<style>",
            "<head><!--",
            "<head></",
            "<a b='",
            "<",
            "<head><style></style>",
        ] {
            let html = part.repeat(4 * 1024 * 1024 / part.len());
            let started = std::time::Instant::now();
            html_to_text(&html);
            assert!(started.elapsed().as_secs() < 5, "{part}: {:?}", started.elapsed());
        }
    }
}

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};
#[cfg(feature = "server")]
use {
    crate::routes::server_helpers::{authenticated_user, to_server_err},
    crate::server::AuthSession,
    mk_core::{
        CoreServices, Error,
        message::{Message, MessageToken},
        storage::RawStorageService,
    },
    mk_parser::{RenderedBody, render_message_for_display},
    std::sync::{Arc, LazyLock},
    tokio::sync::{Semaphore, SemaphorePermit},
};

/// One attachment row for the viewer (metadata only; download is MK-24).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct AttachmentDto {
    pub token: String,
    pub filename: Option<String>,
    pub content_type: String,
    pub size_bytes: i64,
}

/// One address for the viewer. `mailto` is the full precomputed href; `None`
/// means the address is rendered as plain text (unknown sender).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct AddressDto {
    pub name: Option<String>,
    pub address: String,
    pub mailto: Option<String>,
}

/// Everything the viewer renders for one message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct MessageViewDto {
    pub token: String,
    pub subject: Option<String>,
    pub from: AddressDto,
    pub to: Vec<AddressDto>,
    pub cc: Vec<AddressDto>,
    pub bcc: Vec<AddressDto>,
    pub reply_to: Vec<AddressDto>,
    pub date_display: Option<String>,
    /// Sanitized HTML for the iframe srcdoc; `None` when there is no HTML body
    /// or the raw bytes are unavailable.
    pub body_html: Option<String>,
    /// The body as text when there is no HTML or it is too complex.
    pub body_text: Option<String>,
    pub has_remote_content: bool,
    pub images_left_out: bool,
    pub only_text_shown: bool,
    pub attachments: Vec<AttachmentDto>,
}

/// Fetch, decrypt, render, and map one message for the authenticated user.
#[post(
    "/api/v1/home/message",
    auth_session: axum::Extension<AuthSession>,
    core_services: axum::Extension<Arc<CoreServices>>
)]
pub(crate) async fn view_message(token: String, load_remote: bool) -> Result<MessageViewDto, ServerFnError> {
    let user = authenticated_user(&auth_session)?;
    let msg_token: MessageToken = token.parse().map_err(to_server_err)?;

    let Some((message, attachments)) = core_services
        .message_service
        .get_message_with_attachments(user.id(), msg_token)
        .await
        .map_err(to_server_err)?
    else {
        return Err(ServerFnError::new("message not found"));
    };

    let rendered = load_body(&*core_services.raw_storage_service, &message, load_remote).await?;
    Ok(build_dto(&message, &attachments, rendered))
}

/// Decrypt and render the body on demand. `None` if the blob is missing, so
/// that the user still sees metadata and attachments.
#[cfg(feature = "server")]
async fn load_body(storage: &dyn RawStorageService, message: &Message, load_remote: bool) -> Result<Option<RenderedBody>, ServerFnError> {
    // Before loading, so that waiting requests hold no mail in memory.
    let permit = RENDERS.acquire().await.expect("never closed");
    let raw = match storage.get(message.account_id, &message.content_hash).await {
        Ok(raw) => raw,
        Err(Error::BlobNotFound { .. }) => return Ok(None),
        Err(e) => return Err(to_server_err(e)),
    };
    let rendered = in_background(permit, move || render_message_for_display(&raw, load_remote))
        .await?
        .map_err(to_server_err)?;
    // The viewer always opens a message without remote content first, so this
    // logs each opening once.
    if !load_remote {
        log_incomplete(message.token, &rendered);
    }
    Ok(Some(rendered))
}

/// Limits how many messages are loaded and rendered at once, because each may
/// need a lot of memory.
#[cfg(feature = "server")]
static RENDERS: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(std::thread::available_parallelism().map_or(1, Into::into)));

/// Run `render`, which may take seconds, without holding up other requests. A
/// panic in it becomes an error.
#[cfg(feature = "server")]
async fn in_background<T: Send + 'static>(permit: SemaphorePermit<'static>, render: impl FnOnce() -> T + Send + 'static) -> Result<T, ServerFnError> {
    let task = tokio::task::spawn_blocking(move || {
        // Kept until the end, even if the request is cancelled.
        let _permit = permit;
        render()
    });
    // The panic message may contain parts of the mail.
    task.await.map_err(|_| ServerFnError::new("Internal Server Error"))
}

/// Note in the log what the page of a message doesn't show.
#[cfg(feature = "server")]
fn log_incomplete(message_token: MessageToken, rendered: &RenderedBody) {
    if rendered.images_left_out {
        tracing::warn!(%message_token, "left out inline images because the message page would be too large");
    }
    if rendered.only_text_shown {
        tracing::warn!(%message_token, "showing only the text of a message because its HTML is too complex");
    }
}

/// Percent-encode every UTF-8 byte outside `A-Za-z0-9 - . _ ~ @ + ! $ ' * =`
/// (uppercase hex) so the address is safe inside a `mailto:` href.
#[cfg(feature = "server")]
fn encode(s: &str) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~@+!$'*=".contains(&b) {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// Map an address + optional display name to its DTO. Blank names and names
/// equal to the address are dropped; the parser's unknown-sender sentinel gets
/// no `mailto`.
#[cfg(feature = "server")]
fn to_address_dto(address: &str, name: Option<&str>) -> AddressDto {
    let name = name
        .map(str::trim)
        .filter(|n| !n.is_empty() && !n.eq_ignore_ascii_case(address))
        .map(str::to_string);
    let mailto = (address != mk_parser::SENTINEL_FROM).then(|| format!("mailto:{}", encode(address)));
    AddressDto {
        name,
        address: address.to_string(),
        mailto,
    }
}

/// Pure DTO assembly, unit-tested without axum plumbing. `rendered` is `None`
/// on the blob-missing path (headers + attachments, no body).
#[cfg(feature = "server")]
fn build_dto(message: &Message, attachments: &[mk_core::message::MessageAttachment], rendered: Option<RenderedBody>) -> MessageViewDto {
    use chrono::Utc;

    use crate::routes::account_add_page::dtos::relative_time;

    let map_addrs =
        |addrs: &[mk_core::message::NamedAddress]| -> Vec<AddressDto> { addrs.iter().map(|a| to_address_dto(a.address.as_str(), a.name.as_deref())).collect() };
    let from = to_address_dto(message.from_address.as_str(), message.from_name.as_deref());
    let rendered = rendered.unwrap_or_default();

    MessageViewDto {
        token: message.token.to_string(),
        subject: message.subject.clone(),
        from,
        to: map_addrs(&message.to_addresses),
        cc: map_addrs(&message.cc_addresses),
        bcc: map_addrs(&message.bcc_addresses),
        reply_to: map_addrs(&message.reply_to_addresses),
        date_display: message.sent_date.map(|t| relative_time(t, Utc::now())),
        body_html: rendered.html,
        body_text: rendered.text,
        has_remote_content: rendered.has_remote_content,
        images_left_out: rendered.images_left_out,
        only_text_shown: rendered.only_text_shown,
        attachments: attachments
            .iter()
            .map(|a| AttachmentDto {
                token: a.token.to_string(),
                filename: a.filename.clone(),
                content_type: a.content_type.clone(),
                size_bytes: a.size_bytes,
            })
            .collect(),
    }
}

/// Shrinks the images that the parser added between the texts to the width of
/// the window.
const PHOTO_RULE: &str = "img.mk-photo{max-width:100%}";

/// Allows exactly `PHOTO_RULE` in the CSP. A test compares them.
const PHOTO_RULE_HASH: &str = "sha256-o4K+Or7mWNzIlgmbrQ1jWD3cHpU+507QzQ2LEfJNK2A=";

/// Assemble the iframe `srcdoc`: a minimal document wrapping the sanitized body
/// with a strict CSP and a new-tab base target. `img-src` widens only when the
/// user has opted into remote content. It never names MailKeep itself, because
/// inline images are `data:` URIs.
///
/// Emails are always rendered as a light document, independent of MailKeep's
/// own light/dark theme: the sanitizer strips all author CSS (`<style>` and
/// `style=`), so a body with no explicit surface is transparent and lets the
/// app's dark backdrop bleed through behind the email's default-black text.
/// `color-scheme: light` alone only pins the UA scheme — it does not guarantee
/// an opaque surface. We force an opaque white background and dark default text
/// with the legacy `bgcolor`/`text` body attributes: these are presentational
/// HTML hints, not CSS, so they take effect under the strict `default-src
/// 'none'` CSP (which would otherwise block an injected `<style>`).
///
/// If the parser added images to the body, the page also gets `PHOTO_RULE`,
/// the only style that the CSP allows.
fn build_srcdoc(body_html: &str, load_remote: bool) -> String {
    let img_src = if load_remote { "img-src data: https: http:" } else { "img-src data:" };
    // A sender can't write this: the sanitizer removes classes and escapes `<`.
    let (style_src, style) = if body_html.contains("<img class=\"mk-photo\"") {
        (format!("; style-src '{PHOTO_RULE_HASH}'"), format!("<style>{PHOTO_RULE}</style>"))
    } else {
        Default::default()
    };
    format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; base-uri 'none'; \
         {img_src}{style_src}\"><base target=\"_blank\"><meta name=\"color-scheme\" content=\"light\">{style}</head><body bgcolor=\"#ffffff\" \
         text=\"#111827\">{body_html}</body></html>"
    )
}

/// One header row's addresses: `Label: Name <address>, …`, with only the
/// address linked (plain text when there is no `mailto`).
#[component]
fn AddressList(label: &'static str, addrs: Vec<AddressDto>) -> Element {
    let last = addrs.len().saturating_sub(1);
    rsx! {
        span { "{label}: " }
        for (i, a) in addrs.into_iter().enumerate() {
            span { key: "{i}",
                if let Some(name) = a.name.clone() {
                    "{name} <"
                }
                if let Some(href) = a.mailto.clone() {
                    a {
                        href: "{href}",
                        class: "underline hover:text-blue-600 dark:hover:text-blue-400",
                        "{a.address}"
                    }
                } else {
                    span { "{a.address}" }
                }
                if a.name.is_some() {
                    ">"
                }
                if i != last {
                    ", "
                }
            }
        }
    }
}

/// Says above the message what is missing from it.
#[component]
fn IncompleteNotes(images_left_out: bool, only_text_shown: bool) -> Element {
    let class = "bg-amber-50 px-4 py-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-200";
    rsx! {
        if images_left_out {
            div { class, "Some images aren't shown because this message is too large." }
        }
        if only_text_shown {
            div { class, "This message is too complex to show with its formatting, so only its text is shown." }
        }
    }
}

#[component]
pub(crate) fn MessageViewer(token: String) -> Element {
    let mut load_remote = use_signal(|| false);

    // Keyed on token + load_remote so a re-fetch (opt-in) re-runs cleanly.
    let view = use_resource({
        let token = token.clone();
        move || {
            let token = token.clone();
            async move { view_message(token, load_remote()).await.map_err(|e| e.to_string()) }
        }
    });

    let iframe_id = format!("mk-msg-frame-{token}");

    rsx! {
        // Escape closes the viewer, returning to whatever list was showing:
        // clearing OPEN_MESSAGE falls back through the HomePage priority chain
        // (active search → selected account's list → stats). Self-focus on mount
        // so the key fires immediately; the same tabindex/set_focus/onkeydown
        // idiom as the settings modals. (Once the user clicks into the sandboxed
        // email iframe, focus leaves this wrapper and Escape no longer reaches
        // it — the ✕ button remains the fallback.)
        div {
            class: "flex h-full flex-col focus:outline-none",
            tabindex: -1,
            onmounted: move |e| async move { let _ = e.set_focus(true).await; },
            onkeydown: move |e| {
                if e.key() == Key::Escape {
                    *crate::components::OPEN_MESSAGE.write() = None;
                }
            },
            // Header bar with a ✕ that closes the viewer.
            div { class: "flex items-center justify-between border-b border-gray-200 px-4 py-3 dark:border-slate-700",
                h2 { class: "truncate text-sm font-semibold text-gray-900 dark:text-slate-100", "Message" }
                button {
                    class: "shrink-0 rounded p-1 text-gray-400 hover:bg-gray-100 hover:text-gray-600 dark:hover:bg-slate-700",
                    title: "Close",
                    onclick: move |_| { *crate::components::OPEN_MESSAGE.write() = None; },
                    "✕"
                }
            }
            div { class: "flex-1 overflow-auto",
                match view() {
                    None => rsx! {
                        div { class: "px-4 py-6 text-sm text-gray-400 dark:text-slate-500", "Loading…" }
                    },
                    Some(Err(e)) => rsx! {
                        div { class: "px-4 py-3 text-sm text-red-600 dark:text-red-400", "{e}" }
                    },
                    Some(Ok(msg)) => rsx! {
                        // Headers.
                        div { class: "space-y-1 border-b border-gray-100 px-4 py-3 dark:border-slate-700",
                            div { class: "text-base font-semibold text-gray-900 dark:text-slate-100",
                                "{msg.subject.clone().unwrap_or_else(|| \"(no subject)\".to_string())}"
                            }
                            div { class: "text-sm text-gray-600 dark:text-slate-300",
                                AddressList { label: "From", addrs: vec![msg.from.clone()] }
                            }
                            if !msg.to.is_empty() {
                                div { class: "text-xs text-gray-500 dark:text-slate-400",
                                    AddressList { label: "To", addrs: msg.to.clone() }
                                }
                            }
                            if !msg.cc.is_empty() {
                                div { class: "text-xs text-gray-500 dark:text-slate-400",
                                    AddressList { label: "Cc", addrs: msg.cc.clone() }
                                }
                            }
                            if !msg.bcc.is_empty() {
                                div { class: "text-xs text-gray-500 dark:text-slate-400",
                                    AddressList { label: "Bcc", addrs: msg.bcc.clone() }
                                }
                            }
                            if !msg.reply_to.is_empty() {
                                div { class: "text-xs text-gray-500 dark:text-slate-400",
                                    AddressList { label: "Reply-To", addrs: msg.reply_to.clone() }
                                }
                            }
                            if let Some(when) = msg.date_display.clone() {
                                div { class: "text-xs text-gray-400 dark:text-slate-500", "{when}" }
                            }
                        }
                        IncompleteNotes { images_left_out: msg.images_left_out, only_text_shown: msg.only_text_shown }
                        // Remote-content opt-in bar.
                        if msg.has_remote_content && !load_remote() {
                            div { class: "flex items-center justify-between gap-2 bg-amber-50 px-4 py-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-200",
                                span { "Remote images are blocked to protect your privacy." }
                                button {
                                    class: "shrink-0 rounded border border-amber-300 px-2 py-1 font-medium hover:bg-amber-100 dark:border-amber-700 dark:hover:bg-amber-900/50",
                                    onclick: move |_| load_remote.set(true),
                                    "Load remote content"
                                }
                            }
                        }
                        // Body.
                        if let Some(html) = msg.body_html.clone() {
                            iframe {
                                id: "{iframe_id}",
                                class: "w-full border-0",
                                title: "Message content",
                                srcdoc: build_srcdoc(&html, load_remote()),
                                "sandbox": "allow-popups allow-popups-to-escape-sandbox allow-same-origin",
                                referrerpolicy: "no-referrer",
                                // Auto-height once the srcdoc document parses. No
                                // scripts run inside the frame; allow-same-origin
                                // permits reading scrollHeight from the parent.
                                // For an inline srcdoc the load event can fire
                                // before onload is attached, so also size
                                // immediately if the frame is already complete.
                                onmounted: {
                                    let id = iframe_id.clone();
                                    move |_| {
                                        let id = id.clone();
                                        spawn(async move {
                                            let js = format!(
                                                "const f=document.getElementById('{id}');\
                                                 if(f){{const a=()=>{{try{{f.style.height=(f.contentDocument.body.scrollHeight+24)+'px';}}catch(e){{}}}};\
                                                 f.onload=a;\
                                                 if(f.contentDocument&&f.contentDocument.readyState==='complete')a();}}"
                                            );
                                            let _ = document::eval(&js).await;
                                        });
                                    }
                                },
                            }
                        } else if let Some(text) = msg.body_text.clone() {
                            pre { class: "whitespace-pre-wrap px-4 py-3 text-sm text-gray-800 dark:text-slate-200", "{text}" }
                        } else {
                            div { class: "px-4 py-6 text-sm text-gray-400 dark:text-slate-500", "This message has no displayable content." }
                        }
                        // Attachments.
                        if !msg.attachments.is_empty() {
                            div { class: "border-t border-gray-100 px-4 py-3 dark:border-slate-700",
                                div { class: "mb-2 text-xs font-semibold uppercase text-gray-500 dark:text-slate-400", "Attachments" }
                                ul { class: "space-y-1",
                                    for att in msg.attachments.iter().cloned() {
                                        li {
                                            key: "{att.token}",
                                            class: "flex items-center justify-between gap-2 text-sm text-gray-700 dark:text-slate-200",
                                            span { class: "truncate",
                                                "📎 {att.filename.clone().unwrap_or_else(|| att.content_type.clone())}"
                                            }
                                            button {
                                                class: "shrink-0 rounded border border-gray-200 px-2 py-1 text-xs text-gray-500 hover:bg-gray-50 dark:border-slate-700 dark:text-slate-300 dark:hover:bg-slate-700",
                                                title: "Download (coming soon)",
                                                // MK-24 download seam — no-op for now.
                                                onclick: move |_| {},
                                                "Download"
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                }
            }
        }
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use std::{
        fmt::Write as _,
        sync::{Mutex, mpsc},
        time::Duration,
    };

    use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
    use mk_core::{
        message::{MessageAttachment, MessageAttachmentToken, MessageBuilder, NamedAddress},
        storage::MockRawStorageService,
        types::{ContentHash, EmailAddress},
    };
    use tracing::{
        Event, Metadata, Subscriber,
        field::{Field, Visit},
        span::{Attributes, Id, Record},
    };

    use super::*;

    fn sample_message() -> Message {
        MessageBuilder::default()
            .id(7u64)
            .version(1u64)
            .token(MessageToken::new(7))
            .account_id(3u64)
            .rfc822_message_id("<m@x.com>".to_string())
            .content_hash(ContentHash::compute(b"body"))
            .subject(Some("Hi".to_string()))
            .sent_date(Some(chrono::Utc::now() - chrono::Duration::minutes(5)))
            .from_address(EmailAddress::new("alice@example.com").unwrap())
            .from_name(Some("Alice".to_string()))
            .to_addresses(vec![
                NamedAddress {
                    address: EmailAddress::new("bob@example.com").unwrap(),
                    name: Some("Bob Jones".to_string()),
                },
                NamedAddress {
                    address: EmailAddress::new("carol@example.com").unwrap(),
                    name: None,
                },
            ])
            .cc_addresses(vec![NamedAddress {
                address: EmailAddress::new("dan@example.com").unwrap(),
                name: None,
            }])
            .snippet("preview".to_string())
            .size_bytes(10i64)
            .build()
            .unwrap()
    }

    fn addr(name: Option<&str>, address: &str, mailto: Option<&str>) -> AddressDto {
        AddressDto {
            name: name.map(str::to_string),
            address: address.to_string(),
            mailto: mailto.map(str::to_string),
        }
    }

    fn sample_attachment() -> MessageAttachment {
        MessageAttachment {
            id: 9,
            version: 1,
            token: MessageAttachmentToken::new(9),
            message_id: 7,
            account_id: 3,
            content_hash: ContentHash::compute(b"att"),
            filename: Some("report.pdf".into()),
            content_type: "application/pdf".into(),
            size_bytes: 2048,
            is_inline: false,
            content_id: None,
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        }
    }

    #[test]
    fn build_dto_maps_headers_body_and_attachments() {
        let rendered = RenderedBody {
            html: Some("<p>hi</p>".into()),
            has_remote_content: true,
            ..RenderedBody::default()
        };
        let dto = build_dto(&sample_message(), &[sample_attachment()], Some(rendered));
        assert_eq!(dto.subject.as_deref(), Some("Hi"));
        assert_eq!(dto.from, addr(Some("Alice"), "alice@example.com", Some("mailto:alice@example.com")));
        assert_eq!(
            dto.to,
            vec![
                addr(Some("Bob Jones"), "bob@example.com", Some("mailto:bob@example.com")),
                addr(None, "carol@example.com", Some("mailto:carol@example.com")),
            ]
        );
        assert_eq!(dto.cc, vec![addr(None, "dan@example.com", Some("mailto:dan@example.com"))]);
        // `sent_date` is present, so the relative-time mapping runs.
        assert_eq!(dto.date_display.as_deref(), Some("5m ago"));
        assert_eq!(dto.body_html.as_deref(), Some("<p>hi</p>"));
        assert!(dto.has_remote_content);
        assert_eq!(dto.attachments.len(), 1);
        assert_eq!(dto.attachments[0].filename.as_deref(), Some("report.pdf"));
    }

    #[test]
    fn build_dto_from_falls_back_to_address_without_name() {
        let mut message = sample_message();
        message.from_name = None;
        let dto = build_dto(&message, &[], None);
        assert_eq!(dto.from, addr(None, "alice@example.com", Some("mailto:alice@example.com")));
    }

    #[test]
    fn to_address_dto_normalises_names() {
        assert_eq!(to_address_dto("a@x.com", Some("   ")).name, None);
        assert_eq!(to_address_dto("a@x.com", Some("A@X.com")).name, None);
        assert_eq!(to_address_dto("a@x.com", Some("  Al  ")).name.as_deref(), Some("Al"));
    }

    #[test]
    fn build_dto_sentinel_from_has_no_mailto() {
        let mut message = sample_message();
        message.from_address = EmailAddress::new(mk_parser::SENTINEL_FROM).unwrap();
        message.from_name = None;
        let dto = build_dto(&message, &[], None);
        assert_eq!(dto.from.address, mk_parser::SENTINEL_FROM);
        assert_eq!(dto.from.mailto, None);
    }

    #[test]
    fn build_dto_maps_bcc_and_reply_to() {
        let mut message = sample_message();
        message.bcc_addresses = vec![NamedAddress {
            address: EmailAddress::new("eve@example.com").unwrap(),
            name: Some("Eve".to_string()),
        }];
        message.reply_to_addresses = vec![NamedAddress {
            address: EmailAddress::new("reply@example.com").unwrap(),
            name: None,
        }];
        let dto = build_dto(&message, &[], None);
        assert_eq!(dto.bcc, vec![addr(Some("Eve"), "eve@example.com", Some("mailto:eve@example.com"))]);
        assert_eq!(dto.reply_to, vec![addr(None, "reply@example.com", Some("mailto:reply@example.com"))]);
    }

    #[test]
    fn encode_escapes_reserved_and_keeps_safe_chars() {
        assert_eq!(encode("a?b#c&d%e f"), "a%3Fb%23c%26d%25e%20f");
        assert_eq!(encode("a+b@x.com"), "a+b@x.com");
        assert_eq!(encode("é"), "%C3%A9");
    }

    #[test]
    fn build_srcdoc_pins_security_contract() {
        // Blocked (default) mode: strict CSP, no remote schemes, new-tab base,
        // and the body passed through verbatim.
        let blocked = build_srcdoc("<p>x</p>", false);
        assert!(blocked.contains("default-src 'none'"));
        assert!(blocked.contains("base-uri 'none'"));
        assert!(blocked.contains("; img-src data:\""));
        assert!(!blocked.contains("https:"), "blocked mode must not permit remote image schemes");
        assert!(blocked.contains("<base target=\"_blank\">"));
        assert!(blocked.contains("<p>x</p>"));

        // Emails render as an opaque light document regardless of MailKeep's
        // theme: pin the UA scheme and force a white surface with dark text via
        // presentational body attributes (CSP-safe; a `<style>` would be
        // blocked by `default-src 'none'`). Without this the dark app
        // backdrop bleeds through the transparent frame behind the
        // email's default-black text.
        assert!(blocked.contains("<meta name=\"color-scheme\" content=\"light\">"));
        assert!(blocked.contains("bgcolor=\"#ffffff\""), "email frame must have an opaque light background");
        assert!(blocked.contains("text=\"#111827\""), "email frame must set a dark default text color");
        assert!(!blocked.contains("<style"), "no injected <style>: it would be blocked by the strict CSP");
        assert!(!blocked.contains("style-src"));

        // Opt-in mode widens img-src to remote schemes.
        let allowed = build_srcdoc("<p>x</p>", true);
        assert!(allowed.contains("; img-src data: https: http:\""));

        // Nothing may load from MailKeep itself.
        for page in [blocked, allowed] {
            assert!(!page.contains("'self'") && !page.contains("font-src"), "{page}");
        }
    }

    /// The page that `parts` of a message give, made of what the parser
    /// returns.
    fn page_of(parts: &[&str], load_remote: bool) -> String {
        let parts = parts.iter().map(|part| format!("--b\n{part}\n")).collect::<Vec<_>>().concat();
        let raw = format!("From: a@x.com\nContent-Type: multipart/mixed; boundary=b\n\n{parts}--b--\n");
        let body = render_message_for_display(raw.as_bytes(), load_remote).unwrap();
        build_srcdoc(&body.html.unwrap(), load_remote)
    }

    const PHOTO: &str = "Content-Type: image/png\nContent-Transfer-Encoding: base64\n\nYWJj";

    #[test]
    fn added_images_are_fitted_to_the_window_by_one_allowed_rule() {
        for (load_remote, img_src) in [(false, "img-src data:"), (true, "img-src data: https: http:")] {
            let page = page_of(&["Content-Type: text/plain\n\nhello", PHOTO], load_remote);
            let (head, body) = page.split_once("</head>").unwrap();
            // The class in the rule is the one that the parser gives them.
            assert!(body.contains("<img class=\"mk-photo\" src="), "{page}");

            let (before, rest) = head.split_once("<style>").unwrap();
            let (rule, after) = rest.split_once("</style>").unwrap();
            assert_eq!(rule, "img.mk-photo{max-width:100%}");
            assert!(!after.contains("<style") && !body.contains("<style"));

            // Browsers hash the exact text of the element.
            let hash = BASE64.encode(ContentHash::compute(rule.as_bytes()).as_bytes());
            let policy = before.split_once("Content-Security-Policy\" content=\"").unwrap().1.split_once('"').unwrap().0;
            assert_eq!(policy, format!("default-src 'none'; base-uri 'none'; {img_src}; style-src 'sha256-{hash}'"));
        }
    }

    #[test]
    fn a_page_without_added_images_has_no_rule() {
        // The sender's own class and styles are removed.
        let html = "Content-Type: text/html\n\n<style>img{width:9px}</style><p class=\"mk-photo\" style=\"color:red\">a</p><img class=\"mk-photo\" \
                    style=\"width:9px\" src=\"pic.png\" alt='<img class=\"mk-photo\"'>";
        let text = "Content-Type: text/plain\n\n<style>x</style><img class=\"mk-photo\">";
        assert_eq!(
            page_of(&[html, text], false),
            "<!doctype html><html><head><meta charset=\"utf-8\"><meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; base-uri 'none'; \
             img-src data:\"><base target=\"_blank\"><meta name=\"color-scheme\" content=\"light\"></head><body bgcolor=\"#ffffff\" \
             text=\"#111827\"><div><p>a</p><img alt=\"&lt;img class=&quot;mk-photo&quot;\"></div><div>&lt;style&gt;x&lt;/style&gt;&lt;img \
             class=\"mk-photo\"&gt;</div></body></html>"
        );
    }

    #[test]
    fn build_dto_blob_missing_is_headers_only() {
        let dto = build_dto(&sample_message(), &[sample_attachment()], None);
        assert!(dto.body_html.is_none());
        assert!(dto.body_text.is_none());
        assert!(!dto.has_remote_content);
        assert_eq!(dto.attachments.len(), 1, "attachments still listed without a body");
    }

    #[test]
    fn build_dto_says_what_is_missing() {
        for (images_left_out, only_text_shown) in [(false, false), (true, false), (false, true)] {
            let rendered = RenderedBody {
                images_left_out,
                only_text_shown,
                ..RenderedBody::default()
            };
            let dto = build_dto(&sample_message(), &[], Some(rendered));
            assert_eq!((dto.images_left_out, dto.only_text_shown), (images_left_out, only_text_shown));
        }
    }

    #[test]
    fn notes_say_what_is_missing() {
        let notes = |images_left_out, only_text_shown| {
            dioxus::ssr::render_element(rsx! {
                IncompleteNotes { images_left_out, only_text_shown }
            })
            .replace("&#39;", "'")
        };
        let bar = |text: &str| format!("<div class=\"bg-amber-50 px-4 py-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-200\">{text}</div>");

        assert_eq!(notes(false, false), "");
        assert_eq!(notes(true, false), bar("Some images aren't shown because this message is too large."));
        assert_eq!(
            notes(false, true),
            bar("This message is too complex to show with its formatting, so only its text is shown.")
        );
    }

    async fn permit() -> SemaphorePermit<'static> {
        RENDERS.acquire().await.unwrap()
    }

    /// Storage that has `raw` as every message.
    fn storage(raw: &str) -> MockRawStorageService {
        let raw = raw.as_bytes().to_vec();
        let mut storage = MockRawStorageService::new();
        storage.expect_get().returning(move |_, _| {
            let raw = raw.clone();
            Box::pin(async move { Ok(raw) })
        });
        storage
    }

    #[tokio::test]
    async fn no_mail_is_loaded_before_there_is_a_permit() {
        let message = sample_message();
        let all = RENDERS.acquire_many(u32::try_from(RENDERS.available_permits()).unwrap()).await.unwrap();
        // Panics if anything is loaded.
        let empty = MockRawStorageService::new();
        let waiting = load_body(&empty, &message, false);
        tokio::time::timeout(Duration::from_millis(50), waiting).await.unwrap_err();

        drop(all);
        let body = load_body(&storage("From: a@x.com\n\nhello"), &message, false).await.unwrap();
        assert_eq!(body.unwrap().text.as_deref(), Some("hello"));
    }

    #[tokio::test]
    async fn a_request_given_up_keeps_its_permit_until_the_page_is_finished() {
        let free = RENDERS.available_permits();
        let (finish, finished) = mpsc::channel::<()>();
        let render = in_background(permit().await, move || finished.recv_timeout(Duration::from_secs(5)));
        tokio::time::timeout(Duration::from_millis(50), render).await.unwrap_err();
        assert_eq!(RENDERS.available_permits(), free - 1);

        finish.send(()).unwrap();
        // Waits for the last permit.
        let _all = RENDERS.acquire_many(u32::try_from(free).unwrap()).await.unwrap();
    }

    #[tokio::test]
    async fn rendering_does_not_hold_up_other_requests() {
        let (send, receive) = mpsc::channel();
        let render = in_background(permit().await, move || receive.recv_timeout(Duration::from_secs(5)));
        let other_request = async { send.send("done").unwrap() };

        let (rendered, ()) = tokio::join!(render, other_request);

        assert_eq!(rendered.unwrap(), Ok("done"));
    }

    #[tokio::test]
    async fn a_panic_while_rendering_is_an_error_without_details() {
        // More often than pages can be built at once.
        for _ in 0..=RENDERS.available_permits() {
            let error = in_background(permit().await, || panic!("text of the message"))
                .await
                .map(|()| "no error")
                .unwrap_err();
            assert!(
                matches!(&error, ServerFnError::ServerError { message, .. } if message == "Internal Server Error"),
                "{error:?}"
            );
        }
    }

    #[test]
    fn log_says_what_is_missing_without_content() {
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());
        let token = MessageToken::new(7);
        for (images_left_out, only_text_shown) in [(false, false), (true, false), (false, true)] {
            let rendered = RenderedBody {
                html: Some("content".into()),
                text: Some("content".into()),
                has_remote_content: true,
                images_left_out,
                only_text_shown,
            };
            log_incomplete(token, &rendered);
        }
        assert_eq!(
            *logs.0.lock().unwrap(),
            [
                format!("WARN left out inline images because the message page would be too large message_token={token}"),
                format!("WARN showing only the text of a message because its HTML is too complex message_token={token}"),
            ]
        );
    }

    #[tokio::test]
    async fn loading_remote_content_does_not_log_again() {
        let logs = Logs::default();
        let _guard = tracing::subscriber::set_default(logs.clone());
        let raw = format!("From: a@x.com\nContent-Type: text/html\n\n{}hello", "<div>".repeat(1100));
        let storage = storage(&raw);
        for load_remote in [false, true] {
            let rendered = load_body(&storage, &sample_message(), load_remote).await.unwrap().unwrap();
            assert!(rendered.only_text_shown);
            assert_eq!(logs.0.lock().unwrap().len(), 1);
        }
    }

    /// The log lines of this crate, such as `WARN stopped account_id=1`.
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<String>>>);

    struct Line(String);

    impl Visit for Line {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                write!(self.0, " {value:?}").unwrap();
            } else {
                write!(self.0, " {}={value:?}", field.name()).unwrap();
            }
        }
    }

    impl Subscriber for Logs {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            metadata.target().starts_with("mk_frontend")
        }

        fn event(&self, event: &Event<'_>) {
            let mut line = Line(event.metadata().level().to_string());
            event.record(&mut line);
            self.0.lock().unwrap().push(line.0);
        }

        // Spans aren't captured.
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _: &Id, _: &Record<'_>) {}

        fn record_follows_from(&self, _: &Id, _: &Id) {}

        fn enter(&self, _: &Id) {}

        fn exit(&self, _: &Id) {}
    }
}

"""Decode immutable email evidence without trusting model-supplied message text."""

import base64
import re
from dataclasses import dataclass
from email import policy
from email.message import Message
from email.parser import BytesParser
from email.utils import getaddresses, parseaddr
from html.parser import HTMLParser
from typing import Any, cast

#: Senders of the mail provider's own notices about the mailbox's account: security alerts,
#: recovery and sign-in changes. A person must see such mail, whatever the model decides.
_PROVIDER_ACCOUNT_DOMAINS = frozenset({"accounts.google.com"})
_PROVIDER_ACCOUNT_SENDERS = frozenset(
    {"google-workspace-alerts-noreply@google.com", "workspace-noreply@google.com"}
)


@dataclass(frozen=True)
class EmailAttachment:
    name: str | None
    kind: str

    @property
    def is_document(self) -> bool:
        return self.kind in {
            "application/pdf",
            "application/msword",
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            "application/vnd.oasis.opendocument.text",
        } or (self.name or "").casefold().endswith((".pdf", ".doc", ".docx", ".odt"))


class _VisibleHTML(HTMLParser):
    """Measure displayed words separately; the model still receives main's exact text."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self.hidden = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"head", "script", "style", "template"}:
            self.hidden += 1
        elif tag in {
            "br",
            "hr",
            "p",
            "div",
            "li",
            "tr",
            "td",
            "th",
            "section",
            "blockquote",
        } or tag in {f"h{i}" for i in range(1, 7)}:
            self.parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if tag in {"head", "script", "style", "template"}:
            self.hidden = max(0, self.hidden - 1)
        elif tag in {"p", "div", "li", "tr", "td", "th", "section", "blockquote"} or tag in {
            f"h{i}" for i in range(1, 7)
        }:
            self.parts.append(" ")

    def handle_data(self, data: str) -> None:
        if not self.hidden:
            self.parts.append(data)


def _text_part(part: Message) -> str | None:
    payload = part.get_payload(decode=True)
    if not isinstance(payload, bytes):
        return None
    try:
        return payload.decode(part.get_content_charset() or "utf-8", errors="replace")
    except LookupError:
        return payload.decode("utf-8", errors="replace")


def _visible_body(part: Message) -> str | None:
    """One visible body for the sparse-document floor, independent of decoded text."""
    if (
        part.get_content_disposition() == "attachment"
        or part.get_filename() is not None
        or part.get_content_maintype() == "message"
    ):
        return None
    if part.is_multipart():
        children = part.get_payload()
        if not isinstance(children, list):
            return None
        messages = [
            cast("Message[Any, Any]", child)
            for child in cast("list[object]", children)
            if isinstance(child, Message)
        ]
        if part.get_content_type() == "multipart/alternative":
            plain = [
                value
                for child in messages
                if child.get_content_type() == "text/plain"
                if (value := _visible_body(child)) and value.strip()
            ]
            if plain:
                return plain[0]
            alternatives = [
                value
                for child in messages
                if child.get_content_type() != "text/plain"
                if (value := _visible_body(child)) and value.strip()
            ]
            return alternatives[0] if alternatives else None
        pieces = [value for child in messages if (value := _visible_body(child)) is not None]
        return "\n".join(pieces) if pieces else None
    kind = part.get_content_type()
    if kind not in {"text/plain", "text/html"}:
        return None
    value = _text_part(part)
    if value is None or kind == "text/plain":
        return value
    try:
        parser = _VisibleHTML()
        parser.feed(value)
        return " ".join("".join(parser.parts).split())
    except Exception:
        return None


@dataclass(frozen=True)
class EmailEvidence:
    text: str
    recipients: frozenset[str]
    visible_body: str | None = None
    attachments: tuple[EmailAttachment, ...] = ()
    #: The outer From display name and address, and the Subject, as the headers say.
    sender_name: str = ""
    sender_address: str = ""
    subject: str = ""


def is_provider_account_notice(sender_address: str) -> bool:
    """Whether mail from `sender_address` is the provider's notice about the account itself.

    A narrow sender rule, not a spam filter. A forged sender only sends the mail to a person.
    """
    address = sender_address.strip().casefold()
    return address in _PROVIDER_ACCOUNT_SENDERS or (
        address.rpartition("@")[2] in _PROVIDER_ACCOUNT_DOMAINS
    )


def decode_email(raw: str) -> EmailEvidence:
    if len(raw) > 20_000_000:
        raise ValueError("source_too_large")
    message = BytesParser(policy=policy.default).parsebytes(
        base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
    )
    headers = "\n".join(f"{key}: {value}" for key, value in message.items())
    parts: list[str] = []
    attachments: list[EmailAttachment] = []

    def attachment(part: Message) -> None:
        name = part.get_filename() or part.get_param("name")
        attachments.append(
            EmailAttachment(
                name=" ".join(str(name).split())[:255] if name else None,
                kind=part.get_content_type(),
            )
        )

    def collect(part: Message) -> None:
        # Attachment containers must prune their whole subtree, including .eml
        # bodies whose descendants have no disposition or filename themselves.
        if (
            part.get_content_disposition() == "attachment"
            or part.get_filename() is not None
            or part.get_content_maintype() == "message"
        ):
            attachment(part)
            return
        if part.is_multipart():
            children = part.get_payload()
            if isinstance(children, list):
                for child in cast("list[object]", children):
                    if isinstance(child, Message):
                        collect(cast("Message", child))
            return
        if part.get_content_type() in ("text/plain", "text/html"):
            payload = part.get_payload(decode=True)
            if isinstance(payload, bytes):
                try:
                    text = payload.decode(part.get_content_charset() or "utf-8", errors="replace")
                except LookupError:  # a charset Python does not know: read it as UTF-8
                    text = payload.decode("utf-8", errors="replace")
                parts.append(text)
        else:
            attachment(part)

    collect(message)
    recipients = frozenset(
        address.casefold()
        for _, address in getaddresses(
            [
                str(value)
                for header in ("To", "Cc", "Delivered-To", "X-Original-To")
                for value in message.get_all(header, [])
            ]
        )
    )
    sender_name, sender_address = parseaddr(str(message.get("From", "")))
    return EmailEvidence(
        text=headers + "\n\n" + "\n\n".join(parts),
        recipients=recipients,
        visible_body=_visible_body(message),
        attachments=tuple(attachments),
        sender_name=" ".join(sender_name.split()),
        sender_address=sender_address.casefold(),
        subject=" ".join(str(message.get("Subject", "")).split()),
    )


def has_registration_request(content: str) -> bool:
    """Require a direct lead-registration request at the start of a user's message."""
    return (
        re.match(
            r"\s*(?:<@!?\d+>\s*)?(?:(?:please|can you|could you|would you)\s+)?"
            r"register this lead\b",
            content,
            flags=re.IGNORECASE,
        )
        is not None
    )

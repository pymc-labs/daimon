"""Decode immutable email evidence without trusting model-supplied message text."""

import base64
import re
from dataclasses import dataclass
from email import policy
from email.message import Message
from email.parser import BytesParser
from email.utils import collapse_rfc2231_value, getaddresses, parseaddr
from typing import Any, cast

#: Senders of the mail provider's own notices about the mailbox's account: security alerts,
#: recovery and sign-in changes. A person must see such mail, whatever the model decides.
_PROVIDER_ACCOUNT_DOMAINS = frozenset({"accounts.google.com"})
_PROVIDER_ACCOUNT_SENDERS = frozenset(
    {"google-workspace-alerts-noreply@google.com", "workspace-noreply@google.com"}
)


# A declared type and file suffix agree only within one row. The same suffixes
# admit generic octet-stream and missing types; all other unknown types count.
_IGNORED_PART_TYPES: dict[str, tuple[str, ...]] = {
    "image/png": (".png",),
    "image/jpeg": (".jpg", ".jpeg"),
    "image/gif": (".gif",),
    "image/webp": (".webp",),
    "image/svg+xml": (".svg",),
    "image/bmp": (".bmp",),
    "image/tiff": (".tif", ".tiff"),
    "image/heic": (".heic",),
    "image/avif": (".avif",),
    "image/x-icon": (".ico",),
    "text/calendar": (".ics", ".ical"),
    "text/x-vcalendar": (".vcs",),
    "application/ics": (".ics",),
    "application/pgp-signature": (".asc", ".sig"),
    "application/pkcs7-signature": (".p7s",),
    "application/x-pkcs7-signature": (".p7s",),
    "application/pgp-keys": (".asc", ".pem", ".key"),
    "text/vcard": (".vcf", ".vcard"),
    "text/x-vcard": (".vcf", ".vcard"),
    "text/directory": (".vcf", ".vcard"),
}


@dataclass(frozen=True)
class EmailAttachment:
    name: str | None
    kind: str


def _pruned_from_text(part: Message) -> bool:
    """The decoder and hold rule share this boundary; pruned content is never read."""
    return (
        part.get_content_disposition() == "attachment"
        or part.get_filename() is not None
        or part.get_content_maintype() == "message"
        # A declared multipart body with a missing boundary is not walkable and
        # reaches this branch as a non-multipart, non-text part.
        or (not part.is_multipart() and part.get_content_type() not in {"text/plain", "text/html"})
    )


def _ignored_report(part: Message) -> bool:
    return part.get_content_type() == "multipart/report" and str(
        part.get_param("report-type") or ""
    ).casefold() in {"delivery-status", "disposition-notification"}


def _part_counts_for_hold(part: Message, *, pruned: bool, child_counts: bool = False) -> bool:
    """Decide from the complete MIME facts, before shortening names for display."""
    declared = part.get_all("Content-Type", [])
    if len(declared) > 1:
        return True  # conflicting declarations cannot establish an ignored type
    if not pruned:
        return child_counts and not _ignored_report(part)

    kind = str(declared[0]).partition(";")[0].strip().casefold() if declared else ""
    names = tuple(
        collapse_rfc2231_value(value).casefold()
        for header, parameter in (
            ("content-disposition", "filename"),
            ("content-type", "name"),
        )
        for header_value in part.get_all(header, [])
        for key, value in _single_header_params(header, str(header_value))
        if key.casefold() == parameter and value
    )
    if kind in {"", "application/octet-stream"}:
        return not names or any(
            not any(
                name.endswith(suffix)
                for suffixes in _IGNORED_PART_TYPES.values()
                for suffix in suffixes
            )
            for name in names
        )
    suffixes = _IGNORED_PART_TYPES.get(kind)
    return suffixes is None or any(not name.endswith(suffixes) for name in names)


def _single_header_params(header: str, value: str) -> list[tuple[str, Any]]:
    single = Message()
    single[header] = value
    return single.get_params(header=header) or []


@dataclass(frozen=True)
class EmailEvidence:
    text: str
    recipients: frozenset[str]
    attachments: tuple[EmailAttachment, ...] = ()
    has_unread_part_to_hold: bool = False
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

    doubtful = False

    def attachment(part: Message) -> bool:
        counts = _part_counts_for_hold(part, pruned=True)
        name = part.get_filename() or part.get_param("name")
        item = EmailAttachment(
            name=" ".join(str(name).split())[:255] if name else None,
            kind=part.get_content_type() if part.get("Content-Type") is not None else "",
        )
        attachments.append(item)
        return counts

    def collect(part: Message) -> tuple[bool, bool]:
        nonlocal doubtful
        if part.defects:
            doubtful = True
        # Attachment containers prune their whole subtree, including forwarded
        # bodies whose descendants have no disposition or filename themselves.
        if _pruned_from_text(part):
            return False, attachment(part)
        if part.is_multipart():
            # Message.is_multipart() means its payload is a list. Visit each child
            # once, even when its report or alternative context excludes a hold.
            children = cast("list[object]", part.get_payload())
            results: list[tuple[Message[Any, Any], bool, bool]] = []
            for child in children:
                if isinstance(child, Message):
                    message_child = cast("Message[Any, Any]", child)
                    read, counts = collect(message_child)
                    results.append((message_child, read, counts))
                else:
                    doubtful = True
            read_any = any(read for _, read, _ in results)
            if part.get_content_type() == "multipart/alternative" and read_any:
                child_counts = any(
                    counts
                    and not (
                        child.get_content_maintype() == "text"
                        and child.get_filename() is None
                        and child.get_content_disposition() != "attachment"
                    )
                    for child, _, counts in results
                )
            else:
                child_counts = any(counts for _, _, counts in results)
            return read_any, _part_counts_for_hold(part, pruned=False, child_counts=child_counts)
        payload = part.get_payload(decode=True)
        if part.defects:
            doubtful = True  # decoding can reveal corrupt transfer encoding
        if not isinstance(payload, bytes):
            return False, attachment(part)
        try:
            text = payload.decode(part.get_content_charset() or "utf-8", errors="replace")
        except LookupError:  # a charset Python does not know: read it as UTF-8
            text = payload.decode("utf-8", errors="replace")
        parts.append(text)
        return bool(text.strip()), False

    _, countable = collect(message)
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
        attachments=tuple(attachments),
        has_unread_part_to_hold=countable or doubtful,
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

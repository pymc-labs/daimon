"""Decode immutable email evidence without trusting model-supplied message text."""

import base64
import re
from dataclasses import dataclass
from email import policy
from email.message import Message
from email.parser import BytesParser
from email.utils import getaddresses, parseaddr
from typing import cast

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
    def counts_for_hold(self) -> bool:
        """Ignore only a listed type with a matching file name, if named."""
        kind = self.kind.casefold()
        name = (self.name or "").casefold()
        ignored: str | None = None
        if kind.startswith("image/"):
            ignored = "image"
        elif kind in {"text/calendar", "text/x-vcalendar", "application/ics"}:
            ignored = "calendar"
        elif kind in {
            "application/pgp-signature",
            "application/pkcs7-signature",
            "application/x-pkcs7-signature",
            "application/pgp-keys",
        }:
            ignored = "signature_or_key"
        elif kind in {"text/vcard", "text/x-vcard", "text/directory"}:
            ignored = "contact"
        if ignored is None:
            return True
        if not name:
            return False
        suffixes = {
            "image": (
                ".png",
                ".jpg",
                ".jpeg",
                ".gif",
                ".webp",
                ".svg",
                ".bmp",
                ".heic",
                ".avif",
                ".ico",
            ),
            "calendar": (".ics", ".ical"),
            "signature_or_key": (".asc", ".sig", ".p7s", ".pem", ".key"),
            "contact": (".vcf", ".vcard"),
        }
        return not name.endswith(suffixes[ignored])


def _pruned_from_text(part: Message) -> bool:
    """The decoder and hold rule share this boundary; pruned content is never read."""
    return (
        part.get_content_disposition() == "attachment"
        or part.get_filename() is not None
        or part.get_content_maintype() == "message"
        or (not part.is_multipart() and part.get_content_type() not in {"text/plain", "text/html"})
    )


@dataclass(frozen=True)
class EmailEvidence:
    text: str
    recipients: frozenset[str]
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
        if _pruned_from_text(part):
            attachment(part)
            return
        if part.is_multipart():
            children = part.get_payload()
            if isinstance(children, list):
                for child in cast("list[object]", children):
                    if isinstance(child, Message):
                        collect(cast("Message", child))
                    else:
                        attachment(part)  # a broken child cannot be decoded
            else:
                attachment(part)  # a declared multipart body that cannot be walked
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
                attachment(part)  # an unreadable text payload is not an archive candidate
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

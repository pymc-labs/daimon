# Frozen from main 266ea6b29c832820a0a0a5d2c6243f5c7a900268 for decoder parity.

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
class EmailEvidence:
    text: str
    recipients: frozenset[str]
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

    def collect(part: Message) -> None:
        # Attachment containers must prune their whole subtree, including .eml
        # bodies whose descendants have no disposition or filename themselves.
        if (
            part.get_content_disposition() == "attachment"
            or part.get_filename() is not None
            or part.get_content_maintype() == "message"
        ):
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

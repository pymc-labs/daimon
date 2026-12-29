"""Decode immutable email evidence without trusting model-supplied message text."""

import base64
import re
from dataclasses import dataclass
from email import policy
from email.message import Message
from email.parser import BytesParser
from email.utils import getaddresses, parseaddr
from typing import Any, cast

#: Senders of the mail provider's own notices about the mailbox's account: security alerts,
#: recovery and sign-in changes. A person must see such mail, whatever the model decides.
_PROVIDER_ACCOUNT_DOMAINS = frozenset({"accounts.google.com"})
_PROVIDER_ACCOUNT_SENDERS = frozenset(
    {"google-workspace-alerts-noreply@google.com", "workspace-noreply@google.com"}
)


# A declared type and file suffix agree only within one row. The same suffixes
# admit generic octet-stream; a missing type cannot establish a pair.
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

# Only this small ASCII grammar can support an exemption. RFC comments, encoded
# words, parameter continuations and folded values require interpretation by a
# second parser, so they leave the part in doubt instead.
_MIME_TOKEN = r"[!#$%&'+.^_`|~0-9A-Za-z-]+"
_MIME_PARAMETER_NAME = r"[!#$%&'+.^_`|~0-9A-Za-z-]+"
_MIME_VALUE = rf'(?:{_MIME_TOKEN}|"[\x20-\x21\x23-\x5b\x5d-\x7e]*")'
_MIME_PARAMETER = re.compile(rf"; ?(?P<name>{_MIME_PARAMETER_NAME})=(?P<value>{_MIME_VALUE})")
_PLAIN_CONTENT_TYPE = re.compile(
    rf"(?P<base>{_MIME_TOKEN}/{_MIME_TOKEN})(?P<params>(?:{_MIME_PARAMETER.pattern})*)"
)
_PLAIN_DISPOSITION = re.compile(
    rf"(?P<base>{_MIME_TOKEN})(?P<params>(?:{_MIME_PARAMETER.pattern})*)"
)


def _plain_mime_header(value: str, *, content_type: bool) -> tuple[str, dict[str, str]] | None:
    """Return the complete plain header facts, or no exemption for its syntax."""
    pattern = _PLAIN_CONTENT_TYPE if content_type else _PLAIN_DISPOSITION
    match = pattern.fullmatch(value)
    if match is None or "=?" in value:
        return None
    params: dict[str, str] = {}
    for parameter in _MIME_PARAMETER.finditer(match.group("params")):
        key = parameter.group("name").casefold()
        if key in params:
            return None
        raw = parameter.group("value")
        params[key] = raw[1:-1] if raw.startswith('"') else raw
    return match.group("base").casefold(), params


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


@dataclass(frozen=True)
class _PartHoldFacts:
    content_types: tuple[str, ...]
    content_dispositions: tuple[str, ...]
    names: tuple[str, ...]
    declared_type: str
    disposition: str
    report_type: str
    effective_type: str
    effective_disposition: str
    doubtful: bool


def _part_hold_facts(part: Message) -> _PartHoldFacts:
    """Read every arrived MIME header once for the hold and display metadata."""
    raw_headers = tuple((name.casefold(), value) for name, value in part.raw_items())
    content_types = tuple(value for name, value in raw_headers if name == "content-type")
    content_dispositions = tuple(
        value for name, value in raw_headers if name == "content-disposition"
    )
    doubtful = bool(part.defects) or len(content_types) > 1 or len(content_dispositions) > 1
    parsed_headers = {
        header: tuple(part.get_all(header, []))
        for header in ("content-type", "content-disposition")
    }
    for values in parsed_headers.values():
        doubtful |= any(bool(getattr(value, "defects", ())) for value in values)

    type_fact = _plain_mime_header(content_types[0], content_type=True) if content_types else None
    disposition_fact = (
        _plain_mime_header(content_dispositions[0], content_type=False)
        if content_dispositions
        else None
    )
    doubtful |= bool(content_types) and type_fact is None
    doubtful |= bool(content_dispositions) and disposition_fact is None
    declared_type, type_params = type_fact if type_fact else ("", {})
    disposition, disposition_params = disposition_fact if disposition_fact else ("", {})
    names = tuple(
        value
        for params in (disposition_params, type_params)
        for key, value in params.items()
        if key in {"name", "filename"}
    )
    report_type = type_params.get("report-type", "").casefold()
    effective_type = part.get_content_type().casefold()
    effective_disposition = (part.get_content_disposition() or "").casefold()
    if type_fact and parsed_headers["content-type"]:
        parsed_type = parsed_headers["content-type"][0]
        doubtful |= (
            declared_type != effective_type
            or declared_type != str(getattr(parsed_type, "content_type", "") or "").casefold()
        )
        doubtful |= type_params != dict(getattr(parsed_type, "params", {}))
        library_report_type = str(part.get_param("report-type", header="content-type") or "")
        doubtful |= report_type != library_report_type.casefold()
    if disposition_fact and parsed_headers["content-disposition"]:
        parsed_disposition = parsed_headers["content-disposition"][0]
        doubtful |= (
            disposition != effective_disposition
            or disposition
            != str(getattr(parsed_disposition, "content_disposition", "") or "").casefold()
        )
        doubtful |= disposition_params != dict(getattr(parsed_disposition, "params", {}))
    expected_filename = disposition_params.get("filename") or type_params.get("name")
    doubtful |= expected_filename != part.get_filename()

    return _PartHoldFacts(
        content_types=content_types,
        content_dispositions=content_dispositions,
        names=names,
        declared_type=declared_type,
        disposition=disposition,
        report_type=report_type,
        effective_type=effective_type,
        effective_disposition=effective_disposition,
        doubtful=doubtful,
    )


def _part_counts_for_hold(
    facts: _PartHoldFacts, *, pruned: bool, child_counts: bool = False
) -> bool:
    """Decide from the complete MIME facts, before shortening names for display."""
    if facts.doubtful:
        return True
    if not pruned:
        ignored_report = facts.declared_type == "multipart/report" and facts.report_type in {
            "delivery-status",
            "disposition-notification",
        }
        return child_counts and not ignored_report

    kind = facts.declared_type
    names = tuple(name.casefold() for name in facts.names)
    if kind == "application/octet-stream":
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

    def attachment(facts: _PartHoldFacts) -> bool:
        counts = _part_counts_for_hold(facts, pruned=True)
        name = facts.names[0] if facts.names else None
        item = EmailAttachment(
            name=" ".join(str(name).split())[:255] if name else None,
            kind=facts.effective_type,
        )
        attachments.append(item)
        return counts

    def collect(part: Message) -> tuple[bool, bool, _PartHoldFacts]:
        nonlocal doubtful
        # Attachment containers prune their whole subtree, including forwarded
        # bodies whose descendants have no disposition or filename themselves.
        if _pruned_from_text(part):
            facts = _part_hold_facts(part)
            doubtful |= facts.doubtful
            return False, attachment(facts), facts
        if part.is_multipart():
            facts = _part_hold_facts(part)
            doubtful |= facts.doubtful
            # Message.is_multipart() means its payload is a list. Visit each child
            # once, even when its report or alternative context excludes a hold.
            children = cast("list[object]", part.get_payload())
            results: list[tuple[_PartHoldFacts, bool, bool]] = []
            for child in children:
                if isinstance(child, Message):
                    message_child = cast("Message[Any, Any]", child)
                    read, counts, child_facts = collect(message_child)
                    results.append((child_facts, read, counts))
                else:
                    doubtful = True
            read_any = any(read for _, read, _ in results)
            if facts.declared_type == "multipart/alternative" and read_any:
                child_counts = any(
                    counts
                    and not (
                        not child_facts.doubtful
                        and child_facts.declared_type.startswith("text/")
                        and not child_facts.names
                        and child_facts.disposition in {"", "inline"}
                    )
                    for child_facts, _, counts in results
                )
            else:
                child_counts = any(counts for _, _, counts in results)
            return (
                read_any,
                _part_counts_for_hold(facts, pruned=False, child_counts=child_counts),
                facts,
            )
        payload = part.get_payload(decode=True)
        facts = _part_hold_facts(part)  # decoding can reveal corrupt transfer encoding
        doubtful |= facts.doubtful
        if not isinstance(payload, bytes):
            return False, attachment(facts), facts
        try:
            text = payload.decode(part.get_content_charset() or "utf-8", errors="replace")
        except LookupError:  # a charset Python does not know: read it as UTF-8
            text = payload.decode("utf-8", errors="replace")
        parts.append(text)
        return bool(text.strip()), facts.doubtful, facts

    _, countable, _ = collect(message)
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

"""Pruned mail parts are visible as metadata and govern the existing hold."""

import base64
import importlib.util
import sys
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from daimon.core.lead_intake import IntakeConfig, LeadSource, LeadSourceKind
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_source import decode_email


def _mail(shape: str) -> str:
    if shape == "unwalkable":
        raw = (
            b"From: Person <person@example.test>\nTo: sales@example.test\n"
            b"Subject: A mail\nMIME-Version: 1.0\n"
            b"Content-Type: multipart/mixed; boundary=missing\n\n"
            b"This MIME body has no declared boundary."
        )
        return base64.urlsafe_b64encode(raw).decode()
    mail = EmailMessage()
    mail["From"] = "Person <person@example.test>"
    mail["To"] = "sales@example.test"
    mail["Subject"] = "A mail"
    mail.set_content(
        "A detailed ordinary message. " * 20 if shape == "long_pdf" else "See attached"
    )
    if shape == "html_pdf":
        mail.add_alternative("<p>A long HTML message.</p>", subtype="html")
    if shape == "forwarded_pdf":
        forwarded = EmailMessage()
        forwarded["From"] = "Other <other@example.test>"
        forwarded.set_content("Please review")
        forwarded.add_attachment(
            b"%PDF-1.4", maintype="application", subtype="pdf", filename="terms.pdf"
        )
        mail.add_attachment(forwarded)
    elif shape == "forwarded_only":
        forwarded = EmailMessage()
        forwarded["From"] = "Other <other@example.test>"
        forwarded.set_content("A forwarded message")
        mail.add_attachment(forwarded)
    elif shape not in {"plain", "unwalkable"}:
        kind, name = {
            "long_pdf": ("application/pdf", "terms.pdf"),
            "html_pdf": ("application/pdf", "terms.pdf"),
            "typed_rtf": ("application/rtf", "terms.rtf"),
            "untyped_rtf": ("application/octet-stream", "terms.rtf"),
            "unknown": ("application/x-unknown", "data.bin"),
            "image": ("image/png", "photo.png"),
            "calendar": ("text/calendar", "invite.ics"),
            "signature": ("application/pgp-signature", "signature.asc"),
            "key": ("application/pgp-keys", "key.asc"),
            "contact": ("text/vcard", "person.vcf"),
            "type_disagrees": ("image/png", "terms.pdf"),
            "name_disagrees": ("application/pdf", "photo.png"),
        }[shape]
        maintype, subtype = kind.split("/", 1)
        mail.add_attachment(b"unread payload", maintype=maintype, subtype=subtype, filename=name)
    return base64.urlsafe_b64encode(mail.as_bytes()).decode()


def _main_text(raw: str) -> str:
    path = Path(__file__).parent / "fixtures/lead_intake/main_lead_source.py"
    spec = importlib.util.spec_from_file_location("main_lead_source", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module.decode_email(raw).text


@pytest.mark.parametrize(
    ("shape", "counts"),
    [
        ("plain", False),
        ("long_pdf", True),
        ("html_pdf", True),
        ("forwarded_pdf", True),
        ("forwarded_only", True),
        ("typed_rtf", True),
        ("untyped_rtf", True),
        ("unknown", True),
        ("image", False),
        ("calendar", False),
        ("signature", False),
        ("key", False),
        ("contact", False),
        ("type_disagrees", True),
        ("name_disagrees", True),
        ("unwalkable", True),
    ],
)
def test_pruned_part_rule_preserves_original_text(shape: str, counts: bool) -> None:
    raw = _mail(shape)
    decoded = decode_email(raw)
    assert decoded.text == _main_text(raw)
    assert any(part.counts_for_hold for part in decoded.attachments) is counts
    assert "unread payload" not in decoded.text
    if shape == "forwarded_pdf":
        assert [(part.name, part.kind) for part in decoded.attachments] == [
            (None, "message/rfc822")
        ], "the forwarded message itself is unread"
    if shape == "unwalkable":
        assert decoded.attachments, "an unwalkable MIME part stays visible to the hold rule"


@pytest.mark.parametrize("shape", ["long_pdf", "forwarded_pdf", "unwalkable"])
async def test_mail_port_passes_only_pruned_part_metadata(shape: str) -> None:
    raw = _mail(shape)
    config = IntakeConfig(
        agent_id=uuid4(),
        mode="active",
        guild_id="1",
        channel_id="2",
        gmail_mailbox="owner@example.test",
        source_connection_id="gmail-1",
        crm_connection_id="crm-1",
        portal_id="3",
        recipients=("sales@example.test",),
        reconciliation_start=datetime.now(UTC) - timedelta(days=1),
    )

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("profile"):
            return httpx.Response(200, json={"emailAddress": config.gmail_mailbox})
        return httpx.Response(
            200,
            json={
                "id": shape,
                "raw": raw,
                "internalDate": str(int(datetime.now(UTC).timestamp() * 1000)),
                "labelIds": ["INBOX", "UNREAD"],
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        ports = HttpIntakePorts(
            client, gmail_token="synthetic", hubspot_token="synthetic", discord_token="synthetic"
        )
        verified = await ports.source(
            config,
            LeadSource(kind=LeadSourceKind.GMAIL, mailbox=config.gmail_mailbox, message_id=shape),
            "8",
        )
    assert verified.text == _main_text(raw)
    assert [(part.name, part.kind) for part in verified.attachments] == [
        (part.name, part.kind) for part in decode_email(raw).attachments
    ]
    assert not hasattr(verified, "visible_body")
    assert "visible_body" not in verified.model_dump()

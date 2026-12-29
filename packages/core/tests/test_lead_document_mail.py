"""Document metadata and body length leave ordinary mail decisions intact."""

import base64
import importlib.util
import sys
from datetime import UTC, datetime, timedelta
from email.message import EmailMessage
from pathlib import Path
from typing import cast
from uuid import uuid4

import httpx
import pytest
from daimon.core.lead_intake import IntakeConfig, LeadSource, LeadSourceKind
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_source import decode_email


def _mail(shape: str) -> str:
    mail = EmailMessage()
    mail["From"] = "Person <person@example.test>"
    mail["To"] = "sales@example.test"
    mail["Subject"] = "A mail"
    long = "Long visible message " * 20
    if shape in {"html", "html_inline", "html_only_nested"}:
        mail.set_content(f"<p>{long}</p>", subtype="html")
    else:
        mail.set_content("" if shape in {"blank_plain", "blank_inline"} else "See attached")
    if shape in {"both", "blank_plain", "blank_inline", "html_inline", "html_only_nested"}:
        mail.add_alternative(f"<p>{long}</p>", subtype="html")
    if shape in {"blank_inline", "html_inline"}:
        cast("list[EmailMessage]", mail.get_payload())[-1].add_related(
            b"image", maintype="image", subtype="png", cid="inline"
        )
    if shape == "html_only_nested":
        cast("list[EmailMessage]", mail.get_payload())[0].set_type("application/octet-stream")
    if shape == "forwarded":
        forwarded = EmailMessage()
        forwarded["From"] = "Other <other@example.test>"
        forwarded.set_content(long)
        mail.add_attachment(forwarded)
    mail.add_attachment(b"%PDF-1.4", maintype="application", subtype="pdf", filename="terms.pdf")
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
    ("shape", "short"),
    [
        ("plain", True),
        ("html", False),
        ("both", True),
        ("blank_plain", False),
        ("blank_inline", False),
        ("html_inline", False),
        ("html_only_nested", False),
        ("forwarded", True),
    ],
)
def test_document_body_measure_and_original_text(shape: str, short: bool) -> None:
    raw = _mail(shape)
    decoded = decode_email(raw)
    assert decoded.text == _main_text(raw)
    assert (decoded.visible_body is None or len(decoded.visible_body.strip()) <= 100) is short
    assert ("terms.pdf", "application/pdf") in [
        (attachment.name, attachment.kind) for attachment in decoded.attachments
    ]
    assert all("%PDF" not in field for field in (decoded.text, decoded.visible_body or ""))


@pytest.mark.parametrize("shape", ["plain", "blank_inline", "html_inline"])
async def test_mail_port_passes_document_metadata_without_body_measure_in_result(
    shape: str,
) -> None:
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
    assert verified.visible_body == decode_email(raw).visible_body
    assert "visible_body" not in verified.model_dump()
    assert [(item.name, item.kind) for item in verified.attachments if item.is_document] == [
        ("terms.pdf", "application/pdf")
    ]

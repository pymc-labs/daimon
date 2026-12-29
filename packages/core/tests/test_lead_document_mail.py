"""Pruned mail parts are visible as metadata and govern the existing hold."""

import ast
import base64
import importlib.util
import sys
from datetime import UTC, datetime, timedelta
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from daimon.core.lead_intake import IntakeConfig, LeadSource, LeadSourceKind
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_source import (
    _part_counts_for_hold,
    _part_hold_facts,
    _plain_mime_header,
    _pruned_from_text,
    decode_email,
)
from hypothesis import given, settings
from hypothesis import strategies as st


def _mail(shape: str) -> str:
    if shape.startswith("report_"):
        named = shape.startswith("report_named_")
        report_type = shape.removeprefix("report_named_" if named else "report_").replace("_", "-")
        raw = (
            "From: Person <person@example.test>\nTo: sales@example.test\n"
            "MIME-Version: 1.0\n"
            f"Content-Type: multipart/report; report-type={report_type}; boundary=x\n"
            + ('Content-Disposition: attachment; filename="bounce.eml"\n' if named else "")
            + "\n"
            "--x\nContent-Type: text/plain\n\nDelivery details\n"
            "--x\nContent-Type: message/delivery-status\n\nFinal-Recipient: rfc822; user@example.test\n\n"
            "--x\nContent-Type: message/rfc822\n\nFrom: Other <other@example.test>\n"
            "Content-Type: text/plain\n\nReturned message\n--x--\n"
        ).encode()
        return base64.urlsafe_b64encode(raw).decode()
    if shape.startswith("alternative_"):
        other = {
            "alternative_amp": "Content-Type: text/x-amp-html",
            "alternative_named_amp": 'Content-Type: text/x-amp-html; name="copy.amp"',
            "alternative_pdf": "Content-Type: application/pdf",
            "alternative_calendar": "Content-Type: text/calendar",
            "alternative_only_amp": "Content-Type: text/x-amp-html",
        }[shape]
        plain = (
            ""
            if shape == "alternative_only_amp"
            else "--x\nContent-Type: text/plain\n\nReadable copy\n"
        )
        raw = (
            "From: Person <person@example.test>\nTo: sales@example.test\n"
            "MIME-Version: 1.0\nContent-Type: multipart/alternative; boundary=x\n\n"
            f"{plain}--x\n{other}\n\nOther copy\n--x--\n"
        ).encode()
        return base64.urlsafe_b64encode(raw).decode()
    if shape in {
        "inline_pdf",
        "inline_image",
        "missing_image",
        "generic_image",
        "unnamed_generic",
        "truncated",
        "corrupt",
    }:
        part = {
            "inline_pdf": "Content-Type: application/pdf\nContent-Disposition: inline\n\nPDF",
            "inline_image": "Content-Type: image/png\nContent-Disposition: inline\n\nPNG",
            "missing_image": 'Content-Disposition: attachment; filename="photo.png"\n\nPNG',
            "generic_image": 'Content-Type: application/octet-stream\nContent-Disposition: attachment; filename="photo.png"\n\nPNG',
            "unnamed_generic": "Content-Type: application/octet-stream\nContent-Disposition: inline\n\nunknown",
            "truncated": "Content-Type: text/plain\n\nReadable text without a closing boundary",
            "corrupt": "Content-Type: text/plain\nContent-Transfer-Encoding: base64\n\n%%%bad%%%",
        }[shape]
        raw = (
            "From: Person <person@example.test>\nTo: sales@example.test\nMIME-Version: 1.0\n"
            + ("Content-Type: multipart/mixed; boundary=x\n\n--x\n" if shape == "truncated" else "")
            + part
            + ("" if shape == "truncated" else "\n")
        ).encode()
        return base64.urlsafe_b64encode(raw).decode()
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
            "vcalendar": ("text/x-vcalendar", "invite.vcs"),
            "tiff": ("image/tiff", "scan.tiff"),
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
        ("vcalendar", False),
        ("tiff", False),
        ("signature", False),
        ("key", False),
        ("contact", False),
        ("type_disagrees", True),
        ("name_disagrees", True),
        ("unwalkable", True),
        ("report_delivery_status", False),
        ("report_named_delivery_status", True),
        ("report_disposition_notification", False),
        ("report_feedback_report", True),
        ("alternative_amp", False),
        ("alternative_named_amp", True),
        ("alternative_pdf", True),
        ("alternative_calendar", False),
        ("alternative_only_amp", True),
        ("inline_pdf", True),
        ("inline_image", False),
        ("missing_image", True),
        ("generic_image", False),
        ("unnamed_generic", True),
        ("truncated", False),
        ("corrupt", False),
    ],
)
def test_pruned_part_rule_preserves_original_text(shape: str, counts: bool) -> None:
    raw = _mail(shape)
    decoded = decode_email(raw)
    assert decoded.text == _main_text(raw)
    assert decoded.has_unread_part_to_hold is counts
    assert "unread payload" not in decoded.text
    if shape == "forwarded_pdf":
        assert [(part.name, part.kind) for part in decoded.attachments] == [
            (None, "message/rfc822")
        ], "the forwarded message itself is unread"
    if shape == "unwalkable":
        assert decoded.attachments, "an unwalkable MIME part stays visible to the hold rule"
    if shape == "truncated":
        assert decoded.attachments == ()
        assert "Readable text without a closing boundary" in decoded.text
    if shape == "corrupt":
        assert decoded.attachments == ()
        assert "%%%bad%%%" not in decoded.text


@pytest.mark.parametrize(
    ("part_headers", "counts", "attachment_count"),
    [
        pytest.param(
            "Content-Type: multipart/report; report-type=delivery-status; boundary=report\n"
            'Content-Disposition: attachment; filename="bounce.eml"',
            True,
            1,
            id="attached_delivery_report",
        ),
        pytest.param(
            "Content-Type: multipart/report; report-type=disposition-notification; "
            'boundary=report; name="contract.pdf"',
            True,
            1,
            id="named_read_receipt",
        ),
        pytest.param(
            "Content-Type: application/octet-stream\nContent-Disposition: attachment; "
            f'filename="{"a" * 251}.png.pdf"',
            True,
            1,
            id="long_document_name",
        ),
        pytest.param(
            "Content-Type: application/octet-stream\nContent-Disposition: attachment; "
            f'filename="{"a" * 252}.png"',
            False,
            1,
            id="long_image_name",
        ),
        pytest.param(
            'Content-Type: application/octet-stream; name="contract.pdf"\n'
            'Content-Disposition: attachment; filename="photo.png"',
            True,
            1,
            id="two_conflicting_names",
        ),
        pytest.param(
            "Content-Type: application/octet-stream\n"
            'Content-Disposition: attachment; filename="photo.png"\n'
            'Content-Disposition: attachment; filename="contract.pdf"',
            True,
            1,
            id="repeated_name_headers",
        ),
        pytest.param(
            "Content-Type: image/png\nContent-Type: application/pdf\n"
            'Content-Disposition: attachment; filename="photo.png"',
            True,
            1,
            id="conflicting_declared_types",
        ),
        pytest.param(
            "Content-Type: multipart/report; report-type=delivery-status; boundary=report\n"
            "Content-Type: application/pdf",
            False,
            0,
            id="walked_report_with_conflicting_types",
        ),
    ],
)
def test_hold_uses_complete_arrived_part_facts(
    part_headers: str, counts: bool, attachment_count: int
) -> None:
    raw = (
        "From: Person <person@example.test>\nTo: sales@example.test\n"
        "MIME-Version: 1.0\nContent-Type: multipart/mixed; boundary=outer\n\n"
        "--outer\nContent-Type: text/plain\n\nReadable message\n"
        f"--outer\n{part_headers}\n\n"
        "--report\nContent-Type: text/plain\n\nReturned message\n--report--\n"
        "--outer--\n"
    )
    encoded = base64.urlsafe_b64encode(raw.encode()).decode()
    decoded = decode_email(encoded)
    assert decoded.text == _main_text(encoded)
    assert decoded.has_unread_part_to_hold is counts
    assert len(decoded.attachments) == attachment_count
    if decoded.attachments:
        assert len(decoded.attachments[0].name or "") <= 255


@pytest.mark.parametrize(
    ("part_headers", "alternative", "report"),
    [
        pytest.param(
            "Content-Type: application/octet-stream\n"
            'Content-Disposition: attachment; filename="photo.png"; '
            "filename*=UTF-8''contract.pdf",
            False,
            False,
            id="plain_and_extended_filename_disagree",
        ),
        pytest.param(
            "Content-Type: application/octet-stream\n"
            'Content-Disposition: attachment; filename="photo.png"; filename="contract.pdf"',
            False,
            False,
            id="repeated_filename_parameter",
        ),
        pytest.param(
            "Content-Type: multipart/report; report-type=delivery-status; "
            "report-type=feedback-report; boundary=report",
            False,
            True,
            id="repeated_report_type_parameter",
        ),
        pytest.param(
            "Content-Type: text/x-amp-html\nContent-Type: application/pdf",
            True,
            False,
            id="alternative_child_two_content_types",
        ),
        pytest.param(
            "Content-Type: text/x-amp-html\nContent-Disposition: inline\n"
            'Content-Disposition: attachment; filename="contract.pdf"',
            True,
            False,
            id="alternative_child_two_dispositions",
        ),
        pytest.param(
            'Content-Type: image/png\nContent-Disposition: attachment; filename="photo.png"; foo',
            False,
            False,
            id="header_defect_without_part_defect",
        ),
    ],
)
def test_doubtful_part_headers_always_hold(
    part_headers: str, alternative: bool, report: bool
) -> None:
    report_body = (
        "--report\nContent-Type: text/plain\n\nDelivery details\n"
        "--report\nContent-Type: message/rfc822\n\n"
        "From: Other <other@example.test>\n\nReturned message\n--report--\n"
    )
    raw_bytes = (
        "From: Person <person@example.test>\nTo: sales@example.test\n"
        "MIME-Version: 1.0\n"
        f"Content-Type: multipart/{'alternative' if alternative else 'mixed'}; boundary=outer\n\n"
        "--outer\nContent-Type: text/plain\n\nReadable copy\n"
        f"--outer\n{part_headers}\n\n"
        f"{report_body if report else 'Unread copy'}\n--outer--\n"
    ).encode()
    parsed = BytesParser(policy=policy.default).parsebytes(raw_bytes)
    child = parsed.get_payload()[1]
    facts = _part_hold_facts(child)
    assert facts.names == (), "nonplain or repeated headers supply no facts for an exemption"
    assert len(facts.content_types) == part_headers.count("Content-Type:")
    assert len(facts.content_dispositions) == part_headers.count("Content-Disposition:")
    assert facts.doubtful
    if "foo" in part_headers:
        assert child.defects == []
        assert any(header.defects for header in child.get_all("Content-Disposition", []))
    encoded = base64.urlsafe_b64encode(raw_bytes).decode()
    decoded = decode_email(encoded)
    assert decoded.text == _main_text(encoded)
    assert decoded.has_unread_part_to_hold


@pytest.mark.parametrize(
    ("container", "part_headers", "expected_kind"),
    [
        pytest.param(
            "digest",
            'Content-Disposition: inline; filename="photo.png"',
            "message/rfc822",
            id="named_digest_child_with_picture_suffix",
        ),
        pytest.param(
            "alternative",
            "Content-Type: text/x-amp-html\nContent-Disposition: attachment (c)",
            "text/x-amp-html",
            id="attachment_with_trailing_comment",
        ),
        pytest.param(
            "alternative",
            "Content-Type: text/x-amp-html\nContent-Disposition: (c) attachment",
            "text/x-amp-html",
            id="attachment_with_leading_comment",
        ),
        pytest.param(
            "alternative",
            "Content-Type: text/x-amp-html\nContent-Disposition: form-data",
            "text/x-amp-html",
            id="form_data_text_alternative",
        ),
        pytest.param(
            "digest",
            "",
            "message/rfc822",
            id="unnamed_digest_child_kind",
        ),
    ],
)
def test_effective_part_view_and_hold_agree(
    container: str, part_headers: str, expected_kind: str
) -> None:
    first = "" if container == "digest" else "--outer\nContent-Type: text/plain\n\nReadable copy\n"
    body = (
        "From: Other <other@example.test>\n\nUnread forwarded message"
        if container == "digest"
        else "Unread alternative"
    )
    raw = (
        "From: Person <person@example.test>\nTo: sales@example.test\n"
        f"MIME-Version: 1.0\nContent-Type: multipart/{container}; boundary=outer\n\n"
        f"{first}--outer\n{part_headers}\n\n{body}\n--outer--\n"
    )
    encoded = base64.urlsafe_b64encode(raw.encode()).decode()
    decoded = decode_email(encoded)
    assert decoded.text == _main_text(encoded)
    assert decoded.has_unread_part_to_hold
    assert len(decoded.attachments) == 1
    assert decoded.attachments[0].kind == expected_kind


@pytest.mark.parametrize(
    "headers",
    [
        'Content-Type: text/plain\nContent-Disposition: inline; (c) filename="contract.txt"',
        'Content-Type: text/plain; (c) name="contract.txt"',
        'Content-Type: image/png\nContent-Disposition: attachment; (c) filename="contract.pdf"',
        'Content-Type: application/octet-stream; name="photo.png"\n'
        'Content-Disposition: attachment; (c) filename="contract.pdf"',
        "Content-Type: image/png\nContent-Disposition: attachment; "
        'filename*0="photo.png"; (c) filename*1=".pdf"',
        'Content-Type: image/png; (c) name="contract.pdf"\n'
        'Content-Disposition: inline; filename="photo.png"',
        "Content-Type: text/html (c)",
    ],
)
def test_nonplain_headers_cannot_excuse_pruned_parts(headers: str) -> None:
    raw = (
        "From: Person <person@example.test>\nMIME-Version: 1.0\n"
        "Content-Type: multipart/alternative; boundary=x\n\n"
        "--x\nContent-Type: text/plain\n\nReadable copy\n"
        f"--x\n{headers}\n\nSECRET CONTRACT TERMS\n--x--\n"
    )
    encoded = base64.urlsafe_b64encode(raw.encode()).decode()
    decoded = decode_email(encoded)
    assert decoded.text == _main_text(encoded)
    assert "SECRET CONTRACT TERMS" not in decoded.text
    assert decoded.has_unread_part_to_hold


@settings(max_examples=160, deadline=None)
@given(
    kind=st.sampled_from(
        ["image/png", "text/calendar", "application/octet-stream", "application/pdf"]
    ),
    filename=st.sampled_from(["photo.png", "invite.ics", "contract.pdf", "SIGNATURE.ASC"]),
    report_param=st.sampled_from(
        [
            "",
            "; report-type=delivery-status",
            "; report-type=feedback-report",
            "; report-type=delivery-status; report-type=feedback-report",
            "; (c) report-type=delivery-status",
        ]
    ),
    type_name=st.sampled_from(
        [
            "",
            '; name="photo.png"',
            '; name="contract.pdf"',
            '; (c) name="contract.pdf"',
            '; name*0="photo"; name*1=".png"',
        ]
    ),
    change=st.sampled_from(
        [
            "plain",
            "plain_token",
            "case",
            "comment_before_type",
            "comment_in_type",
            "comment_after_type",
            "comment_before_disposition",
            "comment_after_disposition",
            "comment_before_parameter",
            "comment_in_parameter",
            "comment_after_parameter",
            "continuation",
            "encoded_word",
            "duplicate",
            "odd_space",
            "extended",
        ]
    ),
)
def test_generated_plain_mime_exemption_invariant(
    kind: str, filename: str, report_param: str, type_name: str, change: str
) -> None:
    content_type = kind + report_param + type_name
    disposition = f'attachment; filename="{filename}"'
    if change == "plain_token":
        disposition = f"attachment; filename={filename}"
    elif change == "case":
        content_type = kind.upper() + report_param + type_name
        disposition = f'ATTACHMENT; FILENAME="{filename}"'
    elif change == "comment_before_type":
        content_type = f"(c) {kind}"
    elif change == "comment_in_type":
        content_type = kind.replace("/", "/(c)")
    elif change == "comment_after_type":
        content_type = f"{kind} (c)"
    elif change == "comment_before_disposition":
        disposition = f'(c) attachment; filename="{filename}"'
    elif change == "comment_after_disposition":
        disposition = f'attachment (c); filename="{filename}"'
    elif change == "comment_before_parameter":
        disposition = f'attachment; (c) filename="{filename}"'
    elif change == "comment_in_parameter":
        disposition = f'attachment; file(c)name="{filename}"'
    elif change == "comment_after_parameter":
        disposition = f'attachment; filename="{filename}" (c)'
    elif change == "continuation":
        disposition = f'attachment; filename*0="{filename}"; filename*1=".pdf"'
    elif change == "encoded_word":
        disposition = 'attachment; filename="=?UTF-8?B?cGhvdG8ucG5n?="'
    elif change == "duplicate":
        disposition += '; filename="contract.pdf"'
    elif change == "odd_space":
        disposition = f'attachment ;  filename = "{filename}"'
    elif change == "extended":
        disposition = f"attachment; filename*=UTF-8''{filename}"
    raw = (
        "From: Person <person@example.test>\nMIME-Version: 1.0\n"
        "Content-Type: multipart/mixed; boundary=x\n\n"
        "--x\nContent-Type: text/plain\n\nReadable copy\n"
        f"--x\nContent-Type: {content_type}\nContent-Disposition: {disposition}\n\n"
        "UNREAD PART\n--x--\n"
    ).encode()
    mail = BytesParser(policy=policy.default).parsebytes(raw)
    child = mail.get_payload()[1]
    encoded = base64.urlsafe_b64encode(raw).decode()
    decoded = decode_email(encoded)
    assert decoded.text == _main_text(encoded)
    assert _pruned_from_text(child)
    assert "UNREAD PART" not in decoded.text
    if not decoded.has_unread_part_to_hold:
        type_fact = _plain_mime_header(content_type, content_type=True)
        disposition_fact = _plain_mime_header(disposition, content_type=False)
        assert type_fact is not None and disposition_fact is not None
        facts = _part_hold_facts(child)
        assert not facts.doubtful
        assert facts.declared_type == child.get_content_type().casefold()
        assert facts.disposition == (child.get_content_disposition() or "").casefold()
        assert dict(child["Content-Type"].params) == type_fact[1]
        assert dict(child["Content-Disposition"].params) == disposition_fact[1]
        assert child.get_filename() == disposition_fact[1].get("filename")
        assert facts.report_type == str(child.get_param("report-type") or "").casefold()
        assert not _part_counts_for_hold(facts, pruned=True)


def _ordinary_mail(shape: str) -> str:
    mail = EmailMessage()
    mail["From"] = "Person <person@example.test>"
    mail["To"] = "sales@example.test"
    mail.set_content("Readable message")
    if shape in {"python_alternative", "python_inline_signature"}:
        mail.add_alternative("<p>Readable message</p>", subtype="html")
        if shape == "python_inline_signature":
            html = mail.get_payload()[1]
            html.add_related(
                b"PNG",
                maintype="image",
                subtype="png",
                filename="company_signature_logo_high_resolution_2026.png",
                disposition="inline",
            )
        return base64.urlsafe_b64encode(mail.as_bytes()).decode()
    if shape == "python_document":
        mail.add_attachment(b"PDF", maintype="application", subtype="pdf", filename="terms.pdf")
        return base64.urlsafe_b64encode(mail.as_bytes()).decode()
    if shape == "non_ascii_document":
        mail.add_attachment(
            b"PDF", maintype="application", subtype="pdf", filename="Vertrag_Müller.pdf"
        )
        return base64.urlsafe_b64encode(mail.as_bytes()).decode()

    boundary = "ordinary_boundary_12345678901234567890"
    fold = "\r\n\t" if shape.startswith("outlook_") else "\r\n "
    child = ""
    container = "multipart/mixed"
    params = f';{fold}boundary="{boundary}"'
    if shape in {"gmail_alternative", "outlook_alternative", "calendar_invitation"}:
        container = "multipart/alternative"
        second = (
            "Content-Type: text/calendar\r\nContent-Disposition: inline\r\n\r\nBEGIN:VCALENDAR"
            if shape == "calendar_invitation"
            else "Content-Type: text/html\r\n\r\n<p>Readable copy</p>"
        )
        child = (
            f"--{boundary}\r\nContent-Type: text/plain\r\n\r\nReadable copy\r\n"
            f"--{boundary}\r\n{second}\r\n"
        )
    elif shape in {"gmail_related", "outlook_related"}:
        container = "multipart/related"
        child = (
            f"--{boundary}\r\nContent-Type: text/html\r\n\r\n<p>Readable copy</p>\r\n"
            f"--{boundary}\r\nContent-Type: image/png\r\n"
            'Content-Disposition: inline; filename="image001.png"\r\n\r\nPNG\r\n'
        )
    elif shape == "delivery_report":
        container = "multipart/report"
        params = f'; report-type=delivery-status;{fold}boundary="{boundary}"'
        child = (
            f"--{boundary}\r\nContent-Type: text/plain\r\n\r\nDelivery details\r\n"
            f"--{boundary}\r\nContent-Type: message/rfc822\r\n\r\n"
            "From: Other <other@example.test>\r\n\r\nReturned message\r\n"
        )
    elif shape == "signed_mail":
        container = "multipart/signed"
        params = f';{fold}protocol="application/pkcs7-signature";{fold}boundary="{boundary}"'
        child = (
            f"--{boundary}\r\nContent-Type: text/plain\r\n\r\nReadable copy\r\n"
            f"--{boundary}\r\nContent-Type: application/pkcs7-signature\r\n"
            'Content-Disposition: attachment; filename="signature.p7s"\r\n\r\nSIGNATURE\r\n'
        )
    elif shape in {
        "trailing_semicolon",
        "outlook_image_details",
        "outlook_document_details",
        "icon_image",
        "jpg_alias_image",
    }:
        content_type = {
            "outlook_document_details": "application/pdf",
            "icon_image": "image/vnd.microsoft.icon",
            "jpg_alias_image": "image/jpg",
        }.get(shape, "image/png")
        if shape == "trailing_semicolon":
            content_type += ";"
        name = {
            "outlook_document_details": "Mutual_NDA_2026.pdf",
            "icon_image": "favicon.ico",
            "jpg_alias_image": "photo.jpg",
        }.get(shape, "logo.png")
        disposition = f'inline; filename="{name}";'
        if shape != "trailing_semicolon":
            disposition += f' size=2048;{fold}creation-date="Mon, 29 Dec 2026 10:00:00 +0000"'
        child = (
            f"--{boundary}\r\nContent-Type: text/plain\r\n\r\nReadable copy\r\n"
            f"--{boundary}\r\nContent-Type: {content_type}\r\n"
            f"Content-Disposition: {disposition}\r\n\r\nUNREAD PART\r\n"
        )
    else:
        raise AssertionError(shape)
    raw = (
        "From: Person <person@example.test>\r\nTo: sales@example.test\r\n"
        f"MIME-Version: 1.0\r\nContent-Type: {container}{params}\r\n\r\n"
        f"{child}--{boundary}--\r\n"
    )
    return base64.urlsafe_b64encode(raw.encode()).decode()


@pytest.mark.parametrize(
    ("shape", "held"),
    [
        ("python_alternative", False),
        ("python_inline_signature", False),
        ("gmail_alternative", False),
        ("outlook_alternative", False),
        ("gmail_related", False),
        ("outlook_related", False),
        ("delivery_report", False),
        ("calendar_invitation", False),
        ("signed_mail", False),
        ("trailing_semicolon", False),
        ("outlook_image_details", False),
        ("icon_image", False),
        ("jpg_alias_image", False),
        ("outlook_document_details", True),
        ("python_document", True),
        ("non_ascii_document", True),
    ],
)
def test_ordinary_mail_hold_corpus(shape: str, held: bool) -> None:
    raw = _ordinary_mail(shape)
    raw_bytes = base64.urlsafe_b64decode(raw)
    if shape in {"python_alternative", "python_inline_signature"}:
        assert b"Content-Type: multipart/alternative;\n " in raw_bytes
    if shape == "python_inline_signature":
        assert b"Content-Disposition: inline;\n " in raw_bytes
    if shape.startswith("outlook_"):
        assert b"\r\n\t" in raw_bytes
    decoded = decode_email(raw)
    assert decoded.text == _main_text(raw)
    assert decoded.has_unread_part_to_hold is held
    if shape == "non_ascii_document":
        assert [(part.name, part.kind) for part in decoded.attachments] == [
            ("Vertrag_Müller.pdf", "application/pdf")
        ]
    if shape == "outlook_document_details":
        assert [(part.name, part.kind) for part in decoded.attachments] == [
            ("Mutual_NDA_2026.pdf", "application/pdf")
        ]


@pytest.mark.parametrize("name", ["Proposal_2026.key", "contract.pdf.asc"])
def test_generic_document_suffixes_are_held(name: str) -> None:
    mail = EmailMessage()
    mail["From"] = "Person <person@example.test>"
    mail.set_content("See attached")
    mail.add_attachment(b"document", maintype="application", subtype="octet-stream", filename=name)
    raw = base64.urlsafe_b64encode(mail.as_bytes()).decode()
    decoded = decode_email(raw)
    assert decoded.text == _main_text(raw)
    assert decoded.has_unread_part_to_hold
    assert [(part.name, part.kind) for part in decoded.attachments] == [
        (name, "application/octet-stream")
    ]


@pytest.mark.parametrize(
    ("value", "content_type", "expected"),
    [
        (
            ' multipart/alternative;\r\n boundary="x" ',
            True,
            ("multipart/alternative", {"boundary": "x"}),
        ),
        (
            'multipart/related;\r\n\tboundary="x"',
            True,
            ("multipart/related", {"boundary": "x"}),
        ),
        (
            'multipart/report; report-type=delivery-status;\r\n boundary="x"',
            True,
            ("multipart/report", {"report-type": "delivery-status", "boundary": "x"}),
        ),
        (
            'multipart/signed;\r\n protocol="application/pkcs7-signature";\r\n boundary="x"',
            True,
            ("multipart/signed", {"protocol": "application/pkcs7-signature", "boundary": "x"}),
        ),
        (
            'inline; filename="logo.png"; size=2048;\r\n\tcreation-date="Mon, 29 Dec";',
            False,
            (
                "inline",
                {"filename": "logo.png", "size": "2048", "creation-date": "Mon, 29 Dec"},
            ),
        ),
        ("image/\r\n png", True, None),
        ('inline; filename="lo\r\n go.png"', False, None),
        ('inline; (c) filename="logo.png"', False, None),
    ],
)
def test_plain_mime_header_fold_and_limits(
    value: str, content_type: bool, expected: tuple[str, dict[str, str]] | None
) -> None:
    assert _plain_mime_header(value, content_type=content_type) == expected


_MESSAGE_NAMES = {"part", "child", "message_child", "message", "single", "mail"}
_ALLOWED_MESSAGE_READS = {
    ("decode_email",): {"items", "get_all", "get"},
    ("decode_email", "collect"): {
        "is_multipart",
        "get_payload",
        "get_content_charset",
        "get_content_type",
    },
    ("_part_display",): {"get_filename", "get_content_type"},
}


def _hold_accessor_violations(source: str) -> list[tuple[str, str, int]]:
    class Scan(ast.NodeVisitor):
        def __init__(self) -> None:
            self.functions: list[str] = []
            self.violations: list[tuple[str, str, int]] = []

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self.functions.append(node.name)
            self.generic_visit(node)
            self.functions.pop()

        def visit_Attribute(self, node: ast.Attribute) -> None:
            if isinstance(node.value, ast.Name) and node.value.id in _MESSAGE_NAMES:
                self._record(node.attr, node.lineno)
            self.generic_visit(node)

        def visit_Subscript(self, node: ast.Subscript) -> None:
            if isinstance(node.value, ast.Name) and node.value.id in _MESSAGE_NAMES:
                self._record("[]", node.lineno)
            self.generic_visit(node)

        def _record(self, accessor: str, line: int) -> None:
            # _pruned_from_text is the decoder's existing text-pruning path.
            if self.functions and self.functions[-1] in {"_part_hold_facts", "_pruned_from_text"}:
                return
            if accessor in _ALLOWED_MESSAGE_READS.get(tuple(self.functions), set()):
                return
            self.violations.append((".".join(self.functions), accessor, line))

    scan = Scan()
    scan.visit(ast.parse(source))
    return scan.violations


def test_part_hold_header_accessors_have_one_reader() -> None:
    source = (Path(__file__).parents[1] / "daimon/core/lead_source.py").read_text()
    assert _hold_accessor_violations(source) == []


@pytest.mark.parametrize(
    ("expression", "accessor"),
    [
        ("part.get_filename()", "get_filename"),
        ('part["Content-Type"]', "[]"),
        ("part.is_attachment()", "is_attachment"),
    ],
)
def test_part_hold_accessor_contract_detects_an_added_reader(
    expression: str, accessor: str
) -> None:
    source = (Path(__file__).parents[1] / "daimon/core/lead_source.py").read_text()
    marker = '    """Decide from the complete MIME facts, before shortening names for display."""'
    assert marker in source
    changed = source.replace(marker, marker + f"\n    {expression}", 1)
    assert any(
        function == "_part_counts_for_hold" and found == accessor
        for function, found, _ in _hold_accessor_violations(changed)
    )


def test_every_ignored_type_and_suffix_pair_is_consistent() -> None:
    from daimon.core.lead_source import _GENERIC_IGNORED_SUFFIXES, _IGNORED_PART_TYPES

    def counts(kind: str, name: str | None) -> bool:
        part = EmailMessage()
        if kind:
            part["Content-Type"] = kind
        if name is not None:
            part["Content-Disposition"] = f'attachment; filename="{name}"'
        return _part_counts_for_hold(_part_hold_facts(part), pruned=True)

    assert not counts("text/calendar", "invite.ical")
    typed_suffixes = {suffix for suffixes in _IGNORED_PART_TYPES.values() for suffix in suffixes}
    assert set(_GENERIC_IGNORED_SUFFIXES) <= typed_suffixes
    for kind, suffixes in _IGNORED_PART_TYPES.items():
        assert not counts(kind, None)
        assert counts(kind, "file.pdf")
        for suffix in suffixes:
            assert not counts(kind, f"file{suffix}")
            assert counts("application/octet-stream", f"file{suffix}") is (
                suffix not in _GENERIC_IGNORED_SUFFIXES
            )
            assert counts("", f"file{suffix}")
            assert counts("application/pdf", f"file{suffix}")
    assert counts("application/octet-stream", None)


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
    assert verified.has_unread_part_to_hold == decode_email(raw).has_unread_part_to_hold
    serialized = verified.model_dump(mode="json")
    assert serialized["attachments"] == [
        {"name": part.name, "kind": part.kind} for part in verified.attachments
    ]
    assert "has_unread_part_to_hold" not in serialized

"""Native version bytes, rather than metadata claims, prove retained skill pins."""

import io
import stat
import zipfile

import httpx
import pytest
from mux.contracts.ids import Scope, SkillRef
from mux.contracts.resources import SkillUpload, SkillUploadFile
from mux.drivers.openai._common import Context
from mux.drivers.openai.skill_bindings import resolve_pins
from mux.drivers.openai.skills import bundle_digest
from mux.drivers.openai.transport import SDKTransport
from mux.testing.isolated_sdk import build_async_openai

SCOPE = Scope(
    tenant_id="tenant", account_id="account", principal_id="human", authorization_id="grant"
)
BUNDLE = SkillUpload(
    files=(
        SkillUploadFile(path="SKILL.md", content=b"retained"),
        SkillUploadFile(path="binary", content=b"\xff\x00"),
    )
)


def packed(fault):
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for file in reversed(BUNDLE.files):
            name = "wrapper/" + file.path
            if fault == "traversal":
                name = "../" + file.path
            info = zipfile.ZipInfo(name, date_time=(2026, 10, 16, 0, 0, 0))
            if fault == "symlink":
                info.external_attr = (stat.S_IFLNK | 0o777) << 16
            archive.writestr(info, b"changed" if fault == "bytes" else file.content)
        if fault == "extra":
            archive.writestr("wrapper/additional", b"unclaimed")
    return b"not a zip" if fault == "malformed" else output.getvalue()


@pytest.mark.parametrize("fault", [None, "traversal", "symlink", "bytes", "extra", "malformed"])
async def test_native_archive_pin_verifies_all_files_and_closes_owned_stream(fault):
    calls = []

    def handle(request):
        calls.append(request)
        if request.url.path.endswith("/content"):
            return httpx.Response(200, content=packed(fault))
        assert request.url.path == "/v1/skills/native/versions/7"
        return httpx.Response(200, json={"skill_id": "native", "version": "7"})

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        pins = (SkillRef(id="native", version="7", digest=bundle_digest(BUNDLE)),)
        if fault is None:
            assert await resolve_pins(pins, SCOPE, context) == pins
        else:
            with pytest.raises(ValueError):
                await resolve_pins(pins, SCOPE, context)
    assert [call.url.path for call in calls] == [
        "/v1/skills/native/versions/7",
        "/v1/skills/native/versions/7/content",
    ]


FOLDED = b"---\nname: lint\ndescription: >\n  Lint data.\n  Use it: often.\nlicense: MIT\n---\nbody"


@pytest.mark.parametrize(
    ("source", "uploaded"),
    [
        (
            FOLDED,
            b'---\nname: lint\ndescription: "Lint data. Use it: often."\nlicense: MIT\n---\nbody',
        ),
        (b"---\nname: lint\ndescription: Lint data.\n---\nbody", None),
        (
            b"---\nname: Marimo__Notebooks_\ndescription: d\n---\n",
            b"---\nname: marimo-notebooks\ndescription: d\n---\n",
        ),
        (b'---\nname: lint\ndescription: "Lint data."\n---\n', None),
        (
            b'---\nname: lint\ndescription: "a\\nb"\n---\n',
            b'---\nname: lint\ndescription: "a b"\n---\n',
        ),
        (b"---\nname: lint\ndescription: Lint data. # why\n---\n", None),
        (b"---\nname: __\ndescription: d\n---\n", None),
        (b"---\nname: lint\ndescription: &d >\n  a\n  b\nsummary: *d\n---\n", None),
        *(
            (
                f'---\nname: lint\ndescription: "a{brk}b\n  c"\n---\n'.encode(),
                b'---\nname: lint\ndescription: "a b c"\n---\n',
            )
            for brk in ("\u2028", "\u2029", "\x85")
        ),
    ],
    ids=[
        "folded",
        "plain",
        "bad-name",
        "quoted",
        "escaped-break",
        "commented",
        "no-slug",
        "anchor",
        "ls",
        "ps",
        "nel",
    ],
)
def test_plain_manifest_when_description_is_a_block_scalar_then_uploads_one_quoted_line(
    source: bytes, uploaded: bytes | None
):
    """OpenAI rejects sessions attaching a `description: >` skill or a refused name; a
    one-line value keeps its bytes, and a rewrite that loads differently is not made."""
    from mux.drivers.openai.skills import bundle_zip, plain_manifest

    expected = source if uploaded is None else uploaded
    zipped = bundle_zip(SkillUpload(files=(SkillUploadFile(path="SKILL.md", content=source),)))
    actual = zipfile.ZipFile(io.BytesIO(zipped)).read("bundle/SKILL.md")
    assert actual == expected, "only a multi-line value or a refused name is rewritten"
    assert plain_manifest(actual) == actual, "a rewritten manifest is stable"


def _stored_as_openai_does(manifest: bytes) -> dict[str, str]:
    """OpenAI's Skills API keeps a quoted value's inner text as written, escapes and all."""
    import re

    stored = {}
    for line in manifest.decode().split("\n"):
        found = re.match(r"(name|description)[ \t]*:[ \t]*(.*)", line)
        if found:
            text = found[2].strip()
            quoted = len(text) >= 2 and text[0] in "'\"" and text[-1] == text[0]
            stored[found[1]] = text[1:-1] if quoted else text
    return stored


@pytest.mark.parametrize(
    ("source", "uploaded"),
    [
        (
            b'---\nname: log\ndescription: "Say \\"hi\\" first."\n---\nbody',
            b"---\nname: log\ndescription: 'Say \"hi\" first.'\n---\nbody",
        ),
        (
            b"---\nname: log\ndescription: 'It''s first.'\n---\n",
            b'---\nname: log\ndescription: "It\'s first."\n---\n',
        ),
        (
            b'---\nname: log\ndescription: "it\'s \\"x\\" now"\n---\n',
            b'---\nname: log\ndescription: it\'s "x" now\n---\n',
        ),
        (
            b'---\nname: src\ndescription: >\n  Asks about: "does it support",\n'
            b"  the library's internals.\n---\n",
            b"---\nname: src\ndescription: \"Asks about: 'does it support', "
            b"the library's internals.\"\n---\n",
        ),
        (
            b'---\nname: src\ndescription: >\n  Asks about: "x",\n  or C:\\\\path.\n---\n',
            b"---\nname: src\ndescription: 'Asks about: \"x\", or C:\\\\path.'\n---\n",
        ),
        (b'---\nname: src\ndescription: "a: \'b\' \\"c\\" \\\\d"\n---\n', None),
        (b'---\nname: log\ndescription: "caf\\u00e9"\n---\n', 'name: log\ndescription: "café"'),
    ],
    ids=[
        "dq-escape",
        "sq-escape",
        "plain-form",
        "folded-both-quotes",
        "folded-backslash",
        "no-escape-free-form",
        "unicode-escape",
    ],
)
def test_plain_manifest_when_a_value_has_an_escape_then_uploads_it_escape_free(
    source: bytes, uploaded: bytes | str | None
):
    """OpenAI stores `\\"` and `''` as written but checks sessions against the YAML,
    refusing every session attaching the skill; the upload writes no escape."""
    import yaml
    from mux.drivers.openai.skills import _FRONTMATTER, bundle_zip, plain_manifest

    zipped = bundle_zip(SkillUpload(files=(SkillUploadFile(path="SKILL.md", content=source),)))
    actual = zipfile.ZipFile(io.BytesIO(zipped)).read("bundle/SKILL.md")
    if isinstance(uploaded, str):
        uploaded = ("---\n" + uploaded + "\n---\n").encode()
    assert actual == (source if uploaded is None else uploaded)
    assert plain_manifest(actual) == actual, "a rewritten manifest is stable"
    if uploaded is not None:
        loaded = yaml.safe_load(_FRONTMATTER.match(actual.decode())[1])
        assert _stored_as_openai_does(actual) == {k: loaded[k] for k in ("name", "description")}, (
            "what OpenAI stores is what the YAML holds"
        )


def test_plain_manifest_when_a_quoted_value_has_no_escape_then_keeps_its_bytes():
    """Pinned digests of skills OpenAI already accepts do not change."""
    from mux.drivers.openai.skills import plain_manifest

    for source in (
        b'---\nname: log\ndescription: "Working on it\xe2\x80\xa6 done: yes."\n---\n',
        b"---\nname: log\ndescription: 'Say \"hi\" first.'\n---\n",
        b'---\nname: log\ndescription: Say "hi" or C:\\path.\n---\n',
    ):
        assert plain_manifest(source) == source


MISMATCH = SkillUpload(
    files=(SkillUploadFile(path="SKILL.md", content=b'---\nname: log\ndescription: "a"\n---\n'),)
)


@pytest.mark.parametrize("stored", ["a", "a\\x", None], ids=["same", "differs", "absent"])
@pytest.mark.parametrize("call", ["create", "publish_version"])
async def test_upload_when_openai_stores_other_metadata_then_refuses_that_skill(stored, call):
    """A version whose stored description differs from its archive is refused by every
    session, so the upload fails for that skill alone."""
    from mux.contracts.errors import ProviderError
    from mux.drivers.openai.skills import OpenAISkills

    calls = []

    def handle(request):
        calls.append((request.method, request.url.path))
        if request.method == "DELETE":
            return httpx.Response(200, json={"id": "sk", "deleted": True})
        if request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "id": "sk",
                    "skill_id": "sk",
                    "name": "log",
                    "version": "1",
                    "latest_version": "1",
                    "created_at": 1,
                },
            )
        version = {"skill_id": "sk", "version": "1", "name": "log"}
        if stored is not None:
            version["description"] = stored
        return httpx.Response(200, json=version)

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        skills = OpenAISkills(context)
        upload = (
            skills.create(SCOPE, MISMATCH, key="k")
            if call == "create"
            else skills.publish_version(SCOPE, "sk", MISMATCH, key="k")
        )
        if stored == "a\\x":
            with pytest.raises(ProviderError) as refused:
                await upload
            assert (refused.value.native_code, refused.value.retryable) == (
                "skill_metadata_mismatch",
                False,
            ), "a permanent refusal: that skill is a named loss, the reply goes on"
        else:
            await upload
    assert all(method != "DELETE" for method, _ in calls), (
        "never deleted: an idempotent replay may name a skill in use since"
    )


ESCAPED = SkillUpload(
    files=(
        SkillUploadFile(
            path="SKILL.md",
            content=b'---\nname: src\ndescription: "a: \'b\' \\"c\\" \\\\d"\n---\n',
        ),
    )
)


@pytest.mark.parametrize("call", ["create", "publish_version"])
async def test_upload_when_no_escape_free_form_exists_then_refuses_before_uploading(call):
    """OpenAI would store the escapes and refuse every session, even if a read-back
    left the description out; nothing is uploaded."""
    from mux.contracts.errors import ProviderError
    from mux.drivers.openai.skills import OpenAISkills

    def handle(request):
        raise AssertionError(f"no request: {request.method} {request.url.path}")

    async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
        context = Context(
            SDKTransport(sdk),
            "project",
            "openai.persistent_workspace",
            lambda actual, *_: actual == SCOPE,
        )
        skills = OpenAISkills(context)
        with pytest.raises(ProviderError) as refused:
            if call == "create":
                await skills.create(SCOPE, ESCAPED, key="k")
            else:
                await skills.publish_version(SCOPE, "sk", ESCAPED, key="k")
    assert refused.value.native_code == "skill_metadata_mismatch"


async def test_verify_content_when_the_native_archive_has_escapes_then_refuses_it():
    """`'Say "hi"'` and `"Say \\"hi\\""` share a digest once rewritten, but only the
    first is what this driver uploads and what OpenAI attaches."""
    from mux.drivers.openai.skills import verify_content

    uploaded = b"---\nname: log\ndescription: 'Say \"hi\"'\n---\n"
    native = b'---\nname: log\ndescription: "Say \\"hi\\""\n---\n'
    pinned = bundle_digest(SkillUpload(files=(SkillUploadFile(path="SKILL.md", content=uploaded),)))

    def archive(content: bytes) -> bytes:
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as zipped:
            zipped.writestr("bundle/SKILL.md", content)
        return output.getvalue()

    for content, accepted in ((uploaded, True), (native, False)):

        def handle(request, content=content):
            return httpx.Response(200, content=archive(content))

        async with build_async_openai(transport=httpx.MockTransport(handle)) as sdk:
            context = Context(
                SDKTransport(sdk),
                "project",
                "openai.persistent_workspace",
                lambda actual, *_: actual == SCOPE,
            )
            if accepted:
                await verify_content(context, "native", "7", pinned)
            else:
                with pytest.raises(ValueError, match="plain frontmatter"):
                    await verify_content(context, "native", "7", pinned)

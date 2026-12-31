"""The live probes' contract (probes/README.md) and the nightly run, against a local server."""

import importlib.util
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[1]
_READ = _ROOT / "probes/read"
_spec = importlib.util.spec_from_file_location(
    "nightly_probes", _ROOT / "scripts/nightly_probes.py"
)
assert _spec and _spec.loader
nightly = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(nightly)

_TEAMS = _READ / "teams_token_keys.py"
# Metadata constants are observed. Key values and failure responses are synthetic.
_METADATA: dict[str, object] = {
    "issuer": "https://api.botframework.com",
    "jwks_uri": "https://login.botframework.com/v1/.well-known/keys",
    "id_token_signing_alg_values_supported": ["RS256"],
}
_RSA = {"kid": "k", "kty": "RSA", "n": "n", "e": "AQAB"}


@dataclass(frozen=True)
class Response:
    status: int = 200
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    delay: float = 0


def json_response(body: object, status: int = 200) -> Response:
    return Response(status, json.dumps(body).encode())


@pytest.fixture
def platform() -> Iterator[tuple[str, dict[str, Response], list[tuple[str, str | None]]]]:
    answers = {
        "openidconfiguration": json_response(_METADATA),
        "keys": json_response({"keys": [_RSA]}),
    }
    requests: list[tuple[str, str | None]] = []

    class Answer(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            endpoint = self.path.rsplit("/", 1)[1]
            requests.append((endpoint, self.headers.get("Authorization")))
            response = answers[endpoint]
            time.sleep(response.delay)
            try:
                self.send_response(response.status)
                for name, value in response.headers.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(response.body)
            except (BrokenPipeError, ConnectionResetError):
                # The timeout case deliberately closes the connection first.
                pass

        def log_message(self, format: str, *args: object) -> None: ...

    server = HTTPServer(("127.0.0.1", 0), Answer)
    worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    worker.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", answers, requests
    finally:
        server.shutdown()
        server.server_close()
        worker.join()


def run_probe(
    url: str, path: Path = _TEAMS, *, launcher: str | None = None
) -> subprocess.CompletedProcess[str]:
    env = {name: value for name, value in os.environ.items() if not name.lower().endswith("_proxy")}
    env["PROBE_BASE_URL"] = url
    args = [str(path)] if launcher is None else ["-c", launcher, str(_READ.parent), str(path)]
    return subprocess.run(
        [sys.executable, *args], env=env, capture_output=True, text=True, timeout=5
    )


@pytest.mark.parametrize(
    ("response", "exit_status", "shown"),
    [
        (json_response(_METADATA), 0, '{"fact": "metadata status", "same": true, "seen": 200}'),
        (
            json_response(_METADATA | {"issuer": "https://elsewhere"}),
            3,
            '"seen": "https://elsewhere"',
        ),
        (
            json_response(_METADATA | {"jwks_uri": "https://elsewhere"}),
            3,
            '"seen": "https://elsewhere"',
        ),
        (json_response({}, 503), 2, "HTTP 503"),
        (Response(404), 3, '{"fact": "metadata status", "same": false, "seen": 404}'),
        (json_response([]), 3, '{"fact": "issuer", "same": false, "seen": null}'),
    ],
    ids=["unchanged", "changed-issuer", "changed-key-url", "down", "gone", "changed-shape"],
)
def test_a_probe_tells_a_change_from_no_answer(platform, response, exit_status, shown):
    url, answers, _ = platform
    answers["openidconfiguration"] = response
    done = run_probe(url)
    assert (done.returncode, shown in done.stdout, done.stderr) == (exit_status, True, ""), done


@pytest.mark.parametrize(
    ("response", "reason"),
    [
        (Response(delay=0.2), "TimeoutError"),
        (Response(body=b'{"private":', headers={"Content-Length": "50"}), "IncompleteRead"),
        (Response(body=b"private invalid JSON"), "JSONDecodeError"),
        (Response(407, b"private body"), "HTTP 407"),
        (Response(408, b"private body"), "HTTP 408"),
        (Response(429, b"private body"), "HTTP 429"),
        (Response(500, b"private body"), "HTTP 500"),
    ],
    ids=[
        "timeout",
        "cut-body",
        "bad-json",
        "proxy-auth",
        "request-timeout",
        "rate-limit",
        "server-error",
    ],
)
def test_a_failed_request_prints_only_a_short_reason(platform, response, reason):
    url, answers, _ = platform
    answers["openidconfiguration"] = response
    launcher = """
import runpy
import sys
sys.path.insert(0, sys.argv[1])
import answer
answer.HTTP_TIMEOUT = 0.05
runpy.run_path(sys.argv[2], run_name="__main__")
"""
    done = run_probe(url, launcher=launcher if response.delay else None)
    assert (done.returncode, done.stdout, done.stderr) == (
        2,
        json.dumps({"cannot_ask": reason}) + "\n",
        "",
    )


def test_get_json_rejects_bad_request_urls(platform):
    url, _, requests = platform
    done = run_probe(
        url,
        launcher="""
import sys
sys.path.insert(0, sys.argv[1])
from answer import get_json
get_json("data:application/json,{}")
""",
    )
    assert (done.returncode, done.stdout, done.stderr) == (1, "", "Invalid probe request URL\n")
    assert not requests


def test_a_large_reply_is_not_read_as_json(platform):
    url, answers, _ = platform
    answers["openidconfiguration"] = Response(
        body=b" " * (4 << 20) + json.dumps(_METADATA).encode()
    )
    done = run_probe(url)
    assert (done.returncode, done.stdout, done.stderr) == (
        2,
        '{"cannot_ask": "response too large"}\n',
        "",
    )


def test_a_json_boolean_is_not_a_number(platform, tmp_path):
    url, _, _ = platform
    probe = tmp_path / "compare.py"
    probe.with_suffix(".json").write_text('{"value": {"nested": [true]}}')
    done = run_probe(
        url,
        probe,
        launcher="""
import sys
sys.path.insert(0, sys.argv[1])
from answer import compare
compare(sys.argv[2], {"value": {"nested": [1]}})
""",
    )
    assert done.returncode == 3, done
    assert json.loads(done.stdout)["same"] is False


def test_a_non_success_status_skips_only_that_endpoints_body_facts(platform):
    url, answers, _ = platform
    answers["openidconfiguration"] = Response(404)
    answers["keys"] = json_response({"keys": []})
    done = run_probe(url)
    facts = {record["fact"]: record["same"] for record in map(json.loads, done.stdout.splitlines())}
    assert done.returncode == 3
    assert facts == {
        "metadata status": False,
        "keys status": True,
        "has a usable signing key": False,
    }


def test_a_redirect_is_an_answer_and_never_forwards_a_header(platform):
    url, answers, requests = platform
    target = url.replace("127.0.0.1", "localhost") + "/target"
    answers["openidconfiguration"] = Response(302, headers={"Location": target})
    answers["target"] = json_response(_METADATA)

    done = run_probe(url)
    assert (done.returncode, done.stderr) == (3, ""), done
    assert '{"fact": "metadata status", "same": false, "seen": 302}' in done.stdout

    requests.clear()
    done = run_probe(
        url,
        launcher="""
import os
import sys
sys.path.insert(0, sys.argv[1])
from answer import get_json
url = os.environ["PROBE_BASE_URL"] + "/openidconfiguration"
status, _ = get_json(url, headers={"Authorization": "synthetic"})
print(status)
""",
    )
    assert (done.returncode, done.stdout, done.stderr) == (0, "302\n", ""), done
    assert requests == [("openidconfiguration", "synthetic")]


@pytest.mark.parametrize(
    ("keys", "usable"),
    [
        ([{"kty": "EC"}, _RSA], True),
        ([_RSA | {"use": "sig", "alg": "RS256"}], True),
        (
            [
                None,
                _RSA | {"use": "enc"},
                _RSA | {"alg": "RS512"},
                _RSA | {"use": None},
                _RSA | {"alg": None},
                _RSA | {"kid": ""},
                _RSA | {"n": None},
                _RSA | {"e": 1},
            ],
            False,
        ),
        ({"first": _RSA}, False),
    ],
    ids=["rsa-after-ec", "explicit-signing-key", "no-usable-key", "keys-not-a-list"],
)
def test_the_probe_looks_for_a_usable_signing_key(platform, keys, usable):
    url, answers, _ = platform
    answers["keys"] = json_response({"keys": keys})
    done = run_probe(url)
    assert (done.returncode, done.stderr) == (0 if usable else 3, ""), done
    facts = {
        record["fact"]: record["seen"]
        for line in done.stdout.splitlines()
        if (record := json.loads(line))
    }
    assert facts["has a usable signing key"] is usable


@pytest.mark.parametrize(
    ("contents", "message"),
    [
        (None, "Cannot read probe facts as JSON"),
        ("private invalid JSON", "Cannot read probe facts as JSON"),
        ("[]", "Probe facts must be a JSON object"),
    ],
    ids=["missing", "invalid-json", "not-an-object"],
)
def test_bad_facts_are_a_probe_error(platform, tmp_path, contents, message):
    url, _, _ = platform
    read = tmp_path / "read"
    read.mkdir()
    shutil.copy(_READ.parent / "answer.py", tmp_path)
    probe = Path(shutil.copy(_TEAMS, read))
    if contents is not None:
        probe.with_suffix(".json").write_text(contents, encoding="utf-8")
    done = run_probe(url, probe)
    assert (done.returncode, done.stdout, done.stderr) == (1, "", message + "\n"), done


@pytest.mark.parametrize(
    "url", ["", "private host", "ftp://private", "http://private:bad", "http://[private"]
)
def test_a_bad_base_url_is_a_probe_error(url):
    done = run_probe(url)
    assert (done.returncode, done.stdout, done.stderr) == (1, "", "Invalid PROBE_BASE_URL\n"), done


def test_a_python_crash_has_its_own_exit_status(platform):
    url, _, requests = platform
    done = run_probe(
        url,
        launcher="""
import os
import sys
sys.path.insert(0, sys.argv[1])
from answer import get_json
get_json(os.environ["PROBE_BASE_URL"] + "/openidconfiguration")
raise RuntimeError("synthetic crash")
""",
    )
    assert done.returncode == 1
    assert "RuntimeError: synthetic crash" in done.stderr
    assert done.stdout == ""
    assert requests == [("openidconfiguration", None)]


@pytest.mark.parametrize(
    ("answers", "message"),
    [
        ({}, ""),
        ({"cancel /interactions/1": 400, "delete /interactions/1": 404}, ""),
        ({"delete /interactions/1": 500}, "delete /interactions/1 (500)"),
        # Not a transport error: a reply that can't be decoded, as httpx raises it.
        ({"cancel /interactions/1": None}, "cancel /interactions/1 (DecodingError)"),
        (
            {"delete /interactions/2": None, "delete /environments/1": 403},
            "delete /interactions/2 (DecodingError), delete /environments/1 (403)",
        ),
    ],
    ids=["all-gone", "already-ended", "refused", "cancel-raises", "delete-raises"],
)
def test_every_cleanup_step_is_tried_and_a_failed_one_is_named(answers, message):
    launcher = f"""
import sys
import httpx
sys.path.insert(0, sys.argv[1])
from answer import clean_up
answers = {answers!r}
def step(name):
    print(name)
    if answers.get(name, 200) is None:
        raise httpx.DecodingError("synthetic")
    return answers.get(name, 200)
clean_up(
    ["/environments/1", "/interactions/1", "/interactions/2"],
    cancel=lambda path: step("cancel " + path),
    delete=lambda path: step("delete " + path),
)
"""
    done = run_probe("http://probe.invalid", launcher=launcher)
    assert (done.returncode, done.stdout.splitlines(), done.stderr) == (
        1 if message else 0,
        [
            "cancel /interactions/1",
            "cancel /interactions/2",
            "delete /interactions/2",
            "delete /interactions/1",
            "delete /environments/1",
        ],
        f"Not cleaned up: {message}\n" if message else "",
    ), done


def test_every_read_probe_has_its_facts_and_changes_nothing() -> None:
    probes = sorted(_READ.glob("*.py"))
    assert probes
    for probe in probes:
        facts = json.loads(probe.with_suffix(".json").read_text(encoding="utf-8"))
        assert isinstance(facts, dict) and facts, probe
        assert "compare(" in probe.read_text(encoding="utf-8"), probe


@pytest.mark.parametrize(
    ("output", "exit_code"),
    [
        (b'{"same": false}', 3),
        (b"\xff", 0),
        (b'{"fact": "x", "same": false, "seen": 1}', 2),
        (b'{"fact": "x", "same": false, "seen": 1}', 0),
        (b'{"cannot_ask": "down"}', 3),
        (b'{"cannot_ask": "down"}', 0),
        (b"", 3),
        (b"", 1),
    ],
)
def test_nightly_rejects_broken_output(tmp_path, output, exit_code):
    probe = tmp_path / "synthetic.py"
    probe.write_text(f"import sys\nsys.stdout.buffer.write({output!r})\nsys.exit({exit_code})")
    assert nightly.ask(probe, 2)[0] == 1


def test_the_nightly_run_reads_only_and_runs_from_main_only() -> None:
    assert _READ == nightly.PROBES
    workflow = yaml.safe_load((_ROOT / ".github/workflows/probes.yml").read_text())
    job = workflow["jobs"]["read"]
    assert "github.ref == 'refs/heads/main'" in job["if"] and job["environment"] == "probes"
    assert workflow["permissions"] == {"contents": "read"}
    assert "env" not in job


def test_nightly_reports_every_probe_and_retries_only_an_unavailable_one(
    tmp_path, monkeypatch, capsys
):
    folder = tmp_path / "read"
    folder.mkdir()
    summary = tmp_path / "summary"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    assert nightly.main(folder, retry_after=0) == 1
    assert "no read-only probes found" in summary.read_text()
    capsys.readouterr()
    for name, result, code in (
        ("a_changed", {"fact": "limit", "same": False, "seen": "x|\n::error::" + "z" * 1000}, 3),
        ("b_broken", {"same": False}, 3),
        ("c_unavailable", {"cannot_ask": "down"}, 2),
        ("d_unchanged", {"fact": "limit", "same": True, "seen": 1}, 0),
    ):
        counter = tmp_path / name
        first_attempt = (
            f"from pathlib import Path\nif Path({str(counter)!r}).read_text() == 'x':\n"
            f"    print({json.dumps({'cannot_ask': 'down'})!r})\n    raise SystemExit(2)\n"
            if name == "d_unchanged"
            else ""
        )
        (folder / f"{name}.py").write_text(
            f"with open({str(counter)!r}, 'a') as count: count.write('x')\n"
            + first_attempt
            + f"print({json.dumps(result)!r})\nraise SystemExit({code})"
        )
    assert nightly.main(folder, retry_after=0) == 1
    table = summary.read_text()
    assert table == capsys.readouterr().out
    assert table.count("\n") == 6 and table.count("|") == 18
    assert "::" not in table and len(table) < 800
    assert "warning" in table and "unchanged" in table
    assert [path.read_text() for path in sorted(tmp_path.glob("[a-d]_*"))] == ["x", "x", "xx", "xx"]
    (folder / "a_changed.py").unlink()
    (folder / "b_broken.py").unlink()
    assert nightly.main(folder, retry_after=0) == 0

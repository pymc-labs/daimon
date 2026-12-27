"""A live check deletes what it made and nothing else, also after a failure."""

import importlib.util
import json
import re
from pathlib import Path

import httpx
import pytest
from daimon.testing.anthropic_ledger import recording_client
from daimon.testing.mcp_sign_ins import SignInVaults
from daimon.testing.sim.anthropic import AnthropicAPI
from daimon.testing.sim.script import Script
from mux.testing.drivers.anthropic.ma import FakeMAState, ma_agent, make_fake_ma_handler

_ROOT = Path(__file__).resolve().parents[1]


class _Workspace:
    """The shared stand-in for agents, and a plain store for the other kinds, holding one
    agent, environment and skill of somebody else."""

    def __init__(self) -> None:
        state = FakeMAState(
            agents={"agent_theirs": ma_agent(id="agent_theirs").model_dump(mode="json")}
        )
        self._agents = make_fake_ma_handler(state)
        self.calls: list[tuple[str, str]] = []
        self.left = {
            "environments": {"env_theirs"},
            "skills": {"skill_theirs"},
            "files": set[str](),
            "sessions": set[str](),
            "vaults": set[str](),
            "memory_stores": set[str](),
        }
        self.refuse: set[str] = set()
        self.disconnect: set[str] = set()
        self.archived: set[str] = set()
        # Synthetic cleanup responses exercise races and conflicts without waiting.
        self.delete_conflicts: dict[str, int] = {}
        self.keep_running = False
        self.versions: dict[str, set[str]] = {}

    @staticmethod
    def _error(status: int, message: str) -> httpx.Response:
        return httpx.Response(status, json={"error": {"message": message}})

    def _agent(self, request: httpx.Request, path: str) -> httpx.Response:
        """The stand-in serves no archive: an archived agent leaves the default list."""
        if path.endswith("/archive"):
            agent = path.split("/")[3]
            if agent in self.archived:
                return self._error(400, "Agent already archived")
            self.archived.add(agent)
            return self._agents(httpx.Request("GET", f"https://x/v1/agents/{agent}"))
        answer = self._agents(request)
        if path != "/v1/agents" or request.method != "GET":
            return answer
        page = answer.json()
        page["data"] = [agent for agent in page["data"] if agent["id"] not in self.archived]
        return httpx.Response(200, json=page)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.calls.append((request.method, path))
        if path.startswith("/v1/agents"):
            return self._agent(request, path)
        kind, _, rest = path.removeprefix("/v1/").partition("/")
        store = self.left[kind]
        resource, _, action = rest.partition("/")
        if request.method == "POST" and not rest:
            made = f"{kind}_{len(self.calls)}"
            store.add(made)
            return httpx.Response(200, json={"id": made, "type": kind})
        if action == "versions":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "version": version,
                            "skill_id": resource,
                            "created_at": "2026-01-01T00:00:00Z",
                        }
                        for version in sorted(self.versions.get(resource, set()))
                    ],
                    "has_more": False,
                    "next_page": None,
                },
            )
        if action.startswith("versions/"):
            version = action.removeprefix("versions/")
            if version == "1":
                return self._error(404, "Version already gone")
            self.versions[resource].remove(version)
            return httpx.Response(200, json={"version": version})
        if action == "events":
            assert json.loads(request.content)["events"] == [{"type": "user.interrupt"}]
            if self.keep_running:
                return self._error(400, "Interrupt refused")
            self.delete_conflicts.pop(resource)
            return httpx.Response(200, json={"data": []})
        if action == "archive":
            self.archived.add(resource)
            store.remove(resource)
            return httpx.Response(200, json={"id": resource})
        if rest in self.delete_conflicts:
            return self._error(self.delete_conflicts[rest], "Cannot delete in its current state")
        if rest in self.disconnect:
            raise httpx.ConnectError("cleanup connection refused", request=request)
        if rest in self.refuse:
            return httpx.Response(500, json={"error": {"type": "api_error", "message": "x"}})
        if rest not in store:
            return httpx.Response(404, json={"error": {"type": "not_found_error", "message": "x"}})
        store.discard(rest)
        return httpx.Response(200, json={"id": rest, "type": f"{kind}_deleted"})


async def test_only_what_the_client_made_is_deleted_even_when_the_check_fails() -> None:
    workspace = _Workspace()
    with pytest.raises(AssertionError, match="the check failed"):
        async with recording_client("test", transport=httpx.MockTransport(workspace)) as client:
            agent = await client.beta.agents.create(name="a", model={"id": "claude-haiku-4-5"})
            await client.beta.environments.create(name="e", config={"type": "cloud"})
            skill = await client.beta.skills.create(display_title="s", files=[("SKILL.md", b"x")])
            await client.beta.files.upload(file=("f.txt", b"x"))
            await client.beta.skills.delete(skill.id)  # the check may delete its own
            raise AssertionError("the check failed")
    assert workspace.left == {
        "environments": {"env_theirs"},
        "skills": {"skill_theirs"},
        "files": set(),
        "sessions": set(),
        "vaults": set(),
        "memory_stores": set(),
    }
    assert workspace.archived == {agent.id}
    assert workspace.calls.count(("DELETE", f"/v1/skills/{skill.id}")) == 1
    listed = [path for method, path in workspace.calls if method == "GET"]
    assert all(re.search(r"/versions$", path) for path in listed), "never lists the workspace"


@pytest.mark.parametrize("kind", ["vaults", "memory_stores", "environments", "skills", "agents"])
async def test_resource_cleanup(kind: str) -> None:
    workspace = _Workspace()
    async with recording_client("test", transport=httpx.MockTransport(workspace)) as client:
        if kind == "vaults":
            made = await client.beta.vaults.create(display_name="v")
        elif kind == "memory_stores":
            made = await client.beta.memory_stores.create(name="m")
        elif kind == "environments":
            made = await client.beta.environments.create(name="e", config={"type": "cloud"})
            workspace.delete_conflicts[made.id] = 409
        elif kind == "skills":
            made = await client.beta.skills.create(display_title="s", files=[("SKILL.md", b"x")])
            workspace.versions[made.id] = {"1", "2"}
        else:
            made = await client.beta.agents.create(name="a", model={"id": "claude-haiku-4-5"})
            await client.beta.agents.archive(made.id)
    if kind == "agents":
        assert workspace.calls.count(("POST", f"/v1/agents/{made.id}/archive")) == 1
    else:
        assert made.id not in workspace.left[kind]
    if kind == "skills":
        assert workspace.versions[made.id] == {"1"}


async def test_agent_archived_outside_the_client_is_already_clean() -> None:
    workspace = _Workspace()
    async with recording_client("test", transport=httpx.MockTransport(workspace)) as client:
        agent = await client.beta.agents.create(name="a", model={"id": "claude-haiku-4-5"})
        workspace.archived.add(agent.id)
    assert workspace.calls.count(("POST", f"/v1/agents/{agent.id}/archive")) == 1


@pytest.mark.parametrize("conflict,keep_running", [(None, False), (400, False), (409, True)])
async def test_session_cleanup(conflict: int | None, keep_running: bool) -> None:
    workspace = _Workspace()
    workspace.keep_running = keep_running
    async with recording_client("test", transport=httpx.MockTransport(workspace)) as client:
        session = await client.beta.sessions.create(agent="agent_test", environment_id="env_test")
        if conflict is not None:
            workspace.delete_conflicts[session.id] = conflict
    path = f"/v1/sessions/{session.id}"
    expected = [("POST", "/v1/sessions"), ("DELETE", path)]
    if conflict is not None:
        expected.extend([("POST", f"{path}/events"), ("DELETE", path)])
    if keep_running:
        expected.append(("POST", f"{path}/archive"))
    assert workspace.calls == expected
    assert not workspace.left["sessions"]


@pytest.mark.parametrize("disconnect", [False, True])
async def test_what_could_not_be_deleted_is_named(disconnect: bool) -> None:
    workspace = _Workspace()
    with pytest.raises(RuntimeError, match=r"delete by hand: environments environments_1 "):
        async with recording_client("test", transport=httpx.MockTransport(workspace)) as client:
            made = await client.beta.environments.create(name="e", config={"type": "cloud"})
            targets = workspace.disconnect if disconnect else workspace.refuse
            targets.add(made.id)
            await client.beta.files.upload(file=("f.txt", b"x"))
    assert not workspace.left["files"]


def _probe(name: str):
    path = _ROOT / f"probes/manual/{name}.py"
    spec = importlib.util.spec_from_file_location(f"{name}_probe", path)
    assert spec and spec.loader
    probe = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(probe)
    return probe


@pytest.fixture
def agents_probe():
    return _probe("anthropic_agents")


async def test_the_agents_probe_sees_the_facts_it_expects(agents_probe) -> None:
    seen = await agents_probe.look("test", httpx.MockTransport(_Workspace()))
    assert seen == json.loads(Path(agents_probe.__file__).with_suffix(".json").read_text())


@pytest.mark.parametrize("name", ["anthropic_sessions", "anthropic_session_pages"])
async def test_the_sessions_probes_and_the_stand_in_agree(name: str) -> None:
    probe = _probe(name)
    api = AnthropicAPI(Script())
    api.route("DELETE", "/v1/environments/([^/]+)", lambda _r, _m: httpx.Response(200, json={}))
    seen = await probe.look("test", httpx.MockTransport(api.handle))
    assert seen == json.loads(Path(probe.__file__).with_suffix(".json").read_text())
    assert not api.violations


async def test_the_vaults_probe_and_the_stand_in_agree() -> None:
    probe = _probe("anthropic_vaults")
    fake = SignInVaults()
    seen = await probe.look("test", httpx.MockTransport(fake.router.dispatch))
    assert seen == json.loads(Path(probe.__file__).with_suffix(".json").read_text())
    assert not fake.vaults, "it deletes what it made"


@pytest.mark.parametrize("failure", [407, 408, 429, 503, httpx.ConnectError, httpx.ReadTimeout])
def test_unavailable_agents_probe_exits_two(agents_probe, capsys, failure) -> None:
    calls = []

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(request.method)
        if isinstance(failure, int):
            return httpx.Response(failure)
        raise failure("unavailable", request=request)

    with pytest.raises(SystemExit) as stopped:
        agents_probe.run("test", httpx.MockTransport(handle))
    assert stopped.value.code == 2
    assert "cannot_ask" in json.loads(capsys.readouterr().out)
    assert calls == ["POST"]

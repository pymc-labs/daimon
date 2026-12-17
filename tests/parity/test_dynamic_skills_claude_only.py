"""Executable record: Dynamic skills load only in a Claude agent's chat session.

The skill loader reads the calling session's own record (`SessionSnapshot.loadable_skills`),
which only a chat turn's Managed Agents session keeps, under a Daimon credential that names
it. Gemini and OpenAI resolve Dynamic as On, and a session with no loader (a routine, agent
chat, the CLI, a shared thread, an agent whose Daimon tools are picked one by one) attaches
the skills as On, so no skill is ever left out.
"""

from __future__ import annotations

import uuid

from daimon.core.features.registry import DYNAMIC, DYNAMIC_KEYS, loads_skills_on
from daimon.core.features.session_identity import SessionIdentity

NO_LOADER_BACKENDS = ("gemini", "openai")
"""Backends where Dynamic runs as On (`loads_skills_on`)."""


def test_dynamic_runs_as_on_on_backends_without_the_loader() -> None:
    assert loads_skills_on("anthropic") and loads_skills_on(None)
    assert not any(loads_skills_on(backend) for backend in NO_LOADER_BACKENDS)


def test_a_session_without_the_loader_attaches_dynamic_skills_as_on() -> None:
    values = {key: DYNAMIC for key in DYNAMIC_KEYS if key.endswith("_skills")}
    identity = SessionIdentity(values, dynamic_skills=frozenset({str(uuid.uuid4())}))
    assert identity.agent_skills == "all", "no loader: the agent's own attach"
    assert not identity.loadable_skills((), (), frozenset()), "and nothing is loadable"

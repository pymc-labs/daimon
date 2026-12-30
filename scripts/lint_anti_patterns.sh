#!/usr/bin/env bash
# Grep-based test anti-pattern lint.
#
# Enforces the bans documented in guideline:testing on SDK-fake construction:
#   T1  MagicMock(id=...) returned as an SDK shape. Callers treat the mock's
#       .id as a real prefixed-string id; UUID coercion of that mock then
#       passes tests and crashes in production. Use the approved fake
#       (build_fake_anthropic from _ma_fake) or construct the real Beta-model
#       inline.
#   T2  model_construct(...) in test code skips Pydantic validation. To
#       exercise deliberately invalid input, put `# bad-input: <reason>`
#       on the same line as the call.
#   T3  AsyncMock(...) attached to <any-receiver>.beta.* — banned. Always go
#       transport-level via httpx.MockTransport. Receiver-agnostic: the old
#       pattern anchored on a receiver literally named `client`, which let
#       `anthropic_mock.beta.files.list = AsyncMock(...)` sail through.
#       Residue: exactly two expressions are allowlisted — the
#       agents.retrieve / environments.retrieve wirings on the bare
#       AsyncMock() Discord runtime builders in test_bot.py,
#       test_orchestration.py and test_bot_mention_routing.py. The exemption
#       ends when those builders move to build_fake_anthropic (see the
#       in-tree TODO in test_orchestration.py); any OTHER AsyncMock on a
#       .beta.* attribute in those files still fails.
#   T4  client.beta.{agents,environments}.list in production source — banned
#       (cross-tenant leak). Allowlisted: ma_index.py, ma.py (filtered-list homes).
#   T5  .beta.agents.create( outside the approved creation chokepoints — banned.
#       Every create must guarantee the base agent_toolset (via dump_agent_spec
#       or merge_default_agent_toolset); an agent without it 400s at session
#       create as soon as skills are attached ("skills require the read tool").
#       Allowlisted files apply one of the two; a new create site must do the
#       same before being added here.
#   T6  get_earliest_tenant anywhere — banned (oldest-tenant path retired)
#       (oldest-tenant path is retired).
#   T7  client.beta.skills.list in production source — banned outside ma_index.py
#       (the chokepoint). All skills listing must go through list_skills_strict or
#       list_skills_lenient which enforce truncation semantics.
#   T8  find_skills?_by_display_title( outside sanctioned canonical-title callers
#       — banned. Every allowlisted module builds its lookup title via
#       tenant_scoped_display_title. New callers must be vetted and added here.
#   T9  daimon.core._models imports under adapter test trees + tests/ (integration
#       + parity) — banned (SUITE-02, D-08). Tests must seed via daimon.testing
#       factories / store helpers, never raw ORM rows. Scoped to its OWN
#       T9_SEARCH_PATHS (not the shared SEARCH_PATHS above) so packages/core/tests
#       and packages/testing — which legitimately need ORM access — are never
#       scanned. The only sanctioned importer for schema DDL is
#       daimon.testing.db (outside T9_SEARCH_PATHS); no conftest is allowlisted.
#   T10 Local re-definitions of the shared daimon.testing builders — banned.
#       Definitions only (`def _?<name>(`), never calls or inline
#       `BetaManagedAgents*(...)` constructors, which stay legitimate when the
#       test is about the shape itself. The banned names are the helpers the
#       consolidation retired from per-tree copies: make_ma_agent,
#       make_fake_agent/environment/session, make_ma_environment,
#       make_agent_env_handler, build_turn_router, build_anthropic,
#       build_fake_anthropic, build_no_retry_anthropic, make_tarball,
#       make_fernet, make_archive_agent_handler, lifespan,
#       parse_jsonrpc(_response), call_tool_via_http, agent_response,
#       environment_response. Sanctioned homes: packages/testing/daimon/testing/
#       and packages/mux/mux/testing/ (shared packages), mcp/tests/hub/test_app.py
#       (a Starlette router lifespan), and apps/report-host/tests/conftest.py
#       (the report host must not import daimon).
#   T11 A driver refusal builder's name must not occur in another production
#       Python file. Match the literal word in every form, including strings,
#       fields, imports and comments; only its two driver packages may use it.
#   T12 Star imports in production Python are banned. Named imports keep
#       the source of each name visible.
#
# Each rule emits a list of file:line matches. Exits non-zero with the number
# of failing rules if any pattern is found outside an allow-list.
#
# Run locally with: bash scripts/lint_anti_patterns.sh
#

set -euo pipefail

shopt -s nullglob
ADAPTER_TESTS=(packages/adapters/*/tests)
SEARCH_PATHS=(
  packages/*/tests "${ADAPTER_TESTS[@]}" apps/*/tests
  tests qa/live/tests packages/testing packages/mux/mux/testing
)

# Core and shared test factories need ORM access. Only adapters and top-level
# tests are subject to T9.
T9_SEARCH_PATHS=("${ADAPTER_TESTS[@]}" tests)

# Scope: production source (T4 and future prod-only rules).
PROD_SEARCH_PATHS=(
  "packages/core/daimon"
  "packages/adapters/cli/daimon"
  "packages/adapters/discord/daimon"
  "packages/adapters/mcp/daimon"
  "packages/adapters/scheduler/daimon"
  "packages/adapters/slack/daimon"
)

# T11 and T12 scan every production package and app, not the narrower historical
# PROD_SEARCH_PATHS. Test support and migrations follow the repository's
# production-tree exclusions. The conformance double is under testing/.
mapfile -d '' -t ALL_PROD_PYTHON < <(
  for root in packages apps; do
    [ -d "$root" ] || continue
    find "$root" -type f -name '*.py' \
      ! -path '*/tests/*' ! -path '*/testing/*' \
      ! -path '*/alembic/*' ! -path '*/migrations/*' -print0
  done
)
mapfile -d '' -t OTHER_PROD_PYTHON < <(
  for root in packages apps; do
    [ -d "$root" ] || continue
    find "$root" -type f -name '*.py' \
      ! -path '*/tests/*' ! -path '*/testing/*' \
      ! -path '*/alembic/*' ! -path '*/migrations/*' \
      ! -path 'packages/mux/mux/drivers/openai/*' \
      ! -path 'packages/mux/mux/drivers/selfhosted/*' -print0
  done
)

# Files where each rule's match is acceptable (e.g. the fixture file itself
# that exports the approved alternative). Empty by default; the
# implementation phase can grow this allow-list with intent.
ALLOWLIST_T1=()  # MagicMock(id=...) for SDK shapes
# T2 residue: the unknown-discriminator-value regressions must prove the
# ACTUAL non-strict Anthropic SDK response parser (which does not enforce
# Literal discriminators) still lets an invalid native value through to our
# driver code; model_validate would already refuse it (extra_forbidden /
# literal_error) and silently defeat the regression it exists to prove.
# Content-level entries only — not the file, not the directory.
ALLOWLIST_T2=(
  'BetaManagedAgentsFileResourceConfig.model_construct(**payload)'
  'BetaManagedAgentsMemoryStoreResourceConfig.model_construct(**payload)'
  'BetaManagedAgentsGitHubRepositoryResourceConfig.model_construct(**payload)'
)
# T3 residue: the Discord runtime builders wire two retrieves onto a bare
# AsyncMock() client. Converting them to build_fake_anthropic is a real
# migration of ~4,400 lines of Discord tests (TODO in test_orchestration.py);
# out of scope for the Slack delivery work. Content-level entries (run_rule
# filters full path:line:content strings with grep -vF), so ONLY these two
# exact expressions are exempt — not the files, not the directory.
ALLOWLIST_T3=(
  'anthropic.beta.agents.retrieve = AsyncMock(return_value=ma_agent())'
  'anthropic.beta.environments.retrieve = AsyncMock(return_value=ma_environment())'
)
# Recovery export is intentionally workspace-wide, operator CLI only; it never
# serves a tenant-facing endpoint. All other list homes filter by tenant.
ALLOWLIST_T4=("ma_index.py" "ma.py" "core/defaults/platform_export.py")
# Approved agent-creation chokepoints: each guarantees the base agent_toolset
# via dump_agent_spec or merge_default_agent_toolset.
ALLOWLIST_T5=(
  "core/defaults/reconcile_agents.py"
  "mcp/tools/agents.py"
  "cli/commands/agents.py"
  "discord/agent_setup/write.py"
  "slack/agent_setup/write.py"
  "core/agent_fork.py"
  # preflight probe agents are archived immediately — never host sessions/skills.
  "core/defaults/preflight.py"
  # reader variant create/update both go through dump_agent_spec(reader_spec).
  "core/reader_agent.py"
)
# get_earliest_tenant is fully retired — the oldest-tenant
# path no longer exists anywhere. Zero allowlist: any occurrence fails.
ALLOWLIST_T6=()
# T7: skills.list chokepoint — only ma_index.py may call it directly.
# All other code must use list_skills_strict (write contexts) or list_skills_lenient
# (read contexts) from ma_index, which enforce truncation semantics.
ALLOWLIST_T7=("defaults/ma_index.py")
# T8: canonical-title lookup chokepoint — only the approved modules that build
# their lookup title via tenant_scoped_display_title may call find_skills?_by_display_title.
ALLOWLIST_T8=(
  "defaults/ma_index.py"
  "defaults/skills.py"
  "defaults/reconcile_skills.py"
  "skill_sync/orchestrator.py"
  "skills/sync.py"
  "skills/add.py"
  "mcp/tools/skills.py"
  "cli/commands/skills.py"
)
# T9: existing raw model imports to move to test factories or store helpers.
ALLOWLIST_T9=(
  "packages/adapters/teams/tests/test_credential_requests.py:"
  "packages/adapters/teams/tests/test_dispatch.py:"
  "packages/adapters/teams/tests/test_real_payloads.py:"
  "packages/adapters/teams/tests/test_setup_panel.py:"
  "packages/adapters/teams/tests/test_support.py:"
  "packages/adapters/teams/tests/test_tool_confirmation.py:"
  "packages/adapters/teams/tests/test_workflow_delivery.py:"
  "packages/adapters/web/tests/test_admin_dm_routes.py:"
  "packages/adapters/web/tests/test_admin_routes.py:"
  "packages/adapters/web/tests/test_agent_people_routes.py:"
  "packages/adapters/web/tests/test_artifact_hosting.py:"
  "packages/adapters/web/tests/test_profile_routes.py:"
  "packages/adapters/web/tests/test_workflows_routes.py:"
)
# T10: the only places a builder from the banned list may be defined. Path
# substrings (run_rule filters full path:line:content strings with grep -vF).
ALLOWLIST_T10=(
  "packages/testing/daimon/testing/"
  "packages/mux/mux/testing/"
  "packages/adapters/mcp/tests/hub/test_app.py"
  "apps/report-host/tests/conftest.py"
)
ALLOWLIST_T11=()

DIVIDER="------------------------------------------------------------------"
PASS=0
FAIL=0

run_rule() {
  local name="$1"; shift
  local description="$1"; shift
  local pattern="$1"; shift
  local -n paths=$1; shift
  local -n allow=$1; shift
  local allow_pattern="${1:-}"

  echo
  echo "[$name] $description"
  echo "$DIVIDER"

  local hits
  hits=$(grep -rnHE "$pattern" "${paths[@]}" </dev/null 2>/dev/null || true)
  if [ -z "$hits" ]; then
    echo "  no matches"
    PASS=$((PASS + 1))
    return
  fi
  local filtered="$hits"
  for allowed in "${allow[@]:-}"; do
    [ -z "$allowed" ] && continue
    filtered=$(echo "$filtered" | grep -vF "$allowed" || true)
  done
  if [ -n "$allow_pattern" ]; then
    filtered=$(echo "$filtered" | grep -vE "$allow_pattern" || true)
  fi
  if [ -z "$filtered" ]; then
    echo "  all matches were on the allow-list — clean"
    PASS=$((PASS + 1))
    return
  fi
  echo "$filtered" | sed 's/^/  /'
  local count
  count=$(echo "$filtered" | wc -l | tr -d ' ')
  echo
  echo "  $count match(es) — FAIL"
  FAIL=$((FAIL + 1))
}


echo "===================================================================="
echo " lint-anti-patterns"
echo "===================================================================="

# T1: MagicMock(id=...) for SDK return shapes.
# Matches both `MagicMock(id=uuid.uuid4())` and `MagicMock(id="agent_…")`.
run_rule "T1" \
  "Banned: MagicMock(id=...) used as SDK-shape return value" \
  '\bMagicMock\([^)]*\bid\s*=' \
  SEARCH_PATHS ALLOWLIST_T1

# T2: model_construct in tests needs a reason when supplying invalid input.
run_rule "T2" \
  "Banned: model_construct(...) (skips Pydantic validation)" \
  '\.model_construct\(' \
  SEARCH_PATHS ALLOWLIST_T2 '# bad-input:[[:blank:]]+[^[:space:]]'

# T3: AsyncMock on any receiver's .beta.* methods (receiver-agnostic).
run_rule "T3" \
  "Banned: AsyncMock attached to <any-receiver>.beta.* methods" \
  '\.beta\.[a-zA-Z_.]+\s*=\s*AsyncMock' \
  SEARCH_PATHS ALLOWLIST_T3

# T4: unfiltered agents/environments .list() in production source (cross-tenant leak).
# skills.list is banned separately by T6 — the chokepoint (ma_index.py).
run_rule "T4" \
  "Banned: unfiltered client.beta.{agents,environments}.list in production (cross-tenant leak)" \
  'client\.beta\.(agents|environments)\.list' \
  PROD_SEARCH_PATHS ALLOWLIST_T4

# T5: agents.create outside approved chokepoints (base-toolset guarantee).
run_rule "T5" \
  "Banned: .beta.agents.create( outside approved chokepoints (must guarantee base agent_toolset)" \
  '\.beta\.agents\.create\(' \
  PROD_SEARCH_PATHS ALLOWLIST_T5

# T6: get_earliest_tenant anywhere (oldest-tenant path fully retired).
run_rule "T6" \
  "Banned: get_earliest_tenant (oldest-tenant path is retired; resolve via derive_tenant_uuid)" \
  'get_earliest_tenant' \
  PROD_SEARCH_PATHS ALLOWLIST_T6

# T7: direct client.beta.skills.list in production source outside ma_index.py.
# All skills listing must go through list_skills_strict / list_skills_lenient
# in ma_index.py which enforce truncation semantics.
run_rule "T7" \
  "Banned: client.beta.skills.list outside ma_index.py (use list_skills_strict / list_skills_lenient)" \
  'client\.beta\.skills\.list' \
  PROD_SEARCH_PATHS ALLOWLIST_T7

# T8: find_skills?_by_display_title( outside sanctioned callers.
# Each allowlisted module builds its lookup title via tenant_scoped_display_title
# (mechanical enforcement). New callers must be vetted here.
run_rule "T8" \
  "Banned: find_skills?_by_display_title( outside sanctioned canonical-title callers" \
  'find_skills?_by_display_title\(' \
  PROD_SEARCH_PATHS ALLOWLIST_T8

# T9: daimon.core._models banned under adapter test trees + tests/ (SUITE-02, D-08).
# Uses its OWN T9_SEARCH_PATHS (excludes packages/core/tests + packages/testing).
run_rule "T9" \
  "Banned: daimon.core._models import under adapter/integration/parity test trees" \
  '(from daimon\.core(\.| import )_models\b|daimon\.core\._models\b)' \
  T9_SEARCH_PATHS ALLOWLIST_T9

# T10: local re-definitions of shared daimon.testing builders (definitions only).
run_rule "T10" \
  "Banned: re-defining a shared daimon.testing builder locally (import it from daimon.testing)" \
  'def _?(make_ma_agent|make_fake_agent|make_fake_environment|make_fake_session|make_ma_environment|make_agent_env_handler|build_turn_router|build_anthropic|build_fake_anthropic|build_no_retry_anthropic|make_tarball|make_fernet|make_archive_agent_handler|lifespan|parse_jsonrpc(_response)?|call_tool_via_http|agent_response|environment_response)\s*\(' \
  SEARCH_PATHS ALLOWLIST_T10

# T11: a method reference can be an attribute on any object, so only its
# spelling and its file's package determine whether it is allowed.
run_rule "T11" \
  "Banned: driver refusal builder name outside its driver packages" \
  'missing_capability_error|refuse_missing_capabilities' \
  OTHER_PROD_PYTHON ALLOWLIST_T11

# T12: parse imports so a line continuation cannot hide a star import.
echo
echo "[T12] Banned: star imports in production Python"
echo "$DIVIDER"
star_hits=$(python3 - "${ALL_PROD_PYTHON[@]}" <<'PY'
import ast
import sys
from pathlib import Path

for filename in sys.argv[1:]:
    source = Path(filename).read_text()
    for node in ast.walk(ast.parse(source, filename=filename)):
        if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names):
            print(f"{filename}:{node.lineno}:from {node.module} import *")
PY
)
if [ -n "$star_hits" ]; then
  echo "$star_hits" | sed 's/^/  /'
  echo
  echo "  $(echo "$star_hits" | wc -l | tr -d ' ') match(es) — FAIL"
  FAIL=$((FAIL + 1))
else
  echo "  no matches"
  PASS=$((PASS + 1))
fi


echo "$DIVIDER"
echo " Summary: $PASS rule(s) clean, $FAIL rule(s) failing"
echo "$DIVIDER"

exit "$FAIL"

#!/usr/bin/env bash
# Grep-based test anti-pattern lint.
#
# Enforces the bans documented in guideline:testing on SDK-fake construction:
#   T1  MagicMock(id=...) returned as an SDK shape. Callers treat the mock's
#       .id as a real prefixed-string id; UUID coercion of that mock then
#       passes tests and crashes in production. Use the approved fake
#       (build_fake_anthropic from _ma_fake) or construct the real Beta-model
#       inline.
#   T2  model_construct(...) anywhere in the test tree — banned (skips
#       Pydantic validation; produces silently-invalid objects).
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
#       (the shared package), mcp/tests/hub/test_app.py (a Starlette router
#       lifespan, not a harness copy) and apps/report-host/tests/conftest.py
#       (the report host must not import daimon).
#
# Each rule emits a list of file:line matches. Exits non-zero with the number
# of failing rules if any pattern is found outside an allow-list.
#
# Run locally with: bash scripts/lint_anti_patterns.sh
#

set -euo pipefail

# Scope: every test tree plus the shared daimon.testing package (T1-T3, T10).
SEARCH_PATHS=(
  "packages/adapters/discord/tests"
  "packages/adapters/cli/tests"
  "packages/adapters/mcp/tests"
  "packages/adapters/slack/tests"
  "packages/adapters/scheduler/tests"
  "packages/core/tests"
  "packages/testing"
  "tests"
  "apps/notebook-host/tests"
  "apps/report-host/tests"
)

# Scope: T9 only — adapter test trees + top-level integration/parity tests.
# Deliberately separate from SEARCH_PATHS above: SEARCH_PATHS includes
# packages/core/tests (needed by T1-T3), but packages/core/tests and
# packages/testing legitimately import daimon.core._models for ORM-backed
# test setup and factories, so T9 must never scan them.
T9_SEARCH_PATHS=(
  "packages/adapters/discord/tests"
  "packages/adapters/slack/tests"
  "packages/adapters/mcp/tests"
  "packages/adapters/cli/tests"
  "packages/adapters/scheduler/tests"
  "tests"
)

# Scope: production source (T4 and future prod-only rules).
PROD_SEARCH_PATHS=(
  "packages/core/daimon"
  "packages/adapters/cli/daimon"
  "packages/adapters/discord/daimon"
  "packages/adapters/mcp/daimon"
  "packages/adapters/scheduler/daimon"
  "packages/adapters/slack/daimon"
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
  # a workspace move copies an existing agent verbatim, base toolset included.
  "core/workspace_move_copy.py"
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
# T9: daimon.core._models is banned in adapter/integration/parity test trees
# (SUITE-02). Schema DDL lives in daimon.testing.db (outside T9_SEARCH_PATHS);
# rows are seeded through daimon.testing factories/store helpers. No conftest
# needs the ORM any more, so the allow-list is empty.
ALLOWLIST_T9=()
# T10: the only places a builder from the banned list may be defined. Path
# substrings (run_rule filters full path:line:content strings with grep -vF).
ALLOWLIST_T10=(
  "packages/testing/daimon/testing/"
  "packages/adapters/mcp/tests/hub/test_app.py"
  "apps/report-host/tests/conftest.py"
)

DIVIDER="------------------------------------------------------------------"
PASS=0
FAIL=0

run_rule() {
  local name="$1"; shift
  local description="$1"; shift
  local pattern="$1"; shift
  local -n allow=$1; shift

  echo
  echo "[$name] $description"
  echo "$DIVIDER"

  # Build grep --exclude-dir for allowlisted files. grep doesn't accept
  # file-level allowlists directly; we collect hits then filter.
  local hits
  hits=$(grep -rnE "$pattern" "${SEARCH_PATHS[@]}" 2>/dev/null || true)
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

run_rule_t9() {
  local name="$1"; shift
  local description="$1"; shift
  local pattern="$1"; shift
  local -n allow=$1; shift

  echo
  echo "[$name] $description"
  echo "$DIVIDER"

  local hits
  hits=$(grep -rnE "$pattern" "${T9_SEARCH_PATHS[@]}" 2>/dev/null || true)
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

run_rule_prod() {
  local name="$1"; shift
  local description="$1"; shift
  local pattern="$1"; shift
  local -n allow=$1; shift

  echo
  echo "[$name] $description"
  echo "$DIVIDER"

  local hits
  hits=$(grep -rnE "$pattern" "${PROD_SEARCH_PATHS[@]}" 2>/dev/null || true)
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
  ALLOWLIST_T1

# T2: model_construct anywhere in tests.
run_rule "T2" \
  "Banned: model_construct(...) (skips Pydantic validation)" \
  '\.model_construct\(' \
  ALLOWLIST_T2

# T3: AsyncMock on any receiver's .beta.* methods (receiver-agnostic).
run_rule "T3" \
  "Banned: AsyncMock attached to <any-receiver>.beta.* methods" \
  '\.beta\.[a-zA-Z_.]+\s*=\s*AsyncMock' \
  ALLOWLIST_T3

# T4: unfiltered agents/environments .list() in production source (cross-tenant leak).
# skills.list is banned separately by T6 — the chokepoint (ma_index.py).
run_rule_prod "T4" \
  "Banned: unfiltered client.beta.{agents,environments}.list in production (cross-tenant leak)" \
  'client\.beta\.(agents|environments)\.list' \
  ALLOWLIST_T4

# T5: agents.create outside approved chokepoints (base-toolset guarantee).
run_rule_prod "T5" \
  "Banned: .beta.agents.create( outside approved chokepoints (must guarantee base agent_toolset)" \
  '\.beta\.agents\.create\(' \
  ALLOWLIST_T5

# T6: get_earliest_tenant anywhere (oldest-tenant path fully retired).
run_rule_prod "T6" \
  "Banned: get_earliest_tenant (oldest-tenant path is retired; resolve via derive_tenant_uuid)" \
  'get_earliest_tenant' \
  ALLOWLIST_T6

# T7: direct client.beta.skills.list in production source outside ma_index.py.
# All skills listing must go through list_skills_strict / list_skills_lenient
# in ma_index.py which enforce truncation semantics.
run_rule_prod "T7" \
  "Banned: client.beta.skills.list outside ma_index.py (use list_skills_strict / list_skills_lenient)" \
  'client\.beta\.skills\.list' \
  ALLOWLIST_T7

# T8: find_skills?_by_display_title( outside sanctioned callers.
# Each allowlisted module builds its lookup title via tenant_scoped_display_title
# (mechanical enforcement). New callers must be vetted here.
run_rule_prod "T8" \
  "Banned: find_skills?_by_display_title( outside sanctioned canonical-title callers" \
  'find_skills?_by_display_title\(' \
  ALLOWLIST_T8

# T9: daimon.core._models banned under adapter test trees + tests/ (SUITE-02, D-08).
# Uses its OWN T9_SEARCH_PATHS (excludes packages/core/tests + packages/testing).
run_rule_t9 "T9" \
  "Banned: daimon.core._models import under adapter/integration/parity test trees" \
  '(from daimon\.core(\.| import )_models\b|daimon\.core\._models\b)' \
  ALLOWLIST_T9

# T10: local re-definitions of shared daimon.testing builders (definitions only).
run_rule "T10" \
  "Banned: re-defining a shared daimon.testing builder locally (import it from daimon.testing)" \
  'def _?(make_ma_agent|make_fake_agent|make_fake_environment|make_fake_session|make_ma_environment|make_agent_env_handler|build_turn_router|build_anthropic|build_fake_anthropic|build_no_retry_anthropic|make_tarball|make_fernet|make_archive_agent_handler|lifespan|parse_jsonrpc(_response)?|call_tool_via_http|agent_response|environment_response)\s*\(' \
  ALLOWLIST_T10


echo "$DIVIDER"
echo " Summary: $PASS rule(s) clean, $FAIL rule(s) failing"
echo "$DIVIDER"

exit "$FAIL"

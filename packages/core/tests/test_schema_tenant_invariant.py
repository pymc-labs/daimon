"""Systemic guard against the recurring cross-tenant-isolation bug class.

Three tenant-isolation incidents (#197 Slack thread-key map, #198 resolver
liveness, #199/#1 GitHub App installation token) share one root cause: a table
that holds tenant-owned data but has no ``tenant_id`` column, so a lookup by a
"unique-looking" key silently crosses tenants.

This test makes that class impossible to introduce silently. Every ORM table
must EITHER carry a ``tenant_id`` column OR be listed in
``_TENANT_ID_EXEMPT`` with a written reason. A new table with no ``tenant_id``
fails the test until someone justifies the exemption — turning "did anyone
think about tenancy for this table?" from tribal knowledge into a hard gate.

Being on the exempt list is NOT a clean bill of health: an entry can still be
a real bug (e.g. ``github_app_installations`` is exempt because tenant is
genuinely unknowable at GitHub-install time, yet its unfiltered
``get_for_repo`` is issue #1). The list documents WHY the column is absent and
what carries isolation instead; the store-level tenant filtering is what
actually enforces it.
"""

from __future__ import annotations

from daimon.core import _models

# Table name -> reason it legitimately has no tenant_id column.
# Adding a table here is a deliberate act: state what carries isolation instead.
_TENANT_ID_EXEMPT: dict[str, str] = {
    # Registration owns the tenant; ingress and dispatch verify its exact binding.
    "watch_capabilities": "globally unique watch_id FK to tenant-scoped registration",
    "watch_inbox": "globally unique watch_id FK to tenant-scoped registration",
    "watch_firings": "globally unique watch_id FK; dispatch verifies tenant and conversation binding",
    "watch_controls": "operator-only global/tenant/owner stop scopes; no tenant-facing enumeration",
    # One row per retention rule for the whole deployment: when a sweep last ran.
    "retention_runs": "sweep clock keyed by rule name; holds no tenant data",
    # The tenant identity table itself; its `id` IS the tenant_id.
    "tenants": "identity table — `id` is the tenant_id",
    # One row per running Discord worker process, not per tenant.
    "discord_worker_heartbeats": "process liveness for worker ownership; holds no tenant data",
    "message_workers": "one row per running chat process: its mode and heartbeat; holds no tenant data",
    "provider_key_cooldowns": "a provider API key's rate-limit wait per model; keyed by key digest, holds no tenant data",
    "selfhosted_harness_models": "a harness's own model list, one for every team whose setup names its address and token; holds no tenant data",
    "discord_gateway_lease": "one row per database: which process holds the Discord gateway; no tenant data",
    "space_release_seen": "one row per running process and its schema level; holds no tenant data",
    "space_schema_floor": "one row per database: the lowest schema level a process may run at",
    # Keyed by agent_id, which is uuid5(tenant_id, ma_agent_id) via
    # derive_agent_uuid — tenant-salted, so globally unique per tenant.
    "agent_google_binding": "keyed by tenant-salted agent_id (uuid5)",
    # GitHub-side concept: the install webhook carries no Daimon tenant, so
    # tenant is not knowable at install time. Isolation must be enforced by
    # the binding side (repo-access proven at bind). Unfiltered get_for_repo
    # is issue #1 — this exemption documents the structural gap, not safety.
    "github_app_installations": "no Daimon tenant at GitHub-install time; see #1",
    "github_installation_budget": (
        "deployment-wide GitHub installation quota; keyed by installation id and contains no tenant data"
    ),
    # A GitHub user can link accounts in several tenants; the user row is
    # deployment-wide. Account links inherit tenant isolation from accounts.id.
    "github_user_links": "deployment-wide GitHub user identity; tenant links live in account_github_links",
    "account_github_links": "keyed by account_id (globally unique, maps to one tenant)",
    "github_access_request_deliveries": "keyed by request_id (globally unique FK to a tenant-scoped request); store reads verify that request's tenant",
    "github_connect_flows": "keyed by random state hash and bound by FK to a tenant-scoped invitation",
    # A privacy deletion work item outlives the account it erases and may span
    # every tenant the account was linked to, so it lists its tenant ids rather
    # than belonging to one. Only the privacy purge writes it and only the
    # scheduler's erasure sweep reads it; nothing tenant-facing queries it.
    # Old Anthropic ID to new for a whole deployment moving workspaces; read only by
    # the operator command that copied the resources and rewrites references.
    "workspace_move_map": "deployment-wide old-to-new resource IDs; operator command only",
    "privacy_session_deletes": "one erasure job per deleted account; lists every linked tenant in tenant_ids",
    # The account fence for mux writers: a deleted account may have private state in
    # any tenant, and the fence must outlive the tenant the account was created in.
    "erased_account": "one bare account id per erased account; spans every tenant it was in",
    "erasure_work": (
        "deployment-wide receiver work survives tenant removal; the permanent "
        "account and exact receiver identify it; no tenant-facing access"
    ),
    # A web login groups one person's chat accounts across workspaces. Access
    # always joins through a tenant's web_identities row for an active member.
    "web_logins": "one web login spans every workspace its accounts reach",
    "web_login_accounts": "keyed by login_id; workspaces come from tenant-scoped web_identities",
    "erased_principal": "one bare principal id per erased account's principal; same reason",
    # Push delivery receipts and jobs are deployment-wide GitHub metadata, not
    # tenant data. Resync resolves each tenant's bindings and scoped credentials
    # at execution time from the canonical repository/ref.
    "github_push_deliveries": "global GitHub delivery IDs; no tenant or credential payload",
    "github_push_resyncs": "global canonical repo/ref work; bindings and credentials are tenant-scoped at execution",
    # An installation and its repository listing belong to the GitHub App
    # installation, before any Daimon tenant binds a repository. Refresh jobs
    # and webhook receipts contain only deployment-wide identifiers; tenant
    # clone authorization still requires the tenant-local recorded proof.
    "github_installation_reconciliations": "deployment-wide installation refresh state; tenant clone authorization remains proof-gated",
    "github_installation_deliveries": "deployment-wide GitHub delivery receipts; no tenant-owned payload",
    # Slack-native tables keyed by team_id, which is 1:1 with a tenant's
    # external_id (tenant = uuid5('slack', team_id)).
    "slack_bot_tokens": "keyed by team_id (1:1 with tenant external_id)",
    "slack_user_tokens": "keyed by team_id (1:1 with tenant external_id)",
    "slack_connect_prompts": "keyed by team_id (1:1 with tenant external_id)",
    "slack_event_dedup": "keyed by team_id (1:1 with tenant external_id)",
    # Account-scoped: account_id is a globally unique UUID that maps to exactly
    # one tenant. user_config cascades from accounts.
    "user_config": "keyed by account_id (globally unique, maps to one tenant)",
    # File-GC queue keyed by server-minted file_id; rows are transient and
    # reference no tenant-owned data beyond the opaque handle.
    "pending_file_deletes": "keyed by server-minted file_id; transient GC queue",
    "web_search_allowances": (
        "keyed by provider account and month; a deployment-wide count with no tenant data"
    ),
    "usage_reconcile_progress": (
        "keyed by MA session id (globally unique); its settle cursor and, for an agent-chat "
        "session, who drives it and where it came from, read only by that session id or grant"
    ),
    # A signed Stripe refund/dispute can arrive before Checkout completion.
    # The event has no tenant identity yet; the verified payment_intent links
    # it to the tenant-scoped credit when that credit is committed.
    "pending_payment_clawbacks": "keyed by verified Stripe event_id/payment_intent until the tenant credit exists",
    # Keyed by mapping_id, an FK to thread_sessions.id — a globally unique UUID
    # that belongs to exactly one tenant, and the only way a preparation is ever
    # looked up. The row holds no tenant-owned data of its own beyond opaque
    # MA handles, and it cascades away with the mapping.
    "session_preparations": "keyed by mapping_id (FK to thread_sessions.id, globally unique, one tenant)",
    # Cross-tenant BY DESIGN: links a CLI principal to a platform principal for
    # operator impersonation. Both endpoints are globally unique principal UUIDs.
    "principal_links": "cross-principal link table (both PKs globally unique UUIDs)",
    # FastMCP OAuthProxy state (client registrations, authorization codes,
    # upstream and issued tokens), keyed by (collection, key) and
    # Fernet-encrypted. A row belongs to one platform login, not a tenant; the
    # caller's tenant scope lives inside the issued token's claims, so
    # per-tenant isolation is enforced at request time by the hub middleware
    # rather than by a column.
    "hub_oauth_kv": "OAuthProxy login state keyed by (collection, key); tenant lives in the token claims, not the row",
    "file_grant_attempts": "keyed by grant_id (FK to file_grants.id, which names one tenant)",
    # Promo codes are created by the operator for the whole deployment and hold
    # no tenant data; each tenant's use of one is a promo_redemptions row, which
    # carries tenant_id.
    "company_data_switch": "one row for this install; holds no tenant data",
    "deployment_identity": "one row naming this install; holds no tenant data",
    "promo_codes": "deployment-level operator codes; per-tenant redemptions carry tenant_id",
}


def test_every_table_has_tenant_id_or_documented_exemption() -> None:
    """Every ORM table carries tenant_id or is a documented exemption.

    Catches the recurring bug class: a tenant-owned table with no tenant_id
    column, reachable by a non-globally-unique key.
    """
    offenders: list[str] = []
    for table in _models.Base.metadata.sorted_tables:
        has_tenant_id = "tenant_id" in {c.name for c in table.columns}
        if not has_tenant_id and table.name not in _TENANT_ID_EXEMPT:
            offenders.append(table.name)

    assert not offenders, (
        "these tables have no `tenant_id` column and no documented exemption in "
        "_TENANT_ID_EXEMPT — either add tenant_id or justify why isolation is "
        f"carried some other way: {sorted(offenders)}"
    )


def test_exemption_list_has_no_stale_entries() -> None:
    """Every exemption names a table that (a) exists and (b) still lacks tenant_id.

    Keeps the ledger honest: if a table gains a tenant_id column later, its
    now-obsolete exemption must be removed rather than masking a future table
    that shadows the same name.
    """
    tables = {t.name: t for t in _models.Base.metadata.sorted_tables}
    stale: list[str] = []
    for name in _TENANT_ID_EXEMPT:
        table = tables.get(name)
        if table is None:
            stale.append(f"{name} (table no longer exists)")
        elif "tenant_id" in {c.name for c in table.columns}:
            stale.append(f"{name} (now has tenant_id — drop the exemption)")

    assert not stale, f"stale entries in _TENANT_ID_EXEMPT: {stale}"

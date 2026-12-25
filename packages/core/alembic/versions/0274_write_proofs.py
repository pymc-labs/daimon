"""Keep a signed decision unique and make invalid approval states unrepresentable.

downgrade: destructive
schema: expand
"""

from alembic import op
from sqlalchemy import CheckConstraint, Column, DateTime, ForeignKey, Text, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0274_write_proofs"
down_revision = "0273_drop_helper_handoffs"
branch_labels = None
depends_on = None


_UNCERTAINTY_GUARD = (
    """
    CREATE FUNCTION guard_write_proof_uncertainty() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
        IF OLD.unconfirmed_at IS NOT NULL
           AND NEW.unconfirmed_at IS DISTINCT FROM OLD.unconfirmed_at THEN
            RAISE EXCEPTION 'a recorded uncertainty time is immutable'
                USING ERRCODE = 'check_violation', CONSTRAINT = 'ck_write_proofs_uncertainty';
        END IF;
        RETURN NEW;
    END;
    $$
    """,
    """
    CREATE TRIGGER write_proofs_guard_uncertainty
    BEFORE UPDATE OF unconfirmed_at ON write_proofs
    FOR EACH ROW EXECUTE FUNCTION guard_write_proof_uncertainty()
    """,
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "write_proofs",
        Column("id", UUID, primary_key=True, nullable=False),
        Column("tenant_id", UUID, ForeignKey("tenants.id", ondelete="CASCADE"), nullable=False),
        Column("account_id", UUID, ForeignKey("accounts.id", ondelete="CASCADE"), nullable=False),
        Column("platform_user_id", Text, nullable=False),
        Column("agent_id", UUID, nullable=False),
        Column("run_id", UUID, nullable=False),
        Column("decision_id", Text, nullable=False),
        Column("server", Text, nullable=False),
        Column("tool", Text, nullable=False),
        Column("arguments", Text, nullable=False),
        Column("evidence", JSONB, nullable=False),
        Column("card", JSONB, nullable=False),
        Column("status", Text, nullable=False),
        Column("created_at", DateTime(timezone=True), nullable=False),
        Column("expires_at", DateTime(timezone=True), nullable=False),
        Column("answered_at", DateTime(timezone=True), nullable=True),
        Column("claimed_at", DateTime(timezone=True), nullable=True),
        Column("finished_at", DateTime(timezone=True), nullable=True),
        Column("unconfirmed_at", DateTime(timezone=True), nullable=True),
        Column("receipt", JSONB(none_as_null=True), nullable=True),
        UniqueConstraint("tenant_id", "run_id", "decision_id", name="uq_write_proofs_decision"),
        CheckConstraint(
            """
        status IN ('pending','approved','denied','expired','retired',
                   'claimed','done','failed','unconfirmed')
        AND ((claimed_at IS NOT NULL) = (status IN ('claimed','done','failed','unconfirmed')))
        AND ((finished_at IS NOT NULL)
             = (status IN ('denied','expired','retired','done','failed','unconfirmed')))
        AND (status != 'pending' OR answered_at IS NULL)
        AND (status NOT IN ('approved','denied','claimed','done','failed','unconfirmed')
             OR (answered_at IS NOT NULL AND card->'posted' = 'true'::jsonb))
        """,
            name="ck_write_proofs_states",
        ),
        CheckConstraint(
            """
        created_at < expires_at
        AND (answered_at IS NULL OR (created_at <= answered_at AND answered_at < expires_at))
        AND (claimed_at IS NULL OR (answered_at <= claimed_at AND claimed_at < expires_at))
        AND (finished_at IS NULL
             OR finished_at >= greatest(created_at, answered_at, claimed_at, unconfirmed_at))
        AND (status != 'unconfirmed'
             OR (unconfirmed_at IS NOT NULL AND unconfirmed_at = finished_at))
        AND (unconfirmed_at IS NULL
             OR (status IN ('unconfirmed','done','failed') AND unconfirmed_at >= claimed_at))
        """,
            name="ck_write_proofs_chronology",
        ),
        CheckConstraint(
            """
        (jsonb_typeof(card) = 'object' AND card - ARRAY['message_ids','posted'] = '{}'::jsonb
        AND jsonb_typeof(card->'posted') = 'boolean' AND jsonb_typeof(card->'message_ids') = 'array'
        AND NOT jsonb_path_exists(card, 'strict $.message_ids[*] ? (
            @.type() != "string" || !(@ like_regex "^[^[:space:][:cntrl:]]+$"))', '{}', true)
        AND (card->'posted' = 'false'::jsonb OR card->'message_ids' != '[]'::jsonb)) IS TRUE
        """,
            name="ck_write_proofs_card",
        ),
        CheckConstraint(
            """
        CASE WHEN status IN ('done','failed','unconfirmed') THEN (
            jsonb_typeof(receipt) = 'object' AND receipt - ARRAY['text','reason'] = '{}'::jsonb
            AND octet_length(receipt::text) <= 1048576
            AND (NOT receipt ? 'text' OR jsonb_typeof(receipt->'text') = 'string')
            AND (NOT receipt ? 'reason' OR (jsonb_typeof(receipt->'reason') = 'string'
                 AND receipt->>'reason' ~ '^[a-z][a-z0-9_]{0,63}$'))
        ) IS TRUE ELSE receipt IS NULL END
        """,
            name="ck_write_proofs_receipt",
        ),
        CheckConstraint(
            """
        (jsonb_typeof(evidence) = 'object'
        AND evidence - ARRAY['source','execution','attachment','authority','declaration']
            = '{}'::jsonb
        AND jsonb_typeof(evidence->'source') = 'object'
        AND (evidence->'source') - ARRAY['guild_id','parent_channel_id','thread_id',
              'message_id','provider_session_id','principal_id'] = '{}'::jsonb
        AND evidence #>> '{source,principal_id}' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        AND NOT jsonb_path_exists(jsonb_build_array(
            evidence #> '{source,guild_id}', evidence #> '{source,parent_channel_id}',
            evidence #> '{source,thread_id}', evidence #> '{source,message_id}',
            evidence #> '{source,provider_session_id}'),
            'strict $[*] ? (@.type() != "string" || !(@ like_regex "^[^[:space:][:cntrl:]]+$"))',
            '{}', true)
        AND jsonb_typeof(evidence->'execution') = 'object'
        AND (evidence->'execution') - ARRAY['origin_id','mapping_id','token_id',
              'recovery_deadline','attempt_digest'] = '{}'::jsonb
        AND evidence #>> '{execution,origin_id}' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        AND evidence #>> '{execution,mapping_id}' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        AND evidence #>> '{execution,token_id}' ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        AND evidence #>> '{execution,recovery_deadline}'
            ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{6})?Z$'
        AND pg_input_is_valid(evidence #>> '{execution,recovery_deadline}',
                              'timestamp with time zone')
        AND jsonb_typeof(evidence->'attachment') = 'object'
        AND (evidence->'attachment') - ARRAY['upstream_url','relay_url','registration_digest']
            = '{}'::jsonb
        AND NOT jsonb_path_exists(jsonb_build_array(
            evidence #> '{attachment,upstream_url}', evidence #> '{attachment,relay_url}'),
            'strict $[*] ? (@.type() != "string"
                || !(@ like_regex "^https://[^/@?#[:space:][:cntrl:]]+/[^?#[:space:][:cntrl:]]*$"
                    flag "i"))', '{}', true)
        AND strpos(evidence #>> '{attachment,upstream_url}', chr(92)) = 0
        AND strpos(evidence #>> '{attachment,relay_url}', chr(92)) = 0
        AND jsonb_typeof(evidence->'authority') = 'object'
        AND (evidence->'authority') - ARRAY['destination_key','authority_digest'] = '{}'::jsonb
        AND jsonb_typeof(evidence #> '{authority,destination_key}') = 'string'
        AND evidence #>> '{authority,destination_key}' ~ '^[^[:space:][:cntrl:]]+$'
        AND NOT jsonb_path_exists(jsonb_build_array(
            evidence #> '{execution,attempt_digest}',
            evidence #> '{attachment,registration_digest}',
            evidence #> '{authority,authority_digest}'),
            'strict $[*] ? (@.type() != "string"
                || !(@ like_regex "^[A-Za-z0-9_-]{42}[AEIMQUYcgkosw048]$"))', '{}', true)
        AND jsonb_typeof(evidence->'declaration') = 'object'
        AND (evidence->'declaration') - ARRAY['kind','cannot_undo'] = '{}'::jsonb
        AND evidence #>> '{declaration,kind}' IN ('write','needs_a_person')
        AND jsonb_typeof(evidence #> '{declaration,cannot_undo}') = 'boolean') IS TRUE
        """,
            name="ck_write_proofs_evidence",
        ),
    )
    op.create_index(
        "ix_write_proofs_run_tool", "write_proofs", ["tenant_id", "run_id", "server", "tool"]
    )
    op.create_index(
        "ix_write_proofs_expiry",
        "write_proofs",
        ["expires_at", "id"],
        postgresql_where=text("status IN ('pending','approved')"),
    )
    op.create_index(
        "ix_write_proofs_claim",
        "write_proofs",
        ["claimed_at", "id"],
        postgresql_where=text("status = 'claimed'"),
    )
    op.create_index("ix_write_proofs_account", "write_proofs", ["account_id"])
    op.create_index(
        "ix_write_proofs_principal",
        "write_proofs",
        ["tenant_id", text("(evidence #>> '{source,principal_id}')")],
    )
    op.create_index("ix_write_proofs_agent", "write_proofs", ["tenant_id", "agent_id"])
    op.create_index(
        "ix_write_proofs_retention",
        "write_proofs",
        ["finished_at", "id"],
        postgresql_where=text("finished_at IS NOT NULL"),
    )

    for statement in _UNCERTAINTY_GUARD:
        op.execute(statement)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_table("write_proofs")
    op.execute("DROP FUNCTION guard_write_proof_uncertainty()")

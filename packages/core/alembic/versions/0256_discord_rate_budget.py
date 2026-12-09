"""discord_rate_budget: one rate budget per Discord bot, shared by the background clients.

The clients that read a Discord server in the background take a token from a bucket before
each request, one bucket per bot and draw class (`discord_rate_buckets`), honour the
cooldowns a 429 answer writes (`discord_rate_cooldowns`, the whole bot or one route), and
stop while the bot has met too many refused answers lately (`discord_rate_refusals`, a count
per minute). Every row is keyed by the bot's Discord user id, never by its token: a CHECK
refuses anything else, and each function refuses it first without repeating it.

Three functions do all the work: `discord_budget_take`, `discord_budget_cool` and
`discord_budget_refused`; `daimon.core.limits.discord_budget` calls them. Each is SECURITY
DEFINER, owned by this migration's login (main's, which owns the tables), names every object
by its schema and searches only pg_catalog, then pg_temp. Each takes the time it acts at as
`_now`, the database's clock when it is left out or NULL. The store's write group may run
them; PUBLIC may not, and no role of the store's holds any right on the tables. Main's login
owns them and so runs the functions as their owner.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0256_discord_rate_budget"
down_revision: str | None = "0255_turn_origin_started_by"
branch_labels: str | None = None
depends_on: str | None = None

# A bot is keyed by its Discord user id, a snowflake of 15 to 21 numerals (`^[0-9]{15,21}$`,
# as `daimon.core.limits.discord_budget.BOT_ID`); a token never is. Each function refuses
# another key first, without naming it: a token sent here by mistake must not reach a log
# through the error. The refusal window is ten minutes, as `REFUSAL_WINDOW` there; a minute's
# row counts while any part of that minute is inside it. Only 401, 403 and 429 count.

TABLES = ("discord_rate_buckets", "discord_rate_cooldowns", "discord_rate_refusals")
FUNCTIONS = (
    "public.discord_budget_take(text, text, text, double precision, double precision, integer, "
    "timestamptz)",
    "public.discord_budget_cool(text, text, double precision, timestamptz)",
    "public.discord_budget_refused(text, integer, timestamptz, integer)",
)

_TABLES = (
    """CREATE TABLE public.discord_rate_buckets (
  bot_id text NOT NULL CHECK (bot_id ~ '^[0-9]{15,21}$'),
  draw text NOT NULL CHECK (draw IN ('sync', 'backfill')),
  tokens double precision NOT NULL,
  refilled_at timestamptz NOT NULL,
  PRIMARY KEY (bot_id, draw))""",
    # `scope` is 'global' or a route key (`route_key`): a route and its channel.
    """CREATE TABLE public.discord_rate_cooldowns (
  bot_id text NOT NULL CHECK (bot_id ~ '^[0-9]{15,21}$'),
  scope text NOT NULL CHECK (scope <> ''),
  until timestamptz NOT NULL,
  PRIMARY KEY (bot_id, scope))""",
    """CREATE TABLE public.discord_rate_refusals (
  bot_id text NOT NULL CHECK (bot_id ~ '^[0-9]{15,21}$'),
  minute timestamptz NOT NULL,
  count integer NOT NULL CHECK (count > 0),
  PRIMARY KEY (bot_id, minute))""",
)

# The take, with the bucket's row locked: too many refusals lately; a cooldown on the whole
# bot; one on the route; else the bucket refills at `_rate` up to `_burst` and gives a token,
# or says how long until the next.
_TAKE = """CREATE FUNCTION public.discord_budget_take(
  _bot text, _draw text, _route text, _rate double precision, _burst double precision,
  _refusal_limit integer, _now timestamptz DEFAULT pg_catalog.clock_timestamp())
  RETURNS TABLE (wait double precision, why text)
  LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  n timestamptz := coalesce(_now, pg_catalog.clock_timestamp());
  b public.discord_rate_buckets;
  refusals bigint;
  cooled timestamptz;
  t double precision;
BEGIN
  IF _bot IS NULL OR _bot !~ '^[0-9]{15,21}$' THEN
    RAISE EXCEPTION USING ERRCODE = 'check_violation',
      MESSAGE = 'A Discord rate budget is keyed by the bot''s user id, and this is not one.';
  END IF;
  IF _draw IS NULL OR _draw NOT IN ('sync', 'backfill') THEN
    RAISE EXCEPTION USING ERRCODE = 'check_violation',
      MESSAGE = format('A draw is sync or backfill, not %L.', _draw);
  END IF;
  IF NOT (_rate > 0 AND _rate < 'Infinity' AND _burst >= 1 AND _burst < 'Infinity'
          AND _refusal_limit > 0) THEN
    RAISE EXCEPTION USING ERRCODE = 'check_violation',
      MESSAGE = 'A share has a rate above 0, a burst of at least 1 and a refusal limit above 0.';
  END IF;
  INSERT INTO public.discord_rate_buckets (bot_id, draw, tokens, refilled_at)
    VALUES (_bot, _draw, _burst, n) ON CONFLICT (bot_id, draw) DO NOTHING;
  SELECT * INTO b FROM public.discord_rate_buckets x
   WHERE x.bot_id = _bot AND x.draw = _draw FOR UPDATE;
  SELECT coalesce(sum(r.count), 0) INTO refusals FROM public.discord_rate_refusals r
   WHERE r.bot_id = _bot AND r.minute + interval '1 minute' > n - interval '10 minutes';
  IF refusals >= _refusal_limit THEN
    wait := 60; why := 'refusals'; RETURN NEXT; RETURN;
  END IF;
  SELECT c.until INTO cooled FROM public.discord_rate_cooldowns c
   WHERE c.bot_id = _bot AND c.scope = 'global';
  IF cooled > n THEN
    wait := extract(epoch FROM cooled - n); why := 'global'; RETURN NEXT; RETURN;
  END IF;
  IF _route IS NOT NULL THEN
    SELECT c.until INTO cooled FROM public.discord_rate_cooldowns c
     WHERE c.bot_id = _bot AND c.scope = _route;
    IF cooled > n THEN
      wait := extract(epoch FROM cooled - n); why := 'route'; RETURN NEXT; RETURN;
    END IF;
  END IF;
  t := least(_burst, b.tokens + _rate * CAST(extract(epoch FROM
         greatest(n - b.refilled_at, interval '0')) AS double precision));
  IF t >= 1 THEN
    UPDATE public.discord_rate_buckets x SET tokens = t - 1,
      refilled_at = greatest(b.refilled_at, n) WHERE x.bot_id = _bot AND x.draw = _draw;
    wait := 0; why := 'granted'; RETURN NEXT; RETURN;
  END IF;
  UPDATE public.discord_rate_buckets x SET tokens = t, refilled_at = greatest(b.refilled_at, n)
   WHERE x.bot_id = _bot AND x.draw = _draw;
  -- A bucket refilled ahead of `n` (the clock went back) refills only from then.
  wait := (1 - t) / _rate + CAST(extract(epoch FROM
            greatest(b.refilled_at - n, interval '0')) AS double precision);
  why := 'bucket'; RETURN NEXT;
END $$"""

# A cooldown only ever extends: a shorter 429 written after a longer one leaves the longer.
# The bot's cooldowns already over are deleted, so the rows stay as many as the live ones.
_COOL = """CREATE FUNCTION public.discord_budget_cool(
  _bot text, _scope text, _seconds double precision,
  _now timestamptz DEFAULT pg_catalog.clock_timestamp())
  RETURNS void LANGUAGE plpgsql VOLATILE SECURITY DEFINER
  SET search_path = pg_catalog, pg_temp AS $$
DECLARE n timestamptz := coalesce(_now, pg_catalog.clock_timestamp());
BEGIN
  IF _bot IS NULL OR _bot !~ '^[0-9]{15,21}$' THEN
    RAISE EXCEPTION USING ERRCODE = 'check_violation',
      MESSAGE = 'A Discord rate budget is keyed by the bot''s user id, and this is not one.';
  END IF;
  IF _scope IS NULL OR _scope = '' THEN
    RAISE EXCEPTION USING ERRCODE = 'check_violation',
      MESSAGE = 'A cooldown is global or on a route.';
  END IF;
  DELETE FROM public.discord_rate_cooldowns c WHERE c.bot_id = _bot AND c.until <= n;
  IF NOT (_seconds > 0 AND _seconds < 'Infinity') THEN
    RETURN;
  END IF;
  INSERT INTO public.discord_rate_cooldowns AS c (bot_id, scope, until)
    VALUES (_bot, _scope, n + _seconds * interval '1 second')
  ON CONFLICT (bot_id, scope) DO UPDATE SET until = greatest(c.until, excluded.until);
END $$"""

# `_count` refused answers in the minute `_now` falls in, added in one upsert however many; the
# bot's minutes wholly outside the window are deleted. Any other status, or a count below one,
# counts nothing.
_REFUSED = """CREATE FUNCTION public.discord_budget_refused(
  _bot text, _status integer, _now timestamptz DEFAULT pg_catalog.clock_timestamp(),
  _count integer DEFAULT 1)
  RETURNS void LANGUAGE plpgsql VOLATILE SECURITY DEFINER
  SET search_path = pg_catalog, pg_temp AS $$
DECLARE n timestamptz := coalesce(_now, pg_catalog.clock_timestamp());
BEGIN
  IF _bot IS NULL OR _bot !~ '^[0-9]{15,21}$' THEN
    RAISE EXCEPTION USING ERRCODE = 'check_violation',
      MESSAGE = 'A Discord rate budget is keyed by the bot''s user id, and this is not one.';
  END IF;
  IF _status IS NULL OR _status NOT IN (401, 403, 429) OR _count IS NULL OR _count < 1 THEN
    RETURN;
  END IF;
  INSERT INTO public.discord_rate_refusals AS r (bot_id, minute, count)
    VALUES (_bot, date_bin(interval '1 minute', n, timestamptz '2000-01-01 00:00:00+00'), _count)
  ON CONFLICT (bot_id, minute) DO UPDATE SET count = r.count + excluded.count;
  DELETE FROM public.discord_rate_refusals r
   WHERE r.bot_id = _bot AND r.minute + interval '1 minute' <= n - interval '10 minutes';
END $$"""


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    write = f"{_prefix()}daimon_data_write"
    for statement in _TABLES:
        op.execute(statement)
    op.execute(_TAKE)
    op.execute(_COOL)
    op.execute(_REFUSED)
    for function in FUNCTIONS:
        op.execute(f"REVOKE ALL ON FUNCTION {function} FROM PUBLIC")
        op.execute(f"GRANT EXECUTE ON FUNCTION {function} TO {write}")


def downgrade() -> None:
    """Drops the three functions and the three tables with their rows: the budget starts full
    and with no cooldown when the upgrade runs again."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    for function in FUNCTIONS:
        op.execute(f"DROP FUNCTION {function}")
    for table in reversed(TABLES):
        op.execute(f"DROP TABLE public.{table}")

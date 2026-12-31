# Test chat scenarios

The offline tests use simulated responses. They need no live accounts or network access.

```bash
uv run pytest qa/live/tests -n 2
```

## Configure and validate

```bash
uv sync --all-extras --all-packages
uv run python -m qa.live example-config --config qa/live/config.local.json
uv run python -m qa.live validate --catalog /path/to/catalog
```

Before any live run, set `DAIMON_QA_SCOPE_FILE` to a JSON file kept outside this repository:

```json
{"staging_guild_id": "...", "staging_category_id": "...", "staging_project": "...", "prod_guild_ids": []}
```

Live QA refuses to run without it, and an empty `prod_guild_ids` refuses every production run.
The entry point prints only the error's type, so a `ValidationError` or `ValueError` at start
usually means this file.

Validate your catalog before a live test. Use isolated test accounts, a disposable
channel and synthetic messages. A live run can post messages, change settings and use
paid provider resources. Keep deployment identifiers, credentials, schedules and
run evidence outside the repository. Review the runner’s help for the available commands.

```bash
uv run python -m qa.live --help
```

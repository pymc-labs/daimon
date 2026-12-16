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

Validate your catalog before a live test. Use isolated test accounts, a disposable
channel and synthetic messages. A live run can post messages, change settings and use
paid provider resources. Keep deployment identifiers, credentials, schedules and
run evidence outside the repository. Review the runner’s help for the available commands.

```bash
uv run python -m qa.live --help
```

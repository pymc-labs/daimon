"""Typer root + sub-app wiring."""

from __future__ import annotations

import importlib.metadata
import io
import sys
import traceback

import click
import typer
from daimon.adapters.cli.commands.admins import admins_app
from daimon.adapters.cli.commands.agents import agents_app
from daimon.adapters.cli.commands.artifacts import artifacts_app
from daimon.adapters.cli.commands.audit import audit_app
from daimon.adapters.cli.commands.backup import backup_app
from daimon.adapters.cli.commands.channels import channels_app
from daimon.adapters.cli.commands.company_data import company_data_app
from daimon.adapters.cli.commands.config import config_app
from daimon.adapters.cli.commands.connections import connections_app
from daimon.adapters.cli.commands.context_provider import context_provider_app
from daimon.adapters.cli.commands.crypto import crypto_app
from daimon.adapters.cli.commands.cutover import cutover_app
from daimon.adapters.cli.commands.defaults import defaults_app
from daimon.adapters.cli.commands.deployment import deployment_app
from daimon.adapters.cli.commands.dm import dm_app
from daimon.adapters.cli.commands.environments import environments_app
from daimon.adapters.cli.commands.evals import evals_app
from daimon.adapters.cli.commands.features import features_app
from daimon.adapters.cli.commands.github import github_app
from daimon.adapters.cli.commands.help import help_app
from daimon.adapters.cli.commands.issues import issues_app
from daimon.adapters.cli.commands.leads import leads_app
from daimon.adapters.cli.commands.mcp import mcp_app
from daimon.adapters.cli.commands.memory import memory_app
from daimon.adapters.cli.commands.monitoring import monitoring_app
from daimon.adapters.cli.commands.notebook import notebook_app
from daimon.adapters.cli.commands.openai import PROVIDER_NAME, openai_app
from daimon.adapters.cli.commands.promo import promo_app
from daimon.adapters.cli.commands.routines import routines_app
from daimon.adapters.cli.commands.selfhosted import selfhosted_app
from daimon.adapters.cli.commands.sessions import sessions_app
from daimon.adapters.cli.commands.skills import skills_app
from daimon.adapters.cli.commands.smoke import smoke_command
from daimon.adapters.cli.commands.spaces import spaces_app
from daimon.adapters.cli.commands.support import support_app
from daimon.adapters.cli.commands.tags import tags_app
from daimon.adapters.cli.commands.tenants import tenants_app
from daimon.adapters.cli.commands.usage import usage_app
from daimon.adapters.cli.commands.watches import watches_app
from daimon.adapters.cli.commands.who_answers import who_answers_command
from daimon.adapters.cli.commands.workflows import workflows_app
from daimon.adapters.cli.commands.workflows_ops import ops_app
from daimon.adapters.cli.logging import configure_bootstrap_logging
from daimon.adapters.cli.run.command import run_command
from daimon.core.db import MIGRATE_HINT, is_unmigrated
from daimon.core.observability import install_log_redaction, redact_text

# Typer's pretty exceptions print frame locals and raw messages; unhandled
# errors go through `main` instead, which prints a redacted traceback.
app = typer.Typer(help="Daimon CMA CLI", pretty_exceptions_enable=False)
app.add_typer(agents_app, name="agents")
app.add_typer(admins_app, name="admins")
app.add_typer(backup_app, name="backup")
app.add_typer(channels_app, name="channels")
app.add_typer(company_data_app, name="company-data")
app.add_typer(deployment_app, name="deployment")
app.add_typer(environments_app, name="environments")
app.add_typer(evals_app, name="evals")
app.add_typer(tenants_app, name="tenants")
app.add_typer(usage_app, name="usage")
app.add_typer(audit_app, name="audit")
app.add_typer(artifacts_app, name="artifacts")
app.add_typer(issues_app, name="issues")
app.add_typer(monitoring_app, name="monitoring")
app.add_typer(sessions_app, name="sessions")
app.add_typer(config_app, name="config")
app.add_typer(crypto_app, name="crypto")
app.add_typer(context_provider_app, name="context-provider")
app.add_typer(defaults_app, name="defaults")
app.add_typer(skills_app, name="skills")
app.add_typer(help_app, name="help")
app.add_typer(mcp_app, name="mcp")
app.add_typer(leads_app, name="leads")
app.add_typer(memory_app, name="memory")
app.add_typer(notebook_app, name="notebook")
app.add_typer(openai_app, name=PROVIDER_NAME)
app.add_typer(selfhosted_app, name="selfhosted")
app.add_typer(promo_app, name="promo")
app.add_typer(github_app, name="github")
app.add_typer(routines_app, name="routines")
app.add_typer(watches_app, name="watches")
workflows_app.add_typer(ops_app)
app.add_typer(workflows_app, name="workflows")
app.add_typer(tags_app, name="tags")
app.add_typer(features_app, name="features")
app.add_typer(dm_app, name="dm")
app.add_typer(connections_app, name="connections")
app.add_typer(support_app, name="support")
# Filled by their own modules, hidden until they have commands.
app.add_typer(spaces_app, name="spaces")
app.add_typer(cutover_app, name="cutover")
app.command("run")(run_command)
app.command("smoke")(smoke_command)
app.command("who-answers")(who_answers_command)


@app.callback()
def root() -> None:
    # Every command logs through the redacting bootstrap chain (no frame
    # locals); unhandled exceptions are rendered by `main`, redacted.
    configure_bootstrap_logging()
    install_log_redaction()


@app.command("version")
def version_command() -> None:
    version = importlib.metadata.version("daimon-adapter-cli")
    typer.echo(f"daimon {version}")


def main() -> None:
    """Console-script entry point: `daimon`.

    Usage errors and unhandled exceptions are printed redacted (no frame
    locals, credential text removed); exit codes are kept (2 for usage, 1
    for an unhandled error).
    """
    try:
        rc = app(standalone_mode=False)
    except click.exceptions.Exit as exc:
        raise SystemExit(exc.exit_code) from None
    except click.exceptions.Abort:
        print("Aborted!", file=sys.stderr)
        raise SystemExit(1) from None
    except click.ClickException as exc:
        buffer = io.StringIO()
        exc.show(file=buffer)
        print(redact_text(buffer.getvalue()), file=sys.stderr, end="")
        raise SystemExit(exc.exit_code) from None
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException as exc:
        if is_unmigrated(exc):
            print(MIGRATE_HINT, file=sys.stderr)
            raise SystemExit(1) from None
        trace = "".join(traceback.format_exception(exc))
        print(redact_text(trace), file=sys.stderr, end="")
        raise SystemExit(1) from None
    # Without standalone mode a command's typer.Exit(code=N) comes back as
    # the return value; keep it as the process exit code.
    if isinstance(rc, int) and rc:
        raise SystemExit(rc)


if __name__ == "__main__":
    main()

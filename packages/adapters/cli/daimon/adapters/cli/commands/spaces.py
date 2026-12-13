"""`daimon spaces`: see and apply a workspace's Spaces.

Hidden until it has commands. It runs whatever the `spaces` switch says: an operator checks
and stages Spaces before switching them on.
"""

from __future__ import annotations

import typer

spaces_app = typer.Typer(
    help="See, check and apply a workspace's Spaces.", hidden=True, no_args_is_help=True
)

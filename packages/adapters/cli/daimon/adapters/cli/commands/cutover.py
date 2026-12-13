"""`daimon cutover`: the one-time steps that move a workspace onto Spaces and built-in tools.

Hidden until it has commands. It runs whatever the switches say: these steps come before
an operator switches them on.
"""

from __future__ import annotations

import typer

cutover_app = typer.Typer(
    help="Copy keys and links, reword saved text, and export the old archive.",
    hidden=True,
    no_args_is_help=True,
)

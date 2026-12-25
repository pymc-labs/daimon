"""A provider session's output files, as `daimon.core.output_runtime.ArtifactOutputRuntime`
lists, reads and deletes them."""

from __future__ import annotations

import mimetypes

from daimon.core.output_runtime import SessionOutput


class SessionOutputs:
    """The files an agent left in its session's outputs, by name; a delete removes one."""

    session_id = "session-1"
    settles = False
    skipped_output_entries: tuple[tuple[str, str], ...] = ()

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = dict(files)

    async def list_outputs(self) -> tuple[SessionOutput, ...]:
        return tuple(
            SessionOutput(name, name, mimetypes.guess_type(name)[0] or "", len(content))
            for name, content in self.files.items()
        )

    async def read_output(self, output_id: str) -> bytes:
        return self.files[output_id]

    async def delete_output(self, output_id: str) -> None:
        self.files.pop(output_id, None)

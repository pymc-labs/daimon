"""Safe error categories carried in the wire journal."""

from pydantic import JsonValue


class HarnessError(Exception):
    """`sent` is True only on a model request failure after the request may have left."""

    def __init__(self, kind: str, message: str, *, sent: bool = False) -> None:
        super().__init__(message)
        self.kind = kind
        self.sent = sent


class ToolErrorResult(Exception):
    """A tool finished with an error result whose content the model should read."""

    def __init__(self, output: JsonValue) -> None:
        super().__init__("tool returned an error result")
        self.output = output

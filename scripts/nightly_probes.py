"""Run the read-only probes and report their verdicts in the Actions summary."""

import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

PROBES = Path(__file__).resolve().parents[1] / "probes/read"


def ask(probe: Path, timeout: float = 60) -> tuple[int, str]:
    try:
        done = subprocess.run(
            [sys.executable, str(probe)], capture_output=True, encoding="utf-8", timeout=timeout
        )
        code = done.returncode
        if code not in (0, 2, 3):
            return 1, f"broken probe: exit status {code}"
        records = [json.loads(line) for line in done.stdout.splitlines()]
        match records:
            case [{"cannot_ask": str(reason)} as record] if (
                code == 2 and reason.strip() and len(record) == 1
            ):
                return 2, f"warning: could not ask: {reason}"
        changes = []
        for record in records:
            match record:
                case {"fact": str(fact), "same": bool(same), "seen": seen} if (
                    fact.strip() and "cannot_ask" not in record
                ):
                    if not same:
                        changes.append(f"{fact} = {json.dumps(seen, ensure_ascii=False)}")
                case _:
                    break
        else:
            if records and code == (3 if changes else 0):
                return code, "changed: " + ", ".join(changes) if changes else "unchanged"
    except subprocess.TimeoutExpired:
        return 1, "broken probe: timed out"
    except (OSError, ValueError, RecursionError):
        return 1, "broken probe: could not read probe output"
    return 1, f"broken probe: output disagrees with exit status {code}"


def cell(value: str) -> str:
    """Render outside text on one line as literal text in both the table and the log."""
    text = " ".join(value[:500].split()) + ("…" if len(value) > 500 else "")
    return re.sub(r"[^\w .-]", lambda char: f"&#{ord(char[0])};", text)


def main(folder: Path = PROBES, *, retry_after: float = 30) -> int:
    rows = ["| Probe | Result |", "| --- | --- |"]
    failed = False
    for probe in sorted(folder.glob("*.py")):
        code, result = ask(probe)
        if code == 2:
            time.sleep(retry_after)
            code, result = ask(probe)
        rows.append(f"| {cell(probe.stem)} | {cell(result)} |")
        failed |= code in (1, 3)
    if len(rows) == 2:
        rows.append("| — | broken probe: no read-only probes found |")
        failed = True
    table = "\n".join(rows) + "\n"
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        Path(summary).write_text(table, encoding="utf-8")
    print(table, end="")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())

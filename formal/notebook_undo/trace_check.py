"""Replay real host runs through the model: python trace_check.py <traces.json> <tla2tools.jar>.

The runs come from apps/notebook-host/tests/test_take_back.py, run without
parallel workers (``-n 0``) and with NOTEBOOK_UNDO_TRACES=<traces.json>. The
file names every run the test module defines (``expected``) and every run it
recorded (``runs``); the replay refuses a file where the two sets differ or a
run id repeats, so a partial or overwritten file never passes as complete.
Runs are checked in groups of the same model constants (data link, editor).
Prints how many runs the model accepts; exits 1 with the first rejected run
and step otherwise.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any, cast

HERE = Path(__file__).parent
SAFE = {
    "TakeBackByName": "FALSE", "CommitChecksBack": "TRUE", "PruneAtExpiry": "FALSE",
    "DecideFromHistory": "FALSE", "RestoreOnFail": "TRUE", "BootMarksLost": "TRUE",
    "Redrive": "TRUE", "WithAdmin": "TRUE", "RecordOnTakeBack": "TRUE", "AtomicQuery": "TRUE",
    "KeepUntilAck": "TRUE", "WithData": "FALSE", "DataRule": '"generation"',
    "DataIat": '"after"', "EditorG2": "FALSE", "UnregisterEarly": "FALSE",
    "MarkerKeepsRecord": "TRUE", "BootFinishesTakeBack": "TRUE", "StartChecksBack": "TRUE",
}  # fmt: skip


def tla(value: object) -> str:
    if isinstance(value, dict):
        items = cast("dict[str, object]", value).items()
        return "[" + ", ".join(f"{k} |-> {tla(v)}" for k, v in items) + "]"
    if isinstance(value, list):
        return "<<" + ", ".join(tla(v) for v in cast("list[object]", value)) + ">>"
    return json.dumps(value)


def check_ids(evidence: dict[str, list[Any]]) -> list[dict[str, Any]]:
    runs = cast("list[dict[str, Any]]", evidence["runs"])
    ids = Counter(str(r["id"]) for r in runs)
    twice = sorted(i for i, n in ids.items() if n > 1)
    expected = {str(e) for e in evidence["expected"]}
    missing, extra = sorted(expected - set(ids)), sorted(set(ids) - expected)
    if twice or missing or extra:
        raise SystemExit(f"run ids differ: repeated {twice}, missing {missing}, unexpected {extra}")
    return runs


def replay(runs: list[dict[str, Any]], consts: dict[str, bool], jar: str) -> str:
    with tempfile.TemporaryDirectory(prefix="notebook-undo-trace-") as tmp:
        work = Path(tmp)
        for name in ("NotebookUndo.tla", "TraceCheck.tla"):
            (work / name).write_text((HERE / name).read_text())
        values = {**SAFE, **{k: "TRUE" if v else "FALSE" for k, v in consts.items()}}
        lines = "".join(f"CONSTANT {k} = {v}\n" for k, v in values.items())
        (work / "TraceCheck.cfg").write_text(
            f"INIT TInit\nNEXT TNext\n{lines}CONSTANT Traces <- RealRuns\nCHECK_DEADLOCK TRUE\n"
        )
        module = (work / "TraceCheck.tla").read_text()
        traces = tla([run["events"] for run in runs])
        module = module.replace("TSpec ==", f"RealRuns == {traces}\nTSpec ==")
        (work / "TraceCheck.tla").write_text(module)
        return subprocess.run(
            ["java", "-Xmx2g", f"-Djava.io.tmpdir={work}", "-cp", jar, "tlc2.TLC",
             "-workers", "1", "-metadir", str(work / "m"), "-config", "TraceCheck.cfg",
             "TraceCheck.tla"],
            cwd=work, capture_output=True, text=True, check=False,
        ).stdout  # fmt: skip


def main() -> int:
    evidence = json.loads(Path(sys.argv[1]).read_text())
    jar = sys.argv[2]
    runs = check_ids(evidence)
    groups: dict[str, list[dict[str, Any]]] = {}
    for run in runs:
        groups.setdefault(json.dumps(run["consts"], sort_keys=True), []).append(run)
    steps = 0
    for key, group in sorted(groups.items()):
        out = replay(group, json.loads(key), jar)
        if "Deadlock reached" in out:
            k = int(re.findall(r"/\\ k = (\d+)", out)[-1])
            i = int(re.findall(r"/\\ i = (\d+)", out)[-1])
            run = group[k - 1]
            print(f"REJECTED run {run['id']} at step {i}: {run['events'][i - 1]}")
            print(out[-3000:])
            return 1
        if "No error has been found" not in out:
            print(out[-3000:])
            return 2
        steps += sum(len(r["events"]) for r in group)
    print(f"accepted {len(runs)} of {len(runs)} runs, the exact set the tests define "
          f"({steps} steps, {len(groups)} groups of constants)")  # fmt: skip
    return 0


if __name__ == "__main__":
    sys.exit(main())

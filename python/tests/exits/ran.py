"""Exits with 0 once a run of Python into Python has ended, as a script that falls off its end does.

A stream function feeds a transform, and a destination class placed in process lands what it
answers; the script then returns, and the interpreter finalizes and exits.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from pathlib import Path

# Appended, so the installed `nurt` still comes first on the path.
sys.path.append(str(Path(__file__).resolve().parents[2]))

import pyarrow as pa

import nurt
from nurt.connector import stream
from tests.connectors import memory


@stream(name="rows")
def rows() -> Iterator[object]:
    for n in range(3000):
        yield {"id": n, "amount": n * 1.5}


@nurt.transform()
def kept(batch: pa.RecordBatch) -> pa.RecordBatch:
    return batch


outcome = (
    nurt.pipeline(
        "ran",
        source=rows,
        destination=nurt.local(memory.Memory, config={"store": "ran"}),
        streams=[nurt.stream("rows", transform=[kept])],
        commit=nurt.Commit(rows=100),
    )
    .build(nurt.Host())
    .run()
)
if outcome.report.status is not nurt.RunStatus.SUCCEEDED:
    sys.exit(3)

"""Offline acceptance check for the default Phase 3 replay."""
from collections import Counter
from pathlib import Path

import pytest

from streaming_pipeline.simulator import read
from streaming_pipeline.validation import Event, RawRecord, ReplayEnd, ValidationError, classify
from streaming_pipeline.windowing import Aggregate, LateEvent, ReplayState, apply_record

REPLAY = Path("data/replays/replay.jsonl")


@pytest.mark.skipif(not REPLAY.exists(), reason="generate the default replay first")
def test_default_replay() -> None:
    state = ReplayState()
    counts = Counter()
    offsets = Counter()
    late_by_partition = Counter()
    for row in read(REPLAY):
        p = row.partition
        headers = (("replay-end", b"1"),) if row.kind == "end" else ()
        key = row.key.encode() if row.key is not None else None
        raw = RawRecord("offline", p, offsets[p], key, row.payload.encode(), headers)
        offsets[p] += 1
        result = classify(raw)
        counts[type(result)] += 1
        state, outcome = apply_record(state, p, result)
        if isinstance(outcome, LateEvent):
            assert outcome.window_end <= outcome.watermark
            late_by_partition[p] += 1
        if isinstance(result, Event):
            counts[type(outcome)] += 1

    windows = [w for part in state.partitions for w in part.windows]
    finalized = [w for w in windows if w.closed]
    total = sum(w.event_count for w in finalized)
    print({kind.__name__: count for kind, count in counts.items()})
    print("late by partition", dict(late_by_partition), "closed", len(finalized),
          "open", len(windows) - len(finalized), "sum", total,
          "completed", sum(p.replay_complete for p in state.partitions))
    assert counts == {Event: 594, ValidationError: 6, ReplayEnd: 3, Aggregate: 579, LateEvent: 15}
    assert total == counts[Aggregate]
    assert state.complete and len(finalized) == len(windows)

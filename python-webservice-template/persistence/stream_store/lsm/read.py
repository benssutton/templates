"""Ordered reads over the parts of a snapshot."""

import heapq
from collections.abc import Sequence
from typing import Any

import polars as pl
import pyarrow as pa

from persistence.stream_store.lsm.kernels import sort_key
from persistence.stream_store.lsm.part import Part


def ordered_live(parts: Sequence[Part], limit: int) -> list[tuple[int, int]]:
    """(part index, row) of the live rows in key order, at most `limit` of them
    (0 = all). Each part is sorted by key and live keys are unique across parts,
    so a k-way merge yields the order directly and stops after `limit` rows."""
    live = sum(p.live_rows for p in parts)
    wanted = live if limit == 0 else min(limit, live)
    heads: list[tuple[tuple[tuple[bool, object], ...], int, int]] = []
    for i, part in enumerate(parts):
        row = part.next_live(0)
        if row is not None:
            heads.append((sort_key(part.keys[row]), i, row))
    heapq.heapify(heads)
    picks: list[tuple[int, int]] = []
    while heads and len(picks) < wanted:
        _, i, row = heapq.heappop(heads)
        picks.append((i, row))
        following = parts[i].next_live(row + 1)
        if following is not None:
            heapq.heappush(heads, (sort_key(parts[i].keys[following]), i, following))
    return picks


def _to_dicts(batch: pa.RecordBatch) -> list[dict[str, Any]]:
    frame = pl.from_arrow(batch)
    assert isinstance(frame, pl.DataFrame)  # a batch never converts to a Series
    return frame.to_dicts()


def gather(parts: Sequence[Part], picks: list[tuple[int, int]]) -> list[dict[str, Any]]:
    """The rows at `picks` as dicts, in pick order: one `take` per part. Picks of
    one part come in row order, so each part's rows are consumed in turn.
    Polars converts the rows: pyarrow alone cannot turn a nanosecond temporal
    value into a Python object (polars truncates it to microseconds)."""
    by_part: dict[int, list[int]] = {}
    for i, row in picks:
        by_part.setdefault(i, []).append(row)
    fetched = {
        i: iter(_to_dicts(parts[i].batch.take(pa.array(rows, pa.int64()))))
        for i, rows in by_part.items()
    }
    return [next(fetched[i]) for i, _ in picks]

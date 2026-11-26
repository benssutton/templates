"""One part of the layered store: an immutable batch sorted by key, each row's
key, and a copy-on-write bitmap of which rows are still live."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any

import pyarrow as pa

# The boolean column `LSMStore.live_batches` appends: true for live rows.
LIVE_COLUMN = "_live"

# A row's key: the values of the key columns, in order (None for a null).
Key = tuple[Any, ...]


def _all_set(rows: int) -> bytes:
    full, rest = divmod(rows, 8)
    return b"\xff" * full + (bytes([(1 << rest) - 1]) if rest else b"")


@dataclass(frozen=True, slots=True)
class Part:
    # Unique per store; the index locates rows by it.
    id: int
    # Data columns (no `op`: every stored row is an upsert), sorted by key.
    batch: pa.RecordBatch
    keys: tuple[Key, ...]
    # Bit `i` (Arrow's least-significant-bit-first order) is set while row `i`
    # is the live version of its key. Immutable bytes: a write builds a new
    # Part, so a published snapshot keeps seeing the old bitmap.
    live: bytes
    live_rows: int

    @classmethod
    def new(cls, part_id: int, batch: pa.RecordBatch, keys: Sequence[Key]) -> "Part":
        """A part whose rows are all live."""
        rows = batch.num_rows
        return cls(part_id, batch, tuple(keys), _all_set(rows), rows)

    @property
    def rows(self) -> int:
        return self.batch.num_rows

    def is_live(self, row: int) -> bool:
        return bool(self.live[row >> 3] >> (row & 7) & 1)

    def next_live(self, start: int) -> int | None:
        for row in range(start, self.rows):
            if self.is_live(row):
                return row
        return None

    def killed(self, rows: Iterable[int]) -> "Part":
        """A copy with `rows` (distinct live rows) cleared."""
        bits = bytearray(self.live)
        count = 0
        for row in rows:
            bits[row >> 3] &= ~(1 << (row & 7)) & 0xFF
            count += 1
        return replace(self, live=bytes(bits), live_rows=self.live_rows - count)

    def popcount(self) -> int:
        return int.from_bytes(self.live, "little").bit_count()

    def live_mask(self) -> pa.Array:
        """`live` as an Arrow boolean array over the same bytes: no copy."""
        return pa.Array.from_buffers(
            pa.bool_(), self.rows, [None, pa.py_buffer(self.live)]
        )

    def with_live_column(self) -> pa.RecordBatch:
        """The batch plus `_live`; every buffer is the part's own."""
        return self.batch.append_column(LIVE_COLUMN, self.live_mask())

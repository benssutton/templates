"""In-memory layered LSM store for Arrow record batches (the root README's
"Stream store (LSM)" decision).

Supersede on write: a writer-private index maps every key to the part and row
holding its live version. A newer version, or a delete, clears the old row's
bit in that part's `live` bitmap; deletes are never stored. So reads never
deduplicate and merges only drop dead rows.

Layers: each incoming batch becomes one part in layer 0, sorted by key. When
layer `i < L-1` holds `P` parts they merge (live rows only) into one part
appended to layer `i+1`. The top layer is never merged, so overflow happens
only there. With batches counted as they arrive, a layer-`i` part covers at
least `P^i` batches, at most `(L-1)(P-1)` parts sit below the top layer, and
every row is written at most `L` times. A failed merge is retried only once
its layer's part count has doubled.

Capacity: `max_rows` caps the rows held (live rows plus the dead rows still
inside parts). A message (one `ingest` call) is admitted whole: if the rows it
would store (its upserts after the newest-per-key dedup, counted before the
rows it supersedes are freed) would take the rows held over the cap, it is
refused with `StoreFullError` and the store freezes. From then on every valid
non-empty message is refused, deletes included, so the store goes stale rather
than partly updated. Every refusal is logged as FATAL. Reads keep serving the
rows held; only rebuilding the store (a restart, or a refresh from a persistent
store) unfreezes it.

Concurrency: one writer (a `threading.Lock`), so HTTP worker threads and the
transport thread can both call `ingest`. Readers take no lock: every write ends
by swapping in an immutable snapshot.

Poisoning: every fallible step (check, prepare, admit) runs before the first
change to the writer's state. An exception after that point may leave the index
and bitmaps half-updated, so it poisons the store: every later write is refused,
readers keep the last snapshot and the readiness check goes down.
"""

import logging
import threading
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa

from persistence.stream_store.lsm.errors import (
    InvalidBatchError,
    StoreFullError,
    StorePoisonedError,
)
from persistence.stream_store.lsm.kernels import (
    OP_COLUMN,
    RESERVED_KEY_COLUMNS,
    Prepared,
    checked_prepare,
    conform,
    key_tuples,
    merge_parts,
    quoted,
    trial,
)
from persistence.stream_store.lsm.part import LIVE_COLUMN, Key, Part
from persistence.stream_store.lsm.read import gather, ordered_live

log = logging.getLogger(__name__)

POISONED = "LSM store poisoned by a failed write"


@dataclass(frozen=True, slots=True)
class LsmConfig:
    layers: int = 4  # L, at least 2
    parts_per_layer: int = 8  # P, at least 2
    max_rows: int = 1_000_000  # rows held, dead ones included
    key_columns: tuple[str, ...] = ("id",)  # the merge key: the one extension point

    def __post_init__(self) -> None:
        if self.layers < 2 or self.parts_per_layer < 2 or self.max_rows < 1:
            raise ValueError(
                "need layers >= 2, parts_per_layer >= 2, max_rows >= 1; got "
                f"{self.layers}, {self.parts_per_layer}, {self.max_rows}"
            )
        if not self.key_columns:
            raise ValueError("key_columns must name at least one column")
        reserved = sorted(RESERVED_KEY_COLUMNS.intersection(self.key_columns))
        if reserved:
            raise ValueError(
                f"key_columns must not name reserved columns: {quoted(reserved)}"
            )


@dataclass(frozen=True, slots=True)
class StoreStats:
    rows: int  # rows held, dead ones included: what max_rows caps
    live_rows: int  # what GET /data/cache serves
    parts: int
    max_rows: int
    full: bool
    refused_batches_total: int
    merge_failures_total: int
    poisoned: bool


@dataclass(frozen=True, slots=True)
class _Snapshot:
    # Oldest data first: the top layer down to layer 0, each oldest part first.
    parts: tuple[Part, ...] = ()
    layer_parts: tuple[int, ...] = ()
    # The fixed schema, so validate() reads it without the lock.
    schema: pa.Schema | None = None
    live_rows: int = 0
    held_rows: int = 0


@dataclass
class _Writer:
    """Writer-private state, guarded by the store's lock."""

    layers: list[list[Part]]
    # Per layer: the part count at which its merge last failed.
    merge_failed_at: list[int | None]
    # Every live key -> (part id, row). Absent once deleted.
    index: dict[Key, tuple[int, int]] = field(default_factory=dict)
    schema: pa.Schema | None = None
    next_part: int = 0

    def new_part_id(self) -> int:
        self.next_part += 1
        return self.next_part - 1

    def held_rows(self) -> int:
        return sum(p.rows for layer in self.layers for p in layer)

    def kill(self, dead: dict[int, list[int]]) -> None:
        """Clear rows (part id -> rows), copying each touched bitmap once, then
        drop every part left with no live rows."""
        if not dead:
            return
        for i, layer in enumerate(self.layers):
            parts = (p.killed(dead[p.id]) if p.id in dead else p for p in layer)
            self.layers[i] = [p for p in parts if p.live_rows > 0]


class LSMStore:
    def __init__(self, config: LsmConfig | None = None) -> None:
        self._config = config or LsmConfig()
        layers = self._config.layers
        self._lock = threading.Lock()
        self._writer = _Writer(
            layers=[[] for _ in range(layers)], merge_failed_at=[None] * layers
        )
        self._snapshot = _Snapshot(layer_parts=(0,) * layers)
        # Written under the lock, read lock-free by stats().
        self._full = False
        self._poisoned = False
        self._refused_total = 0
        self._merge_failures_total = 0
        # Rows written into parts, merges included: over the rows stored, the
        # write amplification.
        self._written_total = 0
        # Test hooks: every merge fails; the next commit fails once it has
        # changed the index.
        self._fail_merges = False
        self._fail_next_commit = False

    def validate(self, batches: Sequence[pa.RecordBatch]) -> None:
        """Raise InvalidBatchError if `ingest` would refuse this message as
        invalid. No side effects; `ingest` checks again under its lock, so a
        concurrent write that fixes the schema in between refuses it there."""
        fixed = self._snapshot.schema
        for batch in batches:
            schema, _ = self._check(batch, fixed)
            if fixed is None and batch.num_rows > 0:
                fixed = schema

    def ingest(self, batches: Sequence[pa.RecordBatch]) -> None:
        """Write one message: all its batches in order, or none of them; readers
        see it at once. Raises InvalidBatchError, StoreFullError or
        StorePoisonedError."""
        with self._lock:
            if self._poisoned:
                raise StorePoisonedError(POISONED)
            self._apply(batches)

    def query(self, limit: int) -> tuple[list[dict[str, Any]], int]:
        """The live rows in key order, at most `limit` (0 = all), and the total
        live row count. Lock-free."""
        snap = self._snapshot
        if snap.live_rows == 0:
            return [], 0
        return gather(snap.parts, ordered_live(snap.parts, limit)), snap.live_rows

    def live_batches(self) -> list[pa.RecordBatch]:
        """Every part with a `_live` boolean column, oldest data first. The data
        columns and the bitmap are the store's own buffers, so this copies
        nothing. Filter on `_live` for the current rows, for example
        `pl.from_arrow(b).filter(pl.col("_live"))`."""
        return [p.with_live_column() for p in self._snapshot.parts]

    def layer_parts(self) -> tuple[int, ...]:
        """Parts per layer, layer 0 first."""
        return self._snapshot.layer_parts

    def stats(self) -> StoreStats:
        # Lock-free: the fields may mix two writes, which health and
        # metrics tolerate.
        snap = self._snapshot
        return StoreStats(
            rows=snap.held_rows,
            live_rows=snap.live_rows,
            parts=len(snap.parts),
            max_rows=self._config.max_rows,
            full=self._full,
            refused_batches_total=self._refused_total,
            merge_failures_total=self._merge_failures_total,
            poisoned=self._poisoned,
        )

    def _check(
        self, batch: pa.RecordBatch, fixed: pa.Schema | None
    ) -> tuple[pa.Schema, pa.RecordBatch]:
        """Every rule a batch must pass before it is written, shared by validate
        and ingest. Returns the store schema and the conformed batch."""
        names = batch.schema.names
        required = (*self._config.key_columns, OP_COLUMN)
        missing = [c for c in required if c not in names]
        if missing:
            # An un-keyed batch would otherwise fail later, inside a merge.
            raise InvalidBatchError(
                f"batch missing required columns: {quoted(missing)}"
            )
        if LIVE_COLUMN in names:
            # live_batches appends `_live`; a data column of that name would
            # shadow the store's bitmap in every query engine.
            raise InvalidBatchError(
                f"batch uses reserved column names: {quoted([LIVE_COLUMN])}"
            )
        schema, data = conform(batch, fixed)
        if fixed is None and batch.num_rows > 0:
            trial(data, self._config.key_columns)
        return schema, data

    def _apply(self, batches: Sequence[pa.RecordBatch]) -> None:
        w = self._writer
        # Re-checked under the lock: the schema may have been fixed since a
        # caller's validate(). On an empty store the message's first non-empty
        # batch fixes the schema its later batches must match.
        schema = w.schema
        checked: list[pa.RecordBatch] = []
        for batch in batches:
            batch_schema, data = self._check(batch, schema)
            if batch.num_rows > 0:
                if schema is None:
                    schema = batch_schema
                checked.append(data)
        if not checked:
            return
        rows = sum(b.num_rows for b in checked)
        if self._full:
            # Frozen: skip the sort and key work for a message refused anyway.
            raise self._refuse(len(checked), rows, stored=None)
        prepared = [checked_prepare(b, self._config.key_columns) for b in checked]
        # Counted before any of the message's superseded rows are freed.
        stored = sum(p.stored.num_rows for p in prepared)
        if w.held_rows() + stored > self._config.max_rows:
            raise self._refuse(len(prepared), rows, stored)
        try:
            w.schema = schema
            for p in prepared:
                self._commit(p)
            self._publish()
        except BaseException as exc:
            self._poisoned = True
            log.exception(
                "LSM write failed mid-commit; the store refuses every later write"
            )
            if isinstance(exc, Exception):
                raise StorePoisonedError(
                    "LSM write failed mid-commit; the store is poisoned"
                ) from exc
            raise

    def _commit(self, prepared: Prepared) -> None:
        """Supersede, add the batch's part to layer 0, cascade."""
        w = self._writer
        part_id = w.new_part_id()
        dead: dict[int, list[int]] = {}
        for key in prepared.deletes:
            old = w.index.pop(key, None)
            if old is not None:
                dead.setdefault(old[0], []).append(old[1])
        for row, key in enumerate(prepared.stored_keys):
            old = w.index.get(key)
            w.index[key] = (part_id, row)
            if old is not None:
                dead.setdefault(old[0], []).append(old[1])
        w.kill(dead)
        if self._fail_next_commit:
            self._fail_next_commit = False
            raise RuntimeError("injected commit failure")
        if prepared.stored.num_rows:
            w.layers[0].append(Part.new(part_id, prepared.stored, prepared.stored_keys))
            self._written_total += prepared.stored.num_rows
        self._cascade()

    def _refuse(self, batches: int, rows: int, stored: int | None) -> StoreFullError:
        """Freeze the store and describe the refusal. `stored` is what the
        message would have stored; unknown when the store was already frozen."""
        held = self._writer.held_rows()
        max_rows = self._config.max_rows
        self._full = True
        self._refused_total += batches
        fields: dict[str, Any] = {
            "fatal": True,
            "held": held,
            "max_rows": max_rows,
            "batches": batches,
            "rows": rows,
        }
        if stored is not None:
            fields["stored"] = stored
        log.error(
            "FATAL: LSM store full; message discarded. The store refuses every "
            "new batch until it is rebuilt",
            extra={"fields": fields},
        )
        return StoreFullError(held, max_rows)

    def _cascade(self) -> None:
        """Merge every lower layer that holds P parts into the next one up. A
        failed merge loses nothing (the parts stay put) and is counted; it is
        retried only once the layer's part count has doubled, so a deterministic
        failure costs a logarithmic number of whole-layer copies, not one per
        write."""
        w = self._writer
        for layer in range(len(w.layers) - 1):
            parts = len(w.layers[layer])
            if parts < self._config.parts_per_layer:
                w.merge_failed_at[layer] = None
                continue
            failed = w.merge_failed_at[layer]
            if failed is not None and parts < 2 * failed:
                continue
            try:
                self._merge_layer(layer)
            except Exception:
                w.merge_failed_at[layer] = parts
                self._merge_failures_total += 1
                log.exception(
                    "LSM merge failed; retried once the layer's part count doubles "
                    "(layer %d, %d parts)",
                    layer,
                    parts,
                )
            else:
                w.merge_failed_at[layer] = None

    def _merge_layer(self, layer: int) -> None:
        """All or nothing: the merged part is built before anything changes."""
        if self._fail_merges:
            raise RuntimeError("injected merge failure")
        w = self._writer
        keys = self._config.key_columns
        merged = merge_parts(w.layers[layer], keys)
        merged_keys = key_tuples(merged, keys)
        part_id = w.new_part_id()
        w.layers[layer] = []
        if merged.num_rows:
            # Every merged row is live, so its key is indexed already: move it.
            for row, key in enumerate(merged_keys):
                w.index[key] = (part_id, row)
            self._written_total += merged.num_rows
            w.layers[layer + 1].append(Part.new(part_id, merged, merged_keys))

    def _publish(self) -> None:
        w = self._writer
        parts = tuple(p for layer in reversed(w.layers) for p in layer)
        self._snapshot = _Snapshot(
            parts=parts,
            layer_parts=tuple(len(layer) for layer in w.layers),
            schema=w.schema,
            live_rows=sum(p.live_rows for p in parts),
            held_rows=sum(p.rows for p in parts),
        )

"""Arrow kernels for the layered LSM store: schema checks, preparing an
incoming batch, keys and part merges."""

from collections.abc import Sequence
from dataclasses import dataclass

import pyarrow as pa

from persistence.stream_store.lsm.errors import InvalidBatchError
from persistence.stream_store.lsm.part import LIVE_COLUMN, Key, Part

OP_COLUMN = "op"
DELETE_OP = "delete"
# An incoming `seqno` column is dropped: within a batch the last row wins, and
# parts need no write order.
ORDER_COLUMN = "seqno"
# Parts store no `op`, an incoming `seqno` is dropped and `_live` is refused,
# so a key on any of them would fail every batch or merge.
RESERVED_KEY_COLUMNS = frozenset({OP_COLUMN, ORDER_COLUMN, LIVE_COLUMN})


@dataclass(frozen=True, slots=True)
class Prepared:
    """One checked batch, ready to commit."""

    # The newest upsert of every key, sorted by key, without `op`.
    stored: pa.RecordBatch
    stored_keys: list[Key]
    # Keys whose newest row is a delete (or has a null `op`).
    deletes: list[Key]


def quoted(names: Sequence[str]) -> str:
    """Formats names as `['id', 'op']`."""
    return "[" + ", ".join(f"'{n}'" for n in names) + "]"


def _describe(schema: pa.Schema) -> str:
    return ", ".join(f"{f.name}: {f.type}" for f in schema)


def _key_values(column: pa.Array) -> list[object]:
    # Temporal keys go through their integer storage: Python's datetime types
    # stop at microseconds, so a nanosecond value would not convert. Integers
    # keep equality and order, and keys are only compared, never served.
    if pa.types.is_temporal(column.type) and not pa.types.is_interval(column.type):
        storage = pa.int32() if column.type.bit_width == 32 else pa.int64()
        return column.view(storage).to_pylist()
    return column.to_pylist()


def key_tuples(batch: pa.RecordBatch, key_columns: Sequence[str]) -> list[Key]:
    return list(zip(*(_key_values(batch.column(k)) for k in key_columns), strict=True))


def sort_key(key: Key) -> tuple[tuple[bool, object], ...]:
    """Orders keys as `sort_by_key` sorts rows: ascending, nulls first."""
    return tuple((v is not None, v) for v in key)


def _sorted(batch: pa.RecordBatch, key_columns: Sequence[str]) -> pa.RecordBatch:
    # Null placement per sort key: the batch-wide option is deprecated.
    return batch.sort_by([(k, "ascending", "at_start") for k in key_columns])


def sort_by_key(batch: pa.RecordBatch, key_columns: Sequence[str]) -> pa.RecordBatch:
    if batch.num_rows < 2:
        return batch
    return _sorted(batch, key_columns)


def conform(
    batch: pa.RecordBatch, fixed: pa.Schema | None
) -> tuple[pa.Schema, pa.RecordBatch]:
    """The store's schema (the data columns, all nullable, no metadata) and the
    batch in that schema's column order. The first batch fixes the schema;
    later batches must match it by name and type, in any column order.
    Duplicate names are invalid: names address columns."""
    names = batch.schema.names
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        raise InvalidBatchError(
            f"batch has duplicate column names: {quoted(duplicates)}"
        )
    data = batch.drop_columns([ORDER_COLUMN]) if ORDER_COLUMN in names else batch
    if fixed is None:
        schema = pa.schema([pa.field(f.name, f.type) for f in data.schema])
    elif {f.name: f.type for f in data.schema} == {f.name: f.type for f in fixed}:
        schema = fixed
    else:
        raise InvalidBatchError(
            f"batch schema does not match the store: expected [{_describe(fixed)}], "
            f"got [{_describe(data.schema)}]"
        )
    columns = [data.column(n) for n in schema.names]
    return schema, pa.RecordBatch.from_arrays(columns, schema=schema)


def _is_text(t: pa.DataType) -> bool:
    return pa.types.is_string(t) or pa.types.is_large_string(t)


def trial(batch: pa.RecordBatch, key_columns: Sequence[str]) -> None:
    """Refuse a batch that would fix the schema if its key or op types are ones
    the write kernels cannot handle for every value, then run the kernels once,
    so a bad type fails now instead of on some later batch or merge."""
    for k in key_columns:
        key_type = batch.schema.field(k).type
        if pa.types.is_floating(key_type):
            raise InvalidBatchError(
                f"batch cannot be merged: key column '{k}' is floating-point "
                "(NaN has no reliable equality or order)"
            )
        if pa.types.is_nested(key_type):
            # Values become dicts or lists, which cannot key the index.
            raise InvalidBatchError(
                f"batch cannot be merged: key column '{k}' has nested type {key_type}"
            )
    op_type = batch.schema.field(OP_COLUMN).type
    if not (
        _is_text(op_type)
        or (pa.types.is_dictionary(op_type) and _is_text(op_type.value_type))
    ):
        # Binary would cast to text only while every value is valid UTF-8.
        raise InvalidBatchError(
            f"batch cannot be merged: column '{OP_COLUMN}' must be a string, "
            f"got {op_type}"
        )
    checked_prepare(batch, key_columns)
    try:
        _sorted(batch, key_columns)
    except (pa.ArrowException, TypeError, ValueError) as exc:
        raise InvalidBatchError(f"batch cannot be merged: {exc}") from exc


def checked_prepare(batch: pa.RecordBatch, key_columns: Sequence[str]) -> Prepared:
    """`prepare`, with any failure of its kernels on this batch's values refused
    as invalid: retrying the same message cannot succeed."""
    try:
        return prepare(batch, key_columns)
    except InvalidBatchError:
        raise
    except (pa.ArrowException, TypeError, ValueError) as exc:
        raise InvalidBatchError(f"batch cannot be merged: {exc}") from exc


def prepare(batch: pa.RecordBatch, key_columns: Sequence[str]) -> Prepared:
    """`batch` is conformed. Within it the last row of a key wins; a delete (or
    a null `op`) removes the key and is not stored."""
    keys = key_tuples(batch, key_columns)
    ops = batch.column(OP_COLUMN).cast(pa.string()).to_pylist()
    last: dict[Key, int] = {}
    for row, key in enumerate(keys):
        last[key] = row
    keep: list[int] = []
    deletes: list[Key] = []
    for key, row in last.items():
        if ops[row] is None or ops[row] == DELETE_OP:
            deletes.append(key)
        else:
            keep.append(row)
    kept = batch.take(pa.array(keep, pa.int64())).drop_columns([OP_COLUMN])
    stored = sort_by_key(kept, key_columns)
    return Prepared(stored, key_tuples(stored, key_columns), deletes)


def merge_parts(parts: Sequence[Part], key_columns: Sequence[str]) -> pa.RecordBatch:
    """The live rows of `parts` as one batch sorted by key. Live keys are unique
    across parts (superseded rows are already dead), so a merge is filter,
    concatenate and sort: nothing is deduplicated."""
    live = [p.batch.filter(p.live_mask()) for p in parts]
    return sort_by_key(pa.concat_batches(live), key_columns)

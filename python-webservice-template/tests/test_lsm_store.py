"""Unit tests of the layered LSM store: no app, no containers.

`check` asserts the invariants the store's correctness rests on; the behaviour
tests call it after every write (through `write`).
"""

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Any

import pyarrow as pa
import pytest

from persistence.stream_store.lsm import (
    LIVE_COLUMN,
    InvalidBatchError,
    LsmConfig,
    LSMStore,
    StoreFullError,
    StorePoisonedError,
    kernels,
)
from persistence.stream_store.lsm.read import ordered_live
from persistence.stream_store.lsm.store import POISONED
from tests.publishers.batches import make_batch
from tests.support.store import lsm_store


def upserts(ids: range, value: str) -> pa.RecordBatch:
    return make_batch([(i, f"n{i}", value, "upsert") for i in ids])


def delete(*ids: int) -> pa.RecordBatch:
    return make_batch([(i, f"n{i}", "", "delete") for i in ids])


def values(s: LSMStore) -> list[tuple[int, str]]:
    rows, _ = s.query(0)
    return [(r["id"], r["value"]) for r in rows]


def ids(s: LSMStore) -> list[int]:
    return [r["id"] for r in s.query(0)[0]]


def live_bits(s: LSMStore) -> list[list[bool]]:
    return [[p.is_live(r) for r in range(p.rows)] for p in s._snapshot.parts]


def check(s: LSMStore) -> None:
    """Fail unless the writer's index, bitmaps, layers and published snapshot
    agree: one index entry per live row, each pointing at a set bit holding
    that key; each part's live count equal to its popcount and above zero; no
    layer below the top at P parts or more unless its merge is recorded as
    failed; rows held within max_rows; full exactly when a batch was refused;
    the snapshot in step with the writer."""
    w = s._writer
    parts = {p.id: p for layer in w.layers for p in layer}
    live = sum(p.live_rows for p in parts.values())
    assert len(w.index) == live, "index entries != live rows"
    for key, (part_id, row) in w.index.items():
        assert part_id in parts, f"{key} names no part"
        assert parts[part_id].is_live(row), f"{key} points at a dead row"
        assert parts[part_id].keys[row] == key, f"{key} points at another key"
    for p in parts.values():
        assert p.live_rows == p.popcount(), f"part {p.id}"
        assert p.live_rows > 0, f"part {p.id} has no live rows"
    cap = s._config.parts_per_layer
    for i, layer in enumerate(w.layers[:-1]):
        assert (
            len(layer) < cap or w.merge_failed_at[i] is not None
        ), f"layer {i} holds {len(layer)} parts with no failed merge"
    held = sum(p.rows for p in parts.values())
    assert held <= s._config.max_rows, f"{held} rows held over the cap"
    stats = s.stats()
    assert stats.full == (stats.refused_batches_total > 0)
    snap = s._snapshot
    assert snap.live_rows == live, "snapshot live rows"
    assert snap.held_rows == held, "snapshot held rows"
    assert len(snap.parts) == len(parts), "snapshot parts"


def write(s: LSMStore, batch: pa.RecordBatch) -> None:
    s.ingest([batch])
    check(s)


# ---- validation ----


def test_a_batch_without_the_key_column_is_invalid_and_writes_nothing() -> None:
    s = lsm_store()
    batch = pa.record_batch({"name": ["a"], "op": ["upsert"]})
    with pytest.raises(InvalidBatchError, match=r"missing required columns: \['id'\]"):
        s.ingest([batch])
    assert s.stats().parts == 0
    assert s._snapshot.schema is None


def test_a_batch_without_op_is_invalid() -> None:
    s = lsm_store()
    batch = pa.record_batch({"id": pa.array([1], pa.int64()), "name": ["a"]})
    with pytest.raises(InvalidBatchError, match=r"missing required columns: \['op'\]"):
        s.ingest([batch])


def test_a_batch_with_a_conflicting_schema_is_invalid() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 2), "a"))
    conflicting = pa.record_batch(
        {
            "id": pa.array([3], pa.int64()),
            "name": ["c"],
            "value": pa.array([1], pa.int64()),
            "op": ["upsert"],
        }
    )
    with pytest.raises(InvalidBatchError, match="does not match the store"):
        s.ingest([conflicting])
    write(s, upserts(range(2, 3), "b"))
    assert ids(s) == [0, 1, 2]


def test_a_first_batch_the_kernels_cannot_merge_is_invalid_and_fixes_nothing() -> None:
    s = lsm_store()
    unhashable = pa.record_batch(
        {"id": pa.array([[1], [2]]), "op": ["upsert", "upsert"]}
    )
    with pytest.raises(InvalidBatchError, match="cannot be merged"):
        s.ingest([unhashable])
    assert s._snapshot.schema is None
    write(s, upserts(range(0, 1), "a"))
    assert ids(s) == [0]


def test_a_floating_point_key_is_invalid() -> None:
    s = lsm_store()
    batch = pa.record_batch({"id": pa.array([1.5]), "op": ["upsert"]})
    with pytest.raises(InvalidBatchError, match="floating-point"):
        s.ingest([batch])


T0 = 1_000_000_000_000  # 1000 s in ns: valid for every type below


@pytest.mark.parametrize(
    "key_type", [pa.timestamp("ns"), pa.time64("ns"), pa.duration("ns")]
)
def test_a_nanosecond_temporal_key_with_sub_microsecond_values_works(
    key_type: pa.DataType,
) -> None:
    # Python's datetime types stop at microseconds, so keys must not go
    # through them: 1 ns apart is two keys.
    def rows(*r: tuple[int, str]) -> pa.RecordBatch:
        return pa.record_batch(
            {
                "id": pa.array([T0 + x[0] for x in r], key_type),
                "value": [x[1] for x in r],
                "op": ["upsert"] * len(r),
            }
        )

    s = lsm_store()
    write(s, rows((3, "a"), (1, "a"), (2, "old"), (2, "new")))
    write(s, rows((1, "b")))
    assert live_bits(s) == [[False, True, True], [True]]
    assert (s.stats().rows, s.stats().live_rows) == (4, 3)
    parts = s._snapshot.parts
    got = [
        (parts[i].keys[row][0] - T0, parts[i].batch.column("value")[row].as_py())
        for i, row in ordered_live(parts, 0)
    ]
    assert got == [(1, "b"), (2, "new"), (3, "a")]


def test_a_nested_key_is_refused_on_the_first_batch() -> None:
    s = lsm_store()
    # A null struct is hashable as None, so only the type rule catches it here;
    # a later {"a": 1} would be an unhashable dict.
    struct_key = pa.record_batch(
        {"id": pa.array([None], pa.struct([("a", pa.int64())])), "op": ["upsert"]}
    )
    with pytest.raises(
        InvalidBatchError, match=r"^batch cannot be merged: key column 'id'"
    ):
        s.ingest([struct_key])
    assert s._snapshot.schema is None
    assert s.query(0) == ([], 0)


def test_a_binary_op_column_is_refused_on_the_first_batch() -> None:
    s = lsm_store()
    binary_op = pa.record_batch(
        {"id": pa.array([1], pa.int64()), "op": pa.array([b"upsert"], pa.binary())}
    )
    with pytest.raises(
        InvalidBatchError, match=r"^batch cannot be merged: column 'op'"
    ):
        s.ingest([binary_op])
    assert s._snapshot.schema is None
    # The same batch inside a two-batch message refuses the whole message.
    later_bad = pa.record_batch(
        {"id": pa.array([2], pa.int64()), "op": pa.array([b"\xff"], pa.binary())}
    )
    with pytest.raises(InvalidBatchError):
        s.ingest([binary_op, later_bad])
    assert s.query(0) == ([], 0)


def test_a_dictionary_encoded_string_op_is_accepted() -> None:
    s = lsm_store()
    op = pa.array(["upsert", "delete", "upsert"]).dictionary_encode()
    write(s, pa.record_batch({"id": pa.array([1, 2, 3], pa.int64()), "op": op}))
    assert ids(s) == [1, 3]


def test_checked_prepare_refuses_data_the_kernels_cannot_handle() -> None:
    # Batches the type rules would refuse first; here they reach prepare
    # directly, as a batch would if a type rule were missing.
    bad_utf8 = pa.record_batch(
        {"id": pa.array([1], pa.int64()), "op": pa.array([b"\xff"], pa.binary())}
    )
    with pytest.raises(InvalidBatchError, match=r"^batch cannot be merged: "):
        kernels.checked_prepare(bad_utf8, ["id"])
    unhashable = pa.record_batch(
        {"id": pa.array([{"a": 1}], pa.struct([("a", pa.int64())])), "op": ["upsert"]}
    )
    with pytest.raises(InvalidBatchError, match=r"^batch cannot be merged: "):
        kernels.checked_prepare(unhashable, ["id"])


def test_a_sub_microsecond_data_column_is_served() -> None:
    s = lsm_store()
    batch = pa.record_batch(
        {
            "id": pa.array([1], pa.int64()),
            "ts": pa.array([1_000_000_001], pa.timestamp("ns")),
            "op": ["upsert"],
        }
    )
    write(s, batch)
    [row], total = s.query(0)
    assert total == 1
    assert row["id"] == 1
    assert row["ts"] == datetime(1970, 1, 1, 0, 0, 1)


def test_an_incoming_seqno_column_is_dropped() -> None:
    s = lsm_store()
    with_seqno = upserts(range(0, 2), "a").append_column(
        "seqno", pa.array([9, 9], pa.uint64())
    )
    write(s, with_seqno)
    write(s, upserts(range(2, 3), "b"))
    rows, _ = s.query(0)
    assert all(set(r) == {"id", "name", "value"} for r in rows)


def test_validate_rejects_a_message_whose_second_batch_lacks_op_and_writes_nothing() -> (
    None
):
    s = lsm_store()
    bad = pa.record_batch({"id": pa.array([1], pa.int64()), "name": ["a"]})
    with pytest.raises(InvalidBatchError):
        s.validate([upserts(range(0, 1), "a"), bad])
    assert s.query(0) == ([], 0)


def test_validate_rejects_a_message_whose_batches_disagree_on_an_empty_store() -> None:
    s = lsm_store()
    wider = upserts(range(1, 2), "b").append_column("extra", pa.array([1]))
    with pytest.raises(InvalidBatchError, match="does not match"):
        s.validate([upserts(range(0, 1), "a"), wider])


def test_validate_checks_against_the_schema_the_store_already_fixed() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 1), "a"))
    narrower = pa.record_batch({"id": pa.array([1], pa.int64()), "op": ["upsert"]})
    with pytest.raises(InvalidBatchError, match="does not match"):
        s.validate([narrower])


def test_validate_accepts_a_valid_message_and_writes_nothing() -> None:
    s = lsm_store()
    s.validate([upserts(range(0, 2), "a"), upserts(range(2, 3), "b")])
    assert s.query(0) == ([], 0)
    # Nothing was fixed either: a different schema is still accepted.
    s.validate([pa.record_batch({"id": pa.array([1], pa.int64()), "op": ["upsert"]})])


def test_a_batch_with_duplicate_column_names_is_invalid() -> None:
    s = lsm_store()
    batch = pa.RecordBatch.from_arrays(
        [pa.array([1], pa.int64()), pa.array([2], pa.int64()), pa.array(["upsert"])],
        names=["id", "id", "op"],
    )
    with pytest.raises(InvalidBatchError, match=r"duplicate column names: \['id'\]"):
        s.ingest([batch])
    with pytest.raises(InvalidBatchError, match=r"duplicate column names: \['id'\]"):
        s.validate([batch])


def test_a_batch_with_a_live_column_is_invalid() -> None:
    s = lsm_store()
    batch = upserts(range(0, 1), "a").append_column(LIVE_COLUMN, pa.array([True]))
    with pytest.raises(InvalidBatchError, match="reserved column names"):
        s.ingest([batch])
    with pytest.raises(InvalidBatchError, match="reserved column names"):
        s.validate([batch])


def test_column_order_may_differ_between_batches() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 1), "a"))
    reordered = upserts(range(1, 2), "b").select(["op", "value", "name", "id"])
    write(s, reordered)
    assert values(s) == [(0, "a"), (1, "b")]


def test_config_below_its_minimums_or_naming_a_reserved_key_is_refused() -> None:
    bad_configs: list[dict[str, Any]] = [
        {"layers": 1},
        {"parts_per_layer": 1},
        {"max_rows": 0},
        {"key_columns": ()},
        {"key_columns": ("id", "seqno")},
    ]
    for bad in bad_configs:
        with pytest.raises(ValueError):
            LsmConfig(**bad)


# ---- keys ----


def test_a_multi_column_key_partitions_by_every_key_column() -> None:
    s = lsm_store(key_columns=("id", "version"))

    def rows(*r: tuple[int, int, str]) -> pa.RecordBatch:
        return pa.record_batch(
            {
                "id": pa.array([x[0] for x in r], pa.int64()),
                "version": pa.array([x[1] for x in r], pa.int64()),
                "value": [x[2] for x in r],
                "op": ["upsert"] * len(r),
            }
        )

    write(s, rows((1, 2, "b"), (1, 1, "a")))
    write(s, rows((1, 1, "c")))
    got = [(r["id"], r["version"], r["value"]) for r in s.query(0)[0]]
    assert got == [(1, 1, "c"), (1, 2, "b")]


def test_null_keys_are_one_key_and_sort_first() -> None:
    s = lsm_store()

    def rows(*r: tuple[int | None, str]) -> pa.RecordBatch:
        return pa.record_batch(
            {
                "id": pa.array([x[0] for x in r], pa.int64()),
                "value": [x[1] for x in r],
                "op": ["upsert"] * len(r),
            }
        )

    write(s, rows((2, "x"), (None, "a")))
    write(s, rows((None, "b")))
    assert values(s) == [(None, "b"), (2, "x")]
    assert s.stats().live_rows == 2


# ---- supersede on write ----


def test_a_newer_version_supersedes_the_old_row_on_write() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 3), "a"))
    write(s, upserts(range(1, 2), "b"))
    assert values(s) == [(0, "a"), (1, "b"), (2, "a")]
    assert live_bits(s) == [[True, False, True], [True]]


def test_a_delete_hides_the_key_and_is_not_stored() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 2), "a"))
    write(s, delete(0))
    assert values(s) == [(1, "a")]
    stats = s.stats()
    assert (stats.parts, stats.rows, stats.live_rows) == (1, 2, 1)


def test_reinsert_after_delete_wins() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 1), "a"))
    write(s, delete(0))
    write(s, upserts(range(0, 1), "b"))
    assert values(s) == [(0, "b")]


def test_the_last_row_for_a_key_within_a_batch_wins() -> None:
    s = lsm_store()
    write(
        s,
        make_batch(
            [
                (1, "n", "a", "upsert"),
                (1, "n", "b", "upsert"),
                (2, "n", "x", "upsert"),
                (2, "n", "", "delete"),
            ]
        ),
    )
    assert values(s) == [(1, "b")]
    assert s.stats().rows == 1


def test_a_null_op_counts_as_a_delete() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 2), "a"))
    write(s, make_batch([(0, "n", "", None)]))  # type: ignore[list-item]
    assert values(s) == [(1, "a")]


# ---- layers ----


def test_layers_count_batches_in_base_p_and_only_the_top_layer_overflows() -> None:
    s = lsm_store(layers=3, parts_per_layer=2)
    for n in range(1, 41):
        write(s, upserts(range(2 * n, 2 * n + 2), "a"))
        assert s.layer_parts() == (n % 2, n // 2 % 2, n // 4), f"after {n} batches"


def test_write_amplification_is_at_most_the_layer_count() -> None:
    s = lsm_store(layers=3, parts_per_layer=4)
    # 128 = 8 x 4^2 batches: every row has crossed both merges.
    for n in range(128):
        write(s, upserts(range(2 * n, 2 * n + 2), "a"))
    assert s._written_total == 3 * 256
    assert s.layer_parts() == (0, 0, 8)


def test_a_merge_drops_dead_rows() -> None:
    s = lsm_store(layers=3, parts_per_layer=2)
    write(s, upserts(range(0, 2), "a"))
    write(s, upserts(range(1, 3), "b"))
    assert s.layer_parts() == (0, 1, 0)
    assert s.stats().rows == 3
    assert values(s) == [(0, "a"), (1, "b"), (2, "b")]


def test_a_part_with_no_live_rows_is_dropped() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 2), "a"))
    write(s, upserts(range(0, 2), "b"))
    assert (s.stats().parts, s.stats().rows) == (1, 2)


def test_a_newer_version_after_a_merge_supersedes_the_merged_row() -> None:
    s = lsm_store(layers=3, parts_per_layer=2)
    write(s, upserts(range(0, 4), "a"))
    write(s, upserts(range(10, 14), "a"))
    assert s.layer_parts() == (0, 1, 0)
    write(s, upserts(range(2, 3), "b"))
    assert values(s)[2] == (2, "b")
    assert live_bits(s) == [
        [True, True, False, True, True, True, True, True],
        [True],
    ]


def test_a_delete_after_a_merge_kills_the_merged_row() -> None:
    s = lsm_store(layers=3, parts_per_layer=2)
    write(s, upserts(range(0, 4), "a"))
    write(s, upserts(range(10, 14), "a"))
    write(s, delete(3))
    assert ids(s) == [0, 1, 2, 10, 11, 12, 13]
    assert s.layer_parts() == (0, 1, 0), "the delete stored nothing"
    assert s.stats().rows == 8, "the dead row stays held in its part"
    assert s.stats().live_rows == 7, "rows counts held rows, live_rows the live ones"


def test_an_empty_batch_adds_no_part_and_fixes_no_schema() -> None:
    s = lsm_store()
    write(s, make_batch([]))
    assert (s.stats().parts, s.layer_parts()) == (0, (0, 0, 0, 0))
    # A different schema is still accepted: the empty batch fixed nothing.
    write(s, pa.record_batch({"id": pa.array([1], pa.int64()), "op": ["upsert"]}))
    assert s.stats().parts == 1
    assert s.query(0)[1] == 1


def test_an_all_delete_batch_adds_no_part() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 3), "v"))
    write(s, delete(1, 7))
    assert (s.stats().parts, s.layer_parts()) == (1, (1, 0, 0, 0))
    assert ids(s) == [0, 2]


# ---- reads ----


def test_reads_merge_parts_in_key_order_and_page() -> None:
    s = lsm_store()
    write(s, make_batch([(i, "n", "a", "upsert") for i in (5, 1, 9)]))
    write(s, make_batch([(i, "n", "a", "upsert") for i in (3, 7)]))
    write(s, make_batch([(2, "n", "a", "upsert")]))
    assert ids(s) == [1, 2, 3, 5, 7, 9]
    rows, total = s.query(2)
    assert [r["id"] for r in rows] == [1, 2]
    assert total == 6


def test_query_drops_the_order_and_op_columns() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 1), "a"))
    [row], _ = s.query(0)
    assert set(row) == {"id", "name", "value"}


def test_an_empty_store_has_no_rows() -> None:
    assert lsm_store().query(10) == ([], 0)


def test_live_batches_share_the_stores_buffers() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 2), "a"))
    write(s, upserts(range(1, 2), "b"))
    views = s.live_batches()
    assert [v.column(LIVE_COLUMN).to_pylist() for v in views] == [[True, False], [True]]
    part = s._snapshot.parts[0]
    assert (
        views[0].column("id").buffers()[1].address
        == part.batch.column("id").buffers()[1].address
    )


def test_a_view_taken_before_a_write_is_unchanged_by_it() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 2), "a"))
    before = s.live_batches()
    snapshot = s._snapshot
    write(s, upserts(range(0, 1), "b"))
    assert before[0].column(LIVE_COLUMN).to_pylist() == [True, True]
    assert [p.is_live(0) for p in snapshot.parts] == [True]


def test_readers_see_a_consistent_snapshot_while_the_writer_merges() -> None:
    s = lsm_store(layers=3, parts_per_layer=2)
    started = threading.Event()
    done = threading.Event()
    seen: list[int] = []
    # An assert inside the thread would not fail the test: collect instead.
    torn: list[list[int]] = []

    def read() -> None:
        while not done.is_set():
            rows, total = s.query(0)
            got = [r["id"] for r in rows]
            if got != list(range(total)) or total % 2:
                torn.append(got)  # a message seen half-written, or out of order
            seen.append(total)
            started.set()

    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    started.wait(5)
    for n in range(300):
        s.ingest([upserts(range(2 * n, 2 * n + 2), "a")])
    done.set()
    reader.join(10)
    assert not reader.is_alive(), "the reader never finished"
    assert not torn, torn[:1]
    assert seen[0] == 0 and seen == sorted(seen)
    check(s)
    # 300 batches with P = 2, L = 3: layer digits 0, 0 and 300 / 4 top parts.
    assert s.layer_parts() == (0, 0, 75)


def test_concurrent_ingest_loses_no_rows() -> None:
    # HTTP worker threads and the transport thread both write: the store must
    # serialise its writers itself.
    s = lsm_store(layers=3, parts_per_layer=2)
    writers, batches_per_writer = 8, 50

    def run(writer: int) -> None:
        for b in range(batches_per_writer):
            base = (writer * batches_per_writer + b) * 2
            s.ingest([upserts(range(base, base + 2), "a")])

    with ThreadPoolExecutor(max_workers=writers) as pool:
        futures = [pool.submit(run, w) for w in range(writers)]
        for f in futures:
            f.result(timeout=30)  # surfaces a writer's exception; bounds a deadlock
    check(s)
    assert s.query(0)[1] == writers * batches_per_writer * 2


# ---- capacity ----


def test_a_message_whose_second_batch_would_overflow_writes_nothing() -> None:
    s = lsm_store(max_rows=3)
    with pytest.raises(StoreFullError) as err:
        s.ingest([upserts(range(0, 2), "a"), upserts(range(2, 4), "a")])
    assert (err.value.held, err.value.max_rows) == (0, 3)
    check(s)
    assert s.query(0) == ([], 0)
    assert s.stats().full
    assert s.stats().refused_batches_total == 2


def test_a_two_batch_first_message_is_checked_and_applied_in_order() -> None:
    s = lsm_store()
    reordered = make_batch([(1, "a", "v2", "upsert")]).select(
        ["op", "value", "name", "id"]
    )
    s.ingest([upserts(range(0, 2), "v1"), reordered])
    check(s)
    assert values(s) == [(0, "v1"), (1, "v2")]
    assert s.layer_parts() == (2, 0, 0, 0)


def test_a_first_message_whose_batches_disagree_writes_and_fixes_nothing() -> None:
    s = lsm_store()
    wider = upserts(range(1, 2), "b").append_column("extra", pa.array([1]))
    with pytest.raises(InvalidBatchError):
        s.ingest([upserts(range(0, 1), "a"), wider])
    assert s.query(0) == ([], 0)
    # Nothing was fixed: the narrower schema is still accepted.
    write(s, pa.record_batch({"id": pa.array([1], pa.int64()), "op": ["upsert"]}))


def test_a_frozen_store_still_reports_an_invalid_message_as_invalid() -> None:
    s = lsm_store(max_rows=1)
    with pytest.raises(StoreFullError):
        s.ingest([upserts(range(0, 2), "a")])
    no_op = make_batch([(1, "x", "v", "upsert")]).select(["id", "name", "value"])
    with pytest.raises(InvalidBatchError):
        s.ingest([upserts(range(5, 6), "b"), no_op])
    assert s.stats().refused_batches_total == 1


def test_a_batch_over_max_rows_is_refused_whole_and_freezes_the_store(caplog) -> None:
    s = lsm_store(max_rows=10)
    write(s, upserts(range(0, 8), "a"))
    caplog.set_level(logging.ERROR, logger="persistence.stream_store.lsm.store")
    # Ids 6 and 7 would supersede rows of the first part, 8..12 are new.
    with pytest.raises(
        StoreFullError,
        match=r"^stream store full: 8 rows held, max_rows 10; message discarded$",
    ):
        s.ingest([upserts(range(6, 12), "b")])
    check(s)
    assert values(s) == [(i, "a") for i in range(8)]
    assert s.stats().full
    [first] = caplog.records
    assert first.getMessage().startswith("FATAL:")
    assert first.fields == {  # type: ignore[attr-defined]
        "fatal": True,
        "held": 8,
        "max_rows": 10,
        "batches": 1,
        "rows": 6,
        "stored": 6,
    }
    # Frozen: a batch that fits, and one that only deletes, are refused.
    with pytest.raises(StoreFullError):
        s.ingest([upserts(range(0, 1), "c")])
    with pytest.raises(StoreFullError):
        s.ingest([delete(0)])
    assert "stored" not in caplog.records[-1].fields  # type: ignore[attr-defined]
    # An empty batch carries nothing to refuse.
    s.ingest([make_batch([])])
    check(s)
    assert s.stats().refused_batches_total == 3
    assert len(caplog.records) == 3


def test_dead_rows_count_toward_max_rows() -> None:
    s = lsm_store(max_rows=4)
    write(s, upserts(range(0, 3), "a"))
    write(s, upserts(range(0, 1), "b"))
    # 3 live + 1 would fit a live-row cap; 4 held + 1 does not.
    assert (s.stats().rows, s.stats().live_rows) == (4, 3)
    with pytest.raises(StoreFullError):
        s.ingest([upserts(range(10, 11), "c")])


def test_a_batch_is_measured_by_the_rows_it_would_store() -> None:
    s = lsm_store(max_rows=3)
    write(
        s,
        make_batch(
            [
                (1, "n", "old", "upsert"),
                (1, "n", "new", "upsert"),
                (2, "n", "v", "upsert"),
                (9, "n", "", "delete"),
            ]
        ),
    )
    assert s.stats().rows == 2
    write(s, make_batch([(3, "n", "v", "upsert"), (2, "n", "", "delete")]))
    assert (s.stats().rows, s.stats().live_rows) == (3, 2)
    # At the cap, a batch that only deletes stores nothing, so it is admitted.
    write(s, delete(1))
    assert ids(s) == [3]
    assert not s.stats().full
    assert s.stats().refused_batches_total == 0


def test_a_first_batch_over_max_rows_fixes_no_schema() -> None:
    s = lsm_store(max_rows=1)
    with pytest.raises(StoreFullError):
        s.ingest([upserts(range(0, 2), "a")])
    assert s._snapshot.schema is None
    s.validate([pa.record_batch({"id": pa.array([1], pa.int64()), "op": ["upsert"]})])


# ---- model test ----


class _Rng:
    """A fixed-seed xorshift generator: deterministic, no dependency."""

    MASK = (1 << 64) - 1

    def __init__(self, seed: int) -> None:
        self.x = seed

    def below(self, n: int) -> int:
        self.x ^= (self.x << 13) & self.MASK
        self.x ^= self.x >> 7
        self.x ^= (self.x << 17) & self.MASK
        return self.x % n


def test_random_writes_match_a_model() -> None:
    """Random upserts, deletes and in-batch duplicates over a small key range,
    with small layers and a small cap, against a dict model of the same rules:
    last write wins, a delete removes, and once a batch would take the rows held
    over the cap it is refused and the store freezes."""
    # With this seed the store fills after about 100 batches, so the run covers
    # both merges into the top layer and a long frozen stretch.
    max_rows = 100
    s = lsm_store(layers=3, parts_per_layer=2, max_rows=max_rows)
    model: dict[int, str] = {}
    frozen = False
    refused = 0
    rng = _Rng(0x9E3779B97F4A7C15)
    for step in range(500):
        rows: list[tuple[int, str, str]] = []
        for i in range(1 + rng.below(8)):
            op = "delete" if rng.below(4) == 0 else "upsert"
            rows.append((rng.below(40), f"s{step}r{i}", op))
        last: dict[int, str] = {}
        for key, _, op in rows:
            last[key] = op
        stored = sum(1 for op in last.values() if op != "delete")
        held = s.stats().rows
        frozen = frozen or held + stored > max_rows
        batch = make_batch([(key, "n", value, op) for key, value, op in rows])
        if frozen:
            refused += 1
            with pytest.raises(StoreFullError) as err:
                s.ingest([batch])
            assert err.value.held == held, f"step {step}"
        else:
            s.ingest([batch])
            for key, value, op in rows:
                if op == "delete":
                    model.pop(key, None)
                else:
                    model[key] = value
        check(s)
        assert values(s) == sorted(model.items()), f"step {step}"
        assert s.query(0)[1] == len(model), f"step {step}"
        assert s.stats().live_rows == len(model), f"step {step}"
        assert s.stats().refused_batches_total == refused, f"step {step}"
    assert s.stats().full, "the run never became full"
    assert refused <= 400, f"the store froze after {500 - refused} batches"
    assert s.layer_parts()[2] > 0, "the run never merged into the top layer"


# ---- failure handling ----


def test_a_failed_merge_is_retried_only_once_its_layer_has_doubled() -> None:
    s = lsm_store(layers=3, parts_per_layer=2)
    s._fail_merges = True
    write(s, upserts(range(0, 2), "a"))
    write(s, upserts(range(2, 4), "a"))
    assert s.layer_parts() == (2, 0, 0)
    assert s.stats().merge_failures_total == 1
    # No new part, then 3 parts (< 2 x 2): no retry.
    write(s, delete(99))
    write(s, upserts(range(4, 6), "a"))
    assert s.layer_parts() == (3, 0, 0)
    assert s.stats().merge_failures_total == 1
    # 4 parts: retried, and it fails again; the next retry waits for 8.
    write(s, upserts(range(6, 8), "a"))
    assert s.stats().merge_failures_total == 2
    s._fail_merges = False
    for n in range(4, 7):
        write(s, upserts(range(2 * n, 2 * n + 2), "a"))
    assert s.layer_parts() == (7, 0, 0), "still waiting for 8 parts"
    assert ids(s) == list(range(14))
    write(s, upserts(range(14, 16), "a"))
    assert s.layer_parts() == (0, 1, 0)
    assert s.stats().merge_failures_total == 2
    assert ids(s) == list(range(16))


def test_a_failed_commit_poisons_the_store() -> None:
    s = lsm_store()
    write(s, upserts(range(0, 2), "a"))
    s._fail_next_commit = True
    with pytest.raises(StorePoisonedError, match="mid-commit"):
        s.ingest([upserts(range(0, 1), "b")])
    assert s.stats().poisoned
    with pytest.raises(StorePoisonedError) as err:
        s.ingest([upserts(range(5, 6), "c")])
    assert str(err.value) == POISONED
    assert values(s) == [(0, "a"), (1, "a")]

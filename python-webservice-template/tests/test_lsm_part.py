"""The part bitmap: Arrow bit order, copy on write, zero-copy views."""

import pyarrow as pa

from persistence.stream_store.lsm.part import LIVE_COLUMN, Part


def _part(rows: int) -> Part:
    batch = pa.record_batch({"id": pa.array(range(rows), pa.int64())})
    return Part.new(7, batch, [(i,) for i in range(rows)])


def test_a_new_part_is_all_live() -> None:
    part = _part(11)
    assert part.rows == 11
    assert part.live_rows == 11
    assert part.popcount() == 11
    assert all(part.is_live(r) for r in range(11))


def test_killed_returns_a_copy_and_leaves_the_original() -> None:
    part = _part(10)
    dead = part.killed([0, 9])
    assert [dead.is_live(r) for r in range(10)] == [False] + [True] * 8 + [False]
    assert dead.live_rows == 8
    assert dead.popcount() == 8
    assert part.live_rows == 10
    assert all(part.is_live(r) for r in range(10))


def test_next_live_skips_dead_rows() -> None:
    part = _part(5).killed([0, 1, 3])
    assert part.next_live(0) == 2
    assert part.next_live(3) == 4
    assert part.next_live(5) is None


def test_live_mask_and_column_share_the_bitmap() -> None:
    part = _part(9).killed([1, 8])
    mask = part.live_mask()
    assert mask.to_pylist() == [True, False] + [True] * 6 + [False]
    assert mask.buffers()[1].address == pa.py_buffer(part.live).address
    view = part.with_live_column()
    assert view.schema.names == ["id", LIVE_COLUMN]
    assert (
        view.column("id").buffers()[1].address
        == part.batch.column("id").buffers()[1].address
    )

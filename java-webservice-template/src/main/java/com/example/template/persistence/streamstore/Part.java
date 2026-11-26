package com.example.template.persistence.streamstore;

import java.util.BitSet;
import java.util.List;
import java.util.stream.Stream;

/**
 * One part of the layered store: rows sorted by id, every one an upsert, and a bitmap of which are
 * still the live version of their id. Immutable: {@link #killed} returns a copy, so a published
 * snapshot never changes.
 */
final class Part {

    /** Unique per store; the index locates rows by it. */
    final long id;

    private final LsmRow[] rows;
    private final BitSet live;
    private final int liveRows;

    private Part(long id, LsmRow[] rows, BitSet live, int liveRows) {
        this.id = id;
        this.rows = rows;
        this.live = live;
        this.liveRows = liveRows;
    }

    /** A part whose rows (sorted by id, ids distinct) are all live. */
    static Part of(long id, LsmRow[] rows) {
        BitSet live = new BitSet(rows.length);
        live.set(0, rows.length);
        return new Part(id, rows, live, rows.length);
    }

    int rows() {
        return rows.length;
    }

    int liveRows() {
        return liveRows;
    }

    int popcount() {
        return live.cardinality();
    }

    boolean isLive(int row) {
        return live.get(row);
    }

    long key(int row) {
        return rows[row].id();
    }

    LsmRow row(int row) {
        return rows[row];
    }

    /** The first live row at or after {@code from}, or -1. */
    int nextLive(int from) {
        return live.nextSetBit(from);
    }

    /** The live rows in id order. */
    Stream<LsmRow> live() {
        return live.stream().mapToObj(r -> rows[r]);
    }

    /** A copy with {@code dead} (distinct live rows) cleared. */
    Part killed(List<Integer> dead) {
        BitSet bits = (BitSet) live.clone();
        dead.forEach(bits::clear);
        return new Part(id, rows, bits, liveRows - dead.size());
    }
}

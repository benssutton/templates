package com.example.template.persistence.streamstore;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.LoggingEventBuilder;

/**
 * In-memory layered LSM store (the root README's "Stream store (LSM)" decision).
 *
 * <p>Supersede on write: a writer-private index maps every id to the part and row holding its live
 * version. A newer version, or a delete, clears the old row's bit in that part's live bitmap;
 * deletes are never stored. So reads never deduplicate and merges only drop dead rows.
 *
 * <p>Layers: each incoming batch becomes one part in layer 0, sorted by id. When layer {@code i <
 * L-1} holds {@code P} parts they merge (live rows only) into one part appended to layer {@code
 * i+1}. The top layer never merges, so overflow happens only there. A layer-{@code i} part covers
 * at least {@code P^i} batches, at most {@code (L-1)(P-1)} parts sit below the top layer, and every
 * row is written at most {@code L} times. A failed merge is retried only once its layer's part
 * count has doubled.
 *
 * <p>Capacity: {@code maxRows} caps the rows held (live rows plus the dead rows still inside
 * parts). A message ({@link #ingest} call) is admitted whole: if the rows it would store (its
 * upserts after the newest-per-id dedup, counted before the rows it supersedes are freed) would
 * take the rows held over the cap, it is refused with {@link StoreFullException} and the store
 * freezes. From then on every non-empty message is refused, deletes included, so the store goes
 * stale rather than partly updated. Every refusal is logged as FATAL. Reads keep serving the rows
 * held; only rebuilding the store (a restart, or a refresh from a persistent store) unfreezes it.
 *
 * <p>Concurrency: one writer at a time (a lock); readers never lock, they read an immutable
 * snapshot published at the end of every write.
 *
 * <p>Poisoning: every fallible step runs before the first change to writer state. A {@code
 * RuntimeException} or {@code Error} after that point may leave the index and bitmaps half-updated,
 * so it poisons the store: every later write is refused, readers keep the last snapshot and
 * readiness fails.
 */
public class LsmStore {

    private static final Logger LOG = LoggerFactory.getLogger(LsmStore.class);
    private static final Comparator<LsmRow> BY_ID = Comparator.comparingLong(LsmRow::id);

    public static final String POISONED = "LSM store poisoned by a failed write";

    /** {@code rows}: live rows in id order, at most {@code limit}; {@code total}: all live rows. */
    public record QueryResult(List<LsmRow> rows, long total) {}

    /**
     * {@code rows}: rows held, dead ones included (what maxRows caps); {@code liveRows}: what
     * /data/cache serves.
     */
    public record Stats(
            long rows,
            long liveRows,
            long parts,
            long maxRows,
            boolean full,
            long refusedBatchesTotal,
            long mergeFailuresTotal,
            boolean poisoned) {}

    /** Where the live version of an id is held. */
    record Loc(long part, int row) {}

    /** What readers see; {@code parts} oldest data first (top layer down to layer 0). */
    record Snapshot(List<Part> parts, List<Integer> layerParts, long liveRows, long heldRows) {}

    /**
     * One checked batch, ready to commit: its newest upsert per id, sorted, and its deleted ids.
     */
    private record Prepared(LsmRow[] stored, long[] deletes) {}

    private final ReentrantLock writer = new ReentrantLock();
    private long nextPart; // guarded by `writer`
    private volatile boolean full;
    private volatile boolean poisoned;
    private final AtomicLong refusedTotal = new AtomicLong();
    private final AtomicLong mergeFailuresTotal = new AtomicLong();

    /** Rows written into parts, merges included: over the rows stored, the write amplification. */
    private final AtomicLong writtenTotal = new AtomicLong();

    // Package-private for LsmStoreTest. layers, mergeFailedAt and index are writer state, guarded
    // by `writer`. The hooks make every merge fail, or the next commit fail once it has changed
    // the index.
    final int partsPerLayer;
    final long maxRows;
    final List<List<Part>> layers = new ArrayList<>();

    /** Per layer: the part count at which its merge last failed, 0 when none. */
    final int[] mergeFailedAt;

    final Map<Long, Loc> index = new HashMap<>();
    volatile Snapshot snapshot;
    volatile boolean failMerges;
    volatile boolean failNextCommit;

    public LsmStore(int layers, int partsPerLayer, int maxRows) {
        if (layers < 2 || partsPerLayer < 2 || maxRows < 1) {
            throw new IllegalArgumentException(
                    "need layers >= 2, partsPerLayer >= 2, maxRows >= 1; got %d, %d, %d"
                            .formatted(layers, partsPerLayer, maxRows));
        }
        this.partsPerLayer = partsPerLayer;
        this.maxRows = maxRows;
        for (int i = 0; i < layers; i++) {
            this.layers.add(new ArrayList<>());
        }
        this.mergeFailedAt = new int[layers];
        publish();
    }

    /**
     * Writes one message: every batch in order, or none of them; readers see it at once.
     *
     * @throws StoreFullException the store is, or this message would make it, full
     * @throws IllegalStateException the store is poisoned, or this write poisoned it
     */
    public void ingest(List<List<LsmRow>> batches) {
        writer.lock();
        try {
            if (poisoned) {
                throw new IllegalStateException(POISONED);
            }
            apply(batches);
        } finally {
            writer.unlock();
        }
    }

    /** Live rows in id order, at most {@code limit} (0 = all), and the live total. Lock-free. */
    public QueryResult query(int limit) {
        Snapshot snap = snapshot;
        List<Part> parts = snap.parts();
        long wanted = limit <= 0 ? snap.liveRows() : Math.min(limit, snap.liveRows());
        // Each part is sorted by id and live ids are unique across parts, so a k-way merge
        // yields id order directly and stops after `wanted` rows. Heads are {part, row}.
        PriorityQueue<int[]> heads =
                new PriorityQueue<>(Comparator.comparingLong(h -> parts.get(h[0]).key(h[1])));
        for (int i = 0; i < parts.size(); i++) {
            int row = parts.get(i).nextLive(0);
            if (row >= 0) {
                heads.add(new int[] {i, row});
            }
        }
        List<LsmRow> out = new ArrayList<>((int) wanted);
        while (out.size() < wanted && !heads.isEmpty()) {
            int[] head = heads.poll();
            Part part = parts.get(head[0]);
            out.add(part.row(head[1]));
            int next = part.nextLive(head[1] + 1);
            if (next >= 0) {
                heads.add(new int[] {head[0], next});
            }
        }
        return new QueryResult(List.copyOf(out), snap.liveRows());
    }

    public Stats stats() {
        Snapshot snap = snapshot;
        return new Stats(
                snap.heldRows(),
                snap.liveRows(),
                snap.parts().size(),
                maxRows,
                full,
                refusedTotal.get(),
                mergeFailuresTotal.get(),
                poisoned);
    }

    /** Parts per layer, layer 0 first. */
    public List<Integer> layerParts() {
        return snapshot.layerParts();
    }

    long rowsWritten() {
        return writtenTotal.get();
    }

    private void apply(List<List<LsmRow>> batches) {
        List<List<LsmRow>> nonEmpty = batches.stream().filter(b -> !b.isEmpty()).toList();
        if (nonEmpty.isEmpty()) {
            return;
        }
        long rows = nonEmpty.stream().mapToLong(List::size).sum();
        if (full) {
            // Frozen: skip the dedup and sort of a message refused anyway.
            throw refuse(nonEmpty.size(), rows, null);
        }
        List<Prepared> prepared = nonEmpty.stream().map(LsmStore::prepare).toList();
        // Counted before any of the message's superseded rows are freed.
        long stored = prepared.stream().mapToLong(p -> p.stored().length).sum();
        if (heldRows() + stored > maxRows) {
            throw refuse(prepared.size(), rows, stored);
        }
        try {
            for (Prepared p : prepared) {
                commit(p);
            }
            publish();
        } catch (RuntimeException | Error e) {
            poisoned = true;
            LOG.error("LSM write failed mid-commit; the store refuses every later write", e);
            if (e instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException(
                    "LSM write failed mid-commit; the store is poisoned", e);
        }
    }

    /** Within a batch the last row of an id wins; a delete removes the id and is not stored. */
    private static Prepared prepare(List<LsmRow> batch) {
        Map<Long, LsmRow> last = new HashMap<>();
        for (LsmRow row : batch) {
            last.put(row.id(), row);
        }
        LsmRow[] stored =
                last.values().stream()
                        .filter(r -> !r.isDelete())
                        .sorted(BY_ID)
                        .toArray(LsmRow[]::new);
        long[] deletes =
                last.values().stream().filter(LsmRow::isDelete).mapToLong(LsmRow::id).toArray();
        return new Prepared(stored, deletes);
    }

    /** Supersede, add the batch's part to layer 0, cascade. */
    private void commit(Prepared p) {
        long partId = nextPart++;
        Map<Long, List<Integer>> dead = new HashMap<>();
        for (long id : p.deletes()) {
            markDead(dead, index.remove(id));
        }
        LsmRow[] stored = p.stored();
        for (int row = 0; row < stored.length; row++) {
            markDead(dead, index.put(stored[row].id(), new Loc(partId, row)));
        }
        kill(dead);
        if (failNextCommit) {
            failNextCommit = false;
            throw new IllegalStateException("injected commit failure");
        }
        if (stored.length > 0) {
            layers.getFirst().add(Part.of(partId, stored));
            writtenTotal.addAndGet(stored.length);
        }
        cascade();
    }

    private static void markDead(Map<Long, List<Integer>> dead, Loc old) {
        if (old != null) {
            dead.computeIfAbsent(old.part(), k -> new ArrayList<>()).add(old.row());
        }
    }

    /** Clears rows (part id to rows), copying each touched bitmap once; drops dead parts. */
    private void kill(Map<Long, List<Integer>> dead) {
        if (dead.isEmpty()) {
            return;
        }
        for (List<Part> layer : layers) {
            layer.replaceAll(p -> dead.containsKey(p.id) ? p.killed(dead.get(p.id)) : p);
            layer.removeIf(p -> p.liveRows() == 0);
        }
    }

    private StoreFullException refuse(int batches, long rows, Long stored) {
        long held = heldRows();
        full = true;
        refusedTotal.addAndGet(batches);
        // SLF4J has no FATAL level: the prefix and the `fatal` key mark it.
        LoggingEventBuilder event =
                LOG.atError()
                        .addKeyValue("fatal", true)
                        .addKeyValue("held", held)
                        .addKeyValue("max_rows", maxRows)
                        .addKeyValue("batches", batches)
                        .addKeyValue("rows", rows);
        if (stored != null) {
            event = event.addKeyValue("stored", stored);
        }
        event.log(
                "FATAL: LSM store full; message discarded. The store refuses every new batch until it is rebuilt");
        return new StoreFullException(held, maxRows);
    }

    /**
     * Merges every lower layer that holds P parts into the next one up. A failed merge loses
     * nothing and is counted; it is retried only once the layer's part count has doubled, so a
     * deterministic failure costs a logarithmic number of whole-layer copies, not one per write.
     */
    private void cascade() {
        for (int layer = 0; layer < layers.size() - 1; layer++) {
            int parts = layers.get(layer).size();
            if (parts < partsPerLayer) {
                mergeFailedAt[layer] = 0;
                continue;
            }
            if (mergeFailedAt[layer] > 0 && parts < 2 * mergeFailedAt[layer]) {
                continue;
            }
            try {
                mergeLayer(layer);
                mergeFailedAt[layer] = 0;
            } catch (RuntimeException e) {
                mergeFailedAt[layer] = parts;
                mergeFailuresTotal.incrementAndGet();
                LOG.error(
                        "LSM merge failed; retried once the layer's part count doubles (layer {}, {} parts)",
                        layer,
                        parts,
                        e);
            }
        }
    }

    /** All or nothing: the merged rows are built before anything changes. */
    private void mergeLayer(int layer) {
        if (failMerges) {
            throw new IllegalStateException("injected merge failure");
        }
        List<Part> parts = layers.get(layer);
        LsmRow[] merged = parts.stream().flatMap(Part::live).toArray(LsmRow[]::new);
        Arrays.sort(merged, BY_ID);
        long id = nextPart++;
        parts.clear();
        if (merged.length > 0) {
            // Every merged row is live, so its id is indexed already: move the entry.
            for (int row = 0; row < merged.length; row++) {
                index.put(merged[row].id(), new Loc(id, row));
            }
            writtenTotal.addAndGet(merged.length);
            layers.get(layer + 1).add(Part.of(id, merged));
        }
    }

    private long heldRows() {
        return layers.stream().flatMap(List::stream).mapToLong(Part::rows).sum();
    }

    private void publish() {
        List<Part> parts = new ArrayList<>();
        for (int i = layers.size() - 1; i >= 0; i--) {
            parts.addAll(layers.get(i));
        }
        snapshot =
                new Snapshot(
                        List.copyOf(parts),
                        layers.stream().map(List::size).toList(),
                        parts.stream().mapToLong(Part::liveRows).sum(),
                        parts.stream().mapToLong(Part::rows).sum());
    }
}

package com.example.template.persistence.streamstore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.spi.ILoggingEvent;
import com.example.template.support.LogCapture;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.slf4j.event.KeyValuePair;

class LsmStoreTest {

    private static LsmStore store(int layers, int partsPerLayer, int maxRows) {
        return new LsmStore(layers, partsPerLayer, maxRows);
    }

    private static LsmStore store() {
        return store(4, 8, 1_000_000);
    }

    private static List<LsmRow> upserts(long from, long to, String value) {
        return LongStream.range(from, to)
                .mapToObj(i -> new LsmRow(i, "n" + i, value, "upsert"))
                .toList();
    }

    private static List<LsmRow> deletes(long... ids) {
        return LongStream.of(ids).mapToObj(i -> new LsmRow(i, "n" + i, "", "delete")).toList();
    }

    private static List<Long> ids(LsmStore s) {
        return s.query(0).rows().stream().map(LsmRow::id).toList();
    }

    private static List<String> values(LsmStore s) {
        return s.query(0).rows().stream().map(r -> r.id() + "=" + r.value()).toList();
    }

    /** Each part's live bitmap, oldest part first. */
    private static List<List<Boolean>> liveBits(LsmStore s) {
        return s.snapshot.parts().stream()
                .map(p -> IntStream.range(0, p.rows()).mapToObj(p::isLive).toList())
                .toList();
    }

    /** One batch per message. */
    private static void write(LsmStore s, List<LsmRow> batch) {
        s.ingest(List.of(batch));
        check(s);
    }

    /**
     * Fails unless the writer's index, bitmaps, layers and published snapshot agree: one index
     * entry per live row, each pointing at a set bit holding that id; each part's live count equal
     * to its popcount and above zero; no layer below the top at P parts or more unless its merge is
     * recorded as failed; rows held within maxRows; full exactly when a batch was refused; the
     * snapshot in step with the writer.
     */
    static void check(LsmStore s) {
        Map<Long, Part> parts = new HashMap<>();
        s.layers.forEach(layer -> layer.forEach(p -> parts.put(p.id, p)));
        long live = parts.values().stream().mapToLong(Part::liveRows).sum();
        assertThat(s.index).as("index entries == live rows").hasSize((int) live);
        s.index.forEach((id, loc) -> {
            Part p = parts.get(loc.part());
            assertThat(p).as("%s names a part", loc).isNotNull();
            assertThat(p.isLive(loc.row())).as("%s is live", loc).isTrue();
            assertThat(p.key(loc.row())).as("%s holds its id", loc).isEqualTo(id);
        });
        parts.values()
                .forEach(p -> {
                    assertThat(p.liveRows()).isEqualTo(p.popcount());
                    assertThat(p.liveRows()).as("part %d", p.id).isPositive();
                });
        for (int i = 0; i < s.layers.size() - 1; i++) {
            assertThat(s.layers.get(i).size() < s.partsPerLayer || s.mergeFailedAt[i] > 0)
                    .as("layer %d holds %d parts with no failed merge", i, s.layers.get(i).size())
                    .isTrue();
        }
        long held = parts.values().stream().mapToLong(Part::rows).sum();
        assertThat(held).isLessThanOrEqualTo(s.maxRows);
        LsmStore.Stats stats = s.stats();
        assertThat(stats.full()).isEqualTo(stats.refusedBatchesTotal() > 0);
        assertThat(stats.liveRows()).isEqualTo(live);
        assertThat(stats.rows()).isEqualTo(held);
        assertThat(stats.parts()).isEqualTo(parts.size());
    }

    // ---- supersede on write ----

    @Test
    void aNewerVersionSupersedesTheOldRowOnWrite() {
        LsmStore s = store();
        write(s, upserts(0, 3, "a"));
        write(s, upserts(1, 2, "b"));
        assertThat(values(s)).containsExactly("0=a", "1=b", "2=a");
        assertThat(liveBits(s)).containsExactly(List.of(true, false, true), List.of(true));
        assertThat(s.stats().rows()).isEqualTo(4);
    }

    @Test
    void aDeleteHidesTheKeyAndIsNotStored() {
        LsmStore s = store();
        write(s, upserts(0, 2, "a"));
        write(s, deletes(0));
        assertThat(ids(s)).containsExactly(1L);
        LsmStore.Stats st = s.stats();
        assertThat(List.of(st.parts(), st.rows(), st.liveRows())).containsExactly(1L, 2L, 1L);
    }

    @Test
    void reinsertAfterDeleteWins() {
        LsmStore s = store();
        write(s, upserts(0, 1, "a"));
        write(s, deletes(0));
        write(s, upserts(0, 1, "b"));
        assertThat(values(s)).containsExactly("0=b");
    }

    @Test
    void theLastRowForAKeyWithinABatchWins() {
        LsmStore s = store();
        write(
                s,
                List.of(
                        new LsmRow(1, "n", "a", "upsert"),
                        new LsmRow(1, "n", "b", "upsert"),
                        new LsmRow(2, "n", "x", "upsert"),
                        new LsmRow(2, "n", "", "delete")));
        assertThat(values(s)).containsExactly("1=b");
        assertThat(s.stats().rows()).isEqualTo(1);
    }

    // ---- layers ----

    @Test
    void layersCountBatchesInBasePAndOnlyTheTopLayerOverflows() {
        LsmStore s = store(3, 2, 1_000_000);
        for (int n = 1; n <= 40; n++) {
            write(s, upserts(2L * n, 2L * n + 2, "a"));
            assertThat(s.layerParts())
                    .as("after %d batches", n)
                    .containsExactly(n % 2, n / 2 % 2, n / 4);
        }
    }

    @Test
    void writeAmplificationIsAtMostTheLayerCount() {
        LsmStore s = store(3, 4, 1_000_000);
        // 128 = 8 x 4^2 batches: every row has crossed both merges.
        for (int n = 0; n < 128; n++) {
            write(s, upserts(2L * n, 2L * n + 2, "a"));
        }
        assertThat(s.rowsWritten()).isEqualTo(3 * 256);
        assertThat(s.layerParts()).containsExactly(0, 0, 8);
    }

    @Test
    void aMergeDropsDeadRows() {
        LsmStore s = store(3, 2, 1_000_000);
        write(s, upserts(0, 2, "a"));
        write(s, upserts(1, 3, "b"));
        assertThat(s.layerParts()).containsExactly(0, 1, 0);
        assertThat(s.stats().rows()).isEqualTo(3);
        assertThat(values(s)).containsExactly("0=a", "1=b", "2=b");
    }

    @Test
    void aPartWithNoLiveRowsIsDropped() {
        LsmStore s = store();
        write(s, upserts(0, 2, "a"));
        write(s, upserts(0, 2, "b"));
        assertThat(s.stats().parts()).isEqualTo(1);
        assertThat(s.stats().rows()).isEqualTo(2);
    }

    @Test
    void aNewerVersionAfterAMergeSupersedesTheMergedRow() {
        LsmStore s = store(3, 2, 1_000_000);
        write(s, upserts(0, 2, "a"));
        write(s, upserts(2, 4, "a"));
        write(s, upserts(1, 2, "b"));
        assertThat(values(s)).containsExactly("0=a", "1=b", "2=a", "3=a");
    }

    @Test
    void aDeleteAfterAMergeKillsTheMergedRow() {
        LsmStore s = store(3, 2, 1_000_000);
        write(s, upserts(0, 4, "a"));
        write(s, upserts(10, 14, "a"));
        write(s, deletes(3));
        assertThat(ids(s)).containsExactly(0L, 1L, 2L, 10L, 11L, 12L, 13L);
        assertThat(s.layerParts()).as("the delete stored nothing").containsExactly(0, 1, 0);
        assertThat(s.stats().rows()).as("the dead row stays held in its part").isEqualTo(8);
        assertThat(s.stats().liveRows()).isEqualTo(7);
    }

    @Test
    void anEmptyBatchAddsNoPart() {
        LsmStore s = store();
        write(s, List.of());
        assertThat(s.stats().parts()).isZero();
    }

    @Test
    void anAllDeleteBatchAddsNoPart() {
        LsmStore s = store();
        write(s, upserts(0, 2, "a"));
        write(s, deletes(0, 9));
        assertThat(s.stats().parts()).isEqualTo(1);
        assertThat(ids(s)).containsExactly(1L);
    }

    // ---- reads ----

    @Test
    void readsMergePartsInKeyOrderAndPage() {
        LsmStore s = store();
        write(
                s,
                List.of(
                        new LsmRow(5, "n", "a", "upsert"),
                        new LsmRow(1, "n", "a", "upsert"),
                        new LsmRow(9, "n", "a", "upsert")));
        write(s, List.of(new LsmRow(3, "n", "a", "upsert"), new LsmRow(7, "n", "a", "upsert")));
        write(s, List.of(new LsmRow(2, "n", "a", "upsert")));
        assertThat(ids(s)).containsExactly(1L, 2L, 3L, 5L, 7L, 9L);
        LsmStore.QueryResult r = s.query(2);
        assertThat(r.rows()).extracting(LsmRow::id).containsExactly(1L, 2L);
        assertThat(r.total()).isEqualTo(6);
    }

    @Test
    void anEmptyStoreHasNoRows() {
        LsmStore.QueryResult r = store().query(10);
        assertThat(r.rows()).isEmpty();
        assertThat(r.total()).isZero();
    }

    @Test
    void aSnapshotTakenBeforeAWriteIsUnchangedByIt() {
        LsmStore s = store();
        write(s, upserts(0, 2, "a"));
        LsmStore.Snapshot before = s.snapshot;
        write(s, upserts(0, 1, "b"));
        assertThat(before.parts().getFirst().isLive(0)).isTrue();
        assertThat(before.liveRows()).isEqualTo(2);
    }

    @Test
    void readersSeeAConsistentSnapshotWhileTheWriterMerges() throws Exception {
        LsmStore s = store(3, 2, 1_000_000);
        AtomicReference<String> torn = new AtomicReference<>();
        List<Long> seen = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean done = new AtomicBoolean();
        Thread reader =
                Thread.ofPlatform()
                        .start(() -> {
                            try {
                                while (!done.get()) {
                                    LsmStore.QueryResult r = s.query(0);
                                    List<Long> got = r.rows().stream().map(LsmRow::id).toList();
                                    if (!got.equals(LongStream.range(0, r.total()).boxed().toList())
                                            || r.total() % 2 != 0) {
                                        torn.compareAndSet(null, got.toString());
                                    }
                                    seen.add(r.total());
                                    started.countDown();
                                }
                            } catch (RuntimeException | Error e) {
                                torn.compareAndSet(null, "reader threw " + e);
                                started.countDown();
                            }
                        });
        assertThat(started.await(5, TimeUnit.SECONDS)).as("reader started").isTrue();
        for (int n = 0; n < 300; n++) {
            s.ingest(List.of(upserts(2L * n, 2L * n + 2, "a")));
        }
        done.set(true);
        reader.join(10_000);
        assertThat(reader.isAlive()).as("reader stopped").isFalse();
        assertThat(torn.get()).isNull();
        assertThat(seen.getFirst()).isZero();
        assertThat(seen).isSorted();
        check(s);
        // 300 batches with P = 2, L = 3: layer digits 0, 0 and 300 / 4 top parts.
        assertThat(s.layerParts()).containsExactly(0, 0, 75);
    }

    @Test
    void concurrentIngestLosesNoRows() throws Exception {
        LsmStore s = store(3, 2, 1_000_000);
        int writers = 8;
        int batchesPerWriter = 50;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                int writer = w;
                futures.add(
                        pool.submit(() -> {
                            for (int b = 0; b < batchesPerWriter; b++) {
                                long base = (long) (writer * batchesPerWriter + b) * 2;
                                s.ingest(List.of(upserts(base, base + 2, "a")));
                            }
                        }));
            }
            // A writer's exception surfaces here, and a deadlock fails instead of hanging.
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow(); // close() would wait forever on a deadlocked writer
        }
        check(s);
        assertThat(s.query(0).total()).isEqualTo(writers * batchesPerWriter * 2L);
    }

    // ---- capacity ----

    @Test
    void aMessageWhoseSecondBatchWouldOverflowWritesNothing() {
        LsmStore s = store(4, 8, 3);
        assertThatThrownBy(() -> s.ingest(List.of(upserts(0, 2, "a"), upserts(2, 4, "a"))))
                .isInstanceOfSatisfying(
                        StoreFullException.class,
                        e -> {
                            assertThat(e.held()).isZero();
                            assertThat(e.maxRows()).isEqualTo(3);
                        });
        check(s);
        assertThat(s.query(0).total()).isZero();
        assertThat(s.stats().refusedBatchesTotal()).isEqualTo(2);
    }

    @Test
    void aTwoBatchFirstMessageIsAppliedInOrder() {
        LsmStore s = store();
        s.ingest(List.of(upserts(0, 2, "v1"), List.of(new LsmRow(1, "n1", "v2", "upsert"))));
        check(s);
        assertThat(values(s)).containsExactly("0=v1", "1=v2");
        assertThat(s.layerParts()).containsExactly(2, 0, 0, 0);
    }

    @Test
    @ResourceLock(LogCapture.LOGBACK)
    void aBatchOverMaxRowsIsRefusedWholeAndFreezesTheStore() {
        LsmStore s = store(4, 8, 10);
        write(s, upserts(0, 8, "a"));
        List<String> allA = LongStream.range(0, 8).mapToObj(i -> i + "=a").toList();
        try (LogCapture log = LogCapture.attach(LsmStore.class)) {
            // Ids 6 and 7 would supersede rows of the first part, 8..12 are new.
            assertThatThrownBy(() -> s.ingest(List.of(upserts(6, 12, "b"))))
                    .isInstanceOf(StoreFullException.class)
                    .hasMessage("stream store full: 8 rows held, max_rows 10; message discarded");
            check(s);
            assertThat(values(s)).containsExactlyElementsOf(allA);
            assertThat(liveBits(s)).as("nothing was killed").containsExactly(nTrue(8));
            LsmStore.Stats stats = s.stats();
            assertThat(List.of(stats.rows(), stats.parts())).containsExactly(8L, 1L);
            assertThat(stats.full()).isTrue();
            assertThat(stats.refusedBatchesTotal()).isEqualTo(1);
            ILoggingEvent first = log.list.getFirst();
            assertThat(first.getFormattedMessage()).startsWith("FATAL:");
            assertThat(keyValues(first))
                    .containsEntry("fatal", true)
                    .containsEntry("held", 8L)
                    .containsEntry("max_rows", 10L)
                    .containsEntry("batches", 1)
                    .containsEntry("rows", 6L)
                    .containsEntry("stored", 6L);
            // Frozen: a batch that fits, and one that only deletes, are refused.
            for (List<LsmRow> frozen : List.of(upserts(20, 21, "c"), deletes(1))) {
                assertThatThrownBy(() -> s.ingest(List.of(frozen)))
                        .isInstanceOfSatisfying(
                                StoreFullException.class,
                                e -> {
                                    assertThat(e.held()).isEqualTo(8);
                                    assertThat(e.maxRows()).isEqualTo(10);
                                });
                check(s);
            }
            assertThat(keyValues(log.list.getLast())).doesNotContainKey("stored");
            // An empty batch carries nothing to refuse.
            write(s, List.of());
            assertThat(s.stats().refusedBatchesTotal()).isEqualTo(3);
            assertThat(log.list).hasSize(3);
            assertThat(values(s)).containsExactlyElementsOf(allA);
        }
    }

    private static List<Boolean> nTrue(int n) {
        return Collections.nCopies(n, true);
    }

    private static Map<String, Object> keyValues(ILoggingEvent e) {
        Map<String, Object> kv = new HashMap<>();
        for (KeyValuePair p : e.getKeyValuePairs()) {
            kv.put(p.key, p.value);
        }
        return kv;
    }

    @Test
    void deadRowsCountTowardMaxRows() {
        LsmStore s = store(4, 8, 4);
        write(s, upserts(0, 3, "a"));
        write(s, upserts(0, 1, "b"));
        // 3 live + 1 would fit a live-row cap; 4 held + 1 does not.
        assertThat(s.stats().rows()).isEqualTo(4);
        assertThat(s.stats().liveRows()).isEqualTo(3);
        assertThatThrownBy(() -> s.ingest(List.of(upserts(10, 11, "c"))))
                .isInstanceOfSatisfying(
                        StoreFullException.class,
                        e -> {
                            assertThat(e.held()).isEqualTo(4);
                            assertThat(e.maxRows()).isEqualTo(4);
                        });
        assertThat(s.stats().full()).isTrue();
    }

    /**
     * A batch is measured by the rows it would store, after the newest-per-id dedup and without its
     * deletes: one that fills the cap exactly is accepted, and so is a delete-only batch at the
     * cap.
     */
    @Test
    void aBatchIsMeasuredByTheRowsItWouldStore() {
        LsmStore s = store(4, 8, 3);
        write(s, upserts(0, 2, "a"));
        write(
                s,
                List.of(
                        new LsmRow(5, "n", "x", "upsert"),
                        new LsmRow(5, "n", "y", "upsert"),
                        new LsmRow(5, "n", "z", "upsert"),
                        new LsmRow(6, "n", "", "delete")));
        assertThat(values(s)).containsExactly("0=a", "1=a", "5=z");
        assertThat(s.stats().rows()).isEqualTo(3);
        write(s, deletes(0));
        assertThat(values(s)).containsExactly("1=a", "5=z");
        assertThat(s.stats().full()).isFalse();
        assertThat(s.stats().refusedBatchesTotal()).isZero();
    }

    @Test
    void invalidSizesAreRefused() {
        assertThatThrownBy(() -> new LsmStore(1, 2, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LsmStore(2, 1, 10))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LsmStore(2, 2, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ---- model test ----

    /** A fixed-seed xorshift generator: deterministic, no dependency. */
    private static final class Rng {
        private long x;

        Rng(long seed) {
            x = seed;
        }

        long below(long n) {
            x ^= x << 13;
            x ^= x >>> 7;
            x ^= x << 17;
            return Long.remainderUnsigned(x, n);
        }
    }

    /**
     * Random upserts, deletes and in-batch duplicates over a small key range, with small layers and
     * a small cap, against a TreeMap model of the same rules: last write wins, a delete removes,
     * and once a batch would take the rows held over the cap it is refused and the store freezes.
     */
    @Test
    void randomWritesMatchAModel() {
        // With this seed the store fills after about 100 batches, so the run covers both merges
        // into the top layer and a long frozen stretch.
        int maxRows = 100;
        LsmStore s = store(3, 2, maxRows);
        TreeMap<Long, String> model = new TreeMap<>();
        boolean frozen = false;
        long refused = 0;
        Rng rng = new Rng(0x9E3779B97F4A7C15L);
        for (int step = 0; step < 500; step++) {
            long count = 1 + rng.below(8);
            List<LsmRow> rows = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                String op = rng.below(4) == 0 ? "delete" : "upsert";
                rows.add(new LsmRow(rng.below(40), "n", "s" + step + "r" + i, op));
            }
            Map<Long, String> last = new HashMap<>();
            rows.forEach(r -> last.put(r.id(), r.op()));
            long stored = last.values().stream().filter(op -> !op.equals("delete")).count();
            long held = s.stats().rows();
            frozen |= held + stored > maxRows;
            if (frozen) {
                refused++;
                int at = step;
                assertThatThrownBy(() -> s.ingest(List.of(rows)))
                        .as("step %d", at)
                        .isInstanceOfSatisfying(
                                StoreFullException.class,
                                e -> assertThat(e.held()).isEqualTo(held));
            } else {
                s.ingest(List.of(rows));
                for (LsmRow r : rows) {
                    if (r.isDelete()) {
                        model.remove(r.id());
                    } else {
                        model.put(r.id(), r.value());
                    }
                }
            }
            check(s);
            List<String> want =
                    model.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).toList();
            assertThat(values(s)).as("step %d", step).isEqualTo(want);
            assertThat(s.query(0).total()).as("step %d", step).isEqualTo(model.size());
            assertThat(s.stats().refusedBatchesTotal()).as("step %d", step).isEqualTo(refused);
        }
        assertThat(s.stats().full()).as("the run became full").isTrue();
        assertThat(refused).as("froze after at least 100 batches").isLessThanOrEqualTo(400);
        assertThat(s.layerParts().get(2)).as("merged into the top layer").isPositive();
    }

    // ---- failure handling ----

    @Test
    void aFailedMergeIsRetriedOnlyOnceItsLayerHasDoubled() {
        LsmStore s = store(3, 2, 1_000_000);
        s.failMerges = true;
        write(s, upserts(0, 2, "a"));
        write(s, upserts(2, 4, "a"));
        assertThat(s.layerParts()).containsExactly(2, 0, 0);
        assertThat(s.stats().mergeFailuresTotal()).isEqualTo(1);
        // No new part, then 3 parts (< 2 x 2): no retry.
        write(s, deletes(99));
        write(s, upserts(4, 6, "a"));
        assertThat(s.layerParts()).containsExactly(3, 0, 0);
        assertThat(s.stats().mergeFailuresTotal()).isEqualTo(1);
        // 4 parts: retried, and it fails again; the next retry waits for 8.
        write(s, upserts(6, 8, "a"));
        assertThat(s.stats().mergeFailuresTotal()).isEqualTo(2);
        s.failMerges = false;
        for (long n = 4; n < 7; n++) {
            write(s, upserts(n * 2, n * 2 + 2, "a"));
        }
        assertThat(s.layerParts()).as("still waiting for 8 parts").containsExactly(7, 0, 0);
        assertThat(ids(s)).containsExactlyElementsOf(LongStream.range(0, 14).boxed().toList());
        write(s, upserts(14, 16, "a"));
        assertThat(s.layerParts()).containsExactly(0, 1, 0);
        assertThat(s.stats().mergeFailuresTotal()).isEqualTo(2);
        assertThat(ids(s)).containsExactlyElementsOf(LongStream.range(0, 16).boxed().toList());
    }

    @Test
    void aFailedCommitPoisonsTheStore() {
        LsmStore s = store();
        write(s, upserts(0, 2, "a"));
        s.failNextCommit = true;
        assertThatThrownBy(() -> s.ingest(List.of(upserts(0, 1, "b"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("mid-commit");
        assertThat(s.stats().poisoned()).isTrue();
        assertThatThrownBy(() -> s.ingest(List.of(upserts(5, 6, "c"))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(LsmStore.POISONED);
        assertThat(values(s)).containsExactly("0=a", "1=a");
    }
}

package com.example.template.dto.health;

import com.example.template.persistence.streamstore.LsmStore;
import io.micronaut.serde.annotation.Serdeable;

/**
 * The in-memory stream store's size and capacity state. {@code rows}: rows held, dead ones included
 * (what lsm-max-rows caps); {@code liveRows}: what /data/cache serves; {@code full}: a message
 * would have exceeded maxRows, so every new message is refused until the store is rebuilt (reads
 * still serve, so readiness stays up unless INGEST_STALE_FAILS_READINESS is on: a refused message
 * does not count as a batch, so a full store goes stale); {@code poisoned}: a write failed
 * mid-commit, so every later write is refused and readiness fails until restart.
 */
@Serdeable
public record StreamStoreStats(
        long rows,
        long liveRows,
        long parts,
        long maxRows,
        boolean full,
        long refusedBatchesTotal,
        long mergeFailuresTotal,
        boolean poisoned) {

    public static final StreamStoreStats EMPTY =
            new StreamStoreStats(0, 0, 0, 0, false, 0, 0, false);

    public static StreamStoreStats of(LsmStore.Stats s) {
        return new StreamStoreStats(
                s.rows(),
                s.liveRows(),
                s.parts(),
                s.maxRows(),
                s.full(),
                s.refusedBatchesTotal(),
                s.mergeFailuresTotal(),
                s.poisoned());
    }
}

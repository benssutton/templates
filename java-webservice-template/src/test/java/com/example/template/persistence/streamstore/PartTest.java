package com.example.template.persistence.streamstore;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class PartTest {

    private static Part part(int n) {
        LsmRow[] rows =
                IntStream.range(0, n)
                        .mapToObj(i -> new LsmRow(i, "n", "v", 0, "upsert"))
                        .toArray(LsmRow[]::new);
        return Part.of(7, rows);
    }

    @Test
    void aNewPartIsAllLive() {
        Part p = part(11);
        assertThat(p.rows()).isEqualTo(11);
        assertThat(p.liveRows()).isEqualTo(11);
        assertThat(p.popcount()).isEqualTo(11);
    }

    @Test
    void killedReturnsACopyAndLeavesTheOriginal() {
        Part p = part(10);
        Part dead = p.killed(List.of(0, 9));
        assertThat(dead.isLive(0)).isFalse();
        assertThat(dead.isLive(9)).isFalse();
        assertThat(dead.liveRows()).isEqualTo(8).isEqualTo(dead.popcount());
        assertThat(p.liveRows()).isEqualTo(10);
        assertThat(p.isLive(0)).isTrue();
    }

    @Test
    void nextLiveSkipsDeadRowsAndLiveStreamsOnlyLiveRows() {
        Part p = part(5).killed(List.of(0, 1, 3));
        assertThat(p.nextLive(0)).isEqualTo(2);
        assertThat(p.nextLive(3)).isEqualTo(4);
        assertThat(p.nextLive(5)).isEqualTo(-1);
        assertThat(p.live().map(LsmRow::id)).containsExactly(2L, 4L);
    }
}

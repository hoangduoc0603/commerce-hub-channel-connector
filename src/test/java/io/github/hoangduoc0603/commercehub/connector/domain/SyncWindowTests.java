package io.github.hoangduoc0603.commercehub.connector.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;

import org.junit.jupiter.api.Test;

class SyncWindowTests {

    private static final Instant CHECKPOINT = Instant.parse("2026-12-01T00:00:00Z");
    private static final Duration OVERLAP = Duration.ofMinutes(10);
    private static final Duration CHUNK = Duration.ofDays(1);

    @Test
    void F2_4a_behindByMoreThanOneChunkStopsAtTheChunkEnd() {
        assertThat(next(CHECKPOINT.plus(Duration.ofDays(3))))
                .isEqualTo(new SyncWindow(CHECKPOINT.minus(OVERLAP), CHECKPOINT.plus(CHUNK), false));
    }

    @Test
    void F5_2b_withinOneChunkReachesNow() {
        Instant now = CHECKPOINT.plus(Duration.ofMinutes(5));
        assertThat(next(now)).isEqualTo(new SyncWindow(CHECKPOINT.minus(OVERLAP), now, true));
        assertThat(next(CHECKPOINT.plus(CHUNK)).caughtUp()).as("đúng mép đoạn là đã đuổi kịp").isTrue();
    }

    // Đồng hồ pod này chậm hơn pod đã ghi checkpoint: cửa sổ vẫn hợp lệ, kéo lại một chút chứ không hở.
    @Test
    void F5_2b_clockBehindTheCheckpointNeverLeavesAGap() {
        Instant now = CHECKPOINT.minusSeconds(3);
        assertThat(next(now)).isEqualTo(new SyncWindow(CHECKPOINT.minus(OVERLAP), now, true));
    }

    private static SyncWindow next(Instant now) {
        return SyncWindow.next(CHECKPOINT, now, OVERLAP, CHUNK);
    }
}

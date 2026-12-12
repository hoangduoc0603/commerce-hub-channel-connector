package io.github.hoangduoc0603.commercehub.connector.application;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.Test;

class BackoffTests {

    private final SyncProperties.Backoff backoff =
            new SyncProperties.Backoff(Duration.ofSeconds(30), Duration.ofMinutes(15));

    @Test
    void F5_2b_delayDoublesUntilTheMaximumAndNeverOverflows() {
        assertThat(backoff.delayAfter(0)).isEqualTo(Duration.ofSeconds(30));
        assertThat(backoff.delayAfter(1)).isEqualTo(Duration.ofSeconds(60));
        assertThat(backoff.delayAfter(4)).isEqualTo(Duration.ofMinutes(8));
        assertThat(backoff.delayAfter(5)).isEqualTo(Duration.ofMinutes(15));
        assertThat(backoff.delayAfter(Integer.MAX_VALUE)).isEqualTo(Duration.ofMinutes(15));
    }
}

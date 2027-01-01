package com.local.ragingressqueue.ingest.service;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IdempotencyStoreTest {
    @Test
    void replayWithSameKeyAndContentHashDoesNotConflict() {
        IdempotencyStore store = new IdempotencyStore();

        assertThat(store.conflicts("key-1", "sha256:aaa")).isFalse();
        assertThat(store.conflicts("key-1", "sha256:aaa")).isFalse();
    }

    @Test
    void sameKeyWithDifferentContentHashConflicts() {
        IdempotencyStore store = new IdempotencyStore();

        assertThat(store.conflicts("key-1", "sha256:aaa")).isFalse();
        assertThat(store.conflicts("key-1", "sha256:bbb")).isTrue();
    }

    @Test
    void blankOrNullKeyNeverConflicts() {
        IdempotencyStore store = new IdempotencyStore();

        assertThat(store.conflicts(null, "sha256:aaa")).isFalse();
        assertThat(store.conflicts("   ", "sha256:aaa")).isFalse();
        assertThat(store.conflicts("", "sha256:bbb")).isFalse();
    }

    @Test
    void sameKeyWithDifferentHashConflictsWithinTtlButNotAfterExpiry() {
        MutableClock clock = new MutableClock(Instant.parse("2025-01-01T00:00:00Z"));
        IdempotencyStore store = new IdempotencyStore(clock, Duration.ofMinutes(10), 100);

        assertThat(store.conflicts("key-1", "hashA")).isFalse();
        clock.advance(Duration.ofMinutes(9));
        assertThat(store.conflicts("key-1", "hashB")).isTrue();
        clock.advance(Duration.ofMinutes(1));
        assertThat(store.conflicts("key-1", "hashB")).isFalse();
        assertThat(store.conflicts("key-1", "hashA")).isTrue();
    }

    @Test
    void sizeNeverExceedsMaxEntries() {
        MutableClock clock = new MutableClock(Instant.parse("2025-01-01T00:00:00Z"));
        IdempotencyStore store = new IdempotencyStore(clock, Duration.ofMinutes(10), 3);

        for (int i = 0; i < 10; i++) {
            assertThat(store.conflicts("key-" + i, "hash-" + i)).isFalse();
            assertThat(store.size()).isLessThanOrEqualTo(3);
        }

        assertThat(store.size()).isEqualTo(3);
        assertThat(store.conflicts("key-0", "different-hash")).isFalse();
        assertThat(store.conflicts("key-9", "different-hash")).isTrue();
    }

    @Test
    void expiredEntriesArePurged() {
        MutableClock clock = new MutableClock(Instant.parse("2025-01-01T00:00:00Z"));
        IdempotencyStore store = new IdempotencyStore(clock, Duration.ofMinutes(10), 100);
        store.conflicts("key-1", "hashA");
        store.conflicts("key-2", "hashB");

        clock.advance(Duration.ofMinutes(10).plusSeconds(1));
        store.conflicts("key-3", "hashC");

        assertThat(store.size()).isEqualTo(1);
    }

    @Test
    void constructorRejectsNonPositiveTtlAndMaxEntriesBelowOne() {
        MutableClock clock = new MutableClock(Instant.parse("2025-01-01T00:00:00Z"));

        assertThatThrownBy(() -> new IdempotencyStore(clock, Duration.ZERO, 1))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IdempotencyStore(clock, Duration.ofMinutes(-1), 1))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IdempotencyStore(clock, Duration.ofMinutes(1), 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private static class MutableClock extends Clock {
        private Instant instant;
        private final ZoneId zone;

        private MutableClock(Instant instant) {
            this(instant, ZoneOffset.UTC);
        }

        private MutableClock(Instant instant, ZoneId zone) {
            this.instant = instant;
            this.zone = zone;
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return new MutableClock(instant, zone);
        }

        @Override
        public Instant instant() {
            return instant;
        }

        private void advance(Duration duration) {
            instant = instant.plus(duration);
        }
    }
}

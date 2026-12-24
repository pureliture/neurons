package com.local.ragingressqueue.ingest.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Objects;

public class IdempotencyStore {
    // Keep this aligned with NATS JetStream's duplicateWindow.
    public static final Duration DEFAULT_TTL = Duration.ofMinutes(10);
    public static final int DEFAULT_MAX_ENTRIES = 10_000;

    private final Clock clock;
    private final Duration ttl;
    private final int maxEntries;
    private final LinkedHashMap<String, Entry> entries = new LinkedHashMap<>();

    public IdempotencyStore() {
        this(Clock.systemUTC(), DEFAULT_TTL, DEFAULT_MAX_ENTRIES);
    }

    public IdempotencyStore(Clock clock, Duration ttl, int maxEntries) {
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.ttl = Objects.requireNonNull(ttl, "ttl must not be null");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must be positive");
        }
        if (maxEntries < 1) {
            throw new IllegalArgumentException("maxEntries must be at least 1");
        }
        this.maxEntries = maxEntries;
    }

    public synchronized boolean conflicts(String idempotencyKey, String contentHash) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return false;
        }

        Instant now = clock.instant();
        evictExpired(now);
        Entry existing = entries.get(idempotencyKey);
        if (existing != null) {
            return !Objects.equals(existing.contentHash(), contentHash);
        }

        entries.put(idempotencyKey, new Entry(contentHash, now.plus(ttl)));
        while (entries.size() > maxEntries) {
            Iterator<String> iterator = entries.keySet().iterator();
            iterator.next();
            iterator.remove();
        }
        return false;
    }

    private void evictExpired(Instant now) {
        Iterator<Entry> iterator = entries.values().iterator();
        while (iterator.hasNext()) {
            if (now.isBefore(iterator.next().expiresAt())) {
                break;
            }
            iterator.remove();
        }
    }

    synchronized int size() {
        return entries.size();
    }

    private record Entry(String contentHash, Instant expiresAt) {
    }
}

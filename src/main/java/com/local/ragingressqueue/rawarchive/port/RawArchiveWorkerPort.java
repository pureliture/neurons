package com.local.ragingressqueue.rawarchive.port;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;

/**
 * Internal streaming contract ingress -> raw-archive worker (design §5.5, worker #564:
 * {@code POST /internal/raw-archive/receive}). The body is consumed as a stream;
 * implementations must not buffer it in memory.
 */
public interface RawArchiveWorkerPort {

    /** Thrown by a limiting stream when the payload exceeds the size cap. Maps to 413. */
    final class PayloadTooLargeException extends IOException {
        public PayloadTooLargeException(String message) {
            super(message);
        }
    }

    record Metadata(
        String provider,
        String machineId,
        String sessionId,
        String sourceId,
        String contentSha256,
        long contentLength,
        Instant observedAt
    ) {}

    /**
     * @param statusCode worker HTTP status. Only 200/201 mean PG-committed (design §5.4/§5.6).
     * @param snapshotCreated worker-reported flag, may be null when the worker omits it
     * @param reasonCode safe worker error code (e.g. {@code hash_mismatch}), may be null.
     *                   Only allowlisted {@code [a-z][a-z0-9_]{0,63}} codes are forwarded to clients.
     */
    record Result(int statusCode, Boolean snapshotCreated, String reasonCode,
                  Integer retryAfterSeconds) {
        public Result(int statusCode, Boolean snapshotCreated) {
            this(statusCode, snapshotCreated, null, null);
        }

        public Result(int statusCode, Boolean snapshotCreated, String reasonCode) {
            this(statusCode, snapshotCreated, reasonCode, null);
        }
    }

    Result enqueue(Metadata metadata, InputStream body) throws IOException;
}

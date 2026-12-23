package com.local.ragingressqueue.rawarchive.port;

import java.io.IOException;

/**
 * Internal forward contract ingress -&gt; raw-archive worker for client freshness reports
 * (Phase 2 design §8.3/§8.4: {@code POST /internal/raw-archive/freshness-report}). The body
 * is a bounded (max 64 KiB) JSON document, so unlike the raw upload lane it may be carried
 * as a byte array. The client machine credential is never forwarded; the worker trusts
 * ingress via the internal Bearer token, and the machine id travels only as an internal
 * header after being derived from the credential verification.
 */
public interface RawArchiveFreshnessReportPort {

    /**
     * @param statusCode worker HTTP status. Only 200 means accepted/upserted.
     * @param reasonCode safe worker error code (e.g. {@code unknown_key}), may be null.
     *                   Only allowlisted {@code [a-z][a-z0-9_]{0,63}} codes are forwarded to clients.
     * @param retryAfterSeconds worker-provided Retry-After hint, may be null.
     */
    record Result(int statusCode, String reasonCode, Integer retryAfterSeconds) {
        public Result(int statusCode, String reasonCode) {
            this(statusCode, reasonCode, null);
        }
    }

    /**
     * Forwards one freshness report body for the credential-derived machine id.
     * Implementations must not log the body or the machine id.
     */
    Result forward(String machineId, byte[] body) throws IOException;
}

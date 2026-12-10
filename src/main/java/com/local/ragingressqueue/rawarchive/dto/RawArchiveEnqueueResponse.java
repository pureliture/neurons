package com.local.ragingressqueue.rawarchive.dto;

import java.util.List;

/** Response for {@code POST /v1/raw-archive/enqueue}. Never echoes body/session/source data. */
public record RawArchiveEnqueueResponse(
    boolean accepted,
    String status,
    String contentSha256,
    Boolean snapshotCreated,
    List<String> errors
) {
    public static RawArchiveEnqueueResponse committed(String contentSha256, Boolean snapshotCreated) {
        return new RawArchiveEnqueueResponse(true, "committed", contentSha256, snapshotCreated, List.of());
    }

    public static RawArchiveEnqueueResponse rejected(String status, List<String> errors) {
        return new RawArchiveEnqueueResponse(false, status, null, null, errors);
    }
}

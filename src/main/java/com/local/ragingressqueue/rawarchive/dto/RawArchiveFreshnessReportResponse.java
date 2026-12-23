package com.local.ragingressqueue.rawarchive.dto;

import java.util.List;

/**
 * Response for {@code POST /v1/raw-archive/freshness-report}. Never echoes the report body,
 * credential, or machine id.
 */
public record RawArchiveFreshnessReportResponse(
    boolean accepted,
    String status,
    List<String> errors
) {
    public static RawArchiveFreshnessReportResponse ok() {
        return new RawArchiveFreshnessReportResponse(true, "accepted", List.of());
    }

    public static RawArchiveFreshnessReportResponse rejected(String status, List<String> errors) {
        return new RawArchiveFreshnessReportResponse(false, status, errors);
    }
}

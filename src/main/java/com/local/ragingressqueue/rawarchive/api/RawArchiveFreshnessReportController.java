package com.local.ragingressqueue.rawarchive.api;

import com.local.ragingressqueue.rawarchive.dto.RawArchiveFreshnessReportResponse;
import com.local.ragingressqueue.rawarchive.port.RawArchiveCredentialStore;
import com.local.ragingressqueue.rawarchive.port.RawArchiveFreshnessReportPort;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;

/**
 * {@code POST /v1/raw-archive/freshness-report} (Phase 2 design §8.2/§8.3).
 *
 * <p>The machine id is derived from the credential verification — the client never sends one,
 * and any client-sent machine id is ignored rather than trusted. The body is a compact JSON
 * document capped at 64 KiB with an exact {@code Content-Length} (chunked/unknown length is
 * rejected before touching the body). Ingress is a thin forwarder: schema validation happens
 * at the worker, and its safe error tokens pass through. Logs and responses never carry the
 * report body, credential, or machine id.
 */
@RestController
@Profile("api")
public class RawArchiveFreshnessReportController {

    public static final long MAX_REPORT_BYTES = 64L * 1024;

    private static final Logger LOG = LoggerFactory.getLogger(RawArchiveFreshnessReportController.class);

    private final RawArchiveCredentialStore credentialStore;
    private final RawArchiveFreshnessReportPort worker;

    @Autowired
    public RawArchiveFreshnessReportController(RawArchiveCredentialStore credentialStore,
                                               RawArchiveFreshnessReportPort worker) {
        this.credentialStore = credentialStore;
        this.worker = worker;
    }

    public static RawArchiveFreshnessReportController createForTests(
            RawArchiveCredentialStore credentialStore, RawArchiveFreshnessReportPort worker) {
        return new RawArchiveFreshnessReportController(credentialStore, worker);
    }

    @PostMapping("/v1/raw-archive/freshness-report")
    public ResponseEntity<RawArchiveFreshnessReportResponse> report(
            HttpServletRequest request,
            @RequestHeader(value = "X-Raw-Archive-Credential", required = false) String credential) {

        // 1. Authentication: missing -> 401, unknown/revoked -> 403, expired/transient -> 401.
        if (isBlank(credential)) {
            return reject(401, "unauthorized");
        }
        RawArchiveCredentialStore.Verification verification;
        try {
            verification = credentialStore.verify(credential);
        } catch (RuntimeException e) {
            LOG.warn("raw_archive_freshness_report status=401 reason=credential_store_error");
            return reject(401, "unauthorized");
        }
        if (verification == null || verification.status() == RawArchiveCredentialStore.Status.UNAVAILABLE) {
            return reject(401, "unauthorized");
        }
        if (verification.status() == RawArchiveCredentialStore.Status.INVALID) {
            return reject(403, "forbidden");
        }

        // 2. Content-Type must be JSON.
        if (!isJson(request.getContentType())) {
            return reject(400, "rejected");
        }

        // 3. Exact Content-Length required: chunked/unknown (-1) and non-positive lengths are
        //    rejected before touching the body; over 64 KiB is 413.
        long declaredLength = request.getContentLengthLong();
        if (declaredLength <= 0) {
            return reject(400, "rejected");
        }
        if (declaredLength > MAX_REPORT_BYTES) {
            return reject(413, "too_large");
        }

        // 4. Bounded read of exactly the declared bytes. The servlet container frames the
        //    body by Content-Length, so reads cannot overrun; a short read is a truncation.
        byte[] body;
        try {
            body = readExactly(request.getInputStream(), declaredLength);
        } catch (IOException e) {
            LOG.warn("raw_archive_freshness_report status=503 reason={}",
                e.getClass().getSimpleName());
            return reject(503, "unavailable");
        }
        if (body == null) {
            return reject(400, "rejected");
        }

        // 5. Thin forward to the worker with the credential-derived machine id only.
        RawArchiveFreshnessReportPort.Result result;
        try {
            result = worker.forward(verification.machineId(), body);
        } catch (RuntimeException | IOException e) {
            LOG.warn("raw_archive_freshness_report status=503 reason={}",
                e.getClass().getSimpleName());
            return reject(503, "unavailable");
        }
        if (result == null) {
            return reject(503, "unavailable");
        }

        int status = switch (result.statusCode()) {
            case 200 -> 200;
            case 400 -> 400;
            case 413 -> 413;
            default -> 503;
        };
        if (status == 200) {
            LOG.info("raw_archive_freshness_report status=200");
            return secured(ResponseEntity.status(200))
                .body(RawArchiveFreshnessReportResponse.ok());
        }
        return reject(status, statusName(status), result.reasonCode(), result.retryAfterSeconds());
    }

    private ResponseEntity<RawArchiveFreshnessReportResponse> reject(int status, String name) {
        return reject(status, name, null, null);
    }

    private ResponseEntity<RawArchiveFreshnessReportResponse> reject(
            int status, String name, String reasonCode, Integer retryAfterSeconds) {
        LOG.info("raw_archive_freshness_report status={}", status);
        // Preserve the worker's safe reason code (e.g. unknown_key) when present; it is
        // allowlist-shaped ([a-z][a-z0-9_]{0,63}) by construction in the worker client.
        List<String> errors = isSafeReasonCode(reasonCode) ? List.of(reasonCode) : List.of(name);
        ResponseEntity.BodyBuilder builder = secured(ResponseEntity.status(status));
        if (retryAfterSeconds != null && retryAfterSeconds > 0) {
            builder.header("Retry-After", String.valueOf(retryAfterSeconds));
        }
        return builder.body(RawArchiveFreshnessReportResponse.rejected(name, errors));
    }

    private static boolean isSafeReasonCode(String reasonCode) {
        return reasonCode != null && reasonCode.matches("[a-z][a-z0-9_]{0,63}");
    }

    private static String statusName(int status) {
        return switch (status) {
            case 400 -> "rejected";
            case 401 -> "unauthorized";
            case 403 -> "forbidden";
            case 413 -> "too_large";
            default -> "unavailable";
        };
    }

    private static <T> ResponseEntity.BodyBuilder secured(ResponseEntity.BodyBuilder builder) {
        return builder
            .header("X-Content-Type-Options", "nosniff")
            .header("Referrer-Policy", "no-referrer")
            .header("Cache-Control", "no-store")
            .contentType(MediaType.APPLICATION_JSON);
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static boolean isJson(String contentType) {
        if (contentType == null) {
            return false;
        }
        try {
            MediaType mediaType = MediaType.parseMediaType(contentType);
            return "application".equals(mediaType.getType())
                && "json".equals(mediaType.getSubtype());
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Reads exactly {@code declaredLength} bytes, returning null on truncation. The bound is
     * the already-validated content length, so memory use is capped at 64 KiB.
     */
    private static byte[] readExactly(InputStream in, long declaredLength) throws IOException {
        byte[] buffer = new byte[(int) declaredLength];
        int offset = 0;
        while (offset < buffer.length) {
            int read = in.read(buffer, offset, buffer.length - offset);
            if (read < 0) {
                return null;
            }
            offset += read;
        }
        return buffer;
    }
}

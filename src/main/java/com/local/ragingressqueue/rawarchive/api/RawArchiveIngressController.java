package com.local.ragingressqueue.rawarchive.api;

import com.local.ragingressqueue.rawarchive.config.RawArchiveProperties;
import com.local.ragingressqueue.rawarchive.dto.RawArchiveEnqueueResponse;
import com.local.ragingressqueue.rawarchive.port.RawArchiveCredentialStore;
import com.local.ragingressqueue.rawarchive.port.RawArchiveWorkerPort;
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

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;

/**
 * {@code POST /v1/raw-archive/enqueue} (design §5.4).
 *
 * <p>The request body is streamed to the internal worker through a counting/limiting
 * {@link InputStream}; it is never materialized as {@code byte[]}. Logs carry only the
 * mapped status and the declared size — never body, source path, session id, or credential.
 * 200/201 are returned only after the worker confirms the PG-committed result.
 */
@RestController
@Profile("api")
public class RawArchiveIngressController {

    private static final Logger LOG = LoggerFactory.getLogger(RawArchiveIngressController.class);
    private static final Set<Integer> PASSTHROUGH_STATUSES = Set.of(200, 201, 400, 401, 403, 409, 413);

    private final RawArchiveCredentialStore credentialStore;
    private final RawArchiveWorkerPort worker;
    private final long maxSizeBytes;

    @Autowired
    public RawArchiveIngressController(RawArchiveCredentialStore credentialStore,
                                       RawArchiveWorkerPort worker,
                                       RawArchiveProperties properties) {
        this(credentialStore, worker, properties.getMaxSizeBytes());
    }

    public RawArchiveIngressController(RawArchiveCredentialStore credentialStore,
                                       RawArchiveWorkerPort worker,
                                       long maxSizeBytes) {
        this.credentialStore = credentialStore;
        this.worker = worker;
        this.maxSizeBytes = maxSizeBytes;
    }

    public static RawArchiveIngressController createForTests(RawArchiveCredentialStore credentialStore,
                                                             RawArchiveWorkerPort worker) {
        return new RawArchiveIngressController(credentialStore, worker,
            RawArchiveProperties.DEFAULT_MAX_SIZE_BYTES);
    }

    @PostMapping("/v1/raw-archive/enqueue")
    public ResponseEntity<RawArchiveEnqueueResponse> enqueue(
            HttpServletRequest request,
            @RequestHeader(value = "X-Raw-Archive-Credential", required = false) String credential,
            @RequestHeader(value = "X-Provider", required = false) String provider,
            @RequestHeader(value = "X-Machine-Id", required = false) String machineId,
            @RequestHeader(value = "X-Session-Id", required = false) String sessionId,
            @RequestHeader(value = "X-Source-Id", required = false) String sourceId,
            @RequestHeader(value = "X-Content-Sha256", required = false) String contentSha256,
            @RequestHeader(value = "X-Content-Length", required = false) String contentLengthHeader,
            @RequestHeader(value = "X-Observed-At", required = false) String observedAtHeader) {

        // 1. Authentication: missing -> 401, unknown/revoked -> 403, expired/transient -> 401.
        if (isBlank(credential)) {
            return reject(401, "unauthorized", -1);
        }
        RawArchiveCredentialStore.Verification verification;
        try {
            verification = credentialStore.verify(credential);
        } catch (RuntimeException e) {
            LOG.warn("raw_archive_enqueue status=401 reason=credential_store_error");
            return reject(401, "unauthorized", -1);
        }
        if (verification == null || verification.status() == RawArchiveCredentialStore.Status.UNAVAILABLE) {
            return reject(401, "unauthorized", -1);
        }
        if (verification.status() == RawArchiveCredentialStore.Status.INVALID) {
            return reject(403, "forbidden", -1);
        }

        // 2. Machine binding: header machine id must match the credential-derived one.
        if (isBlank(machineId)) {
            return reject(400, "rejected", -1);
        }
        if (!machineId.equals(verification.machineId())) {
            return reject(403, "forbidden", -1);
        }

        // 3. Metadata header validation.
        Long declaredLength = parseNonNegativeLong(contentLengthHeader);
        Instant observedAt = parseUtcInstant(observedAtHeader);
        if (isBlank(provider) || isBlank(sessionId) || isBlank(sourceId)
                || contentSha256 == null || !contentSha256.matches("[0-9a-f]{64}")
                || declaredLength == null || observedAt == null
                || !isOctetStream(request.getContentType())) {
            return reject(400, "rejected", declaredLength == null ? -1 : declaredLength);
        }

        // 4. Declared-size and HTTP Content-Length gates before touching the body or the
        //    worker. getContentLengthLong() is -1 when the client used chunked encoding;
        //    then only the X- declared length and the streamed byte count are checked.
        long httpContentLength = request.getContentLengthLong();
        if (declaredLength > maxSizeBytes
                || (httpContentLength >= 0 && httpContentLength > maxSizeBytes)) {
            return reject(413, "too_large", declaredLength);
        }
        if (httpContentLength >= 0 && httpContentLength != declaredLength) {
            return reject(400, "rejected", declaredLength);
        }

        // 5. Stream to the worker. The wrapper counts actual bytes and aborts past the cap,
        //    so an oversize/short body can never be reported as committed.
        RawArchiveWorkerPort.Metadata metadata = new RawArchiveWorkerPort.Metadata(
            provider, machineId, sessionId, sourceId, contentSha256, declaredLength, observedAt);
        LimitingInputStream body = null;
        RawArchiveWorkerPort.Result result;
        try {
            body = new LimitingInputStream(request.getInputStream(), maxSizeBytes);
            result = worker.enqueue(metadata, body);
        } catch (RawArchiveWorkerPort.PayloadTooLargeException e) {
            return reject(413, "too_large", declaredLength);
        } catch (IOException e) {
            if (body != null && body.overflowed()) {
                return reject(413, "too_large", declaredLength);
            }
            LOG.warn("raw_archive_enqueue status=503 reason={} declaredBytes={}",
                e.getClass().getSimpleName(), declaredLength);
            return reject(503, "unavailable", declaredLength);
        } catch (RuntimeException e) {
            LOG.warn("raw_archive_enqueue status=503 reason={} declaredBytes={}",
                e.getClass().getSimpleName(), declaredLength);
            return reject(503, "unavailable", declaredLength);
        }

        if (result == null) {
            return reject(503, "unavailable", declaredLength);
        }
        if (body.overflowed()) {
            return reject(413, "too_large", declaredLength);
        }
        int status = PASSTHROUGH_STATUSES.contains(result.statusCode()) ? result.statusCode() : 503;
        if ((status == 200 || status == 201) && body.count() != declaredLength) {
            return reject(400, "rejected", declaredLength);
        }
        if (status == 200 || status == 201) {
            LOG.info("raw_archive_enqueue status={} declaredBytes={}", status, declaredLength);
            return secured(ResponseEntity.status(status))
                .body(RawArchiveEnqueueResponse.committed(contentSha256, result.snapshotCreated()));
        }
        return reject(status, statusName(status), declaredLength, result.reasonCode(),
            result.retryAfterSeconds());
    }
    private ResponseEntity<RawArchiveEnqueueResponse> reject(int status, String name, long declaredLength) {
        return reject(status, name, declaredLength, null);
    }

    private ResponseEntity<RawArchiveEnqueueResponse> reject(
            int status, String name, long declaredLength, String reasonCode) {
        return reject(status, name, declaredLength, reasonCode, null);
    }

    private ResponseEntity<RawArchiveEnqueueResponse> reject(
            int status, String name, long declaredLength, String reasonCode,
            Integer retryAfterSeconds) {
        if (declaredLength >= 0) {
            LOG.info("raw_archive_enqueue status={} declaredBytes={}", status, declaredLength);
        } else {
            LOG.info("raw_archive_enqueue status={}", status);
        }
        // Preserve the worker's safe reason code (e.g. hash_mismatch) when present; it is
        // allowlist-shaped ([a-z][a-z0-9_]{0,63}) by construction in the worker client.
        List<String> errors = isSafeReasonCode(reasonCode) ? List.of(reasonCode) : List.of(name);
        ResponseEntity.BodyBuilder builder = secured(ResponseEntity.status(status));
        if (retryAfterSeconds != null && retryAfterSeconds > 0) {
            builder.header("Retry-After", String.valueOf(retryAfterSeconds));
        }
        return builder.body(RawArchiveEnqueueResponse.rejected(name, errors));
    }

    private static boolean isSafeReasonCode(String reasonCode) {
        return reasonCode != null && reasonCode.matches("[a-z][a-z0-9_]{0,63}");
    }


    private static String statusName(int status) {
        return switch (status) {
            case 400 -> "rejected";
            case 401 -> "unauthorized";
            case 403 -> "forbidden";
            case 409 -> "conflict";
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

    private static boolean isOctetStream(String contentType) {
        if (contentType == null) {
            return false;
        }
        try {
            MediaType mediaType = MediaType.parseMediaType(contentType);
            return "application".equals(mediaType.getType())
                && "octet-stream".equals(mediaType.getSubtype());
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static Long parseNonNegativeLong(String value) {
        if (isBlank(value)) {
            return null;
        }
        try {
            long parsed = Long.parseLong(value.trim());
            return parsed < 0 ? null : parsed;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Instant parseUtcInstant(String value) {
        if (isBlank(value)) {
            return null;
        }
        try {
            OffsetDateTime parsed = OffsetDateTime.parse(value.trim());
            return ZoneOffset.UTC.equals(parsed.getOffset()) ? parsed.toInstant() : null;
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** Counts streamed bytes and fails the read once the cap is exceeded. */
    static final class LimitingInputStream extends FilterInputStream {
        private final long limit;
        private long count;
        private boolean overflowed;

        LimitingInputStream(InputStream in, long limit) {
            super(in);
            this.limit = limit;
        }

        long count() {
            return count;
        }

        boolean overflowed() {
            return overflowed;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                account(1);
            }
            return b;
        }

        @Override
        public int read(byte[] buf, int off, int len) throws IOException {
            int n = super.read(buf, off, len);
            if (n > 0) {
                account(n);
            }
            return n;
        }

        private void account(long n) throws IOException {
            count += n;
            if (count > limit) {
                overflowed = true;
                throw new RawArchiveWorkerPort.PayloadTooLargeException(
                    "raw-archive payload exceeds maximum size");
            }
        }
    }
}

package com.local.ragingressqueue.adapter.infra.rawarchive;

import com.local.ragingressqueue.rawarchive.port.RawArchiveWorkerPort;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Streams the raw body to the internal worker endpoint (design §5.5, worker #564:
 * {@code POST /internal/raw-archive/receive}) with a fixed content length, so the worker's
 * required {@code Content-Length} is always present (chunked requests are rejected there
 * with 411) and neither side buffers the payload in memory. The client machine credential
 * is intentionally not forwarded; the worker trusts ingress via
 * {@code Authorization: Bearer <internal token>}. A truncated or over-long body stream
 * aborts the connection without closing the output, so the worker cannot commit a
 * partial object: truncated -&gt; 400 {@code truncated_body}, excess bytes -&gt; 400
 * {@code length_mismatch}, cap overflow (signalled by the limiting stream) -&gt; 413,
 * other I/O failures -&gt; 503.
 */
public class HttpRawArchiveWorkerClient implements RawArchiveWorkerPort {

    private static final int BUFFER_SIZE = 8192;
    private static final int MAX_RESPONSE_BYTES = 8192;
    private static final Pattern SNAPSHOT_CREATED =
        Pattern.compile("\"snapshot_created\"\\s*:\\s*(true|false)");
    private static final Pattern ERROR_CODE =
        Pattern.compile("\"error\"\\s*:\\s*\"([a-z][a-z0-9_]{0,63})\"");

    private final String workerUrl;
    private final String internalToken;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;

    public HttpRawArchiveWorkerClient(String workerUrl, String internalToken,
                                      int connectTimeoutMs, int readTimeoutMs) {
        this.workerUrl = workerUrl == null ? "" : workerUrl;
        this.internalToken = internalToken == null ? "" : internalToken;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    @Override
    public Result enqueue(Metadata metadata, InputStream body) throws IOException {
        if (workerUrl.isBlank()) {
            return new Result(503, null);
        }
        if (metadata.contentLength() < 0) {
            return new Result(400, null, "invalid_length");
        }
        HttpURLConnection connection =
            (HttpURLConnection) URI.create(workerUrl).toURL().openConnection();
        try {
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            connection.setConnectTimeout(connectTimeoutMs);
            connection.setReadTimeout(readTimeoutMs);
            // #564 worker requires Content-Length (chunked -> 411). Fixed-length
            // streaming sends exactly this many bytes without buffering the body.
            connection.setFixedLengthStreamingMode(metadata.contentLength());
            connection.setRequestProperty("Content-Type", "application/octet-stream");
            connection.setRequestProperty("X-Provider", metadata.provider());
            connection.setRequestProperty("X-Machine-Id", metadata.machineId());
            connection.setRequestProperty("X-Session-Id", metadata.sessionId());
            connection.setRequestProperty("X-Source-Id", metadata.sourceId());
            connection.setRequestProperty("X-Content-Sha256", metadata.contentSha256());
            connection.setRequestProperty("X-Content-Length", Long.toString(metadata.contentLength()));
            connection.setRequestProperty("X-Observed-At", metadata.observedAt().toString());
            if (!internalToken.isBlank()) {
                connection.setRequestProperty("Authorization", "Bearer " + internalToken);
            }

            OutputStream out = connection.getOutputStream();
            Result abort = copyDeclaredBytes(metadata.contentLength(), body, out);
            if (abort != null) {
                return abort;
            }
            abort = drainExcessBytes(body);
            if (abort != null) {
                return abort;
            }
            out.flush();
            out.close();

            int status = connection.getResponseCode();
            if (status == 200 || status == 201) {
                Boolean snapshotCreated = parseSnapshotCreated(connection.getInputStream());
                return new Result(status, snapshotCreated);
            }
            return new Result(status, null, parseReasonCode(connection.getErrorStream()),
                parseRetryAfterSeconds(connection.getHeaderField("Retry-After")));
        } catch (PayloadTooLargeException e) {
            return new Result(413, null, "payload_too_large");
        } catch (IOException e) {
            // includes worker connect/write failures and generic body-stream failures;
            // if the ingress limiting stream overflowed it throws PayloadTooLargeException
            // above instead, and the controller re-checks its overflow flag regardless.
            return new Result(503, null);
        } finally {
            connection.disconnect();
        }
    }

    /**
     * Copies exactly {@code declaredLength} bytes. Returns a non-null abort result when the
     * stream ends early (400), overflows the cap (413), or fails (503); the caller then
     * disconnects without closing the output so the worker sees a truncated body and
     * commits nothing. Returns null when the declared bytes were fully written.
     */
    private Result copyDeclaredBytes(long declaredLength, InputStream body, OutputStream out)
            throws IOException {
        byte[] buffer = new byte[BUFFER_SIZE];
        long remaining = declaredLength;
        while (remaining > 0) {
            int read;
            try {
                read = body.read(buffer, 0, (int) Math.min(buffer.length, remaining));
            } catch (PayloadTooLargeException e) {
                return new Result(413, null, "payload_too_large");
            } catch (IOException e) {
                return new Result(503, null);
            }
            if (read < 0) {
                return new Result(400, null, "truncated_body");
            }
            if (read == 0) {
                continue;
            }
            out.write(buffer, 0, read);
            remaining -= read;
        }
        return null;
    }

    /**
     * Reads (discards) any bytes beyond the declared length. Excess bytes mean the actual
     * body does not match {@code X-Content-Length} -&gt; abort with 400; the read is bounded
     * by the ingress limiting stream, which throws {@link PayloadTooLargeException} past
     * the size cap -&gt; 413. Returns null when the stream ends exactly at the declared length.
     */
    private Result drainExcessBytes(InputStream body) {
        byte[] buffer = new byte[BUFFER_SIZE];
        boolean excess = false;
        try {
            int read;
            while ((read = body.read(buffer)) >= 0) {
                if (read > 0) {
                    excess = true;
                }
            }
        } catch (PayloadTooLargeException e) {
            return new Result(413, null, "payload_too_large");
        } catch (IOException e) {
            return new Result(503, null);
        }
        return excess ? new Result(400, null, "length_mismatch") : null;
    }

    private Boolean parseSnapshotCreated(InputStream responseBody) throws IOException {
        if (responseBody == null) {
            return null;
        }
        byte[] bytes = responseBody.readNBytes(MAX_RESPONSE_BYTES);
        Matcher matcher = SNAPSHOT_CREATED.matcher(new String(bytes, StandardCharsets.UTF_8));
        return matcher.find() ? Boolean.valueOf(matcher.group(1)) : null;
    }

    /** Parses {@code Retry-After} as positive integer seconds (1..86400); anything else is ignored. */
    private static Integer parseRetryAfterSeconds(String headerValue) {
        if (headerValue == null) {
            return null;
        }
        try {
            int seconds = Integer.parseInt(headerValue.trim());
            return seconds >= 1 && seconds <= 86400 ? seconds : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Extracts the worker's safe error code ({@code {"error":"hash_mismatch"}}), if present. */
    private String parseReasonCode(InputStream errorBody) throws IOException {
        if (errorBody == null) {
            return null;
        }
        byte[] bytes = errorBody.readNBytes(MAX_RESPONSE_BYTES);
        Matcher matcher = ERROR_CODE.matcher(new String(bytes, StandardCharsets.UTF_8));
        return matcher.find() ? matcher.group(1) : null;
    }
}

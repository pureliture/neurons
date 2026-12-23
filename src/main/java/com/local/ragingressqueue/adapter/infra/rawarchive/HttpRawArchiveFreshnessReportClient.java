package com.local.ragingressqueue.adapter.infra.rawarchive;

import com.local.ragingressqueue.rawarchive.port.RawArchiveFreshnessReportPort;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Posts the bounded freshness report body to the internal worker endpoint (Phase 2 design
 * §8.3/§8.4: {@code POST /internal/raw-archive/freshness-report}) with a fixed content length,
 * so the worker's exact {@code Content-Length} contract is always satisfied. The client machine
 * credential is intentionally not forwarded; the worker trusts ingress via
 * {@code Authorization: Bearer <internal token>}, and the credential-derived machine id travels
 * only as the internal {@code X-Machine-Id} header. Neither the body nor the machine id is
 * ever logged.
 */
public class HttpRawArchiveFreshnessReportClient implements RawArchiveFreshnessReportPort {

    private static final int MAX_RESPONSE_BYTES = 8192;
    private static final Pattern ERROR_CODE =
        Pattern.compile("\"error\"\\s*:\\s*\"([a-z][a-z0-9_]{0,63})\"");

    private final String workerUrl;
    private final String internalToken;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;

    public HttpRawArchiveFreshnessReportClient(String workerUrl, String internalToken,
                                               int connectTimeoutMs, int readTimeoutMs) {
        this.workerUrl = workerUrl == null ? "" : workerUrl;
        this.internalToken = internalToken == null ? "" : internalToken;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
    }

    /**
     * Derives the freshness endpoint URL from the raw receive URL when no explicit
     * freshness URL is configured: the design (Phase 2 §8.4) places both endpoints on the
     * same worker ClusterIP/token boundary, and the rollout reflects only image digests in
     * the ops overlay. Only the exact {@code /internal/raw-archive/receive} suffix is
     * rewritten; anything else yields a blank result so misconfiguration fails closed (503)
     * rather than posting reports to an unintended path.
     */
    public static String deriveWorkerUrl(String receiveUrl) {
        String suffix = "/internal/raw-archive/receive";
        if (receiveUrl == null || !receiveUrl.endsWith(suffix)) {
            return "";
        }
        return receiveUrl.substring(0, receiveUrl.length() - suffix.length())
            + "/internal/raw-archive/freshness-report";
    }

    @Override
    public Result forward(String machineId, byte[] body) throws IOException {
        if (workerUrl.isBlank()) {
            return new Result(503, null);
        }
        HttpURLConnection connection =
            (HttpURLConnection) URI.create(workerUrl).toURL().openConnection();
        try {
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            connection.setConnectTimeout(connectTimeoutMs);
            connection.setReadTimeout(readTimeoutMs);
            connection.setFixedLengthStreamingMode(body.length);
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("X-Machine-Id", machineId);
            if (!internalToken.isBlank()) {
                connection.setRequestProperty("Authorization", "Bearer " + internalToken);
            }

            try (OutputStream out = connection.getOutputStream()) {
                out.write(body);
            }

            int status = connection.getResponseCode();
            if (status == 200) {
                // Drain the small ack body so the connection can be reused; contents are not needed.
                consumeQuietly(connection.getInputStream());
                return new Result(status, null);
            }
            return new Result(status, parseReasonCode(connection.getErrorStream()),
                parseRetryAfterSeconds(connection.getHeaderField("Retry-After")));
        } catch (IOException e) {
            return new Result(503, null);
        } finally {
            connection.disconnect();
        }
    }

    private static void consumeQuietly(InputStream responseBody) {
        if (responseBody == null) {
            return;
        }
        try {
            responseBody.readNBytes(MAX_RESPONSE_BYTES);
        } catch (IOException e) {
            // best-effort drain only
        }
    }

    /** Extracts the worker's safe error code ({@code {"error":"unknown_key"}}), if present. */
    private String parseReasonCode(InputStream errorBody) throws IOException {
        if (errorBody == null) {
            return null;
        }
        byte[] bytes = errorBody.readNBytes(MAX_RESPONSE_BYTES);
        Matcher matcher = ERROR_CODE.matcher(new String(bytes, StandardCharsets.UTF_8));
        return matcher.find() ? matcher.group(1) : null;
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
}

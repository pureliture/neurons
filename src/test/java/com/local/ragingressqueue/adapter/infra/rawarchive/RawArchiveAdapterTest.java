package com.local.ragingressqueue.adapter.infra.rawarchive;

import com.local.ragingressqueue.rawarchive.config.RawArchiveProperties;
import com.local.ragingressqueue.rawarchive.port.RawArchiveCredentialStore;
import com.local.ragingressqueue.rawarchive.port.RawArchiveWorkerPort;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link HttpRawArchiveWorkerClient} against the #564 worker contract:
 * {@code POST /internal/raw-archive/receive}, {@code Authorization: Bearer <token>},
 * mandatory {@code Content-Length} (fixed-length streaming, never chunked).
 */
class RawArchiveAdapterTest {

    private static final String RECEIVE_PATH = "/internal/raw-archive/receive";

    private HttpServer server;

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    /** Daemon-thread executor so aborted-request handlers cannot keep the test JVM alive. */
    private void startServer(HttpHandler handler) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        }));
        server.createContext(RECEIVE_PATH, handler);
        server.start();
    }

    private String workerUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + RECEIVE_PATH;
    }

    private HttpRawArchiveWorkerClient client() {
        return new HttpRawArchiveWorkerClient(workerUrl(), "internal-secret", 2_000, 2_000);
    }

    private RawArchiveWorkerPort.Metadata metadata(long length) {
        return new RawArchiveWorkerPort.Metadata(
            "claude", "machine-1", "session-1", "source-hash-1",
            "a".repeat(64), length, Instant.parse("2026-12-09T12:00:00Z"));
    }

    private static void drainRequestBody(HttpExchange exchange) {
        try {
            exchange.getRequestBody().readAllBytes();
        } catch (IOException ignored) {
            // client aborted mid-body; nothing to record
        }
    }

    private static void respondWithRetryAfter(HttpExchange exchange, int status, String json,
                                              String retryAfter) throws IOException {
        if (retryAfter != null) {
            exchange.getResponseHeaders().set("Retry-After", retryAfter);
        }
        respond(exchange, status, json);
    }

    private static void respond(HttpExchange exchange, int status, String json) throws IOException {
        byte[] response = json.getBytes(StandardCharsets.UTF_8);
        try {
            exchange.sendResponseHeaders(status, response.length);
            exchange.getResponseBody().write(response);
        } catch (IOException ignored) {
            // client already disconnected (abort path); response is not observable
        } finally {
            exchange.close();
        }
    }

    @Test
    void streamsBodyWithBearerTokenAndFixedContentLengthToWorkerReceiveEndpoint() throws Exception {
        AtomicReference<String> body = new AtomicReference<>();
        AtomicReference<String> authorization = new AtomicReference<>();
        AtomicReference<String> legacyInternalToken = new AtomicReference<>("unset");
        AtomicReference<String> contentLength = new AtomicReference<>();
        AtomicReference<String> transferEncoding = new AtomicReference<>("unset");
        AtomicReference<String> clientCredential = new AtomicReference<>("unset");
        AtomicReference<String> contentSha = new AtomicReference<>();
        AtomicReference<String> provider = new AtomicReference<>();
        AtomicReference<String> machineId = new AtomicReference<>();
        AtomicReference<String> sessionId = new AtomicReference<>();
        AtomicReference<String> sourceId = new AtomicReference<>();
        AtomicReference<String> observedAt = new AtomicReference<>();
        startServer(exchange -> {
            body.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            legacyInternalToken.set(exchange.getRequestHeaders().getFirst("X-Raw-Archive-Internal-Token"));
            contentLength.set(exchange.getRequestHeaders().getFirst("Content-Length"));
            transferEncoding.set(exchange.getRequestHeaders().getFirst("Transfer-Encoding"));
            clientCredential.set(exchange.getRequestHeaders().getFirst("X-Raw-Archive-Credential"));
            contentSha.set(exchange.getRequestHeaders().getFirst("X-Content-Sha256"));
            provider.set(exchange.getRequestHeaders().getFirst("X-Provider"));
            machineId.set(exchange.getRequestHeaders().getFirst("X-Machine-Id"));
            // Additive identity headers: the worker now binds X-Session-Id into
            // its idempotency key, so ingress must forward it (and the
            // possibly-composite X-Source-Id) verbatim, never drop or rewrite.
            sessionId.set(exchange.getRequestHeaders().getFirst("X-Session-Id"));
            sourceId.set(exchange.getRequestHeaders().getFirst("X-Source-Id"));
            observedAt.set(exchange.getRequestHeaders().getFirst("X-Observed-At"));
            respond(exchange, 201, "{\"snapshot_created\":true}");
        });

        byte[] payload = "hello-raw".getBytes(StandardCharsets.UTF_8);
        RawArchiveWorkerPort.Result result = client().enqueue(metadata(payload.length),
            new ByteArrayInputStream(payload));

        assertThat(result.statusCode()).isEqualTo(201);
        assertThat(result.snapshotCreated()).isTrue();
        assertThat(body.get()).isEqualTo("hello-raw");
        assertThat(authorization.get()).isEqualTo("Bearer internal-secret");
        assertThat(legacyInternalToken.get()).isNull();
        // #564 worker rejects chunked bodies with 411; fixed-length mode must send
        // Content-Length and no Transfer-Encoding: chunked.
        assertThat(contentLength.get()).isEqualTo("9");
        assertThat(transferEncoding.get()).isNull();
        assertThat(clientCredential.get()).isNull();
        assertThat(contentSha.get()).isEqualTo("a".repeat(64));
        assertThat(provider.get()).isEqualTo("claude");
        assertThat(machineId.get()).isEqualTo("machine-1");
        assertThat(sessionId.get()).isEqualTo("session-1");
        assertThat(sourceId.get()).isEqualTo("source-hash-1");
        assertThat(observedAt.get()).isEqualTo("2026-12-09T12:00:00Z");
    }

    @Test
    void passesThroughWorkerConflictStatus() throws Exception {
        startServer(exchange -> {
            drainRequestBody(exchange);
            exchange.sendResponseHeaders(409, -1);
            exchange.close();
        });

        RawArchiveWorkerPort.Result result = client().enqueue(metadata(2),
            new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));

        assertThat(result.statusCode()).isEqualTo(409);
    }

    @Test
    void worker503RetryAfterIsParsed() throws Exception {
        startServer(exchange -> {
            drainRequestBody(exchange);
            respondWithRetryAfter(exchange, 503, "{\"status\":\"error\",\"error\":\"busy\"}", "5");
        });

        RawArchiveWorkerPort.Result result = client().enqueue(metadata(2),
            new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));

        assertThat(result.statusCode()).isEqualTo(503);
        assertThat(result.reasonCode()).isEqualTo("busy");
        assertThat(result.retryAfterSeconds()).isEqualTo(5);
    }

    @Test
    void worker409RetryAfterIsParsed() throws Exception {
        startServer(exchange -> {
            drainRequestBody(exchange);
            respondWithRetryAfter(exchange, 409,
                "{\"status\":\"error\",\"error\":\"receive_in_progress\"}", "10");
        });

        RawArchiveWorkerPort.Result result = client().enqueue(metadata(2),
            new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));

        assertThat(result.statusCode()).isEqualTo(409);
        assertThat(result.retryAfterSeconds()).isEqualTo(10);
    }

    @Test
    void invalidRetryAfterValuesAreIgnored() throws Exception {
        AtomicReference<String> retryAfter = new AtomicReference<>("abc");
        startServer(exchange -> {
            drainRequestBody(exchange);
            respondWithRetryAfter(exchange, 503, "{\"status\":\"error\",\"error\":\"busy\"}",
                retryAfter.get());
        });

        for (String bad : List.of("abc", "-3", "0", "999999")) {
            retryAfter.set(bad);
            RawArchiveWorkerPort.Result result = client().enqueue(metadata(2),
                new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));
            assertThat(result.statusCode()).isEqualTo(503);
            assertThat(result.retryAfterSeconds()).as("Retry-After=%s", bad).isNull();
        }
    }

    @Test
    void rawArchivePropertiesDefaultsMatchUnifiedLimits() {
        var properties = new RawArchiveProperties();

        assertThat(properties.getMaxSizeBytes()).isEqualTo(268435456L);
        assertThat(properties.getConnectTimeoutMs()).isEqualTo(5000);
        assertThat(properties.getReadTimeoutMs()).isEqualTo(120000);
    }

    @Test
    void workerHashMismatchReasonCodeIsPassedThrough() throws Exception {
        startServer(exchange -> {
            drainRequestBody(exchange);
            respond(exchange, 400, "{\"status\":\"error\",\"error\":\"hash_mismatch\"}");
        });

        RawArchiveWorkerPort.Result result = client().enqueue(metadata(5),
            new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));

        assertThat(result.statusCode()).isEqualTo(400);
        assertThat(result.reasonCode()).isEqualTo("hash_mismatch");
    }

    @Test
    void truncatedBodyIs400WithoutAwaitingWorkerCommit() throws Exception {
        AtomicReference<String> seenBody = new AtomicReference<>();
        startServer(exchange -> {
            try {
                seenBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            } catch (IOException ignored) {
                seenBody.compareAndSet(null, "<aborted>");
            }
            respond(exchange, 201, "{\"snapshot_created\":true}");
        });

        // Declared 5 bytes but the stream ends after 2: the client must abort the
        // connection (not close the fixed-length body cleanly) and report 400.
        RawArchiveWorkerPort.Result result = client().enqueue(metadata(5),
            new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));

        assertThat(result.statusCode()).isEqualTo(400);
        assertThat(result.reasonCode()).isEqualTo("truncated_body");
        assertThat(result.snapshotCreated()).isNull();
    }

    @Test
    void excessBodyBeyondDeclaredLengthIs400LengthMismatch() throws Exception {
        startServer(exchange -> {
            drainRequestBody(exchange);
            respond(exchange, 201, "{\"snapshot_created\":true}");
        });

        // Declared 2 bytes but the stream yields 5: abort with 400 so the worker
        // cannot commit the first declared bytes as if they were the whole body.
        RawArchiveWorkerPort.Result result = client().enqueue(metadata(2),
            new ByteArrayInputStream("hello".getBytes(StandardCharsets.UTF_8)));

        assertThat(result.statusCode()).isEqualTo(400);
        assertThat(result.reasonCode()).isEqualTo("length_mismatch");
    }

    @Test
    void payloadTooLargeStreamIs413() throws Exception {
        startServer(exchange -> {
            drainRequestBody(exchange);
            respond(exchange, 201, "{\"snapshot_created\":true}");
        });

        InputStream overflowing = new InputStream() {
            private boolean yielded;

            @Override
            public int read() throws IOException {
                if (!yielded) {
                    yielded = true;
                    return 'x';
                }
                throw new RawArchiveWorkerPort.PayloadTooLargeException("exceeds maximum size");
            }

            @Override
            public int read(byte[] buffer, int offset, int length) throws IOException {
                if (!yielded) {
                    yielded = true;
                    buffer[offset] = (byte) 'x';
                    return 1;
                }
                throw new RawArchiveWorkerPort.PayloadTooLargeException("exceeds maximum size");
            }
        };

        RawArchiveWorkerPort.Result result = client().enqueue(metadata(5), overflowing);

        assertThat(result.statusCode()).isEqualTo(413);
        assertThat(result.reasonCode()).isEqualTo("payload_too_large");
    }

    @Test
    void unreachableWorkerIs503() throws Exception {
        var unreachable = new HttpRawArchiveWorkerClient("http://127.0.0.1:1/internal", "t", 500, 500);
        RawArchiveWorkerPort.Result result = unreachable.enqueue(metadata(2),
            new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));
        assertThat(result.statusCode()).isEqualTo(503);
    }

    @Test
    void blankWorkerUrlIs503WithoutReadingBody() throws Exception {
        var blank = new HttpRawArchiveWorkerClient("", "t", 500, 500);
        RawArchiveWorkerPort.Result result = blank.enqueue(metadata(2),
            new ByteArrayInputStream("hi".getBytes(StandardCharsets.UTF_8)));
        assertThat(result.statusCode()).isEqualTo(503);
    }

    @Test
    void credentialStoreDistinguishesValidExpiredAndUnknown() {
        var valid = new RawArchiveProperties.Credential();
        valid.setToken("tok-valid");
        valid.setMachineId("machine-1");
        var expired = new RawArchiveProperties.Credential();
        expired.setToken("tok-expired");
        expired.setMachineId("machine-2");
        expired.setExpiresAt(Instant.parse("2026-01-01T00:00:00Z"));

        Clock fixed = Clock.fixed(Instant.parse("2026-12-09T00:00:00Z"), ZoneOffset.UTC);
        var store = new InMemoryRawArchiveCredentialStore(List.of(valid, expired), fixed);

        assertThat(store.verify("tok-valid").status())
            .isEqualTo(RawArchiveCredentialStore.Status.VALID);
        assertThat(store.verify("tok-valid").machineId()).isEqualTo("machine-1");
        assertThat(store.verify("tok-expired").status())
            .isEqualTo(RawArchiveCredentialStore.Status.UNAVAILABLE);
        assertThat(store.verify("tok-other").status())
            .isEqualTo(RawArchiveCredentialStore.Status.INVALID);
        assertThat(store.verify("").status())
            .isEqualTo(RawArchiveCredentialStore.Status.INVALID);
    }
}

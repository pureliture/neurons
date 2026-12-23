package com.local.ragingressqueue.adapter.infra.rawarchive;

import com.local.ragingressqueue.rawarchive.config.RawArchiveProperties;
import com.local.ragingressqueue.rawarchive.port.RawArchiveFreshnessReportPort;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link HttpRawArchiveFreshnessReportClient} against the Phase 2 worker contract:
 * {@code POST /internal/raw-archive/freshness-report}, {@code Authorization: Bearer <token>},
 * internal-only {@code X-Machine-Id}, exact fixed {@code Content-Length}, JSON content type.
 */
class RawArchiveFreshnessAdapterTest {

    private static final String FRESHNESS_PATH = "/internal/raw-archive/freshness-report";
    private static final String MACHINE_MARKER = "machine-xyz-9";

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
        server.createContext(FRESHNESS_PATH, handler);
        server.start();
    }

    private String workerUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + FRESHNESS_PATH;
    }

    private HttpRawArchiveFreshnessReportClient client() {
        return new HttpRawArchiveFreshnessReportClient(workerUrl(), "internal-secret", 2_000, 2_000);
    }

    private static void respond(HttpExchange exchange, int status, String json) throws IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.getResponseBody().close();
    }

    @Test
    void postsBodyWithBearerTokenMachineHeaderAndFixedLength() throws Exception {
        AtomicReference<String> auth = new AtomicReference<>();
        AtomicReference<String> machine = new AtomicReference<>();
        AtomicReference<String> contentType = new AtomicReference<>();
        AtomicReference<String> contentLength = new AtomicReference<>();
        AtomicReference<String> transferEncoding = new AtomicReference<>();
        AtomicReference<byte[]> received = new AtomicReference<>();
        startServer(exchange -> {
            auth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            machine.set(exchange.getRequestHeaders().getFirst("X-Machine-Id"));
            contentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
            contentLength.set(exchange.getRequestHeaders().getFirst("Content-Length"));
            transferEncoding.set(exchange.getRequestHeaders().getFirst("Transfer-Encoding"));
            received.set(exchange.getRequestBody().readAllBytes());
            respond(exchange, 200, "{\"status\":\"accepted\",\"result\":\"inserted\"}");
        });

        byte[] body = "{\"schema_version\":\"v\"}".getBytes(StandardCharsets.UTF_8);
        RawArchiveFreshnessReportPort.Result result = client().forward(MACHINE_MARKER, body);

        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(auth.get()).isEqualTo("Bearer internal-secret");
        assertThat(machine.get()).isEqualTo(MACHINE_MARKER);
        assertThat(contentType.get()).isEqualTo("application/json");
        assertThat(contentLength.get()).isEqualTo(Integer.toString(body.length));
        assertThat(transferEncoding.get()).isNull();
        assertThat(received.get()).isEqualTo(body);
    }

    @Test
    void workerSchemaRejectionReasonCodeIsPassedThrough() throws Exception {
        startServer(exchange -> {
            exchange.getRequestBody().readAllBytes();
            respond(exchange, 400, "{\"status\":\"error\",\"error\":\"unknown_key\"}");
        });

        RawArchiveFreshnessReportPort.Result result =
            client().forward(MACHINE_MARKER, "{}".getBytes(StandardCharsets.UTF_8));

        assertThat(result.statusCode()).isEqualTo(400);
        assertThat(result.reasonCode()).isEqualTo("unknown_key");
    }

    @Test
    void workerBusyReasonCodeAndRetryAfterAreParsed() throws Exception {
        startServer(exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.getResponseHeaders().set("Retry-After", "5");
            respond(exchange, 503, "{\"status\":\"error\",\"error\":\"busy\",\"retry_after\":5}");
        });

        RawArchiveFreshnessReportPort.Result result =
            client().forward(MACHINE_MARKER, "{}".getBytes(StandardCharsets.UTF_8));

        assertThat(result.statusCode()).isEqualTo(503);
        assertThat(result.reasonCode()).isEqualTo("busy");
        assertThat(result.retryAfterSeconds()).isEqualTo(5);
    }

    @Test
    void unreachableWorkerIs503() throws Exception {
        HttpRawArchiveFreshnessReportClient unreachable = new HttpRawArchiveFreshnessReportClient(
            "http://127.0.0.1:1/internal/raw-archive/freshness-report", "internal-secret",
            500, 500);
        RawArchiveFreshnessReportPort.Result result =
            unreachable.forward(MACHINE_MARKER, "{}".getBytes(StandardCharsets.UTF_8));
        assertThat(result.statusCode()).isEqualTo(503);
    }

    @Test
    void blankWorkerUrlIs503WithoutConnecting() throws Exception {
        HttpRawArchiveFreshnessReportClient blank = new HttpRawArchiveFreshnessReportClient(
            "", "internal-secret", 500, 500);
        RawArchiveFreshnessReportPort.Result result =
            blank.forward(MACHINE_MARKER, "{}".getBytes(StandardCharsets.UTF_8));
        assertThat(result.statusCode()).isEqualTo(503);
    }

    @Test
    void derivesFreshnessUrlFromExactReceiveUrlSuffix() {
        assertThat(HttpRawArchiveFreshnessReportClient.deriveWorkerUrl(
            "http://hermes-raw-archive-worker:8791/internal/raw-archive/receive"))
            .isEqualTo("http://hermes-raw-archive-worker:8791/internal/raw-archive/freshness-report");
    }

    @Test
    void derivationFailsClosedForNonReceiveOrBlankUrls() {
        assertThat(HttpRawArchiveFreshnessReportClient.deriveWorkerUrl("")).isEmpty();
        assertThat(HttpRawArchiveFreshnessReportClient.deriveWorkerUrl(null)).isEmpty();
        assertThat(HttpRawArchiveFreshnessReportClient.deriveWorkerUrl(
            "http://worker:8791/some/other/path")).isEmpty();
        assertThat(HttpRawArchiveFreshnessReportClient.deriveWorkerUrl(
            "http://worker:8791/internal/raw-archive/receive/extra")).isEmpty();
    }

    @Test
    void freshnessPropertiesDefaultsAreShortAndEmpty() {
        RawArchiveProperties properties = new RawArchiveProperties();
        assertThat(properties.getFreshnessWorkerUrl()).isEmpty();
        assertThat(properties.getFreshnessConnectTimeoutMs()).isEqualTo(5_000);
        assertThat(properties.getFreshnessReadTimeoutMs()).isEqualTo(10_000);
    }
}

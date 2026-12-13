package com.local.ragingressqueue.rawarchive.api;

import com.local.ragingressqueue.rawarchive.port.RawArchiveCredentialStore;
import com.local.ragingressqueue.rawarchive.port.RawArchiveWorkerPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class RawArchiveIngressControllerTest {

    private static final String SHA256 = "a".repeat(64);
    private static final String OBSERVED_AT = "2026-12-09T12:00:00Z";

    private FakeWorker worker;
    private RawArchiveCredentialStore credentialStore;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        worker = new FakeWorker();
        credentialStore = credential -> switch (credential) {
            case "good-token" -> RawArchiveCredentialStore.Verification.valid("machine-1");
            case "expired-token" -> RawArchiveCredentialStore.Verification.unavailable();
            case "exploding-token" -> throw new IllegalStateException("store down");
            default -> RawArchiveCredentialStore.Verification.invalid();
        };
        mockMvc = MockMvcBuilders.standaloneSetup(
            RawArchiveIngressController.createForTests(credentialStore, worker)).build();
    }

    @Test
    void returns201OnlyAfterWorkerCommitsAndForwardsStreamedBody() throws Exception {
        worker.nextStatus = 201;
        worker.snapshotCreated = true;

        mockMvc.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 5))
            .andExpect(status().isCreated())
            .andExpect(header().string("Cache-Control", "no-store"))
            .andExpect(jsonPath("$.status").value("committed"))
            .andExpect(jsonPath("$.snapshotCreated").value(true));

        assertThat(worker.calls).isEqualTo(1);
        assertThat(worker.consumed).isEqualTo("hello");
        assertThat(worker.lastMetadata.provider()).isEqualTo("claude");
        assertThat(worker.lastMetadata.machineId()).isEqualTo("machine-1");
        assertThat(worker.lastMetadata.sessionId()).isEqualTo("session-1");
        assertThat(worker.lastMetadata.sourceId()).isEqualTo("source-hash-1");
        assertThat(worker.lastMetadata.contentSha256()).isEqualTo(SHA256);
        assertThat(worker.lastMetadata.contentLength()).isEqualTo(5);
    }

    @Test
    void returns200ForIdempotentWorkerCommit() throws Exception {
        worker.nextStatus = 200;
        mockMvc.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 5))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("committed"));
    }

    @Test
    void handlerUsesStreamingInputStreamNotBufferedBody() {
        Method enqueue = Arrays.stream(RawArchiveIngressController.class.getDeclaredMethods())
            .filter(m -> m.getName().equals("enqueue"))
            .findFirst().orElseThrow();
        // Header parameters are Strings by design; the body must never arrive as a
        // buffered byte[]/@RequestBody String. Streaming is via HttpServletRequest.
        assertThat(Arrays.asList(enqueue.getParameterTypes()))
            .noneMatch(t -> t == byte[].class);
        assertThat(Arrays.stream(enqueue.getParameters()))
            .noneMatch(p -> p.isAnnotationPresent(RequestBody.class));
        assertThat(Arrays.asList(enqueue.getParameterTypes()))
            .anyMatch(t -> InputStream.class.isAssignableFrom(t)
                || t.getSimpleName().equals("HttpServletRequest"));
    }
    @Test
    void missingCredentialIs401AndUnknownIs403AndExpiredIs401() throws Exception {
        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
        // Omit the header entirely: MockMvc does not guarantee empty-string header semantics.
        mockMvc.perform(validRequest(body, 5, "X-Raw-Archive-Credential", null))
            .andExpect(status().isUnauthorized());
        mockMvc.perform(validRequest(body, 5, "X-Raw-Archive-Credential", "wrong-token"))
            .andExpect(status().isForbidden());
        mockMvc.perform(validRequest(body, 5, "X-Raw-Archive-Credential", "expired-token"))
            .andExpect(status().isUnauthorized());
        mockMvc.perform(validRequest(body, 5, "X-Raw-Archive-Credential", "exploding-token"))
            .andExpect(status().isUnauthorized());
        assertThat(worker.calls).isZero();
    }

    @Test
    void machineIdMismatchWithCredentialDerivedValueIs403() throws Exception {
        mockMvc.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 5,
                "X-Machine-Id", "other-machine"))
            .andExpect(status().isForbidden());
        assertThat(worker.calls).isZero();
    }

    @Test
    void missingOrMalformedMetadataHeadersAre400() throws Exception {
        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
        mockMvc.perform(validRequest(body, 5, "X-Provider", null))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Session-Id", null))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Source-Id", null))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Content-Sha256", "XYZ"))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Content-Sha256", "A".repeat(64)))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Content-Length", "abc"))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Content-Length", "-1"))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Observed-At", "not-a-time"))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body, 5, "X-Observed-At", "2026-12-09T21:00:00+09:00"))
            .andExpect(status().isBadRequest());
        assertThat(worker.calls).isZero();
    }

    @Test
    void nonOctetStreamContentTypeIs400() throws Exception {
        mockMvc.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 5)
                .contentType(MediaType.TEXT_PLAIN))
            .andExpect(status().isBadRequest());
        assertThat(worker.calls).isZero();
    }

    @Test
    void declaredLengthOverCapIs413WithoutCallingWorker() throws Exception {
        MockMvc strict = MockMvcBuilders.standaloneSetup(
            new RawArchiveIngressController(credentialStore, worker, 4)).build();
        strict.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 5))
            .andExpect(status().isPayloadTooLarge());
        assertThat(worker.calls).isZero();
    }

    @Test
    void actualBytesOverCapIs413() throws Exception {
        MockMvc strict = MockMvcBuilders.standaloneSetup(
            new RawArchiveIngressController(credentialStore, worker, 4)).build();
        // Declared 3 passes the X- pre-check, but the HTTP Content-Length (5, set by
        // MockMvc from the body) exceeds the cap -> 413 before the worker is called.
        strict.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 3))
            .andExpect(status().isPayloadTooLarge());
        assertThat(worker.calls).isZero();
    }

    @Test
    void shortBodyAgainstDeclaredLengthIs400NotCommitted() throws Exception {
        mockMvc.perform(validRequest("hi".getBytes(StandardCharsets.UTF_8), 5))
            .andExpect(status().isBadRequest());
        assertThat(worker.calls).isZero();
    }

    @Test
    void httpContentLengthMismatchWithDeclaredLengthIs400WithoutCallingWorker() throws Exception {
        // HTTP Content-Length is 5 (from the body); X-Content-Length claims 4.
        mockMvc.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 4))
            .andExpect(status().isBadRequest());
        assertThat(worker.calls).isZero();
    }

    @Test
    void workerStatusesAreMappedAndSafeReasonCodeIsPreserved() throws Exception {
        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
        worker.nextStatus = 409;
        mockMvc.perform(validRequest(body, 5)).andExpect(status().isConflict());
        worker.nextStatus = 400;
        worker.nextReason = "hash_mismatch";
        mockMvc.perform(validRequest(body, 5)).andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.errors[0]").value("hash_mismatch"));
        worker.nextReason = null;
        worker.nextStatus = 413;
        mockMvc.perform(validRequest(body, 5)).andExpect(status().isPayloadTooLarge());
        worker.nextStatus = 503;
        mockMvc.perform(validRequest(body, 5)).andExpect(status().isServiceUnavailable());
        worker.nextStatus = 500;
        mockMvc.perform(validRequest(body, 5)).andExpect(status().isServiceUnavailable());
    }

    @Test
    void workerRetryAfterHeaderIsPreserved() throws Exception {
        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
        worker.nextStatus = 503;
        worker.nextRetryAfter = 5;
        mockMvc.perform(validRequest(body, 5))
            .andExpect(status().isServiceUnavailable())
            .andExpect(header().string("Retry-After", "5"));
        worker.nextStatus = 409;
        worker.nextRetryAfter = 10;
        mockMvc.perform(validRequest(body, 5))
            .andExpect(status().isConflict())
            .andExpect(header().string("Retry-After", "10"));
    }

    @Test
    void invalidWorkerRetryAfterIsNotForwarded() throws Exception {
        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
        worker.nextStatus = 503;
        for (Integer bad : new Integer[] {-3, 0, null}) {
            worker.nextRetryAfter = bad;
            mockMvc.perform(validRequest(body, 5))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().doesNotExist("Retry-After"));
        }
    }

    @Test
    void workerFailureIs503() throws Exception {
        worker.failure = new IOException("worker down");
        mockMvc.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 5))
            .andExpect(status().isServiceUnavailable())
            .andExpect(content().string(org.hamcrest.Matchers.containsString("unavailable")));
    }

    @Test
    void errorResponsesDoNotEchoSessionOrSource() throws Exception {
        mockMvc.perform(validRequest("hello".getBytes(StandardCharsets.UTF_8), 5,
                "X-Raw-Archive-Credential", "wrong-token"))
            .andExpect(status().isForbidden())
            .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("session-1"))))
            .andExpect(content().string(org.hamcrest.Matchers.not(org.hamcrest.Matchers.containsString("source-hash-1"))));
    }

    private MockHttpServletRequestBuilder validRequest(byte[] body, long declaredLength) {
        return validRequest(body, declaredLength, null, null);
    }

    /**
     * Builds a request with each header set exactly once. A single-header override is
     * applied at construction (chaining {@code .header()} after construction appends a
     * second value in MockMvc); a null override value omits the header entirely.
     */
    private MockHttpServletRequestBuilder validRequest(byte[] body, long declaredLength,
                                                       String overrideHeader, String overrideValue) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Raw-Archive-Credential", "good-token");
        headers.put("X-Provider", "claude");
        headers.put("X-Machine-Id", "machine-1");
        headers.put("X-Session-Id", "session-1");
        headers.put("X-Source-Id", "source-hash-1");
        headers.put("X-Content-Sha256", SHA256);
        headers.put("X-Content-Length", Long.toString(declaredLength));
        headers.put("X-Observed-At", OBSERVED_AT);
        if (overrideHeader != null) {
            if (overrideValue == null) {
                headers.remove(overrideHeader);
            } else {
                headers.put(overrideHeader, overrideValue);
            }
        }
        MockHttpServletRequestBuilder builder = post("/v1/raw-archive/enqueue")
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .content(body);
        headers.forEach((name, value) -> builder.header(name, value));
        return builder;
    }

    private static final class FakeWorker implements RawArchiveWorkerPort {
        int nextStatus = 201;
        Boolean snapshotCreated;
        String nextReason;
        Integer nextRetryAfter;
        IOException failure;
        int calls;
        String consumed = "";
        Metadata lastMetadata;

        @Override
        public Result enqueue(Metadata metadata, InputStream body) throws IOException {
            calls++;
            lastMetadata = metadata;
            if (failure != null) {
                throw failure;
            }
            consumed = new String(body.readAllBytes(), StandardCharsets.UTF_8);
            return new Result(nextStatus, snapshotCreated, nextReason, nextRetryAfter);
        }
    }
}

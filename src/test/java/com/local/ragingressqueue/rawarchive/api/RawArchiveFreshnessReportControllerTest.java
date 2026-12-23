package com.local.ragingressqueue.rawarchive.api;

import com.local.ragingressqueue.rawarchive.port.RawArchiveCredentialStore;
import com.local.ragingressqueue.rawarchive.port.RawArchiveFreshnessReportPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class RawArchiveFreshnessReportControllerTest {

    private static final String VALID_REPORT = """
        {"schema_version":"dendrite_raw_archive_freshness.v1","status":"healthy","input_state":"capture_observed"}
        """.trim();
    private static final String MACHINE_MARKER = "machine-1";

    private FakeWorker worker;
    private RawArchiveCredentialStore credentialStore;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        worker = new FakeWorker();
        credentialStore = credential -> switch (credential) {
            case "good-token" -> RawArchiveCredentialStore.Verification.valid(MACHINE_MARKER);
            case "expired-token" -> RawArchiveCredentialStore.Verification.unavailable();
            case "exploding-token" -> throw new IllegalStateException("store down");
            default -> RawArchiveCredentialStore.Verification.invalid();
        };
        mockMvc = MockMvcBuilders.standaloneSetup(
            RawArchiveFreshnessReportController.createForTests(credentialStore, worker)).build();
    }

    private MockHttpServletRequestBuilder validRequest(byte[] body) {
        return validRequest(body, null, null);
    }

    /**
     * Builds a request with each header set exactly once. A single-header override is
     * applied at construction (chaining {@code .header()} after construction appends a
     * second value in MockMvc); a null override value omits the header entirely.
     */
    private MockHttpServletRequestBuilder validRequest(byte[] body,
                                                       String overrideHeader, String overrideValue) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Raw-Archive-Credential", "good-token");
        if (overrideHeader != null) {
            if (overrideValue == null) {
                headers.remove(overrideHeader);
            } else {
                headers.put(overrideHeader, overrideValue);
            }
        }
        MockHttpServletRequestBuilder builder = post("/v1/raw-archive/freshness-report")
            .contentType("application/json")
            .content(body);
        headers.forEach((name, value) -> builder.header(name, value));
        return builder;
    }

    @Test
    void acceptedReportIsForwardedWithCredentialDerivedMachineId() throws Exception {
        worker.nextStatus = 200;
        byte[] body = VALID_REPORT.getBytes(StandardCharsets.UTF_8);

        mockMvc.perform(validRequest(body))
            .andExpect(status().isOk())
            .andExpect(header().string("Cache-Control", "no-store"))
            .andExpect(header().string("X-Content-Type-Options", "nosniff"))
            .andExpect(jsonPath("$.accepted").value(true))
            .andExpect(jsonPath("$.status").value("accepted"));

        assertThat(worker.calls).isEqualTo(1);
        assertThat(worker.lastMachineId).isEqualTo(MACHINE_MARKER);
        assertThat(worker.lastBody).isEqualTo(body);
    }

    @Test
    void clientSentMachineIdIsIgnoredNotTrusted() throws Exception {
        worker.nextStatus = 200;
        byte[] body = VALID_REPORT.getBytes(StandardCharsets.UTF_8);

        mockMvc.perform(validRequest(body)
                .header("X-Machine-Id", "attacker-chosen-machine"))
            .andExpect(status().isOk());

        assertThat(worker.calls).isEqualTo(1);
        assertThat(worker.lastMachineId).isEqualTo(MACHINE_MARKER);
    }

    @Test
    void missingCredentialIs401AndUnknownIs403AndExpiredIs401() throws Exception {
        byte[] body = VALID_REPORT.getBytes(StandardCharsets.UTF_8);
        mockMvc.perform(post("/v1/raw-archive/freshness-report")
                .contentType("application/json").content(body))
            .andExpect(status().isUnauthorized());
        mockMvc.perform(validRequest(body, "X-Raw-Archive-Credential", "wrong-token"))
            .andExpect(status().isForbidden());
        mockMvc.perform(validRequest(body, "X-Raw-Archive-Credential", "expired-token"))
            .andExpect(status().isUnauthorized());
        mockMvc.perform(validRequest(body, "X-Raw-Archive-Credential", "exploding-token"))
            .andExpect(status().isUnauthorized());
        assertThat(worker.calls).isZero();
    }

    @Test
    void nonJsonContentTypeIs400() throws Exception {
        byte[] body = VALID_REPORT.getBytes(StandardCharsets.UTF_8);
        mockMvc.perform(validRequest(body).contentType("application/octet-stream"))
            .andExpect(status().isBadRequest());
        mockMvc.perform(validRequest(body).contentType("text/plain"))
            .andExpect(status().isBadRequest());
        assertThat(worker.calls).isZero();
    }

    @Test
    void missingContentTypeIs400() throws Exception {
        byte[] body = VALID_REPORT.getBytes(StandardCharsets.UTF_8);
        mockMvc.perform(post("/v1/raw-archive/freshness-report")
                .header("X-Raw-Archive-Credential", "good-token")
                .content(body))
            .andExpect(status().isBadRequest());
        assertThat(worker.calls).isZero();
    }

    @Test
    void oversizeDeclaredLengthIs413() throws Exception {
        byte[] big = new byte[(int) RawArchiveFreshnessReportController.MAX_REPORT_BYTES + 1];
        mockMvc.perform(validRequest(big))
            .andExpect(status().isPayloadTooLarge())
            .andExpect(jsonPath("$.status").value("too_large"));
        assertThat(worker.calls).isZero();
    }

    @Test
    void exactlyMaxSizeIsAccepted() throws Exception {
        worker.nextStatus = 200;
        byte[] exact = new byte[(int) RawArchiveFreshnessReportController.MAX_REPORT_BYTES];
        mockMvc.perform(validRequest(exact))
            .andExpect(status().isOk());
        assertThat(worker.calls).isEqualTo(1);
        assertThat(worker.lastBody).hasSize((int) RawArchiveFreshnessReportController.MAX_REPORT_BYTES);
    }

    @Test
    void emptyBodyIs400() throws Exception {
        mockMvc.perform(validRequest(new byte[0]))
            .andExpect(status().isBadRequest());
        assertThat(worker.calls).isZero();
    }

    @Test
    void workerSchemaRejectionPassesThroughWithSafeReasonCode() throws Exception {
        worker.nextStatus = 400;
        worker.reasonCode = "unknown_key";
        byte[] body = VALID_REPORT.getBytes(StandardCharsets.UTF_8);

        mockMvc.perform(validRequest(body))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.accepted").value(false))
            .andExpect(jsonPath("$.errors[0]").value("unknown_key"));
    }

    @Test
    void worker413PassesThrough() throws Exception {
        worker.nextStatus = 413;
        worker.reasonCode = "payload_too_large";
        mockMvc.perform(validRequest(VALID_REPORT.getBytes(StandardCharsets.UTF_8)))
            .andExpect(status().isPayloadTooLarge())
            .andExpect(jsonPath("$.errors[0]").value("payload_too_large"));
    }

    @Test
    void workerBusyPassesThrough503WithRetryAfter() throws Exception {
        worker.nextStatus = 503;
        worker.reasonCode = "busy";
        worker.retryAfterSeconds = 5;
        mockMvc.perform(validRequest(VALID_REPORT.getBytes(StandardCharsets.UTF_8)))
            .andExpect(status().isServiceUnavailable())
            .andExpect(header().string("Retry-After", "5"));
    }

    @Test
    void workerUnexpectedStatusMapsToUnavailable() throws Exception {
        worker.nextStatus = 500;
        mockMvc.perform(validRequest(VALID_REPORT.getBytes(StandardCharsets.UTF_8)))
            .andExpect(status().isServiceUnavailable())
            .andExpect(jsonPath("$.status").value("unavailable"));
    }

    @Test
    void workerNullResultIsUnavailable() throws Exception {
        worker.nullResult = true;
        mockMvc.perform(validRequest(VALID_REPORT.getBytes(StandardCharsets.UTF_8)))
            .andExpect(status().isServiceUnavailable());
    }

    @Test
    void workerIoFailureIsUnavailable() throws Exception {
        worker.throwIo = true;
        mockMvc.perform(validRequest(VALID_REPORT.getBytes(StandardCharsets.UTF_8)))
            .andExpect(status().isServiceUnavailable());
    }

    @Test
    void workerRuntimeFailureIsUnavailable() throws Exception {
        worker.throwRuntime = true;
        mockMvc.perform(validRequest(VALID_REPORT.getBytes(StandardCharsets.UTF_8)))
            .andExpect(status().isServiceUnavailable());
    }

    @Test
    void unsafeWorkerReasonCodeIsNotForwarded() throws Exception {
        worker.nextStatus = 400;
        worker.reasonCode = "Evil Machine-Id leaking payload";
        mockMvc.perform(validRequest(VALID_REPORT.getBytes(StandardCharsets.UTF_8)))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.errors[0]").value("rejected"));
    }

    @Test
    void responseNeverContainsBodyOrMachineId() throws Exception {
        worker.nextStatus = 200;
        byte[] body = VALID_REPORT.getBytes(StandardCharsets.UTF_8);
        mockMvc.perform(validRequest(body))
            .andExpect(status().isOk())
            .andExpect(content().string(org.hamcrest.Matchers.not(
                org.hamcrest.Matchers.containsString(MACHINE_MARKER))))
            .andExpect(content().string(org.hamcrest.Matchers.not(
                org.hamcrest.Matchers.containsString("schema_version"))));
    }

    static final class FakeWorker implements RawArchiveFreshnessReportPort {
        int calls;
        String lastMachineId;
        byte[] lastBody;
        int nextStatus = 200;
        String reasonCode;
        Integer retryAfterSeconds;
        boolean nullResult;
        boolean throwIo;
        boolean throwRuntime;

        @Override
        public Result forward(String machineId, byte[] body) throws IOException {
            calls++;
            lastMachineId = machineId;
            lastBody = body;
            if (throwIo) {
                throw new IOException("synthetic io failure");
            }
            if (throwRuntime) {
                throw new IllegalStateException("synthetic runtime failure");
            }
            if (nullResult) {
                return null;
            }
            return new Result(nextStatus, reasonCode, retryAfterSeconds);
        }
    }
}

package com.local.ragingressqueue.ingest.domain.validation;

import com.local.ragingressqueue.ingest.domain.DocumentPayload;
import com.local.ragingressqueue.ingest.domain.IngestJob;
import com.local.ragingressqueue.common.IngestStatus;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IngestJobValidatorTest {
    private final IngestJobValidator validator = new IngestJobValidator();

    @Test
    void acceptsRedactedRagReadyDocument() {
        IngestJob job = validJob();

        assertThat(validator.validate(job)).isEmpty();
    }

    @Test
    void rejectsPresentNonCanonicalSessionHashWithoutEchoingItsValue() {
        IngestJob valid = validJob();
        DocumentPayload p = valid.payload();
        for (String hash : new String[] {"a".repeat(64), "sha256:bad", "", "sha256:" + "A".repeat(64)}) {
            DocumentPayload invalid = new DocumentPayload(p.kind(), p.redactionVersion(),
                p.filename(), p.contentType(), p.body(), Map.of("session_id_hash", hash));
            assertThat(validator.validate(valid.withPayload(invalid)))
                .contains("payload.document.metadata.session_id_hash must be sha256:<64 lowercase hex chars>");
        }
        DocumentPayload canonical = new DocumentPayload(p.kind(), p.redactionVersion(),
            p.filename(), p.contentType(), p.body(), Map.of("session_id_hash", "sha256:" + "a".repeat(64)));
        assertThat(validator.validate(valid.withPayload(canonical))).isEmpty();
    }

    @Test
    void constructorRejectsNullTargetProfileRegistry() {
        assertThatThrownBy(() -> new IngestJobValidator(null))
            .isInstanceOf(NullPointerException.class)
            .hasMessageContaining("targetProfileRegistry");
    }

    @Test
    void acceptsSessionRecapForSessionMemoryTarget() {
        IngestJob job = validJob(
            "session_recap",
            "index-session-memory",
            "session-recap.md",
            "session_recap"
        );

        assertThat(validator.validate(job)).isEmpty();
    }

    @Test
    void acceptsToolEvidenceSummaryForTranscriptMemoryTarget() {
        IngestJob job = validJob(
            "tool_evidence_summary",
            "index-transcript-memory",
            "tool-evidence-summary.md",
            "tool_evidence_summary"
        );

        assertThat(validator.validate(job)).isEmpty();
    }

    @Test
    void rejectsRetiredIndexBridgeNamedPayloadKindInPublicDto() {
        IngestJob job = validJob().withPayload(validJob().payload().withKind("index_ready_document"));

        assertThat(validator.validate(job)).anyMatch(violation -> violation.contains("payload.kind"));
    }

    @Test
    void rejectsPrivateLocatorPayload() {
        IngestJob job = validJob().withPayload(validJob().payload().withKind("private_locator"));

        assertThat(validator.validate(job)).anyMatch(violation -> violation.contains("private_locator"));
    }

    @Test
    void rejectsNonCanonicalContentHash() {
        IngestJob job = validJob().withContentHash("sha256:redacted");

        assertThat(validator.validate(job)).anyMatch(violation -> violation.contains("contentHash"));
    }

    @Test
    void rejectsDigestMismatchForCanonicalBody() {
        IngestJob job = validJob()
            .withContentHash("sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

        assertThat(validator.validate(job)).anyMatch(violation -> violation.contains("contentHash mismatch"));
    }

    @Test
    void acceptsExplicitIdempotencyKey() {
        IngestJob job = validJob().withIdempotencyKey("operator-provided-key-001");

        assertThat(validator.validate(job)).isEmpty();
    }

    @Test
    void validatesIdempotencyKeyLength() {
        IngestJob valid = validJob();
        IngestJob maximumLength = new IngestJob(
            valid.source(),
            valid.payload(),
            valid.contentHash(),
            valid.targetProfile(),
            valid.kind(),
            "k".repeat(256)
        );
        IngestJob tooLong = new IngestJob(
            valid.source(),
            valid.payload(),
            valid.contentHash(),
            valid.targetProfile(),
            valid.kind(),
            "k".repeat(257)
        );

        assertThat(validator.validate(maximumLength)).isEmpty();
        assertThat(validator.validate(tooLong))
            .contains("idempotencyKey must be at most 256 characters");
    }

    @Test
    void nullSourceValuesAreRejectedInsteadOfCrashingValidation() {
        for (String field : new String[] {"provider", "project"}) {
            Map<String, String> source = new HashMap<>(validJob().source());
            source.put(field, null);
            IngestJob valid = validJob();
            IngestJob malformed = new IngestJob(source, valid.payload(), valid.contentHash(),
                valid.targetProfile(), valid.kind(), valid.idempotencyKey());

            assertThat(validator.validate(malformed)).contains("source." + field + " is required");
        }
    }

    @Test
    void rejectsUnknownTopLevelKind() {
        IngestJob job = new IngestJob(
            validJob().source(),
            validJob().payload(),
            validJob().contentHash(),
            validJob().targetProfile(),
            "unexpected_kind",
            null
        );

        assertThat(validator.validate(job)).anyMatch(violation -> violation.contains("kind is unknown"));
    }

    @Test
    void targetStatesDoNotIncludeAuthorized() {
        assertThat(IngestStatus.values())
            .extracting(Enum::name)
            .doesNotContain("AUTHORIZED");
    }

    private IngestJob validJob() {
        return validJob("conversation_chunk", "index-transcript-memory", "chunk.md", "conversation_chunk");
    }

    private IngestJob validJob(String resultType, String targetProfile, String filename, String kind) {
        String body = """
            ---
            schema_version: agent_knowledge_document.v2
            result_type: %s
            ---
            redacted body
            """.formatted(resultType);
        return new IngestJob(
            Map.of("type", "local_pc", "provider", "codex", "project", "workspace-index-advisor"),
            new DocumentPayload(
                "redacted_rag_ready_document",
                "redaction.v2",
                filename,
                "text/markdown",
                body,
                Map.of("schema_version", "agent_knowledge_document.v2", "result_type", resultType)
            ),
            ContentHashVerifier.sha256Hex(body),
            targetProfile,
            kind,
            null
        );
    }
}

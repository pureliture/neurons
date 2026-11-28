"""Fail-closed receive contract for the producer's Pi source stream.

All fixtures are synthetic: no private locator, transcript body, or secret is
read from a live source.
"""
from __future__ import annotations

import copy
import json

import pytest

from agent_knowledge.couchdb_source import document_model as dm
from agent_knowledge.couchdb_source import historical_import as hi
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore

_FORBIDDEN_DOC_KEYS = (
    "attestation",
    "records",
    "spans",
    "raw_record_sha256",
    "redacted_record_sha256",
    "prefix_digest_after",
    "prefix_digest",
    "extraction_eligible",
    "piSourceStream",
)


def _wire(texts: tuple[str, ...] | None = None, compaction_index: int | None = 1) -> dict:
    if texts is None:
        texts = ("user fact about project alpha", "", "assistant answer")
    digest = dm.PI_SOURCE_PREFIX_SEED
    byte_offset = 0
    records: list[dict] = []
    spans: list[dict] = []
    turns = 0
    compactions = 0
    for index, text in enumerate(texts):
        ordinal = index + 2
        is_compaction = index == compaction_index
        kind = "compaction_complete" if is_compaction else "turn"
        role = None if is_compaction else ("user" if index % 2 == 0 else "assistant")
        turns += int(not is_compaction)
        compactions += int(is_compaction)
        raw_hash = dm.sha256_hash(f"raw-{ordinal}")
        digest = dm.sha256_hash(f"{digest}\n{ordinal}\n{kind}\n{raw_hash}")
        byte_end = byte_offset + len(text.encode("utf-8"))
        records.append(
            {
                "source_ordinal": ordinal,
                "position": {
                    "position_kind": "jsonl_bytes",
                    "raw_byte_start": ordinal * 100,
                    "raw_byte_end": ordinal * 100 + len(text.encode("utf-8")),
                    "sqlite_row_key": None,
                },
                "kind": kind,
                "role": role,
                "observed_at": None if is_compaction else f"2026-11-28T00:00:{ordinal:02d}Z",
                "timestamp_quality": "missing" if is_compaction else "exact_turn_ts",
                "redacted_text": text,
                "summary_context": "compaction notes" if is_compaction else None,
                "raw_record_sha256": raw_hash,
                "redacted_record_sha256": dm.sha256_hash(text),
                "prefix_digest_after": digest,
                "event_id_hash": None,
                "parent_id_hash": None,
            }
        )
        spans.append(
            {
                "source_ordinal": ordinal,
                "redacted_utf8_start": byte_offset,
                "redacted_utf8_end": byte_end,
            }
        )
        byte_offset = byte_end + 1
    return {
        "schema_version": dm.PI_SOURCE_WIRE_SCHEMA_VERSION,
        "provider": "pi-test",
        "session_id_hash": dm.sha256_hash("pi-session"),
        "source_locator_hash": dm.sha256_hash("/private/pi/session.jsonl"),
        "source_revision": "rev-001",
        "records": records,
        "spans": spans,
        "attestation": {
            "provider": "pi-test",
            "session_id_hash": dm.sha256_hash("pi-session"),
            "source_locator_hash": dm.sha256_hash("/private/pi/session.jsonl"),
            "source_revision": "rev-001",
            "scanned_ordinal_start": 2,
            "scanned_ordinal_end": len(texts) + 2,
            "total_raw_records": len(texts) + 2,
            "emitted_turn_records": turns,
            "emitted_compaction_records": compactions,
            "intentionally_filtered_records": 2,
            "corrupt_or_unknown_records": 0,
            "stream_complete": True,
            "compaction_events_preserved": True,
            "redaction_untruncated": True,
            "prefix_digest": digest,
            "redaction_version": "redaction.v2",
        },
        "extraction_eligible": True,
    }


def _recompute_hashes_and_spans(wire: dict) -> None:
    digest = dm.PI_SOURCE_PREFIX_SEED
    offset = 0
    for record, span in zip(wire["records"], wire["spans"]):
        digest = dm.sha256_hash(
            f"{digest}\n{record['source_ordinal']}\n{record['kind']}\n{record['raw_record_sha256']}"
        )
        record["prefix_digest_after"] = digest
        record["redacted_record_sha256"] = dm.sha256_hash(record["redacted_text"])
        end = offset + len(record["redacted_text"].encode("utf-8"))
        span["redacted_utf8_start"] = offset
        span["redacted_utf8_end"] = end
        offset = end + 1
    wire["attestation"]["prefix_digest"] = digest


def _no_attestation_in(doc: dict) -> bool:
    encoded = json.dumps(doc)
    return all(key not in encoded for key in _FORBIDDEN_DOC_KEYS)


def test_valid_wire_builds_untruncated_docs_without_attestation() -> None:
    stream = dm.validate_pi_source_stream(_wire())
    session_doc = dm.build_pi_source_stream_session_document(stream=stream, project="neurons")
    chunks = dm.build_pi_source_stream_documents(stream=stream, project="neurons")

    expected_body = "user fact about project alpha\n\nassistant answer"
    assert len(chunks) == 1
    assert chunks[0]["body"] == expected_body
    assert chunks[0]["content_hash"] == dm.sha256_hash(expected_body)
    assert (chunks[0]["turn_start_index"], chunks[0]["turn_end_index"]) == (2, 4)
    assert session_doc["source_hash"] == dm.sha256_hash(expected_body)
    assert all(_no_attestation_in(doc) for doc in (session_doc, *chunks))


def test_large_wire_splits_at_record_boundaries_without_truncation() -> None:
    long_text = "alpha beta gamma delta " * 130
    stream = dm.validate_pi_source_stream(_wire((long_text, long_text, long_text), None))
    chunks = dm.build_pi_source_stream_documents(stream=stream, project="neurons")

    assert len(chunks) == 3
    assert "\n".join(doc["body"] for doc in chunks) == "\n".join((long_text,) * 3)
    assert [doc["part_index"] for doc in chunks] == [1, 2, 3]
    assert [doc["part_count"] for doc in chunks] == [3, 3, 3]
    assert chunks[0]["char_start"] == 0
    assert chunks[-1]["char_end"] == len("\n".join((long_text,) * 3))
    assert all(doc["content_hash"] == dm.sha256_hash(doc["body"]) for doc in chunks)


def test_truncated_span_is_rejected() -> None:
    wire = _wire()
    wire["spans"][0]["redacted_utf8_end"] -= 1
    with pytest.raises(dm.PiSourceStreamRejected) as caught:
        dm.validate_pi_source_stream(wire)
    assert caught.value.reason == "pi_source_span_invalid"


def test_tampered_prefix_chain_is_rejected() -> None:
    wire = _wire()
    wire["records"][0]["raw_record_sha256"] = dm.sha256_hash("tampered")
    with pytest.raises(dm.PiSourceStreamRejected) as caught:
        dm.validate_pi_source_stream(wire)
    assert caught.value.reason == "pi_source_prefix_invalid"


def test_literal_prefix_seed_is_rejected() -> None:
    wire = _wire()
    wire["attestation"]["prefix_digest"] = "dendrite-pi-source-prefix.v1"
    with pytest.raises(dm.PiSourceStreamRejected) as caught:
        dm.validate_pi_source_stream(wire)
    assert caught.value.reason == "pi_source_prefix_invalid"


def test_incomplete_attestation_is_rejected() -> None:
    wire = _wire()
    wire["attestation"]["compaction_events_preserved"] = False
    with pytest.raises(dm.PiSourceStreamRejected) as caught:
        dm.validate_pi_source_stream(wire)
    assert caught.value.reason == "pi_source_attestation_incomplete"


def test_unredacted_text_is_rejected_even_with_recomputed_hashes() -> None:
    wire = _wire()
    wire["records"][0]["redacted_text"] = "/Users/example/private/token value"
    _recompute_hashes_and_spans(wire)
    with pytest.raises(dm.PiSourceStreamRejected) as caught:
        dm.validate_pi_source_stream(wire)
    assert caught.value.reason in {
        "pi_source_leak_blocked",
        "pi_source_redaction_not_fixed_point",
    }


def test_invalid_wire_is_rejected_before_store_mutation() -> None:
    wire = _wire()
    wire["schema_version"] = "pi_source_stream.v2"
    store = InMemoryCouchDBSourceStore()

    result = hi.import_pi_source_stream(wire=wire, project="neurons", store=store)

    assert result.status == hi.ImportStatus.PI_SOURCE_REJECTED
    assert result.notes == ("pi_source_schema_unsupported", "no_source_mutation")
    assert store._docs == {}


def test_valid_wire_import_pins_stored_body_and_keeps_successor_path_ready() -> None:
    wire = _wire()
    store = InMemoryCouchDBSourceStore()

    result = hi.import_pi_source_stream(wire=wire, project="neurons", store=store)

    assert result.status == hi.ImportStatus.IMPORTED
    assert result.conversation_chunk_count == 1
    chunk_docs = [
        doc for doc in store._docs.values() if doc["doc_type"] == dm.SourceDocType.CONVERSATION_CHUNK
    ]
    assert len(chunk_docs) == 1
    assert chunk_docs[0]["content_hash"] == dm.sha256_hash(chunk_docs[0]["body"])
    assert _no_attestation_in(chunk_docs[0])
    assert copy.deepcopy(wire) == wire

from __future__ import annotations

import json
from pathlib import Path

import pytest
import zstandard

from agent_knowledge.couchdb_source.backfill_control import (
    build_manifest_entries_from_paths,
    build_target_manifest_payload,
    load_target_manifest,
)
from agent_knowledge.couchdb_source.migration_cli import (
    enumerate_provider_files,
    extract_cwd,
    extract_cwd_from_bytes,
)
from agent_knowledge.session_memory.transcript_parsers import (
    extract_tool_evidence,
    parse_transcript_source,
)
from agent_knowledge.session_memory.transcript_parsers.providers import codex


def _codex_records(session_id: str = "sess-zst-1", cwd: str = "/Users/example/workspace/demo") -> list[dict]:
    return [
        {
            "type": "session_meta",
            "payload": {"id": session_id, "cwd": cwd},
        },
        {
            "type": "response_item",
            "timestamp": "2026-01-01T00:00:01Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "hello from user"}],
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-01-01T00:00:02Z",
            "payload": {
                "type": "function_call",
                "call_id": "call-1",
                "name": "shell",
                "arguments": json.dumps({"cmd": "pytest -q"}),
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-01-01T00:00:03Z",
            "payload": {
                "type": "function_call_output",
                "call_id": "call-1",
                "output": "1 passed in 0.1s\n",
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-01-01T00:00:04Z",
            "payload": {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "hello from assistant"}],
            },
        },
    ]


def _write_plain(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(record) for record in records) + "\n", encoding="utf-8")


def _write_zst(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = ("\n".join(json.dumps(record) for record in records) + "\n").encode("utf-8")
    path.write_bytes(zstandard.ZstdCompressor().compress(raw))


def _frame(records: list[dict]) -> bytes:
    raw = ("\n".join(json.dumps(record) for record in records) + "\n").encode("utf-8")
    return zstandard.ZstdCompressor(write_checksum=True).compress(raw)


def test_concatenated_complete_zst_frames_parse(tmp_path):
    records = _codex_records()
    zst = tmp_path / "multi.jsonl.zst"
    zst.write_bytes(_frame(records[:2]) + _frame(records[2:]))
    assert list(codex.iter_codex_records(zst)) == records


def test_truncated_final_zst_frame_fails_closed(tmp_path):
    records = _codex_records()
    zst = tmp_path / "trunc.jsonl.zst"
    # Drop the last 5 bytes of the second frame: the first frame's records
    # are intact, so a reader that tolerates EOF mid-frame would accept it.
    zst.write_bytes(_frame(records[:2]) + _frame(records[2:])[:-5])
    with pytest.raises(ValueError, match="source_parse_failed"):
        list(codex.iter_codex_records(zst))


def test_zst_frame_missing_checksum_fails_closed(tmp_path):
    records = _codex_records()
    zst = tmp_path / "trunc4.jsonl.zst"
    zst.write_bytes(_frame(records[:2]) + _frame(records[2:])[:-4])
    with pytest.raises(ValueError, match="source_parse_failed"):
        list(codex.iter_codex_records(zst))


def test_empty_zst_file_fails_closed(tmp_path):
    zst = tmp_path / "empty.jsonl.zst"
    zst.write_bytes(b"")
    with pytest.raises(ValueError, match="source_parse_failed"):
        list(codex.iter_codex_records(zst))


def test_zst_many_blank_lines_parse(tmp_path):
    records = _codex_records()
    raw = (
        "\n".join(json.dumps(record) for record in records[:1]).encode("utf-8")
        + b"\n" * 100_000
        + ("\n".join(json.dumps(record) for record in records[1:]) + "\n").encode("utf-8")
    )
    zst = tmp_path / "blanks.jsonl.zst"
    zst.write_bytes(zstandard.ZstdCompressor().compress(raw))
    assert list(codex.iter_codex_records(zst)) == records


def _parsed(path: Path, *, project: str = "demo"):
    return parse_transcript_source(
        "codex",
        path,
        project=project,
        source_locator_hash="sha256:" + "a" * 64,
    )


def test_zst_and_plain_parse_to_the_same_transcript(tmp_path):
    records = _codex_records()
    plain = tmp_path / "sessions" / "2026" / "01" / "01" / "rollout-a.jsonl"
    zst = plain.with_suffix(plain.suffix + ".zst")
    _write_plain(plain, records)
    _write_zst(zst, records)

    plain_parsed = _parsed(plain)
    zst_parsed = _parsed(zst)

    assert zst_parsed.session.session_id_hash == plain_parsed.session.session_id_hash
    assert zst_parsed.session.project == plain_parsed.session.project == "demo"
    assert [
        (turn.turn_index, turn.role, turn.redacted_text)
        for turn in zst_parsed.turns
    ] == [
        (turn.turn_index, turn.role, turn.redacted_text)
        for turn in plain_parsed.turns
    ]


def test_zst_and_plain_tool_evidence_are_equal(tmp_path):
    records = _codex_records()
    plain = tmp_path / "rollout-b.jsonl"
    zst = tmp_path / "rollout-b.jsonl.zst"
    _write_plain(plain, records)
    _write_zst(zst, records)

    plain_evidence = extract_tool_evidence(
        "codex", plain, project="demo", source_locator_hash="sha256:" + "b" * 64
    )
    zst_evidence = extract_tool_evidence(
        "codex", zst, project="demo", source_locator_hash="sha256:" + "b" * 64
    )

    assert len(zst_evidence) == len(plain_evidence) == 1
    assert zst_evidence == plain_evidence


def test_enumerate_provider_files_includes_codex_zst(tmp_path):
    root = tmp_path / "sessions"
    _write_plain(root / "2026" / "01" / "a.jsonl", _codex_records("a"))
    _write_zst(root / "2026" / "01" / "b.jsonl.zst", _codex_records("b"))

    files = enumerate_provider_files("codex", root)

    assert [path.name for path in files] == ["a.jsonl", "b.jsonl.zst"]


def test_extract_cwd_reads_zst_payload(tmp_path):
    zst = tmp_path / "sessions" / "c.jsonl.zst"
    _write_zst(zst, _codex_records(cwd="/Users/example/workspace/from-zst"))

    assert extract_cwd("codex", zst) == "/Users/example/workspace/from-zst"


def test_extract_cwd_from_bytes_reads_zst_payload(tmp_path):
    zst = tmp_path / "sessions" / "c-bytes.jsonl.zst"
    _write_zst(zst, _codex_records(cwd="/Users/example/workspace/from-zst-bytes"))

    assert (
        extract_cwd_from_bytes("codex", zst.read_bytes(), suffix=".jsonl.zst")
        == "/Users/example/workspace/from-zst-bytes"
    )


def test_corrupt_zst_frame_fails_closed(tmp_path):
    corrupt = tmp_path / "bad.jsonl.zst"
    corrupt.write_bytes(b"this is not a zstd frame")

    with pytest.raises(ValueError, match="source_parse_failed: zstd_frame_invalid"):
        _parsed(corrupt)


def test_record_count_limit_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(codex, "CODEX_ZST_MAX_RECORD_COUNT", 2)
    zst = tmp_path / "too-many.jsonl.zst"
    _write_zst(zst, _codex_records())

    with pytest.raises(ValueError, match="record_count_exceeded"):
        list(codex.iter_codex_records(zst))


def test_line_size_limit_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(codex, "CODEX_ZST_MAX_LINE_BYTES", 64)
    zst = tmp_path / "long-line.jsonl.zst"
    _write_zst(zst, [{"type": "session_meta", "payload": {"id": "x" * 200}}])

    with pytest.raises(ValueError, match="line_size_exceeded"):
        list(codex.iter_codex_records(zst))


def test_compressed_size_limit_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setattr(codex, "CODEX_ZST_MAX_COMPRESSED_BYTES", 10)
    zst = tmp_path / "big.jsonl.zst"
    _write_zst(zst, _codex_records())

    with pytest.raises(ValueError, match="compressed_size_exceeded"):
        list(codex.iter_codex_records(zst))


def test_manifest_builder_pins_zst_source_and_round_trips(tmp_path):
    root = tmp_path / "sessions"
    zst = root / "2026" / "01" / "01" / "rollout-manifest.jsonl.zst"
    _write_zst(zst, _codex_records(session_id="manifest-session"))

    entries, excluded, reasons = build_manifest_entries_from_paths(
        provider="codex",
        root=root,
        paths=[zst],
        root_alias="codex_sessions_root",
    )

    assert excluded == 0
    assert reasons == {}
    assert len(entries) == 1
    entry = entries[0]
    assert entry["source_files"][0]["format"] == "jsonl_zst"
    assert entry["source_files"][0]["compression"] == "zstd"
    assert entry["source_files"][0]["relative_path"] == "2026/01/01/rollout-manifest.jsonl.zst"
    assert entry["expected_doc_families"]["expected_chunk_count"] >= 1
    assert entry["project"] == "demo"

    payload = build_target_manifest_payload(
        provider="codex",
        wave="wave_test",
        root_aliases=["codex_sessions_root"],
        entries=entries,
    )
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(payload), encoding="utf-8")
    loaded = load_target_manifest(manifest_path)

    assert loaded.provider == "codex"
    assert loaded.total_sessions == 1
    assert loaded.entries[0].source_files[0].format == "jsonl_zst"
    assert loaded.entries[0].source_files[0].compression == "zstd"


def test_manifest_builder_excludes_unparseable_sources(tmp_path):
    root = tmp_path / "sessions"
    broken = root / "broken.jsonl.zst"
    _write_zst(broken, [{"type": "response_item", "payload": {"type": "message", "role": "user", "content": "no session meta"}}])

    entries, excluded, reasons = build_manifest_entries_from_paths(
        provider="codex",
        root=root,
        paths=[broken],
        root_alias="codex_sessions_root",
    )

    assert entries == []
    assert excluded == 1
    assert reasons == {"source_parse_failed": 1}


# --- PK-503 B-17 regression tests ---


def test_b17_failed_fingerprint_does_not_suppress_valid_sibling(tmp_path, monkeypatch):
    from agent_knowledge.couchdb_source import backfill_control as bc_mod

    root = tmp_path / "sessions"
    plain = root / "a.jsonl"
    sibling = root / "b.jsonl.zst"
    records = _codex_records(session_id="b17-dup-session")
    _write_plain(plain, records)
    _write_zst(sibling, records)
    real_compute = bc_mod.compute_file_sha256
    failed_once = {"done": False}

    def _flaky_compute(path):
        if Path(path).name == "a.jsonl" and not failed_once["done"]:
            failed_once["done"] = True
            raise OSError("source removed after planning")
        return real_compute(path)

    monkeypatch.setattr(bc_mod, "compute_file_sha256", _flaky_compute)
    entries, excluded, reasons = build_manifest_entries_from_paths(
        provider="codex",
        root=root,
        paths=[plain, sibling],
        root_alias="codex",
    )
    assert failed_once["done"] is True
    assert len(entries) == 1
    assert entries[0]["source_files"][0]["relative_path"] == "b.jsonl.zst"
    assert reasons == {"OSError": 1}
    assert excluded == 1


def test_b17_extract_cwd_from_bytes_joins_concatenated_zstd_frames():
    line = json.dumps(_codex_records(cwd="/multi/frame-proj")[0]) + "\n"
    half = len(line) // 2
    compressor = zstandard.ZstdCompressor()
    blob = compressor.compress(line[:half].encode("utf-8")) + compressor.compress(
        line[half:].encode("utf-8")
    )
    assert (
        extract_cwd_from_bytes("codex", blob, suffix=".jsonl.zst") == "/multi/frame-proj"
    )


def test_b17_build_target_manifest_default_alias_matches_runtime_key(tmp_path):
    from agent_knowledge.couchdb_source import migration_cli as cli_mod

    root = tmp_path / "codexroot"
    _write_plain(root / "s.jsonl", _codex_records(session_id="b17-alias-1"))
    out = tmp_path / "manifest-out.json"
    rc = cli_mod.main(
        [
            "--build-target-manifest",
            str(out),
            "--provider",
            "codex",
            "--source-root",
            f"codex={root}",
        ]
    )
    assert rc == 0
    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["root_aliases"] == ["codex"]
    assert payload["entries"][0]["source_files"][0]["root_alias"] == "codex"


def test_b17_manifest_write_fchmods_existing_file_before_writing(tmp_path, monkeypatch):
    import stat

    from agent_knowledge.couchdb_source import migration_cli as cli_mod

    root = tmp_path / "codexroot"
    _write_plain(root / "s.jsonl", _codex_records(session_id="b17-alias-2"))
    out = tmp_path / "manifest-out.json"
    out.write_text("old\n", encoding="utf-8")
    out.chmod(0o644)

    def _boom(*_args, **_kwargs):
        raise RuntimeError("write failed")

    monkeypatch.setattr(json, "dump", _boom)
    with pytest.raises(RuntimeError, match="write failed"):
        cli_mod.main(
            [
                "--build-target-manifest",
                str(out),
                "--provider",
                "codex",
                "--source-root",
                f"codex={root}",
            ]
        )
    assert stat.S_IMODE(out.stat().st_mode) == 0o600

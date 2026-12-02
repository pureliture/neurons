"""Focused unit and manifest planning tests for Antigravity path-derived identity."""

from __future__ import annotations

import hashlib
import json
import stat
from pathlib import Path

import zstandard

from agent_knowledge.couchdb_source import backfill_control as bc
from agent_knowledge.couchdb_source import migration_cli as cli
from agent_knowledge.couchdb_source.source_store import InMemoryCouchDBSourceStore


def _sha256(value: str) -> str:
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def _antigravity_records(topic: str) -> list[dict]:
    # Intentionally omit conversationId / conversation_id / session_id so parsing
    # relies solely on the `<conv_id>/.system_generated/...` path segment.
    return [
        {
            "type": "USER_INPUT",
            "content": f"<USER_REQUEST>\ninspect {topic}\n</USER_REQUEST>",
            "step_index": 1,
            "timestamp": "2026-01-01T00:00:01Z",
        },
        {
            "type": "RESPONSE",
            "source": "MODEL",
            "content": f"checked {topic}",
            "step_index": 2,
            "timestamp": "2026-01-01T00:00:02Z",
        },
    ]


def _write_jsonl(path: Path, records: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(json.dumps(record, ensure_ascii=True) for record in records) + "\n",
        encoding="utf-8",
    )
    return path


def _build_antigravity_manifest(tmp_path: Path):
    root = tmp_path / "antigravity"
    _write_jsonl(
        root / "brain" / "conv-alpha" / ".system_generated" / "logs" / "transcript.jsonl",
        _antigravity_records("alpha"),
    )
    _write_jsonl(
        root / "brain" / "conv-beta" / ".system_generated" / "logs" / "transcript.jsonl",
        _antigravity_records("beta"),
    )
    files = cli.enumerate_provider_files("antigravity", root)
    assert len(files) == 2

    entries, excluded, reasons = bc.build_manifest_entries_from_paths(
        provider="antigravity",
        root=root,
        paths=files,
        root_alias="antigravity",
        locator_builder=cli.build_source_locator,
    )
    assert excluded == 0
    assert reasons == {}
    assert len(entries) == 2

    payload = bc.build_target_manifest_payload(
        provider="antigravity",
        wave="wave_antigravity_path_test",
        root_aliases=["antigravity"],
        entries=entries,
    )
    manifest_path = tmp_path / "antigravity-manifest.json"
    manifest_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    loaded = bc.load_target_manifest(manifest_path)
    return root, manifest_path, loaded


def test_antigravity_manifest_validate_only_preserves_path_derived_session_id(tmp_path: Path):
    root, _manifest_path, loaded = _build_antigravity_manifest(tmp_path)

    report = bc.run_validate_only(
        roots={"antigravity": root},
        manifest=loaded,
        locator_builder=cli.build_source_locator,
    )

    assert report["status"] == "ok"
    assert report["selected"] == 2
    assert report["validated"] == 2
    assert report["errors"] == 0
    assert report["mutation_performed"] is False
    assert report["network_used"] is False
    assert {entry.session_id_hash for entry in loaded.entries} == {
        _sha256("antigravity:conv-alpha"),
        _sha256("antigravity:conv-beta"),
    }


def test_antigravity_manifest_classify_and_dry_run_plan_succeed(tmp_path: Path):
    root, _manifest_path, loaded = _build_antigravity_manifest(tmp_path)
    store = InMemoryCouchDBSourceStore()

    classify_report = bc.run_classify_targets(
        store=store,
        manifest=loaded,
        roots={"antigravity": root},
        locator_builder=cli.build_source_locator,
    )
    assert classify_report["status"] == "ok"
    assert classify_report["selected"] == 2
    assert classify_report["errors"] == 0
    assert classify_report["counts"]["NEW"] == 2
    assert classify_report["mutation_performed"] is False
    assert store.all_docs() == []

    dry_report = bc.run_manifest_migration(
        store=store,
        manifest=loaded,
        roots={"antigravity": root},
        dry_run=True,
        locator_builder=cli.build_source_locator,
    )
    assert dry_report["status"] == "ok"
    assert dry_report["dry_run"] is True
    assert dry_report["selected"] == 2
    assert dry_report["processed"] == 2
    assert dry_report["imported"] == 2
    assert dry_report["errors"] == 0
    assert dry_report["docs_written"] == 6
    assert dry_report["mutation_performed"] is False
    assert store.all_docs() == []


def test_antigravity_verified_planning_reads_temp_tree_not_original_path_and_sets_0700(tmp_path: Path):
    root, _manifest_path, loaded = _build_antigravity_manifest(tmp_path)
    entry = next(
        item
        for item in loaded.entries
        if item.session_id_hash == _sha256("antigravity:conv-alpha")
    )
    orig_path = (root / entry.source_files[0].relative_path).resolve()
    observed: list[dict[str, object]] = []

    def _spy_locator_builder(provider, read_path, *, verified_bytes=None, canonical_path=None):
        read_p = Path(read_path)
        observed.append(
            {
                "read_path": read_p,
                "canonical_path": Path(canonical_path) if canonical_path is not None else None,
                "tail_parts": read_p.parts[-4:],
                "dir_modes": (
                    stat.S_IMODE(read_p.parent.stat().st_mode),
                    stat.S_IMODE(read_p.parent.parent.stat().st_mode),
                    stat.S_IMODE(read_p.parent.parent.parent.stat().st_mode),
                ),
                "file_mode": stat.S_IMODE(read_p.stat().st_mode),
            }
        )
        return cli.build_source_locator(
            provider,
            read_path,
            verified_bytes=verified_bytes,
            canonical_path=canonical_path,
        )

    locator, planned, error_code = bc._plan_item_for_manifest_entry(
        entry,
        {"antigravity": root},
        locator_builder=_spy_locator_builder,
    )

    assert error_code is None
    assert planned is not None
    assert locator is not None
    assert len(observed) == 1
    snap = observed[0]
    assert Path(snap["read_path"]).resolve(strict=False) != orig_path
    assert not Path(snap["read_path"]).exists()
    assert snap["canonical_path"] == root / entry.source_files[0].relative_path
    assert snap["tail_parts"] == ("conv-alpha", ".system_generated", "logs", "verified.jsonl")
    assert snap["dir_modes"] == (0o700, 0o700, 0o700)
    assert snap["file_mode"] == 0o600
    assert locator.canonical_source_path == str(root / entry.source_files[0].relative_path)
    assert locator.source_locator_hash == bc.build_source_locator_hash(
        str(root / entry.source_files[0].relative_path)
    )


def test_verified_temp_path_guards_root_escape_and_non_antigravity(tmp_path: Path):
    tmp_root = tmp_path / "temp_root"
    tmp_root.mkdir()

    preserved = bc._verified_temp_path(
        tmp_root,
        provider="antigravity",
        canonical_path=Path("/tmp/root/brain/conv-1/.system_generated/logs/transcript.jsonl"),
        suffix=".jsonl",
    )
    assert preserved == tmp_root / "conv-1" / ".system_generated" / "logs" / "verified.jsonl"

    assert (
        bc._verified_temp_path(
            tmp_root,
            provider="antigravity",
            canonical_path=Path("/.system_generated/logs/transcript.jsonl"),
            suffix=".jsonl",
        )
        == tmp_root / "verified.jsonl"
    )
    assert (
        bc._verified_temp_path(
            tmp_root,
            provider="antigravity",
            canonical_path=Path("../.system_generated/logs/transcript.jsonl"),
            suffix=".jsonl",
        )
        == tmp_root / "verified.jsonl"
    )
    assert (
        bc._verified_temp_path(
            tmp_root,
            provider="antigravity",
            canonical_path=Path("./.system_generated/logs/transcript.jsonl"),
            suffix=".jsonl",
        )
        == tmp_root / "verified.jsonl"
    )
    assert (
        bc._verified_temp_path(
            tmp_root,
            provider="antigravity",
            canonical_path=Path("/tmp/root/brain/conv-1/transcript.jsonl"),
            suffix=".jsonl",
        )
        == tmp_root / "verified.jsonl"
    )
    assert (
        bc._verified_temp_path(
            tmp_root,
            provider="codex",
            canonical_path=Path("/tmp/root/conv-1/.system_generated/logs/rollout.jsonl.zst"),
            suffix=".jsonl.zst",
        )
        == tmp_root / "verified.jsonl.zst"
    )


def test_codex_zst_manifest_validate_only_regression(tmp_path: Path):
    root = tmp_path / "codex_sessions"
    zst_path = root / "2026" / "01" / "01" / "rollout-reg.jsonl.zst"
    zst_path.parent.mkdir(parents=True, exist_ok=True)
    records = [
        {"type": "session_meta", "payload": {"id": "sess-zst-reg", "cwd": "/Users/example/demo"}},
        {
            "type": "response_item",
            "timestamp": "2026-01-01T00:00:01Z",
            "payload": {
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "hello zst"}],
            },
        },
        {
            "type": "response_item",
            "timestamp": "2026-01-01T00:00:02Z",
            "payload": {
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "hello back"}],
            },
        },
    ]
    raw = ("\n".join(json.dumps(r) for r in records) + "\n").encode("utf-8")
    zst_path.write_bytes(zstandard.ZstdCompressor().compress(raw))

    entries, excluded, reasons = bc.build_manifest_entries_from_paths(
        provider="codex",
        root=root,
        paths=[zst_path],
        root_alias="codex",
        locator_builder=cli.build_source_locator,
    )
    assert excluded == 0
    assert reasons == {}
    payload = bc.build_target_manifest_payload(
        provider="codex",
        wave="wave_codex_zst_reg",
        root_aliases=["codex"],
        entries=entries,
    )
    manifest_path = tmp_path / "codex-manifest.json"
    manifest_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    loaded = bc.load_target_manifest(manifest_path)

    report = bc.run_validate_only(
        roots={"codex": root},
        manifest=loaded,
        locator_builder=cli.build_source_locator,
    )
    assert report["status"] == "ok"
    assert report["validated"] == 1
    assert report["errors"] == 0


def test_antigravity_cli_validate_only_round_trip(tmp_path: Path, capsys):
    root, manifest_path, _loaded = _build_antigravity_manifest(tmp_path)
    runtime_dir = tmp_path / "runtime"
    runtime_dir.mkdir(mode=0o700)

    exit_code = cli.main(
        [
            "--provider",
            "antigravity",
            "--source-root",
            f"antigravity={root}",
            "--target-manifest",
            str(manifest_path),
            "--runtime-dir",
            str(runtime_dir),
            "--validate-only",
        ]
    )
    captured = capsys.readouterr()
    payload = json.loads(captured.out)

    assert exit_code == 0
    assert payload["status"] == "ok"
    assert payload["validated"] == 2
    assert payload["errors"] == 0
    assert payload["mutation_performed"] is False
    assert payload["network_used"] is False

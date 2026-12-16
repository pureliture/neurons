"""Neo4j CSV -> PG graph migration sidecar tests (pure logic, fake sink only)."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from agent_knowledge.postgres_store.graph_migrate_from_neo4j import (
    NATURAL_KEY_FIELDS,
    RemediationResult,
    _pick,
    _resolve_natural_key,
    compute_content_hash,
    compute_node_id,
    main,
    parse_labels,
    remediate_unversioned_rows,
    run_migration,
)

VERSION = "sha256:" + "a" * 64
OTHER_VERSION = "sha256:" + "b" * 64
SENTINEL = "raw-sentinel-must-not-leak-9f3b"


def _write(tmp_path: Path, name: str, text: str) -> Path:
    p = tmp_path / name
    p.write_text(text.strip("\n") + "\n", encoding="utf-8")
    return p


class FakeSink:
    """Records batches; count_nodes_by_label reflects what was upserted."""

    def __init__(self) -> None:
        self.node_batches: list[list[dict[str, Any]]] = []
        self.edge_batches: list[list[dict[str, Any]]] = []
        self.nodes: list[dict[str, Any]] = []
        self.edges: list[dict[str, Any]] = []

    def upsert_nodes_batch(self, nodes: Any) -> None:
        batch = list(nodes)
        self.node_batches.append(batch)
        self.nodes.extend(batch)

    def upsert_edges_batch(self, edges: Any) -> None:
        batch = list(edges)
        self.edge_batches.append(batch)
        self.edges.extend(batch)

    def count_nodes_by_label(
        self, project: Any = None, version_key: Any = None, allow_unversioned: bool = False
    ) -> dict[str, int]:
        if project is None or version_key is None:
            raise ValueError("count_nodes_by_label requires a scope")
        if version_key == "" and not allow_unversioned:
            raise ValueError("unversioned scope requires allow_unversioned")
        nodes = [n for n in self.nodes if n.get("project") == project]
        nodes = [n for n in nodes if n.get("version_key") == version_key]
        return dict(Counter(n["label"] for n in nodes))


class NoCountSink(FakeSink):
    count_nodes_by_label = None  # type: ignore[assignment]


class LossyCountSink(FakeSink):
    """Accepts writes but reports one fewer PiFact (lost row)."""

    def count_nodes_by_label(
        self, project: Any = None, version_key: Any = None, allow_unversioned: bool = False
    ) -> dict[str, int]:
        counts = Counter(
            super().count_nodes_by_label(
                project=project, version_key=version_key, allow_unversioned=allow_unversioned
            )
        )
        if counts.get("PiFact"):
            counts["PiFact"] -= 1
        return dict(counts)


def _nodes_csv(tmp_path: Path) -> Path:
    return _write(
        tmp_path,
        "nodes.csv",
        ":LABELS,_id,fact_id,canonical_key,project,version_key,slot_key\n"
        f"PiFact,n1,fact-1,,neurons,{VERSION},slot.a\n"
        f"PiEntity,n2,,entity-1,neurons,{VERSION},type-x\n"
        f"PiFact,n3,fact-2,,neurons,{VERSION},slot.b\n",
    )


def _edges_csv(tmp_path: Path) -> Path:
    return _write(
        tmp_path,
        "edges.csv",
        ":START_ID,:END_ID,:TYPE,project,version_key\n"
        f"n1,n2,SUPPORTS,neurons,{VERSION}\n",
    )


# --- identity -----------------------------------------------------------------


def test_compute_node_id_matches_spec_formula():
    raw = "\x1f".join(["PiFact", "neurons", VERSION, "fact-1"])
    expected = "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()
    assert compute_node_id("PiFact", "neurons", VERSION, "fact-1") == expected
    assert _VERSION_RE.match(expected)


_VERSION_RE = __import__("re").compile(r"^sha256:[0-9a-f]{64}$")


def test_natural_key_mapping_covers_pi_labels():
    assert NATURAL_KEY_FIELDS == {
        "PiFact": "fact_id",
        "PiEntity": "canonical_key",
        "PiSupport": "support_id",
        "PiSession": "session_id_hash",
        "PiEvent": "event_id",
        "PiOperation": "operation_id",
    }


def test_node_id_deterministic_across_runs(tmp_path: Path):
    nodes = _nodes_csv(tmp_path)
    sink_a, sink_b = FakeSink(), FakeSink()
    run_migration(nodes, None, sink_a)
    run_migration(nodes, None, sink_b)
    assert [n["node_id"] for n in sink_a.nodes] == [n["node_id"] for n in sink_b.nodes]
    ids = {n["node_id"] for n in sink_a.nodes}
    assert len(ids) == 3
    assert compute_node_id("PiFact", "neurons", VERSION, "fact-1") in ids


# --- parsing ------------------------------------------------------------------


def test_parse_labels_semicolon_and_colon():
    assert parse_labels("PiFact;Extra") == ["PiFact", "Extra"]
    assert parse_labels("PiFact:Extra") == ["PiFact", "Extra"]
    assert parse_labels("") == []
    assert parse_labels(None) == []


def test_apoc_style_and_neo4j_admin_style_columns(tmp_path: Path):
    # apoc-ish: _id / plain columns / comma delimiter
    sink = FakeSink()
    report = run_migration(_nodes_csv(tmp_path), _edges_csv(tmp_path), sink)
    assert report.status == "ok"
    assert report.nodes_valid == 3
    assert report.edges_valid == 1
    assert sink.edges[0]["rel_type"] == "SUPPORTS"

    # neo4j-admin import-ish: :ID / :LABELS / :START_ID ... typed suffixes
    nodes2 = _write(
        tmp_path,
        "nodes2.csv",
        ":ID,:LABELS,fact_id:string,project:string,version_key:string\n"
        f"x1,PiFact,fact-9,neurons,{VERSION}\n",
    )
    edges2 = _write(
        tmp_path,
        "edges2.csv",
        ":START_ID,:END_ID,:TYPE\nx1,x1,NEXT\n",
    )
    sink2 = FakeSink()
    report2 = run_migration(nodes2, edges2, sink2)
    assert report2.nodes_valid == 1
    assert report2.edges_valid == 1
    assert sink2.nodes[0]["label"] == "PiFact"
    assert sink2.nodes[0]["node_id"] == compute_node_id("PiFact", "neurons", VERSION, "fact-9")


def test_semicolon_delimited_csv(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "semi.csv",
        ":LABELS;fact_id;project;version_key\n"
        f"PiFact;fact-semi;neurons;{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, None, sink)
    assert report.nodes_valid == 1
    assert sink.nodes[0]["props"]["fact_id"] == "fact-semi"


def test_multi_label_prefers_known_label_and_preserves_all(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "multi.csv",
        "labels,fact_id,project,version_key\n"
        f"UnknownThing:PiFact,fact-m,neurons,{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, None, sink)
    assert report.nodes_valid == 1
    assert sink.nodes[0]["label"] == "PiFact"
    assert sink.nodes[0]["props"]["_source_labels"] == ["UnknownThing", "PiFact"]
    assert report.input_label_counts == {"PiFact": 1}


def test_all_pi_labels_natural_keys(tmp_path: Path):
    rows = "\n".join(
        f"{label},,{field},{value},neurons,{VERSION}"
        for label, field, value in [
            ("PiFact", "fact_id", "fact-1"),
            ("PiEntity", "canonical_key", "ent-1"),
            ("PiSupport", "support_id", "sup-1"),
            ("PiSession", "session_id_hash", "sess-1"),
            ("PiEvent", "event_id", "evt-1"),
            ("PiOperation", "operation_id", "op-1"),
        ]
    )
    nodes = _write(
        tmp_path,
        "all.csv",
        "labels,_id,fact_id,canonical_key,support_id,session_id_hash,event_id,operation_id,project,version_key\n"
        + "\n".join(
            f"{label},,fact-1,ent-1,sup-1,sess-1,evt-1,op-1,neurons,{VERSION}"
            for label in ["PiFact", "PiEntity", "PiSupport", "PiSession", "PiEvent", "PiOperation"]
        ),
    )
    sink = FakeSink()
    report = run_migration(nodes, None, sink)
    assert report.nodes_valid == 6
    assert report.dead_letters == ()
    by_label = {n["label"]: n for n in sink.nodes}
    assert by_label["PiFact"]["node_id"] == compute_node_id("PiFact", "neurons", VERSION, "fact-1")
    assert by_label["PiSession"]["node_id"] == compute_node_id("PiSession", "neurons", VERSION, "sess-1")
    assert by_label["PiEvent"]["node_id"] == compute_node_id("PiEvent", "neurons", VERSION, "evt-1")
    assert len({n["node_id"] for n in sink.nodes}) == 6
    _ = rows  # fixture built above


def test_missing_project_and_invalid_version_key_dead_letter(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "bad_scope.csv",
        "labels,fact_id,project,version_key\n"
        f"PiFact,fact-1,,{VERSION}\n"
        "PiFact,fact-2,neurons,sha256:not-hex\n"
        "PiFact,fact-2b,neurons,v1\n"
        f"PiFact,fact-3,neurons,{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, None, sink)
    assert report.nodes_valid == 1
    reasons = {d.reason_code for d in report.dead_letters}
    assert reasons == {"missing_project", "invalid_version_key"}
    assert "sha256:not-hex" not in json.dumps(report.to_dict())


def test_unversioned_nodes_and_edges_loaded_with_empty_version_key(tmp_path: Path):
    # Default: '' is a migration-only staging artifact, never a silent load.
    nodes = _write(
        tmp_path,
        "unversioned.csv",
        "labels,support_id,fact_id,project,version_key\n"
        "PiSupport,sup-unver,,neurons,\n"
        f"PiFact,,fact-1,neurons,{VERSION}\n",
    )
    edges = _write(
        tmp_path,
        "unversioned_edges.csv",
        "start_id,end_id,type,project,version_key\n"
        "sup-unver,fact-1,SUPPORTS,neurons,\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink)
    assert report.status == "dead_letter"
    assert report.nodes_valid == 1
    assert report.edges_valid == 0
    assert sink.edges == []
    assert {d.reason_code for d in report.dead_letters} == {"missing_version_key"}
    assert report.unversioned_nodes == 0
    assert report.unversioned_edges == 0


def test_invalid_version_key_edge_dead_letter(tmp_path: Path):
    nodes = _nodes_csv(tmp_path)
    edges = _write(
        tmp_path,
        "bad_edge_version.csv",
        "start_id,end_id,type,project,version_key\n"
        "n1,n2,SUPPORTS,neurons,not-a-version\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink)
    assert report.edges_valid == 0
    assert sink.edges == []
    assert {d.reason_code for d in report.dead_letters} == {"invalid_version_key"}
    assert "not-a-version" not in json.dumps(report.to_dict())


# --- dead letters / redaction ---------------------------------------------------


def test_dead_letters_never_leak_raw_values(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "dead.csv",
        "labels,fact_id,project,version_key,note\n"
        f"PiFact,,neurons,{VERSION},{SENTINEL}\n"
        f"MysteryLabel,,neurons,{VERSION},{SENTINEL}\n"
        f"PiFact,fact-ok,neurons,{VERSION},fine\n",
    )
    edges = _write(
        tmp_path,
        "dead_edges.csv",
        "start_id,end_id,type,project,version_key\n"
        f"{SENTINEL},fact-ok,SUPPORTS,neurons,{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink)
    assert report.nodes_valid == 1
    assert report.edges_valid == 0
    reasons = {d.reason_code for d in report.dead_letters}
    assert "missing_natural_key" in reasons
    assert "unmapped_label" in reasons
    assert "unresolved_edge_ref" in reasons
    blob = json.dumps(report.to_dict())
    assert SENTINEL not in blob
    assert "fact-ok" not in blob
    for d in report.dead_letters:
        assert len(d.digest) == 16
        int(d.digest, 16)  # hex only


# --- edges --------------------------------------------------------------------


def test_edge_refs_converted_from_original_and_natural_keys(tmp_path: Path):
    nodes = _nodes_csv(tmp_path)
    edges = _write(
        tmp_path,
        "edges.csv",
        "start_id,end_id,type,project,version_key\n"
        f"n1,n2,SUPPORTS,neurons,{VERSION}\n"
        f"fact-1,entity-1,EVIDENCES,neurons,{VERSION}\n"
        f"n1,n3,NEXT,neurons,{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink)
    assert report.edges_valid == 3
    fact_id_expected = compute_node_id("PiFact", "neurons", VERSION, "fact-1")
    ent_expected = compute_node_id("PiEntity", "neurons", VERSION, "entity-1")
    assert sink.edges[0]["src_id"] == fact_id_expected
    assert sink.edges[1]["dst_id"] == ent_expected
    assert sink.edges[1]["rel_type"] == "EVIDENCES"
    assert {e["src_id"] for e in sink.edges} <= {n["node_id"] for n in sink.nodes}


def test_edge_without_scope_uses_node_scope(tmp_path: Path):
    nodes = _nodes_csv(tmp_path)
    edges = _write(tmp_path, "edges.csv", "start,end,type\nn1,n2,HAS_EVENT\n")
    sink = FakeSink()
    report = run_migration(nodes, edges, sink)
    assert report.edges_valid == 1
    assert sink.edges[0]["project"] == "neurons"
    assert sink.edges[0]["version_key"] == VERSION


# --- loading / reconciliation ---------------------------------------------------


def test_batch_chunking(tmp_path: Path):
    rows = "\n".join(f"PiFact,fact-{i},neurons,{VERSION}" for i in range(5))
    nodes = _write(tmp_path, "many.csv", "labels,fact_id,project,version_key\n" + rows)
    sink = FakeSink()
    report = run_migration(nodes, None, sink, batch_size=2)
    assert [len(b) for b in sink.node_batches] == [2, 2, 1]
    assert report.nodes_upserted == 5
    assert report.node_batches == 3


def test_count_reconciliation_match(tmp_path: Path):
    sink = FakeSink()
    report = run_migration(_nodes_csv(tmp_path), _edges_csv(tmp_path), sink)
    assert report.status == "ok"
    assert report.expected_label_counts == {"PiEntity": 1, "PiFact": 2}
    assert report.loaded_label_counts == report.expected_label_counts
    assert report.input_label_counts == {"PiEntity": 1, "PiFact": 2}
    assert report.mismatches == ()


def test_count_reconciliation_match_without_count_method(tmp_path: Path):
    # No scoped count available -> unverified (recorded fallback only, never ok).
    sink = NoCountSink()
    report = run_migration(_nodes_csv(tmp_path), None, sink)
    assert report.status == "unverified"
    assert report.loaded_count_source == "recorded_unverified"
    assert report.loaded_label_counts == report.expected_label_counts
    assert report.to_dict()["loaded_count_source"] == "recorded_unverified"


def test_count_reconciliation_mismatch(tmp_path: Path):
    sink = LossyCountSink()
    report = run_migration(_nodes_csv(tmp_path), None, sink)
    assert report.status == "mismatch"
    assert report.mismatches[0].label == "PiFact"
    assert report.mismatches[0].expected == 2
    assert report.mismatches[0].loaded == 1
    payload = report.to_dict()
    assert payload["mismatches"] == [{"label": "PiFact", "expected": 2, "loaded": 1}]


def test_dry_run_loads_nothing(tmp_path: Path):
    report = run_migration(_nodes_csv(tmp_path), _edges_csv(tmp_path), None)
    assert report.status == "dry_run"
    assert report.nodes_upserted == 0
    assert report.edges_upserted == 0
    assert report.expected_label_counts == {"PiEntity": 1, "PiFact": 2}
    assert report.loaded_label_counts == {}
    assert report.mismatches == ()


def test_report_to_dict_round_trips_json(tmp_path: Path):
    report = run_migration(_nodes_csv(tmp_path), None, FakeSink())
    assert json.loads(json.dumps(report.to_dict()))["status"] == "ok"


# --- CLI ------------------------------------------------------------------------


def test_cli_dry_run_prints_report_without_raw(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    nodes = _write(
        tmp_path,
        "cli_nodes.csv",
        "labels,fact_id,project,version_key,note\n"
        f"PiFact,fact-cli,neurons,{VERSION},{SENTINEL}\n",
    )
    rc = main(["--nodes", str(nodes), "--dry-run"])
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert rc == 0
    assert payload["status"] == "dry_run"
    assert payload["expected_label_counts"] == {"PiFact": 1}
    assert SENTINEL not in out
    assert "fact-cli" not in out


def test_cli_requires_dry_run_without_dsn(tmp_path: Path):
    nodes = _nodes_csv(tmp_path)
    with pytest.raises(SystemExit) as excinfo:
        main(["--nodes", str(nodes)])
    assert excinfo.value.code == 2


def test_cli_missing_input_is_redacted_error(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    missing = tmp_path / "nope.csv"
    rc = main(["--nodes", str(missing), "--dry-run"])
    out = capsys.readouterr().out
    assert rc == 2
    assert json.loads(out) == {"status": "error", "reason_code": "input_unreadable"}
    assert str(missing) not in out


def test_pick_prefers_first_nonempty_candidate():
    assert _pick({"_id": "", "id": " x "}, ("_id", "id")) == ("id", "x")
    assert _pick({"_id": "  ", "id": "y"}, ("_id", "id")) == ("id", "y")
    assert _pick({"_id": "", "id": ""}, ("_id", "id")) == ("_id", "")
    assert _pick({}, ("_id", "id")) == ("", "")


def test_scoped_reconciliation_ignores_other_scope_rows(tmp_path: Path):
    sink = FakeSink()
    sink.nodes.append(
        {
            "node_id": "other-scope-node",
            "label": "PiFact",
            "project": "other-project",
            "version_key": "sha256:" + "e" * 64,
            "content_hash": None,
            "props": {},
        }
    )
    report = run_migration(_nodes_csv(tmp_path), _edges_csv(tmp_path), sink)
    assert report.status == "ok"
    assert report.loaded_count_source == "sink_scoped"
    assert report.loaded_label_counts == report.expected_label_counts


def test_scoped_alias_collision_is_ambiguous_ref_dead_letter(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "ambig.csv",
        "labels,fact_id,canonical_key,project,version_key\n"
        f"PiFact,shared,,neurons,{VERSION}\n"
        f"PiEntity,,shared,neurons,{VERSION}\n",
    )
    edges = _write(
        tmp_path,
        "ambig_edges.csv",
        "start_id,end_id,type,project,version_key\n"
        f"shared,shared,SUPPORTS,neurons,{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink)
    assert report.nodes_valid == 2
    assert report.edges_valid == 0
    assert {d.reason_code for d in report.dead_letters} == {"ambiguous_ref"}
    assert report.status == "dead_letter"
    assert sink.edges == []


def test_global_alias_collision_is_ambiguous_ref_dead_letter(tmp_path: Path):
    other_version = "sha256:" + "b" * 64
    third_version = "sha256:" + "d" * 64
    nodes = _write(
        tmp_path,
        "gambig.csv",
        "labels,fact_id,project,version_key\n"
        f"PiFact,fact-1,neurons,{VERSION}\n"
        f"PiFact,fact-1,neurons,{other_version}\n",
    )
    edges = _write(
        tmp_path,
        "gambig_edges.csv",
        "start_id,end_id,type,project,version_key\n"
        f"fact-1,fact-1,SUPPORTS,neurons,{third_version}\n",
    )
    report = run_migration(nodes, edges, FakeSink())
    assert report.nodes_valid == 2
    assert report.edges_valid == 0
    assert {d.reason_code for d in report.dead_letters} == {"ambiguous_ref"}


def test_duplicate_nodes_and_edges_are_deduped_and_counted(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "dup_nodes.csv",
        "labels,fact_id,canonical_key,project,version_key\n"
        f"PiFact,fact-1,,neurons,{VERSION}\n"
        f"PiFact,fact-1,,neurons,{VERSION}\n"
        f"PiEntity,,entity-1,neurons,{VERSION}\n",
    )
    edges = _write(
        tmp_path,
        "dup_edges.csv",
        "start_id,end_id,type,project,version_key\n"
        f"fact-1,entity-1,SUPPORTS,neurons,{VERSION}\n"
        f"fact-1,entity-1,SUPPORTS,neurons,{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink)
    assert report.status == "ok"
    assert report.nodes_input == 3
    assert report.nodes_valid == 2
    assert report.edges_input == 2
    assert report.edges_valid == 1
    assert report.duplicate_nodes == 1
    assert report.duplicate_edges == 1
    payload = report.to_dict()
    assert payload["duplicate_nodes"] == 1
    assert payload["duplicate_edges"] == 1
    assert len(sink.nodes) == 2
    assert len(sink.edges) == 1


def test_dead_letters_make_status_not_ok_and_cli_rc_nonzero(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    nodes = _write(
        tmp_path,
        "mixed.csv",
        "labels,fact_id,project,version_key\n"
        f"PiFact,,neurons,{VERSION}\n"
        f"PiFact,fact-ok,neurons,{VERSION}\n",
    )
    report = run_migration(nodes, None, FakeSink())
    assert report.status == "dead_letter"
    assert report.dead_letters

    rc = main(["--nodes", str(nodes), "--dry-run"])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert payload["status"] == "dead_letter"


def test_empty_input_files_are_errors(tmp_path: Path):
    nodes = _write(tmp_path, "empty_nodes.csv", "labels,fact_id,project,version_key")
    with pytest.raises(ValueError):
        run_migration(nodes, None, FakeSink())

    edges = _write(tmp_path, "empty_edges.csv", "start_id,end_id,type,project,version_key")
    with pytest.raises(ValueError):
        run_migration(_nodes_csv(tmp_path), edges, FakeSink())


# --- P0-1 / P0-3 scope enforcement and unversioned modes -----------------------


def test_unversioned_staging_allows_same_scope_and_rejects_cross_scope(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "stage_nodes.csv",
        "labels,support_id,fact_id,project,version_key\n"
        "PiSupport,sup-a,,neurons,\n"
        "PiFact,,fact-a,neurons,\n"
        "PiSupport,sup-b,,neurons,\n"
        f"PiFact,,fact-b,neurons,{VERSION}\n",
    )
    same_scope = _write(
        tmp_path,
        "stage_same.csv",
        "start_id,end_id,type,project,version_key\n"
        "sup-a,fact-a,SUPPORTS,neurons,\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, same_scope, sink, allow_unversioned_staging=True)
    assert report.status == "ok"
    assert report.nodes_valid == 4
    assert report.edges_valid == 1
    assert report.dead_letters == ()
    assert sink.edges[0]["version_key"] == ""
    assert report.unversioned_nodes == 3
    assert report.unversioned_edges == 1

    cross_scope = _write(
        tmp_path,
        "stage_cross.csv",
        "start_id,end_id,type,project,version_key\n"
        "sup-b,fact-b,SUPPORTS,neurons,\n"
        f"sup-b,fact-b,MIXED,neurons,{VERSION}\n",
    )
    sink2 = FakeSink()
    report2 = run_migration(nodes, cross_scope, sink2, allow_unversioned_staging=True)
    assert report2.edges_valid == 0
    assert sink2.edges == []
    assert [d.reason_code for d in report2.dead_letters] == ["scope_mismatch", "scope_mismatch"]


def test_edge_scope_mismatch_is_enforced_end_to_end(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "scope_nodes.csv",
        "labels,fact_id,canonical_key,project,version_key\n"
        f"PiFact,fact-a,,neurons,{VERSION}\n"
        f"PiEntity,,ent-a,neurons,{VERSION}\n"
        f"PiFact,fact-b,,neurons,{OTHER_VERSION}\n"
        f"PiEntity,,ent-b,other-project,{VERSION}\n",
    )
    cross = _write(
        tmp_path,
        "cross.csv",
        "start_id,end_id,type\n"
        "fact-a,ent-b,CROSS_PROJECT\n"
        "fact-a,fact-b,CROSS_VERSION\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, cross, sink)
    assert report.edges_valid == 0
    assert sink.edges == []
    assert [d.reason_code for d in report.dead_letters] == ["scope_mismatch", "scope_mismatch"]

    explicit = _write(
        tmp_path,
        "explicit.csv",
        "start_id,end_id,type,project,version_key\n"
        f"fact-a,ent-a,WRONG_PROJECT,other-project,{VERSION}\n"
        f"fact-a,ent-a,WRONG_VERSION,neurons,{OTHER_VERSION}\n"
        f"fact-a,ent-a,OK,neurons,{VERSION}\n"
        "fact-a,ent-a,EMPTY_VERSION,neurons,\n",
    )
    sink2 = FakeSink()
    report2 = run_migration(nodes, explicit, sink2)
    assert report2.edges_valid == 1
    assert [e["rel_type"] for e in sink2.edges] == ["OK"]
    assert [d.reason_code for d in report2.dead_letters] == ["scope_mismatch"] * 3


def test_unversioned_remediation_rekeys_nodes_and_remaps_edges(tmp_path: Path):
    old_id = compute_node_id("PiSupport", "neurons", "", "sup-r")
    new_id = compute_node_id("PiSupport", "neurons", VERSION, "sup-r")
    fact_id = compute_node_id("PiFact", "neurons", VERSION, "fact-r")
    nodes = _write(
        tmp_path,
        "remediate_nodes.csv",
        "labels,support_id,fact_id,project,version_key\n"
        "PiSupport,sup-r,,neurons,\n"
        f"PiFact,,fact-r,neurons,{VERSION}\n",
    )
    edges = _write(
        tmp_path,
        "remediate_edges.csv",
        "start_id,end_id,type,project,version_key\n"
        "sup-r,fact-r,SUPPORTS,neurons,\n"
        f"{old_id},fact-r,REMAPS_OLD_ID,,\n"
        f"sup-r,fact-r,EXPLICIT_TARGET,neurons,{VERSION}\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink, unversioned_version_key=VERSION)
    assert report.status == "ok"
    assert report.dead_letters == ()
    assert report.remediated_unversioned_nodes == 1
    assert report.remediated_unversioned_edges == 2
    assert report.unversioned_nodes == 0
    assert report.unversioned_edges == 0
    payload = report.to_dict()
    assert payload["remediated_unversioned_nodes"] == 1
    assert payload["remediated_unversioned_edges"] == 2
    support = next(n for n in sink.nodes if n["label"] == "PiSupport")
    assert support["node_id"] == new_id
    assert support["version_key"] == VERSION
    assert support["content_hash"] == compute_content_hash(
        "PiSupport", "neurons", VERSION, "sup-r", support["props"]
    )
    assert len(sink.edges) == 3
    assert {e["src_id"] for e in sink.edges} == {new_id}
    assert {e["dst_id"] for e in sink.edges} == {fact_id}
    assert {e["version_key"] for e in sink.edges} == {VERSION}


def test_remediation_collision_keeps_old_node_id_alias_registered(tmp_path: Path):
    old_id = compute_node_id("PiSupport", "neurons", "", "sup-d")
    target_id = compute_node_id("PiSupport", "neurons", VERSION, "sup-d")
    nodes = _write(
        tmp_path,
        "collision_nodes.csv",
        "labels,support_id,fact_id,project,version_key\n"
        f"PiSupport,sup-d,,neurons,{VERSION}\n"
        "PiSupport,sup-d,,neurons,\n"
        f"PiFact,,fact-d,neurons,{VERSION}\n",
    )
    edges = _write(
        tmp_path,
        "collision_edges.csv",
        "start_id,end_id,type,project,version_key\n"
        f"{old_id},fact-d,SUPPORTS,neurons,\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, edges, sink, unversioned_version_key=VERSION)
    assert report.status == "ok"
    assert report.duplicate_nodes == 1
    assert report.remediated_unversioned_nodes == 0
    assert report.edges_valid == 1
    assert sink.edges[0]["src_id"] == target_id


def test_unversioned_modes_are_mutually_exclusive_and_validate_before_io(tmp_path: Path):
    missing = tmp_path / "does-not-exist.csv"
    with pytest.raises(ValueError, match="mutually exclusive"):
        run_migration(
            missing, None, FakeSink(), allow_unversioned_staging=True, unversioned_version_key=VERSION
        )
    with pytest.raises(ValueError, match="must match"):
        run_migration(missing, None, FakeSink(), unversioned_version_key=SENTINEL)


# --- standalone remediation ----------------------------------------------------


def test_remediate_unversioned_rows_rekeys_nodes_and_remaps_edges():
    old_id = compute_node_id("PiSupport", "neurons", "", "sup-s")
    target_id = compute_node_id("PiSupport", "neurons", VERSION, "sup-s")
    fact_id = compute_node_id("PiFact", "neurons", VERSION, "fact-s")
    nodes = [
        {
            "node_id": old_id,
            "label": "PiSupport",
            "project": "neurons",
            "version_key": "",
            "props": {"support_id": "sup-s", "active": "true"},
            "content_hash": "sha256:old",
        },
        {
            "node_id": fact_id,
            "label": "PiFact",
            "project": "neurons",
            "version_key": VERSION,
            "props": {"fact_id": "fact-s"},
            "content_hash": "sha256:fact",
        },
    ]
    edges = [
        {
            "src_id": old_id,
            "dst_id": fact_id,
            "rel_type": "SUPPORTS",
            "project": "neurons",
            "version_key": "",
            "props": {},
        }
    ]
    result = remediate_unversioned_rows(nodes, edges, target_version_key=VERSION)
    assert isinstance(result, RemediationResult)
    assert result.dead_letters == ()
    assert result.node_id_remap == {old_id: target_id}
    assert result.remediated_nodes == 1
    assert result.remediated_edges == 1
    assert result.nodes[0]["node_id"] == target_id
    assert result.nodes[0]["version_key"] == VERSION
    assert result.nodes[0]["content_hash"] == compute_content_hash(
        "PiSupport", "neurons", VERSION, "sup-s", {"support_id": "sup-s", "active": "true"}
    )
    assert result.nodes[1]["content_hash"] == "sha256:fact"
    assert result.edges[0]["src_id"] == target_id
    assert result.edges[0]["version_key"] == VERSION


def test_remediate_unversioned_rows_dedupes_and_dead_letters():
    old_id = compute_node_id("PiSupport", "neurons", "", "sup-dup")
    fact_id = compute_node_id("PiFact", "neurons", VERSION, "fact-dup")
    nodes = [
        {
            "node_id": old_id,
            "label": "PiSupport",
            "project": "neurons",
            "version_key": "",
            "props": {"support_id": "sup-dup"},
        },
        {
            "node_id": old_id,
            "label": "PiSupport",
            "project": "neurons",
            "version_key": "",
            "props": {"support_id": "sup-dup"},
        },
        {
            "label": "PiSupport",
            "project": "other",
            "version_key": "",
            "props": {"support_id": "sup-other"},
        },
        {
            "node_id": fact_id,
            "label": "PiFact",
            "project": "neurons",
            "version_key": VERSION,
            "props": {"fact_id": "fact-dup"},
        },
    ]
    edges = [
        {"src_id": old_id, "dst_id": fact_id, "rel_type": "SUPPORTS", "project": "neurons", "version_key": ""},
        {"src_id": old_id, "dst_id": fact_id, "rel_type": "SUPPORTS", "project": "neurons", "version_key": ""},
        {"src_id": old_id, "dst_id": fact_id, "rel_type": "CROSS", "project": "other", "version_key": VERSION},
        {"src_id": "missing", "dst_id": fact_id, "rel_type": "DANGLING", "project": "neurons", "version_key": VERSION},
        {"src_id": "missing", "dst_id": fact_id, "rel_type": "NO_VK", "project": "other", "version_key": ""},
    ]
    result = remediate_unversioned_rows(nodes, edges, version_key_by_project={"neurons": VERSION})
    assert result.remediated_nodes == 1
    assert result.duplicate_nodes == 1
    assert len(result.nodes) == 2
    assert result.remediated_edges == 1
    assert result.duplicate_edges == 1
    assert len(result.edges) == 1
    assert {d.reason_code for d in result.dead_letters} == {
        "missing_version_key",
        "scope_mismatch",
        "unresolved_edge_ref",
    }


def test_remediate_unversioned_rows_missing_natural_key():
    result = remediate_unversioned_rows(
        [{"label": "PiSupport", "project": "other", "version_key": "", "props": {}}],
        [],
        target_version_key=VERSION,
        version_key_by_project={"neurons": VERSION},
    )
    assert result.nodes == ()
    assert {d.reason_code for d in result.dead_letters} == {"missing_natural_key"}


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"target_version_key": "not-a-version"},
        {"version_key_by_project": {"neurons": SENTINEL}},
    ],
)
def test_remediate_unversioned_rows_rejects_invalid_targets(kwargs: dict[str, Any]):
    with pytest.raises(ValueError):
        remediate_unversioned_rows([], [], **kwargs)


def test_resolve_natural_key_tolerates_non_string_props():
    assert _resolve_natural_key("PiFact", {"fact_id": 123}) == "123"
    assert _resolve_natural_key("PiFact", {"fact_id": True}) == "True"
    assert _resolve_natural_key("PiFact", {"fact_id": None}) == ""
    assert _resolve_natural_key("PiFact", {"fact_id": ["a"]})


# --- CLI flags / redaction -----------------------------------------------------


def test_cli_unversioned_flags_and_redaction(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    nodes = _write(
        tmp_path,
        "cli_unversioned.csv",
        "labels,support_id,project,version_key,note\n"
        f"PiSupport,sup-cli,neurons,,{SENTINEL}\n",
    )
    rc = main(["--nodes", str(nodes), "--dry-run", "--allow-unversioned-staging"])
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert rc == 0
    assert payload["unversioned_nodes"] == 1
    assert SENTINEL not in out
    assert "sup-cli" not in out

    rc = main(
        ["--nodes", str(nodes), "--dry-run", "--unversioned-version-key", VERSION]
    )
    out = capsys.readouterr().out
    payload = json.loads(out)
    assert rc == 0
    assert payload["remediated_unversioned_nodes"] == 1
    assert SENTINEL not in out
    assert "sup-cli" not in out


def test_cli_rejects_conflicting_unversioned_flags_redacted(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    nodes = _nodes_csv(tmp_path)
    rc = main(
        [
            "--nodes", str(nodes), "--dry-run",
            "--allow-unversioned-staging", "--unversioned-version-key", SENTINEL,
        ]
    )
    out = capsys.readouterr().out
    assert rc == 2
    assert json.loads(out) == {"status": "error", "reason_code": "invalid_arguments"}
    assert SENTINEL not in out

    rc = main(["--nodes", str(nodes), "--dry-run", "--unversioned-version-key", SENTINEL])
    out = capsys.readouterr().out
    assert rc == 2
    assert json.loads(out) == {"status": "error", "reason_code": "invalid_arguments"}
    assert SENTINEL not in out


# --- P0-4 semantic equivalence --------------------------------------------------


def test_semantic_props_are_typed_and_content_hash_follows(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "semantic.csv",
        "labels,event_id,operation_id,project,version_key,ordinal,observed_at,status,"
        "active,disputed,conflict,superseded,generation,source_ordinal,lease_epoch,order_index\n"
        f"PiEvent,evt-sem,op-sem,neurons,{VERSION},3,2026-01-01T00:00:00Z,PROMOTED,"
        "TRUE,false,False,true,2,1,4,9\n"
        f"PiFact,fact-neg,,neurons,{VERSION},-7,,STAGED,,,,,0,,,\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, None, sink)
    assert report.status == "ok"
    assert report.dead_letters == ()
    event = next(n for n in sink.nodes if n["label"] == "PiEvent")
    props = event["props"]
    assert props["ordinal"] == 3 and isinstance(props["ordinal"], int)
    assert props["observed_at"] == "2026-01-01T00:00:00Z"
    assert props["status"] == "PROMOTED"
    assert props["operation_id"] == "op-sem"
    assert props["active"] is True
    assert props["disputed"] is False
    assert props["conflict"] is False
    assert props["superseded"] is True
    assert props["generation"] == 2
    assert props["source_ordinal"] == 1
    assert props["lease_epoch"] == 4
    assert props["order_index"] == 9
    assert event["content_hash"] == compute_content_hash(
        "PiEvent", "neurons", VERSION, "evt-sem", props
    )
    fact = next(n for n in sink.nodes if n["label"] == "PiFact")
    assert fact["props"]["ordinal"] == -7
    assert fact["props"]["status"] == "STAGED"


def test_pi_event_timeline_aliases_are_normalized(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "aliases.csv",
        "labels,event_id,project,version_key,ordinal,observed_at,order_index,occurred_at,status\n"
        f"PiEvent,evt-alias,neurons,{VERSION},,,9,2026-02-02T00:00:00Z,HISTORY\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, None, sink)
    assert report.nodes_valid == 1
    props = sink.nodes[0]["props"]
    assert props["ordinal"] == 9
    assert props["observed_at"] == "2026-02-02T00:00:00Z"
    assert props["order_index"] == 9
    assert props["occurred_at"] == "2026-02-02T00:00:00Z"
    assert props["status"] == "HISTORY"


def test_invalid_semantic_props_are_dead_lettered_without_raw_values(tmp_path: Path):
    nodes = _write(
        tmp_path,
        "bad_semantic.csv",
        "labels,event_id,fact_id,project,version_key,active,ordinal\n"
        f"PiEvent,evt-bad,,neurons,{VERSION},{SENTINEL},\n"
        f"PiFact,,fact-bad,neurons,{VERSION},,{SENTINEL}\n"
        f"PiFact,,fact-ok,neurons,{VERSION},true,7\n",
    )
    sink = FakeSink()
    report = run_migration(nodes, None, sink)
    assert report.status == "dead_letter"
    assert report.nodes_valid == 1
    assert [d.reason_code for d in report.dead_letters] == [
        "invalid_semantic_prop", "invalid_semantic_prop"
    ]
    blob = json.dumps(report.to_dict())
    assert SENTINEL not in blob
    assert "evt-bad" not in blob
    assert "fact-bad" not in blob
    assert sink.nodes[0]["props"]["ordinal"] == 7


# --- edge-case regressions -----------------------------------------------------


def test_remediate_target_key_rejects_unversioned_edge_between_other_scope_nodes():
    src_id = compute_node_id("PiSupport", "neurons", OTHER_VERSION, "sup-other")
    dst_id = compute_node_id("PiFact", "neurons", OTHER_VERSION, "fact-other")
    nodes = [
        {
            "node_id": src_id,
            "label": "PiSupport",
            "project": "neurons",
            "version_key": OTHER_VERSION,
            "props": {"support_id": "sup-other"},
        },
        {
            "node_id": dst_id,
            "label": "PiFact",
            "project": "neurons",
            "version_key": OTHER_VERSION,
            "props": {"fact_id": "fact-other"},
        },
    ]
    edges = [
        {
            "src_id": src_id,
            "dst_id": dst_id,
            "rel_type": "SUPPORTS",
            "project": "neurons",
            "version_key": "",
        }
    ]
    result = remediate_unversioned_rows(nodes, edges, target_version_key=VERSION)
    assert result.edges == ()
    assert result.remediated_edges == 0
    assert [d.reason_code for d in result.dead_letters] == ["scope_mismatch"]


def test_remediate_counts_edge_with_target_version_and_remapped_endpoint():
    old_id = compute_node_id("PiSupport", "neurons", "", "sup-count")
    new_id = compute_node_id("PiSupport", "neurons", VERSION, "sup-count")
    fact_id = compute_node_id("PiFact", "neurons", VERSION, "fact-count")
    nodes = [
        {
            "node_id": old_id,
            "label": "PiSupport",
            "project": "neurons",
            "version_key": "",
            "props": {"support_id": "sup-count"},
        },
        {
            "node_id": fact_id,
            "label": "PiFact",
            "project": "neurons",
            "version_key": VERSION,
            "props": {"fact_id": "fact-count"},
        },
    ]
    edges = [
        {
            "src_id": old_id,
            "dst_id": fact_id,
            "rel_type": "SUPPORTS",
            "project": "neurons",
            "version_key": VERSION,
        }
    ]
    result = remediate_unversioned_rows(nodes, edges, target_version_key=VERSION)
    assert result.dead_letters == ()
    assert result.node_id_remap == {old_id: new_id}
    assert result.edges[0]["src_id"] == new_id
    assert result.edges[0]["version_key"] == VERSION
    assert result.remediated_edges == 1


def test_edge_csv_without_version_key_column_reports_unresolved_ref(tmp_path: Path):
    edges = _write(
        tmp_path,
        "no_vk_column.csv",
        "start,end,type\nunknown-node,fact-1,UNKNOWN\n",
    )
    sink = FakeSink()
    report = run_migration(_nodes_csv(tmp_path), edges, sink)
    assert report.edges_valid == 0
    assert sink.edges == []
    assert [d.reason_code for d in report.dead_letters] == ["unresolved_edge_ref"]

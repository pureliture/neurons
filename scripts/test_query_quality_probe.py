#!/usr/bin/env python3
"""Pure unit tests for scripts/query_quality_probe.py (no DB/network)."""
import importlib.util
import json
import os
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]


def load_probe():
    path = ROOT / "scripts" / "query_quality_probe.py"
    spec = importlib.util.spec_from_file_location("query_quality_probe", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


probe = load_probe()


def cards(*memory_ids):
    return [{"memory_id": value} for value in memory_ids]


def probe_row(api, returned, duplicates, missing=0):
    return {
        "api": api, "status": "ok", "returned": returned,
        "duplicates": duplicates, "missing_id_entries": missing,
        "latency_ms": 1.0, "error": "",
    }


class DuplicateCountingTest(unittest.TestCase):
    def test_five_distinct_memory_ids_have_zero_duplicates(self):
        dup, missing = probe.duplicate_stats(probe.card_ids(cards("a", "b", "c", "d", "e")))
        self.assertEqual((dup, missing), (0, 0))

    def test_repeated_memory_ids_count_valid_minus_unique(self):
        dup, missing = probe.duplicate_stats(probe.card_ids(cards("A", "A", "B", "B", "B")))
        self.assertEqual((dup, missing), (3, 0))

    def test_card_id_field_is_memory_id(self):
        self.assertEqual(probe.CARD_ID_FIELD, "memory_id")
        # A card carrying only the legacy field has no usable identifier.
        dup, missing = probe.duplicate_stats(probe.card_ids([{"card_id": "x"}]))
        self.assertEqual((dup, missing), (0, 1))

    def test_missing_none_and_empty_ids_are_missing_not_duplicates(self):
        dup, missing = probe.duplicate_stats(
            probe.card_ids(cards("A", None, ""))
        )
        self.assertEqual((dup, missing), (0, 2))
        dup, missing = probe.duplicate_stats(probe.card_ids([{"summary": "no id"}]))
        self.assertEqual((dup, missing), (0, 1))

    def test_missing_ids_block_healthy_verdict(self):
        by_api = probe.summarize_probes([probe_row("list_context_cards", 3, 0, missing=2)])
        summary = by_api["list_context_cards"]
        self.assertEqual(summary["missing_id_entries"], 2)
        self.assertEqual(summary["duplicate_entries"], 0)
        self.assertFalse(summary["duplicates_ok"])
        self.assertEqual(summary["duplicate_status"], "missing_ids")

    def test_duplicates_block_healthy_verdict(self):
        by_api = probe.summarize_probes([probe_row("list_context_cards", 3, 2)])
        summary = by_api["list_context_cards"]
        self.assertEqual(summary["duplicate_entries"], 2)
        self.assertEqual(summary["missing_id_entries"], 0)
        self.assertFalse(summary["duplicates_ok"])
        self.assertEqual(summary["duplicate_status"], "duplicates_found")

    def test_empty_result_has_zero_duplicates(self):
        self.assertEqual(probe.duplicate_stats(probe.card_ids([])), (0, 0))

    def test_same_card_in_different_calls_is_not_a_duplicate(self):
        rows = []
        for _ in range(2):
            dup, missing = probe.duplicate_stats(probe.card_ids(cards("A", "B")))
            rows.append(probe_row("list_context_cards", 2, dup, missing))
        summary = probe.summarize_probes(rows)["list_context_cards"]
        self.assertEqual(summary["duplicate_entries"], 0)
        self.assertTrue(summary["duplicates_ok"])

    def test_39_calls_119_unique_cards_legacy_80_corrected_0(self):
        # 39 non-empty calls, 119 entries total; ids unique within each call
        # (reappearing across calls is not duplication).
        sizes = [4, 4] + [3] * 37
        self.assertEqual((len(sizes), sum(sizes)), (39, 119))
        calls = [
            cards(*[f"card-{j}" for j in range(n)])
            for n in sizes
        ]
        # Legacy bug: reading card_id leaves "" for every entry, so each
        # call contributes returned - 1 phantom duplicates (119 - 39 = 80).
        legacy_dup = sum(
            len(call) - len({str(c.get("card_id", "")) for c in call})
            for call in calls
        )
        self.assertEqual(legacy_dup, 80)
        rows = []
        for call in calls:
            dup, missing = probe.duplicate_stats(probe.card_ids(call))
            rows.append(probe_row("list_context_cards", len(call), dup, missing))
        summary = probe.summarize_probes(rows)["list_context_cards"]
        self.assertEqual(summary["calls"], 39)
        self.assertEqual(summary["returned_total"], 119)
        self.assertEqual(summary["duplicate_entries"], 0)
        self.assertEqual(summary["missing_id_entries"], 0)
        self.assertTrue(summary["duplicates_ok"])


class EpisodeLookupIdsTest(unittest.TestCase):
    def test_fact_episode_uses_fact_id(self):
        ep = {"episode_id": "pi_fact:abc",
              "payload": {"fact_id": "fact-1", "event_id": "pi_event:xyz"}}
        self.assertEqual(probe.episode_lookup_ids([ep]), ["fact-1"])

    def test_timeline_episode_uses_pi_event_prefixed_event_id(self):
        ep = {"episode_id": "pi_timeline:abc", "payload": {"event_id": "evt-1"}}
        self.assertEqual(probe.episode_lookup_ids([ep]), ["pi_event:evt-1"])

    def test_episode_without_lookup_key_is_skipped(self):
        episodes = [{"payload": {}}, {"payload": {"fact_id": None, "event_id": ""}}]
        self.assertEqual(probe.episode_lookup_ids(episodes), [])


class ProjectSelectionTest(unittest.TestCase):
    def test_mapping_and_tuple_rows_select_same_projects(self):
        inventory = ["alpha", "beta", "gamma"]
        from_mapping = probe.select_projects(
            inventory,
            [{"project": "alpha"}, {"project": "beta"}],
            [{"project": "beta"}, {"project": "gamma"}],
        )
        from_tuple = probe.select_projects(
            inventory,
            [("alpha",), ("beta",)],
            [("beta",), ("gamma",)],
        )
        self.assertEqual(from_mapping, ["beta"])
        self.assertEqual(from_tuple, from_mapping)

    def test_row_project_uses_mapping_key_not_values_order(self):
        self.assertEqual(probe.row_project({"other": 1, "project": "p1"}), "p1")
        self.assertEqual(probe.row_project(("p1", "extra")), "p1")


class ConfigTest(unittest.TestCase):
    def test_defaults_are_container_paths(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            cfg = probe.probe_config()
        self.assertEqual(cfg["lib"], "/app/lib")
        self.assertEqual(cfg["payload"], "/probe/payload.json")
        self.assertEqual(cfg["inventory"], "/probe/inventory.json")
        self.assertEqual(cfg["result"], "/probe/result.json")
        self.assertEqual(cfg["deps"], "")

    def test_env_vars_override_paths(self):
        env = {
            "QUALITY_LIB": "/tmp/lib",
            "QUALITY_DEPS": "/tmp/deps",
            "QUALITY_PAYLOAD": "/tmp/payload.json",
            "QUALITY_INVENTORY": "/tmp/inventory.json",
            "QUALITY_RESULT": "/tmp/result.json",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            cfg = probe.probe_config()
        self.assertEqual(cfg["lib"], "/tmp/lib")
        self.assertEqual(cfg["deps"], "/tmp/deps")
        self.assertEqual(cfg["payload"], "/tmp/payload.json")
        self.assertEqual(cfg["inventory"], "/tmp/inventory.json")
        self.assertEqual(cfg["result"], "/tmp/result.json")


class FakeCursor:
    def __init__(self, statements, fail=False):
        self.statements = statements
        self.fail = fail

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql):
        self.statements.append(sql)
        if self.fail:
            raise RuntimeError("cannot set read only")


class FakeConn:
    def __init__(self, statements, fail=False):
        self.statements = statements
        self.fail = fail

    def cursor(self):
        return FakeCursor(self.statements, fail=self.fail)


class FakePg:
    def __init__(self, fail=False):
        self.statements = []
        self.fail = fail

    @contextmanager
    def _scope(self, *, conn=None, write=False):
        yield FakeConn(self.statements, fail=self.fail)


class ReadOnlyScopeTest(unittest.TestCase):
    EXPECTED = ["BEGIN READ ONLY", "SET LOCAL statement_timeout = '5s'"]

    def test_setup_failure_is_recorded_and_reraised_outside_handlers(self):
        fatal = []
        pg = FakePg(fail=True)
        probe.install_readonly_scope(pg, fatal)
        with self.assertRaises(RuntimeError):
            with pg._scope():
                pass
        self.assertEqual(len(fatal), 1)
        # Even if an API handler swallowed the exception, the recorded
        # failure aborts the probe.
        with self.assertRaises(RuntimeError):
            probe.raise_setup_failure(fatal)

    def test_no_recorded_failure_does_not_abort(self):
        probe.raise_setup_failure([])

    def test_readonly_scope_applies_begin_and_timeout(self):
        pg = FakePg()
        with probe.readonly_scope(pg):
            pass
        self.assertEqual(pg.statements, self.EXPECTED)

    def test_installed_scope_applies_to_every_internal_scope(self):
        pg = FakePg()
        probe.install_readonly_scope(pg)
        with pg._scope():
            pass
        with pg._scope():
            pass
        self.assertEqual(pg.statements, self.EXPECTED * 2)

    def test_readonly_setup_failure_raises(self):
        pg = FakePg(fail=True)
        with self.assertRaises(RuntimeError):
            with probe.readonly_scope(pg):
                pass
        pg = FakePg(fail=True)
        probe.install_readonly_scope(pg)
        with self.assertRaises(RuntimeError):
            with pg._scope():
                pass


class WriteResultTest(unittest.TestCase):
    def test_existing_permissive_file_is_tightened_before_write(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "result.json"
            dest.write_text("old")
            os.chmod(dest, 0o644)
            probe.write_result(dest, {"ok": True})
            self.assertEqual(dest.stat().st_mode & 0o777, 0o600)
            self.assertEqual(json.loads(dest.read_text()), {"ok": True})


if __name__ == "__main__":
    unittest.main()

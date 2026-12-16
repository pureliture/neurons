"""Lane-1 regression checks for correction recovery control flow."""
from __future__ import annotations

from types import SimpleNamespace

from agent_knowledge.llm_brain_core.pi_compact import correction_cli
from agent_knowledge.llm_brain_core.pi_compact.correction import resume_corrections
from agent_knowledge.llm_brain_core.pi_compact.models import stable_pi_version_key

_VERSION = stable_pi_version_key(correction_cli.DEFAULT_EXTRACTOR_VERSION, correction_cli.DEFAULT_PROMPT_VERSION)
_CORRECTION = "pi-correction:" + "b" * 64
_ACTION = "sha256:" + "c" * 64
_SUPPORT = "sha256:" + "d" * 64
_WINDOW = "sha256:" + "e" * 64


def test_completed_dispute_retry_reuses_correction_without_reopening(monkeypatch):
    class Pg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(project=project, active_version_key=_VERSION,
                                   write_version_key=_VERSION, generation=1, registry_epoch=1)

        def ensure_fenced_pi_dispute(self, project, fact_id, support_ids, reason_code, **kwargs):
            return {"correction_id": _CORRECTION, "fact_id": fact_id, "reason_code": reason_code,
                    "support_ids": tuple(support_ids), "state": "completed", "action_id": _ACTION}

        def begin_fenced_pi_dispute_action(self, *args, **kwargs):
            raise AssertionError("completed dispute must not reopen")

    class Store:
        def deactivate_supports(self, *args, **kwargs):
            raise AssertionError("completed dispute must not deactivate again")

    seen = {}

    def pipeline(**kwargs):
        seen.update(kwargs)
        return {"status": "ok", "verified_supports": 1}

    monkeypatch.setattr(correction_cli, "run_pi_window_pipeline", pipeline)
    report = correction_cli.run_graph_fact_correction(
        project="project", fact_id="fact", support_ids=(_SUPPORT,),
        source_snapshot={"synthetic": True}, window_id=_WINDOW,
        pg=Pg(), store=Store(), client=object(),
    )

    assert report["status"] == "ok"
    assert report["dispute_recorded"] is True and report["mutation_performed"] is True
    assert seen["correction_id"] == _CORRECTION
    assert seen["operation_kind"] == "correction"


def test_resume_recovers_pending_dispute_during_drain_without_write_replay():
    calls = []

    class Pg:
        def read_pi_version_recovery_snapshot(self, project):
            return SimpleNamespace(project=project, active_version_key=_VERSION,
                                   write_version_key=_VERSION, generation=1,
                                   registry_epoch=2, transition_state="draining")

        def pending_pi_dispute_actions(self, project, version_key, generation):
            assert (version_key, generation) == (_VERSION, 1)
            return ((_CORRECTION, "fact", (_SUPPORT,), ""),)

        def begin_fenced_pi_dispute_action(self, project, correction_id, *, version_key, generation, action_id):
            calls.append(("begin", correction_id, action_id))
            return action_id

        def finish_fenced_pi_dispute_action(self, project, correction_id, *, version_key, generation, action_id):
            calls.append(("finish", correction_id, action_id))

    class Store:
        def deactivate_supports(self, project, support_ids, correction_id, **kwargs):
            calls.append(("deactivate", correction_id, tuple(support_ids)))

        def resume_unpromoted(self, **kwargs):
            raise AssertionError("draining recovery must not reopen write-lane replay")

    recovered = resume_corrections(
        pg=Pg(), store=Store(), project="project", session_id_hash="sha256:" + "1" * 64, lease={},
    )

    assert recovered == 1
    assert calls[0][0] == "begin" and calls[0][2].startswith("sha256:")
    assert calls[1] == ("deactivate", _CORRECTION, (_SUPPORT,))
    assert calls[2] == ("finish", _CORRECTION, calls[0][2])


def test_correct_fact_completed_dispute_does_not_reopen_or_deactivate():
    class Pg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(project=project, active_version_key=_VERSION,
                                   write_version_key=_VERSION, generation=1, registry_epoch=1)

        def ensure_fenced_pi_dispute(self, project, fact_id, support_ids, reason_code, **kwargs):
            return {"correction_id": _CORRECTION, "fact_id": fact_id, "reason_code": reason_code,
                    "support_ids": tuple(support_ids), "state": "completed", "action_id": _ACTION}

        def begin_fenced_pi_dispute_action(self, *args, **kwargs):
            raise AssertionError("completed dispute must not reopen")

    class Store:
        def deactivate_supports(self, *args, **kwargs):
            raise AssertionError("completed dispute must not deactivate again")

    from agent_knowledge.llm_brain_core.pi_compact.correction import correct_fact
    receipt = correct_fact(
        pg=Pg(), store=Store(), project="project", fact_id="fact",
        support_ids=(_SUPPORT,), correction_id="caller-correction",
    )

    assert receipt.dispute_id == _CORRECTION
    assert receipt.correction_id == "caller-correction"
    assert receipt.support_ids == (_SUPPORT,)


def test_resume_corrections_skips_dispute_completed_during_admission():
    calls = []

    class Pg:
        def __init__(self):
            self.pending_calls = 0

        def read_pi_version_recovery_snapshot(self, project):
            return SimpleNamespace(project=project, active_version_key=_VERSION,
                                   write_version_key=_VERSION, generation=1,
                                   registry_epoch=2, transition_state="draining")

        def pending_pi_dispute_actions(self, project, version_key, generation):
            self.pending_calls += 1
            if self.pending_calls == 1:
                return ((_CORRECTION, "fact", (_SUPPORT,), ""),)
            return ()

        def begin_fenced_pi_dispute_action(self, project, correction_id, *, version_key, generation, action_id):
            calls.append(("begin", correction_id))
            raise RuntimeError("PI dispute action is unavailable or unowned")

        def finish_fenced_pi_dispute_action(self, *args, **kwargs):
            raise AssertionError("completed dispute must not finish again")

    class Store:
        def deactivate_supports(self, *args, **kwargs):
            raise AssertionError("completed dispute must not deactivate again")

        def resume_unpromoted(self, **kwargs):
            raise AssertionError("draining recovery must not reopen write-lane replay")

    recovered = resume_corrections(
        pg=Pg(), store=Store(), project="project", session_id_hash="sha256:" + "1" * 64, lease={},
    )

    assert recovered == 0
    assert calls == [("begin", _CORRECTION)]


def test_pipeline_filtered_window_restored_by_ungrouped_reslice(monkeypatch):
    # The grouped re-slice displaced the correction target window; the
    # pipeline must re-slice without unit grouping and restore the original
    # window range instead of failing after the dispute was recorded.
    attestation = SimpleNamespace(
        provider="synthetic", session_id_hash="sha256:" + "a" * 64,
        source_locator_hash="sha256:" + "a" * 64, source_revision="rev",
        redaction_version="v1",
    )
    target = SimpleNamespace(window_id=_WINDOW)
    grouped_other = SimpleNamespace(window_id="sha256:" + "f" * 64)
    slice_calls: list[object] = []

    def fake_slice(**kwargs):
        slice_calls.append(kwargs.get("group_adjacent_units"))
        windows = (target,) if kwargs.get("group_adjacent_units") is False else (grouped_other,)
        return SimpleNamespace(windows=windows, gaps=())

    monkeypatch.setattr(correction_cli, "load_source_snapshot", lambda payload: (attestation, ()))
    monkeypatch.setattr(correction_cli, "_canonical_attestation", lambda value: value)
    monkeypatch.setattr(correction_cli.slicer, "slice_source_stream", fake_slice)
    monkeypatch.setattr(correction_cli, "canonical_window", lambda window, **kwargs: window)

    class Pg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(generation=1, write_version_key=_VERSION)

        def acquire_fenced_pi_lease(self, *args, **kwargs):
            return {"lease_epoch": 1, "committed_cursor": {}}

        def load_fenced_unpromoted_pi_operations(self, lease):
            return ()

        def load_fenced_committed_pi_receipt(self, lease, window_id, operation_id):
            return SimpleNamespace(
                lease_epoch=1, window=target, result=SimpleNamespace(), promoted=True,
            )

    class Store:
        def reconcile_session_action(self, *args, **kwargs):
            return True

        def fenced_operation_status(self, *args, **kwargs):
            return "PROMOTED"

        def receipt_payload_hash(self, *args, **kwargs):
            return "sha256:" + "0" * 64

    report = correction_cli.run_pi_window_pipeline(
        pg=Pg(), store=Store(), client=None, snapshot={}, project="project",
        operation_kind="correction", cursor_policy="hold",
        window_id_filter=_WINDOW, verify_supports=False,
    )

    assert slice_calls == [None, False]
    assert report["status"] == "ok"
    assert report["counts"]["windows_resumed"] == 1
    assert report["counts"]["windows_sliced"] == 1
def test_pipeline_filtered_window_absent_from_reslice_fails_not_ok(monkeypatch):
    # A correction target window published under an older budget re-slices to a
    # different window id; the pipeline must fail instead of reporting ok with
    # zero windows extracted/reused/resumed.
    attestation = SimpleNamespace(
        provider="synthetic", session_id_hash="sha256:" + "a" * 64,
        source_locator_hash="sha256:" + "a" * 64, source_revision="rev",
        redaction_version="v1",
    )
    monkeypatch.setattr(correction_cli, "load_source_snapshot", lambda payload: (attestation, ()))
    monkeypatch.setattr(correction_cli, "_canonical_attestation", lambda value: value)
    monkeypatch.setattr(
        correction_cli.slicer, "slice_source_stream",
        lambda **kwargs: SimpleNamespace(
            windows=(SimpleNamespace(window_id="sha256:" + "f" * 64),), gaps=(),
        ),
    )
    monkeypatch.setattr(correction_cli, "canonical_window", lambda window, **kwargs: window)

    class Pg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(generation=1, write_version_key=_VERSION)

        def acquire_fenced_pi_lease(self, *args, **kwargs):
            return {"lease_epoch": 1, "committed_cursor": {}}

        def load_fenced_unpromoted_pi_operations(self, lease):
            return ()

    class Store:
        def reconcile_session_action(self, *args, **kwargs):
            return True

    report = correction_cli.run_pi_window_pipeline(
        pg=Pg(), store=Store(), client=None, snapshot={}, project="project",
        operation_kind="correction", cursor_policy="hold",
        window_id_filter=_WINDOW, verify_supports=True,
    )

    assert report["status"] == "failed"
    assert report["counts"]["windows_sliced"] == 1
    assert report["counts"]["windows_extracted"] == 0
    assert report["counts"]["windows_promoted"] == 0


def test_pipeline_invalidates_rejected_empty_durable_and_reextracts(monkeypatch):
    # A durable empty extraction for a window whose spans contain candidate
    # tokens is rejected by _needs_fact_retry. The pipeline must invalidate
    # the stale row and re-extract instead of failing permanently on the
    # same saved output.
    from dataclasses import dataclass, field as dc_field

    @dataclass
    class _FakeWindow:
        window_id: str = _WINDOW
        observed_source_revision: str = "rev-0"
        target_records: tuple = dc_field(default_factory=lambda: (
            SimpleNamespace(source_ordinal=4, redacted_text="has PI_EVIDENCE_4 token"),
        ))
        target_spans: tuple = ()

    window = _FakeWindow()
    attestation = SimpleNamespace(
        provider="synthetic", session_id_hash="sha256:" + "a" * 64,
        source_locator_hash="sha256:" + "a" * 64, source_revision="rev",
        redaction_version="v1",
    )
    calls = {"extract": 0, "invalidate": 0, "save": 0}
    monkeypatch.setattr(correction_cli, "load_source_snapshot", lambda payload: (attestation, ()))
    monkeypatch.setattr(correction_cli, "_canonical_attestation", lambda value: value)
    monkeypatch.setattr(
        correction_cli.slicer, "slice_source_stream",
        lambda **kwargs: SimpleNamespace(windows=(window,), gaps=()),
    )
    monkeypatch.setattr(correction_cli, "canonical_window", lambda w, **kwargs: w)

    def fake_extract(w, **kwargs):
        calls["extract"] += 1
        return SimpleNamespace(facts=(object(),))

    monkeypatch.setattr(correction_cli, "extract_window", fake_extract)

    class Pg:
        def read_pi_version_snapshot(self, project):
            return SimpleNamespace(generation=1, write_version_key=_VERSION)

        def acquire_fenced_pi_lease(self, *args, **kwargs):
            return {"lease_epoch": 1, "committed_cursor": {}}

        def load_fenced_unpromoted_pi_operations(self, lease):
            return ()

        def load_fenced_committed_pi_receipt(self, lease, window_id, operation_id):
            return None

        def load_fenced_pi_extraction(self, lease, w, operation_id, cursor):
            return (SimpleNamespace(facts=()), "rev-1")

        def invalidate_fenced_pi_extraction(self, lease, window_id, operation_id):
            calls["invalidate"] += 1
            return True

        def renew_fenced_pi_lease(self, lease, ttl):
            return None

        def save_fenced_pi_extraction(self, lease, w, result, cursor):
            calls["save"] += 1

        def commit_fenced_pi_window(self, *args, **kwargs):
            return None

        def begin_fenced_pi_graph_action(self, *args, **kwargs):
            return SimpleNamespace()

        def finish_fenced_pi_graph_action(self, *args, **kwargs):
            return None

    class Store:
        def reconcile_session_action(self, *args, **kwargs):
            return True

        def validate_output(self, *args, **kwargs):
            return None

        def stage_operation(self, *args, **kwargs):
            return True

        def promote_operation(self, *args, **kwargs):
            return None

    report = correction_cli.run_pi_window_pipeline(
        pg=Pg(), store=Store(), client=None, snapshot={}, project="project",
        operation_kind="correction", cursor_policy="hold",
        verify_supports=False,
    )

    assert report["status"] == "ok", report
    assert calls == {"extract": 1, "invalidate": 1, "save": 1}

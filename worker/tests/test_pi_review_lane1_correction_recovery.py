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

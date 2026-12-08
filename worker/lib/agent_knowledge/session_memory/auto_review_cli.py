"""CLI boundary for the fail-closed steward auto-review loop."""

from __future__ import annotations

import argparse
import importlib
import json
import os
from typing import Any, Sequence

from .auto_review_loop import (
    DEFAULT_ALLOWED_CARD_TYPES,
    DEFAULT_CONFIDENCE_THRESHOLD,
    DEFAULT_MAX_COMMITS,
    AutoReviewPolicy,
    run_steward_auto_review,
)
from .brain_steward import BrainStewardService
from .candidate_intake_cli import _build_store_from_env

KILL_SWITCH_ENV = "STEWARD_AUTO_REVIEW_KILL_SWITCH"
VERIFIER_PLUGIN_ENV = "STEWARD_AUTO_REVIEW_VERIFIER_PLUGIN"


def _csv_tuple(values: Sequence[str] | None, *, default: tuple[str, ...]) -> tuple[str, ...]:
    items: list[str] = []
    for value in values or ():
        for item in str(value or "").split(","):
            normalized = item.strip()
            if normalized and normalized not in items:
                items.append(normalized)
    return tuple(items) if items else default


def load_verifier_plugin(spec: str):
    """Load an explicit ``module:attribute`` verifier hook without shell execution."""

    if not spec.strip():
        return None
    if ":" not in spec:
        raise ValueError("verifier plugin must use module:attribute")
    module_name, attribute = spec.split(":", 1)
    if not module_name.strip() or not attribute.strip():
        raise ValueError("verifier plugin must use module:attribute")
    try:
        module = importlib.import_module(module_name)
        verifier = getattr(module, attribute)
    except (ImportError, AttributeError) as exc:
        raise ValueError("verifier plugin unavailable") from exc
    if not callable(verifier):
        raise ValueError("verifier plugin is not callable")
    return verifier


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="neuron-knowledge steward-auto-review",
        description="Fail-closed two-gate steward auto-review runner; shadow by default.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="evaluate only; never commit (default)")
    mode.add_argument("--apply", action="store_true", help="allow bounded commits after both gates pass")
    parser.add_argument("--project", required=True, help="single project scope")
    parser.add_argument("--brain-id", default="", help="defaults to /project/<project>")
    parser.add_argument("--scope", default="project", help="review bundle scope")
    parser.add_argument("--queue-limit", type=int, default=100, help="pending cards to inspect (1..100)")
    parser.add_argument("--max-commits", type=int, default=DEFAULT_MAX_COMMITS, help="commit cap per run (0..20)")
    parser.add_argument("--confidence-threshold", type=float, default=DEFAULT_CONFIDENCE_THRESHOLD)
    parser.add_argument(
        "--allow-card-type",
        action="append",
        default=[],
        help="card type allowlist entry; repeatable or comma-separated",
    )
    parser.add_argument(
        "--verifier-plugin",
        default=os.environ.get(VERIFIER_PLUGIN_ENV, ""),
        help="optional module:attribute verifier hook; absent verifier always escalates",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    dry_run = not bool(args.apply)
    try:
        policy = AutoReviewPolicy(
            allowed_card_types=_csv_tuple(args.allow_card_type, default=DEFAULT_ALLOWED_CARD_TYPES),
            confidence_threshold=float(args.confidence_threshold),
            queue_limit=int(args.queue_limit),
            max_commits=int(args.max_commits),
        )
        verifier = load_verifier_plugin(str(args.verifier_plugin or ""))
    except ValueError as exc:
        print(json.dumps({"error_code": "invalid_auto_review_settings", "message": str(exc)}, sort_keys=True))
        return 2

    store = _build_store_from_env()
    if store is None:
        print(json.dumps({"error_code": "postgresql_required"}, sort_keys=True))
        return 3

    steward = BrainStewardService(
        None,
        pgvector_store=store,
        # The CLI itself is the privileged operator boundary: bundle reads are part
        # of the restricted review surface even in shadow mode. Writes remain
        # blocked unless --apply is explicit, the kill switch is clear, and the
        # per-run commit cap admits the item.
        allow_restricted=True,
        allow_auto_accept=False,
    )
    kill_switch_blocked = os.environ.get(KILL_SWITCH_ENV, "") == "1"
    try:
        report, _decisions = run_steward_auto_review(
            steward=steward,
            project=args.project,
            brain_id=args.brain_id,
            scope=args.scope,
            policy=policy,
            verifier=verifier,
            dry_run=dry_run,
            kill_switch_blocked=kill_switch_blocked,
        )
    except Exception as exc:
        print(json.dumps({"error_code": "auto_review_failed", "error_type": type(exc).__name__}, sort_keys=True))
        return 1
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 1 if report.get("commit_failed_count") else 0


if __name__ == "__main__":  # pragma: no cover - exercised through main()
    raise SystemExit(main())

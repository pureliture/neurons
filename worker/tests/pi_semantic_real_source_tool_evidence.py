"""Read-only real-source tool-evidence extractor smoke.

Scans local Codex JSONL sessions for a session-id prefix, extracts redacted
high-signal tool evidence, and reports counts only. Raw transcript text and
source paths are never printed.

Example:
  PYTHONPATH=/path/to/impl/worker/lib \
    python tests/pi_semantic_real_source_tool_evidence.py \
      --root ~/.codex/sessions/2026/12/03 \
      --session-prefix 09716e --project atlas
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path
from typing import Any


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.home() / ".codex/sessions/2026/12/03")
    parser.add_argument("--session-prefix", required=True)
    parser.add_argument("--project", default="atlas")
    args = parser.parse_args(argv)

    try:
        from agent_knowledge.session_memory.transcript_parsers import (
            extract_codex_tool_evidence,
        )
    except Exception as exc:
        print(json.dumps({"status": "blocked", "reason": f"import:{type(exc).__name__}"}))
        return 2

    prefix = args.session_prefix.removeprefix("sha256:")
    matches: list[dict[str, Any]] = []
    for source in sorted(args.root.glob("*.jsonl")):
        try:
            records = extract_codex_tool_evidence(
                source,
                project=args.project,
                source_locator_hash="sha256:"
                + hashlib.sha256(str(source).encode("utf-8")).hexdigest(),
            )
        except Exception as exc:
            matches.append({"file": source.name, "status": "error", "error_type": type(exc).__name__})
            continue
        selected = [record for record in records if record.session_id_hash.startswith("sha256:" + prefix)]
        if selected:
            matches.append(
                {
                    "file": source.name,
                    "status": "ok",
                    "records": len(selected),
                    "session_id_hash": selected[0].session_id_hash,
                    "categories": dict(Counter(record.category for record in selected)),
                    "outcomes": dict(Counter(record.outcome for record in selected)),
                }
            )

    report = {
        "status": "PASS" if any(item.get("records", 0) > 0 for item in matches) else "FAIL",
        "project": args.project,
        "session_prefix": args.session_prefix,
        "source_values_printed": False,
        "raw_body_printed": False,
        "matches": matches,
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

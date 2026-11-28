from __future__ import annotations

import os
from collections.abc import Mapping

from .graph import GraphMemoryAdapter, NullGraphMemoryAdapter, UnavailableGraphMemoryAdapter

_TRUTHY = {"1", "true", "yes", "on"}

# No graph backend is configured in this runtime. `required` fails here, before
# any write or outbox claim; best-effort enable reports a real failure instead
# of fabricating a successful graph projection.
GRAPH_BACKEND_UNAVAILABLE_MESSAGE = (
    "graph backend is not configured; graph projection cannot be performed"
)
GRAPH_BACKEND_UNAVAILABLE_REASON = "graph_backend_unavailable"


def graph_env_enabled(environ: Mapping[str, str] | None = None) -> bool:
    env = os.environ if environ is None else environ
    return str(env.get("LLM_BRAIN_GRAPH_ENABLED", "")).lower() in _TRUTHY


def build_graph_adapter_from_env(
    environ: Mapping[str, str] | None = None,
    *,
    enable_flag: bool | None = None,
    required_flag: bool = False,
    enabled: bool | None = None,
    required: bool = False,
) -> GraphMemoryAdapter:
    """One shared enable/required policy for the surviving graph CLI consumers.

    - disabled (default or explicit): ``NullGraphMemoryAdapter``; upsert returns
      ``skipped_disabled`` and the projection ledger records no success.
    - best-effort enable (flag or env): ``UnavailableGraphMemoryAdapter``;
      upsert returns ``failed`` and no success is written to the ledger.
    - required: fail fast with a static safety message before any write/claim.
      ``required`` implies enabled; required + explicit disabled is invalid.
    """
    enable = enable_flag if enable_flag is not None else enabled
    require = bool(required_flag or required)

    if require and enable is False:
        raise ValueError("graph is required but not enabled")

    env = os.environ if environ is None else environ
    should_enable = require or (graph_env_enabled(env) if enable is None else bool(enable))

    if require:
        raise RuntimeError(GRAPH_BACKEND_UNAVAILABLE_MESSAGE)
    if not should_enable:
        return NullGraphMemoryAdapter()
    return UnavailableGraphMemoryAdapter(GRAPH_BACKEND_UNAVAILABLE_REASON)

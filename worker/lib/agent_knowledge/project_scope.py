"""Shared project scope classification contract (project_scope_kind.v1)."""

from __future__ import annotations

PROJECT_SCOPE_KINDS = frozenset({"repo", "multi_repo", "agent_ops", "unscoped"})
_UNSCOPED = ("unscoped", "unscoped")
_MULTI_REPO_NAMES = {"projects-full", "projects", "workspace", "relocated"}
_WORKTREE_MARKERS = {".worktrees", ".claude-worktrees", "claude-worktrees"}
_PROVIDER_SELF_LABELS = {"antigravity", "claude", "claude-code", "codex", "gemini", "grok", "hermes", "opencode", "omp", "devin"}


def canonicalize_project_scope_kind(value: object) -> str:
    text = str(value or "").strip()
    return text if text in PROJECT_SCOPE_KINDS else ""


def infer_project_scope_kind(project: str) -> str:
    value = str(project or "").strip()
    lower = value.lower()
    if lower == "cross-project":
        return "multi_repo"
    if lower.startswith("ops-"):
        return "agent_ops"
    if not lower or lower == "unscoped" or lower.startswith("unresolved-") or lower in _PROVIDER_SELF_LABELS:
        return "unscoped"
    return "repo"


def classify_project_scope(raw_path: str, *, home_dir: str = "") -> tuple[str, str]:
    text = str(raw_path or "").strip()
    if not text:
        return _UNSCOPED
    home = str(home_dir or "").strip().replace("\\", "/").rstrip("/")
    path = text.replace("\\", "/").strip()
    if path == "~" or (home and path == home):
        return _UNSCOPED
    if path.startswith("~/"):
        path = (home + path[1:]) if home else path
    while "//" in path:
        path = path.replace("//", "/")
    path = path.rstrip("/") or path
    lower_path = path.lower()
    parts = [part for part in path.split("/") if part]
    lower_parts = [part.lower() for part in parts]
    if not parts:
        return _UNSCOPED
    if lower_path in {"/tmp", "/private/tmp"} or lower_path.startswith(("/tmp/", "/private/tmp/")):
        return _UNSCOPED
    if any(part == "scratch" for part in lower_parts):
        return _UNSCOPED

    # Agent operations homes win over generic workspace/container rules.
    for idx, part in enumerate(lower_parts):
        if part == ".hermes":
            if idx + 2 < len(parts) and lower_parts[idx + 1] == "profiles":
                return "agent_ops", "ops-" + parts[idx + 2].lower()
            return "agent_ops", "ops-hermes"
        if part == ".openclaw":
            return "agent_ops", "ops-openclaw"

    # Worktrees resolve to their parent repository whenever such a parent exists.
    for idx, part in enumerate(lower_parts):
        if part in _WORKTREE_MARKERS:
            if idx > 0 and lower_parts[idx - 1] not in _MULTI_REPO_NAMES:
                return "repo", parts[idx - 1]
            return "multi_repo", "cross-project"

    # Exact multi-repository container roots are explicit cross-project scope.
    if lower_parts[-1] in _MULTI_REPO_NAMES:
        return "multi_repo", "cross-project"

    # Children of the innermost multi-repository container are repository
    # scope. Consecutive container tokens (for example relocated/projects-full)
    # must not be mistaken for repository names themselves.
    container_indexes = [idx for idx, part in enumerate(lower_parts) if part in _MULTI_REPO_NAMES]
    if container_indexes:
        idx = container_indexes[-1]
        if idx + 1 >= len(parts):
            return "multi_repo", "cross-project"
        child = parts[idx + 1]
        if child.lower() in _MULTI_REPO_NAMES:
            return "multi_repo", "cross-project"
        if child.startswith(".") or child.lower() == "scratch":
            return _UNSCOPED
        return "repo", child

    # Provider self-labels and unscoped home-like labels are evidence absence,
    # not repository identity.
    if len(parts) == 1 and lower_parts[0] in _PROVIDER_SELF_LABELS:
        return _UNSCOPED
    return "repo", parts[-1]

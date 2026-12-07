"""Pure payload transforms for audited source corrections.

Correction transforms never mutate the retained wire payload. They build the
exact overlay payload that delivery may use after the state DB has preserved a
one-shot audit record. Keeping the transform pure lets the backend preflight,
the state transition, and post-restart reconciliation independently recompute
the same corrected envelope.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from dataclasses import dataclass


TRANSCRIPT_PROJECT_CORRECTION_SCHEMA = "transcript_project_correction.v1"
TRANSCRIPT_PROJECT_CORRECTION_DOMAIN_KIND = "transcript_project_correction"
TRANSCRIPT_PROJECT_CHANGED_REASON = "transcript_session_project_changed"
TRANSCRIPT_PROJECT_CHANGED_RUN = (
    "source_contract_violation:" + TRANSCRIPT_PROJECT_CHANGED_REASON
)


@dataclass(frozen=True)
class TranscriptProjectCorrectionPlan:
    """GET-only backend plan for one deterministic project-label correction."""

    canonical_project: str
    corrected_payload: dict


def _transcript_project_parts(payload: Mapping[str, object]) -> tuple[Mapping, Mapping, Mapping]:
    package = payload.get("payload")
    source = payload.get("source")
    document = package.get("document") if isinstance(package, Mapping) else None
    metadata = document.get("metadata") if isinstance(document, Mapping) else None
    if not (
        isinstance(package, Mapping)
        and isinstance(source, Mapping)
        and isinstance(document, Mapping)
        and isinstance(metadata, Mapping)
    ):
        raise ValueError("transcript project correction payload shape is invalid")
    return source, document, metadata


def transcript_project_labels(payload: Mapping[str, object]) -> tuple[str, str, str]:
    """Return ``(effective, metadata, source)`` project labels, fail-closed.

    Delivery resolves the effective label as metadata-first with a source
    fallback. If both locations carry different non-empty labels the payload is
    ambiguous: a correction must choose neither silently.
    """

    source, _document, metadata = _transcript_project_parts(payload)
    metadata_project = str(metadata.get("project") or "")
    source_project = str(source.get("project") or "")
    if metadata_project and source_project and metadata_project != source_project:
        raise ValueError("transcript project labels are ambiguous")
    effective = metadata_project or source_project
    if not effective:
        raise ValueError("transcript project label is missing")
    return effective, metadata_project, source_project


def correct_transcript_project_payload(
    payload: Mapping[str, object],
    canonical_project: str,
) -> dict:
    """Return a copy whose transport project labels are ``canonical_project``.

    Only the metadata/source transport labels change. In particular the body
    and ``contentHash`` are intentionally untouched: the body is the preserved
    capture artifact, while this correction re-scopes delivery metadata to the
    session's already-accepted immutable project identity.
    """

    canonical = str(canonical_project or "")
    if not canonical:
        raise ValueError("canonical project is required")
    effective, metadata_project, source_project = transcript_project_labels(payload)
    if effective == canonical:
        raise ValueError("transcript project correction is not required")

    corrected = copy.deepcopy(dict(payload))
    corrected_source = corrected["source"]
    corrected_metadata = corrected["payload"]["document"]["metadata"]
    if metadata_project:
        corrected_metadata["project"] = canonical
    if source_project:
        corrected_source["project"] = canonical
    return corrected

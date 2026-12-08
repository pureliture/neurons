from __future__ import annotations

import hashlib
import os
import stat
from pathlib import Path

import pytest
import zstandard as zstd

from agent_knowledge.rag_ingress.payload_archive import (
    PayloadArchive,
    PayloadArchiveIntegrityError,
    PayloadArchiveSecurityError,
    inspect_archive_consistency,
    payload_ref_for_hash,
)


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def test_payload_archive_write_read_dedup_and_permissions(tmp_path):
    archive = PayloadArchive(tmp_path / "payload-archive")
    canonical = (" private payload " * 200).encode("utf-8")

    first = archive.write_bytes(canonical)
    second = archive.write_bytes(canonical)

    assert first.already_present is False
    assert second.already_present is True
    assert first.payload_ref == second.payload_ref
    assert first.payload_hash == "sha256:" + hashlib.sha256(canonical).hexdigest()
    assert first.payload_codec == "zstd"
    assert first.compression_level == 3
    assert first.payload_bytes == len(canonical)
    assert first.payload_compressed_bytes > 0
    assert archive.read_bytes(first.payload_ref) == canonical
    assert archive.read_text(first.payload_ref) == canonical.decode("utf-8")

    object_path = tmp_path / "payload-archive" / first.payload_ref
    assert object_path.is_file()
    assert _mode(object_path) == 0o600
    assert _mode(object_path.parent) == 0o700
    assert _mode(object_path.parent.parent) == 0o700
    assert not list(object_path.parent.glob("*.tmp"))
    assert len(list((tmp_path / "payload-archive").rglob("*.zst"))) == 1


def test_payload_archive_concurrent_same_content_publish_is_atomic(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    archive = PayloadArchive(tmp_path / "payload-archive")
    canonical = b"same canonical payload"

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda _index: archive.write_bytes(canonical), range(16)))

    assert len({result.payload_ref for result in results}) == 1
    assert sum(1 for result in results if not result.already_present) == 1
    assert archive.read_bytes(results[0].payload_ref) == canonical
    assert len(list((tmp_path / "payload-archive").rglob("*.zst"))) == 1
    assert not list((tmp_path / "payload-archive").rglob("*.tmp"))


def test_payload_archive_corrupt_hash_fails_closed_and_never_overwrites(tmp_path):
    archive = PayloadArchive(tmp_path / "payload-archive")
    canonical = b"canonical payload bytes"
    result = archive.write_bytes(canonical)
    object_path = tmp_path / "payload-archive" / result.payload_ref

    tampered = zstd.ZstdCompressor(level=3).compress(b"tampered payload bytes")
    object_path.write_bytes(tampered)

    with pytest.raises(PayloadArchiveIntegrityError):
        archive.read_bytes(result.payload_ref)
    with pytest.raises(PayloadArchiveIntegrityError):
        archive.write_bytes(canonical)
    assert object_path.read_bytes() == tampered


def test_payload_archive_rejects_path_traversal_and_symlink(tmp_path):
    archive = PayloadArchive(tmp_path / "payload-archive")
    canonical = b"canonical payload bytes"
    result = archive.write_bytes(canonical)
    object_path = tmp_path / "payload-archive" / result.payload_ref
    outside = tmp_path / "outside.zst"
    outside.write_bytes(zstd.ZstdCompressor(level=3).compress(canonical))

    with pytest.raises(PayloadArchiveSecurityError):
        archive.read_bytes("../" + result.payload_ref)
    with pytest.raises(PayloadArchiveSecurityError):
        archive.read_bytes("00/00/not-a-hash.zst")

    object_path.unlink()
    object_path.symlink_to(outside)
    with pytest.raises((PayloadArchiveSecurityError, FileNotFoundError)):
        archive.read_bytes(result.payload_ref)


def test_payload_archive_root_and_object_permissions_fail_closed(tmp_path):
    loose_root = tmp_path / "loose-archive"
    loose_root.mkdir(mode=0o755)
    os.chmod(loose_root, 0o755)
    archive = PayloadArchive(loose_root)
    with pytest.raises(PayloadArchiveSecurityError):
        archive.write_bytes(b"payload")


def test_inspect_archive_consistency_classifies_missing_and_unreferenced(tmp_path):
    archive = PayloadArchive(tmp_path / "payload-archive")
    first = archive.write_bytes(b"first")
    second = archive.write_bytes(b"second")
    missing_ref = payload_ref_for_hash(hashlib.sha256(b"missing").hexdigest())

    report = inspect_archive_consistency(
        archive_root=tmp_path / "payload-archive",
        expected_refs=[first.payload_ref, missing_ref, "../bad"],
    )

    assert report["mutation_performed"] is False
    assert report["expected_ref_count"] == 2
    assert report["invalid_expected_ref_count"] == 1
    assert report["object_count"] == 2
    assert report["missing_ref_count"] == 1
    assert report["missing_ref_examples"] == [missing_ref]
    assert report["unreferenced_object_count"] == 1
    assert report["unreferenced_object_examples"] == [second.payload_ref]

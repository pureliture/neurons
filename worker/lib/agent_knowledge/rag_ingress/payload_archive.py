"""Content-addressed compressed payload archive.

The archive stores immutable zstd-compressed canonical payload bytes outside the
SQLite control plane. Objects are addressed only by the SHA-256 of their canonical
contents, never by session, document, or idempotency identifiers.
"""

from __future__ import annotations

import hashlib
import io
import os
import re
import stat
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import zstandard as zstd


ARCHIVE_CODEC_ZSTD = "zstd"
ARCHIVE_COMPRESSION_LEVEL = 3
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_PAYLOAD_REF_RE = re.compile(r"^[0-9a-f]{2}/[0-9a-f]{2}/[0-9a-f]{64}\.zst$")


class PayloadArchiveError(RuntimeError):
    pass


class PayloadArchiveSecurityError(PayloadArchiveError):
    pass


class PayloadArchiveIntegrityError(PayloadArchiveError):
    pass


@dataclass(frozen=True)
class PayloadArchiveWriteResult:
    payload_ref: str
    payload_hash: str
    payload_bytes: int
    payload_compressed_bytes: int
    payload_codec: str
    compression_level: int
    already_present: bool


def normalize_sha256_hex(value: str) -> str:
    """Return the lowercase hex part of a sha256 hash, or fail closed."""

    candidate = str(value or "").strip().lower()
    if candidate.startswith("sha256:"):
        candidate = candidate[len("sha256:") :]
    if not _SHA256_HEX_RE.fullmatch(candidate):
        raise ValueError("expected a sha256 hex digest")
    return candidate


def payload_ref_for_hash(value: str) -> str:
    digest = normalize_sha256_hex(value)
    return f"{digest[:2]}/{digest[2:4]}/{digest}.zst"


def _validate_private_directory(path: Path) -> None:
    try:
        metadata = path.lstat()
    except FileNotFoundError as exc:
        raise PayloadArchiveSecurityError("archive directory is missing") from exc
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISDIR(metadata.st_mode):
        raise PayloadArchiveSecurityError("archive path must be a real directory")
    if metadata.st_uid != os.getuid():
        raise PayloadArchiveSecurityError("archive directory owner must match the running user")
    if metadata.st_mode & 0o077:
        raise PayloadArchiveSecurityError("archive directory must be owner-private")


def _validate_private_regular_file(path: Path) -> os.stat_result:
    try:
        metadata = path.lstat()
    except FileNotFoundError as exc:
        raise FileNotFoundError("archive object is missing") from exc
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode):
        raise PayloadArchiveSecurityError("archive object must be a regular file")
    if metadata.st_uid != os.getuid():
        raise PayloadArchiveSecurityError("archive object owner must match the running user")
    if metadata.st_mode & 0o077:
        raise PayloadArchiveSecurityError("archive object must be owner-private")
    return metadata


def _validate_payload_ref(payload_ref: str) -> str:
    candidate = str(payload_ref or "")
    if not _PAYLOAD_REF_RE.fullmatch(candidate):
        raise PayloadArchiveSecurityError("invalid payload archive reference")
    return candidate


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class PayloadArchive:
    """Private content-addressed zstd archive rooted at one local directory."""

    def __init__(self, root: str | Path):
        self.root = Path(root)

    def _ensure_root(self) -> None:
        if self.root.exists() or self.root.is_symlink():
            _validate_private_directory(self.root)
            return
        try:
            self.root.mkdir(mode=0o700, parents=True, exist_ok=False)
        except FileExistsError:
            pass
        _validate_private_directory(self.root)
        # A committed payload_ref must survive a power loss, so the directory
        # entry itself has to be durable in the parent before any write uses it.
        _fsync_directory(self.root.parent)

    def _validate_root(self) -> None:
        _validate_private_directory(self.root)

    def ensure_writable(self) -> None:
        """Create or validate the private archive root before writer startup."""

        self._ensure_root()

    def _ensure_shard_directories(self, payload_ref: str) -> Path:
        self._ensure_root()
        current = self.root
        for part in payload_ref.split("/")[:2]:
            current = current / part
            if current.exists() or current.is_symlink():
                _validate_private_directory(current)
                continue
            try:
                current.mkdir(mode=0o700)
            except FileExistsError:
                pass
            _validate_private_directory(current)
            _fsync_directory(current.parent)
        return current

    def _object_path_for_write(self, payload_ref: str) -> Path:
        payload_ref = _validate_payload_ref(payload_ref)
        return self._ensure_shard_directories(payload_ref) / payload_ref.rsplit("/", 1)[1]

    def _object_path_for_read(self, payload_ref: str) -> Path:
        payload_ref = _validate_payload_ref(payload_ref)
        self._validate_root()
        current = self.root
        for part in payload_ref.split("/")[:2]:
            current = current / part
            _validate_private_directory(current)
        return current / payload_ref.rsplit("/", 1)[1]

    def _read_verified_object(self, path: Path, payload_ref: str) -> tuple[bytes, int]:
        payload_ref = _validate_payload_ref(payload_ref)
        _validate_private_regular_file(path)
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = os.open(path, flags)
        except OSError as exc:
            raise PayloadArchiveSecurityError("archive object cannot be opened safely") from exc
        try:
            handle = os.fdopen(descriptor, "rb")
        except Exception:
            os.close(descriptor)
            raise
        with handle:
            compressed = handle.read()
        try:
            decompressor = zstd.ZstdDecompressor()
            with decompressor.stream_reader(io.BytesIO(compressed)) as reader:
                canonical = reader.read()
        except (zstd.ZstdError, OSError, EOFError) as exc:
            raise PayloadArchiveIntegrityError("archive object is not valid zstd") from exc
        expected_digest = normalize_sha256_hex(Path(payload_ref).name.removesuffix(".zst"))
        actual_digest = hashlib.sha256(canonical).hexdigest()
        if actual_digest != expected_digest:
            raise PayloadArchiveIntegrityError("archive object content hash mismatch")
        return canonical, len(compressed)

    def write_bytes(self, canonical: bytes) -> PayloadArchiveWriteResult:
        """Write canonical bytes immutably and return their archive reference.

        Existing objects are verified and reused. A corrupt object at the content
        address is never overwritten; it fails closed for operator reconciliation.
        """

        if not isinstance(canonical, bytes):
            raise TypeError("canonical payload must be bytes")
        digest = hashlib.sha256(canonical).hexdigest()
        payload_ref = payload_ref_for_hash(digest)
        final = self._object_path_for_write(payload_ref)
        if final.exists() or final.is_symlink():
            _, compressed_size = self._read_verified_object(final, payload_ref)
            return PayloadArchiveWriteResult(
                payload_ref=payload_ref,
                payload_hash="sha256:" + digest,
                payload_bytes=len(canonical),
                payload_compressed_bytes=compressed_size,
                payload_codec=ARCHIVE_CODEC_ZSTD,
                compression_level=ARCHIVE_COMPRESSION_LEVEL,
                already_present=True,
            )

        compressed = zstd.ZstdCompressor(level=ARCHIVE_COMPRESSION_LEVEL).compress(canonical)
        temporary = final.with_name(f".{final.name}.{uuid.uuid4().hex}.tmp")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(temporary, flags, 0o600)
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(compressed)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                # Hard-link publication is atomic and no-clobber. This avoids the
                # overwrite race that os.replace/os.rename would otherwise permit.
                os.link(temporary, final)
            except FileExistsError:
                _, compressed_size = self._read_verified_object(final, payload_ref)
                return PayloadArchiveWriteResult(
                    payload_ref=payload_ref,
                    payload_hash="sha256:" + digest,
                    payload_bytes=len(canonical),
                    payload_compressed_bytes=compressed_size,
                    payload_codec=ARCHIVE_CODEC_ZSTD,
                    compression_level=ARCHIVE_COMPRESSION_LEVEL,
                    already_present=True,
                )
            _fsync_directory(final.parent)
            return PayloadArchiveWriteResult(
                payload_ref=payload_ref,
                payload_hash="sha256:" + digest,
                payload_bytes=len(canonical),
                payload_compressed_bytes=len(compressed),
                payload_codec=ARCHIVE_CODEC_ZSTD,
                compression_level=ARCHIVE_COMPRESSION_LEVEL,
                already_present=False,
            )
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass

    def write_text(self, canonical: str) -> PayloadArchiveWriteResult:
        if not isinstance(canonical, str):
            raise TypeError("canonical payload text must be str")
        return self.write_bytes(canonical.encode("utf-8"))

    def read_bytes(self, payload_ref: str, *, expected_hash: str = "") -> bytes:
        payload_ref = _validate_payload_ref(payload_ref)
        if expected_hash:
            expected = normalize_sha256_hex(expected_hash)
            embedded = normalize_sha256_hex(Path(payload_ref).name.removesuffix(".zst"))
            if expected != embedded:
                raise PayloadArchiveIntegrityError("payload archive reference hash mismatch")
        path = self._object_path_for_read(payload_ref)
        canonical, _ = self._read_verified_object(path, payload_ref)
        return canonical

    def read_text(self, payload_ref: str, *, expected_hash: str = "") -> str:
        canonical = self.read_bytes(payload_ref, expected_hash=expected_hash)
        try:
            return canonical.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PayloadArchiveIntegrityError("archive object is not valid UTF-8") from exc


def _limited_examples(values: Iterable[str], *, limit: int = 100) -> list[str]:
    return sorted(values)[: max(0, int(limit))]


def inspect_archive_consistency(
    *,
    archive_root: str | Path,
    expected_refs: Iterable[str],
    example_limit: int = 100,
) -> dict[str, object]:
    """Classify archive refs and objects without mutating either store.

    The inspection is structural: references are path-safe content addresses,
    objects are regular non-symlink files with archive-shaped relative names, and
    no payload bytes are read. Hash verification happens on the normal read path.
    """

    root = Path(archive_root)
    expected_valid: set[str] = set()
    invalid_expected_count = 0
    for value in expected_refs:
        candidate = str(value or "")
        if not candidate:
            continue
        if _PAYLOAD_REF_RE.fullmatch(candidate):
            expected_valid.add(candidate)
        else:
            invalid_expected_count += 1

    actual_valid: set[str] = set()
    invalid_object_count = 0
    symlink_object_count = 0
    non_regular_object_count = 0
    root_present = root.exists() and not root.is_symlink() and root.is_dir()
    if root.is_symlink():
        raise PayloadArchiveSecurityError("archive root must not be a symlink")
    if root_present:
        for directory, directory_names, file_names in os.walk(root, followlinks=False):
            directory_path = Path(directory)
            for directory_name in directory_names:
                if (directory_path / directory_name).is_symlink():
                    symlink_object_count += 1
            for file_name in file_names:
                candidate = directory_path / file_name
                relative = candidate.relative_to(root).as_posix()
                if candidate.is_symlink():
                    symlink_object_count += 1
                    continue
                if not candidate.is_file():
                    non_regular_object_count += 1
                    continue
                if _PAYLOAD_REF_RE.fullmatch(relative):
                    actual_valid.add(relative)
                else:
                    invalid_object_count += 1

    missing = expected_valid - actual_valid
    unreferenced = actual_valid - expected_valid
    return {
        "archive_root_present": root_present,
        "expected_ref_count": len(expected_valid),
        "invalid_expected_ref_count": invalid_expected_count,
        "object_count": len(actual_valid),
        "invalid_object_count": invalid_object_count,
        "symlink_object_count": symlink_object_count,
        "non_regular_object_count": non_regular_object_count,
        "missing_ref_count": len(missing),
        "missing_ref_examples": _limited_examples(missing, limit=example_limit),
        "unreferenced_object_count": len(unreferenced),
        "unreferenced_object_examples": _limited_examples(unreferenced, limit=example_limit),
        "mutation_performed": False,
    }

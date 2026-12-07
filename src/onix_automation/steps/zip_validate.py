"""ZIP_VALIDATE step: strict security, path normalization, and size/ratio checks."""

from __future__ import annotations

import hashlib
import re
import stat
import unicodedata
import zipfile
from dataclasses import dataclass
from pathlib import Path

from onix_automation.config import ZipValidationConfig
from onix_automation.errors import NonRetryableError
from onix_automation.steps import StepContext

_DRIVE_LETTER_RE = re.compile(r"^[A-Za-z]:")
_WINDOWS_RESERVED_NAMES = {
    "CON",
    "PRN",
    "AUX",
    "NUL",
    *{f"COM{i}" for i in range(1, 10)},
    *{f"LPT{i}" for i in range(1, 10)},
}


@dataclass(frozen=True)
class NormalizedZipEntry:
    """Validated ZIP entry with safe relative path and collision-normalized hash."""

    raw_name: str
    safe_rel_path: str
    normalized_collision_path: str
    item_path_hash: str
    file_size: int


# Validate and normalize a ZIP entry path.
def normalize_zip_entry_path(raw_name: str) -> tuple[str, str, str]:
    """Validate and normalize a ZIP entry path.

    Returns (safe_rel_path, normalized_collision_path, item_path_hash).
    Raises NonRetryableError on traversal, UNC/drive letters, reserved names, etc.
    """
    if not raw_name or "\x00" in raw_name:
        raise NonRetryableError(f"Invalid empty or NUL-containing ZIP entry name: {raw_name!r}")

    if raw_name.startswith(("/", "\\")):
        raise NonRetryableError(f"Absolute path not allowed in ZIP: {raw_name!r}")

    if raw_name.startswith("//") or raw_name.startswith("\\\\"):
        raise NonRetryableError(f"UNC path not allowed in ZIP: {raw_name!r}")

    if _DRIVE_LETTER_RE.match(raw_name):
        raise NonRetryableError(f"Drive letter not allowed in ZIP: {raw_name!r}")

    if "\\" in raw_name:
        raise NonRetryableError(f"Backslash path not allowed in ZIP: {raw_name!r}")

    raw_segments = raw_name.split("/")
    safe_segments: list[str] = []
    norm_segments: list[str] = []

    for seg in raw_segments:
        if seg in {"", "."}:
            continue
        if seg == "..":
            raise NonRetryableError(f"Path traversal '..' not allowed in ZIP: {raw_name!r}")
        if ":" in seg:
            raise NonRetryableError(
                f"Colon / alternate data stream not allowed in ZIP: {raw_name!r}"
            )

        cleaned = seg.rstrip(". ")
        if not cleaned:
            raise NonRetryableError(
                f"Invalid segment (only dots/spaces) in ZIP entry: {raw_name!r}"
            )

        stem = cleaned.split(".", 1)[0].upper()
        if stem in _WINDOWS_RESERVED_NAMES:
            raise NonRetryableError(
                f"Windows reserved filename {cleaned!r} not allowed in ZIP: {raw_name!r}"
            )

        nfc = unicodedata.normalize("NFC", cleaned)
        safe_segments.append(nfc)
        norm_segments.append(nfc.casefold())

    if not safe_segments:
        raise NonRetryableError(f"ZIP entry resolves to empty path: {raw_name!r}")

    safe_rel = "/".join(safe_segments)
    norm_path = "/".join(norm_segments)
    path_hash = hashlib.sha256(norm_path.encode("utf-8")).hexdigest()
    return safe_rel, norm_path, path_hash


# Perform all ZIP_VALIDATE checks and return validated file entries.
def validate_zip_archive(zip_path: Path, cfg: ZipValidationConfig) -> list[NormalizedZipEntry]:
    """Perform all ZIP_VALIDATE checks and return validated file entries."""
    if not zip_path.exists():
        raise NonRetryableError(f"Downloaded ZIP missing for validation: {zip_path}")

    try:
        with zipfile.ZipFile(zip_path, "r") as zf:
            infos = zf.infolist()
            seen_raw: set[str] = set()
            seen_norm: set[str] = set()
            dir_prefixes: set[str] = set()
            validated: list[NormalizedZipEntry] = []
            total_uncompressed = 0
            total_compressed = 0

            for info in infos:
                if info.is_dir():
                    continue

                raw_name = info.filename
                if raw_name in seen_raw:
                    raise NonRetryableError(f"Duplicate ZIP entry name: {raw_name!r}")
                seen_raw.add(raw_name)

                if info.flag_bits & 0x1:
                    raise NonRetryableError(f"Encrypted ZIP entry rejected: {raw_name!r}")

                mode = info.external_attr >> 16
                if stat.S_ISLNK(mode):
                    raise NonRetryableError(f"Symlink ZIP entry rejected: {raw_name!r}")

                if len(raw_name) > cfg.max_path_length:
                    raise NonRetryableError(
                        f"ZIP entry path exceeds MAX_PATH_LENGTH ({cfg.max_path_length}): "
                        f"{raw_name!r}"
                    )

                safe_rel, norm_path, path_hash = normalize_zip_entry_path(raw_name)
                basename = safe_rel.rsplit("/", 1)[-1]
                if len(basename) > cfg.max_name_length:
                    raise NonRetryableError(
                        f"ZIP entry name exceeds MAX_NAME_LENGTH ({cfg.max_name_length}): "
                        f"{basename!r}"
                    )

                if norm_path in seen_norm:
                    raise NonRetryableError(
                        f"Normalized path collision in ZIP: {raw_name!r} -> {norm_path!r}"
                    )
                if norm_path in dir_prefixes:
                    raise NonRetryableError(
                        f"ZIP file-vs-directory prefix conflict: {raw_name!r} ({norm_path!r})"
                    )
                parts = norm_path.split("/")
                for idx in range(1, len(parts)):
                    prefix = "/".join(parts[:idx])
                    if prefix in seen_norm:
                        raise NonRetryableError(
                            f"ZIP file-vs-directory prefix conflict: {raw_name!r} ({prefix!r})"
                        )
                    dir_prefixes.add(prefix)
                seen_norm.add(norm_path)

                if info.file_size > cfg.max_file_bytes:
                    raise NonRetryableError(
                        f"ZIP entry {raw_name!r} exceeds MAX_FILE_BYTES ({cfg.max_file_bytes})"
                    )

                total_uncompressed += info.file_size
                total_compressed += max(info.compress_size, 0)

                if len(validated) + 1 > cfg.max_zip_entries:
                    raise NonRetryableError(f"ZIP exceeds MAX_ZIP_ENTRIES ({cfg.max_zip_entries})")
                if total_uncompressed > cfg.max_uncompressed_bytes:
                    raise NonRetryableError(
                        f"ZIP total uncompressed size exceeds MAX_UNCOMPRESSED_BYTES "
                        f"({cfg.max_uncompressed_bytes})"
                    )

                if info.file_size >= cfg.min_ratio_check_bytes:
                    ratio = info.file_size / max(info.compress_size, 1)
                    if ratio > cfg.max_compression_ratio:
                        raise NonRetryableError(
                            f"Suspicious compression ratio ({ratio:.1f}x) for {raw_name!r}"
                        )

                validated.append(
                    NormalizedZipEntry(
                        raw_name=raw_name,
                        safe_rel_path=safe_rel,
                        normalized_collision_path=norm_path,
                        item_path_hash=path_hash,
                        file_size=info.file_size,
                    )
                )

            if not validated:
                raise NonRetryableError("Empty ZIP archive (no file entries)")

            if total_uncompressed >= cfg.min_ratio_check_bytes:
                overall_ratio = total_uncompressed / max(total_compressed, 1)
                if overall_ratio > cfg.max_compression_ratio:
                    raise NonRetryableError(
                        f"Suspicious overall compression ratio ({overall_ratio:.1f}x)"
                    )

            try:
                bad_member = zf.testzip()
            except RuntimeError as exc:
                raise NonRetryableError(f"ZIP integrity test failed: {exc}") from exc
            if bad_member is not None:
                raise NonRetryableError(f"Corrupt ZIP entry CRC failure: {bad_member!r}")

            return validated
    except zipfile.BadZipFile as exc:
        raise NonRetryableError(f"Corrupt or invalid ZIP archive: {exc}") from exc


# Execute ZIP_VALIDATE step. Returns number of validated entries.
def run_zip_validate(ctx: StepContext) -> int | None:
    """Execute ZIP_VALIDATE step. Returns number of validated entries."""
    if ctx.local_zip_path is None:
        raise NonRetryableError("No local ZIP path available for ZIP_VALIDATE")
    entries = validate_zip_archive(ctx.local_zip_path, ctx.app_cfg.zip_val)
    return len(entries)

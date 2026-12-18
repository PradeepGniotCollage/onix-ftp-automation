"""Feature tests: unit/test_zip_validate.py."""

from __future__ import annotations

import subprocess
import zipfile
from pathlib import Path

import pytest
from scripts.generate_dummy_files import generate_dummy_files

from onix_automation.config import (
    ZipValidationConfig,
)
from onix_automation.errors import NonRetryableError
from onix_automation.steps.zip_validate import normalize_zip_entry_path, validate_zip_archive


def test_zip_validate_source_untouched() -> None:
    repo_root = Path(__file__).resolve().parents[2]
    res = subprocess.run(
        [
            "git",
            "-C",
            str(repo_root),
            "diff",
            "--ignore-space-at-eol",
            "--stat",
            "src/onix_automation/steps/zip_validate.py",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert res.stdout.strip() == ""


def test_zip_validate_rejects_all_malicious_and_corrupt_cases(tmp_path: Path) -> None:
    incoming = tmp_path / "incoming"
    generate_dummy_files(incoming, clean=True)
    zcfg = ZipValidationConfig(
        max_file_bytes=104857600,
        max_path_length=512,
        max_name_length=255,
        max_zip_entries=5000,
        max_uncompressed_bytes=536870912,
        max_compression_ratio=100.0,
        min_ratio_check_bytes=1048576,
    )

    entries = validate_zip_archive(incoming / "ONIX_Daily_001.zip", zcfg)
    assert len(entries) == 4

    bad_zips = [
        "corrupt_bad.zip",
        "zip_slip_traversal.zip",
        "backslash_traversal.zip",
        "symlink_entry.zip",
        "duplicate_entries.zip",
        "normalized_collision.zip",
        "encrypted_entry.zip",
        "zip_bomb_like.zip",
    ]
    for name in bad_zips:
        with pytest.raises(NonRetryableError):
            validate_zip_archive(incoming / name, zcfg)

    for bad_path in ("//server/share/a.xml", "C:a.xml", "sub/CON.xml", "a/...", "/abs.xml"):
        with pytest.raises(NonRetryableError):
            normalize_zip_entry_path(bad_path)

    # Empty ZIP rejected
    empty_zip = tmp_path / "empty.zip"
    with zipfile.ZipFile(empty_zip, "w"):
        pass
    with pytest.raises(NonRetryableError, match="Empty ZIP"):
        validate_zip_archive(empty_zip, zcfg)


def test_zip_validate_size_path_name_and_entry_limits(tmp_path: Path) -> None:
    base_cfg = ZipValidationConfig(
        max_file_bytes=50,
        max_path_length=20,
        max_name_length=12,
        max_zip_entries=2,
        max_uncompressed_bytes=60,
        max_compression_ratio=100.0,
        min_ratio_check_bytes=1048576,
    )

    # Oversize file
    z1 = tmp_path / "big_file.zip"
    with zipfile.ZipFile(z1, "w") as zf:
        zf.writestr("a.xml", "X" * 51)
    with pytest.raises(NonRetryableError, match="MAX_FILE_BYTES"):
        validate_zip_archive(z1, base_cfg)

    # Oversize path
    z2 = tmp_path / "long_path.zip"
    with zipfile.ZipFile(z2, "w") as zf:
        zf.writestr("very_long_folder/a.xml", "ok")
    with pytest.raises(NonRetryableError, match="MAX_PATH_LENGTH"):
        validate_zip_archive(z2, base_cfg)

    # Oversize name
    z3 = tmp_path / "long_name.zip"
    with zipfile.ZipFile(z3, "w") as zf:
        zf.writestr("toolongname123.xml", "ok")
    with pytest.raises(NonRetryableError, match="MAX_NAME_LENGTH"):
        validate_zip_archive(z3, base_cfg)

    # Oversize entries
    z4 = tmp_path / "many_entries.zip"
    with zipfile.ZipFile(z4, "w") as zf:
        zf.writestr("a.xml", "1")
        zf.writestr("b.xml", "2")
        zf.writestr("c.xml", "3")
    with pytest.raises(NonRetryableError, match="MAX_ZIP_ENTRIES"):
        validate_zip_archive(z4, base_cfg)

    # Oversize total uncompressed
    z5 = tmp_path / "big_total.zip"
    with zipfile.ZipFile(z5, "w") as zf:
        zf.writestr("a.xml", "X" * 35)
        zf.writestr("b.xml", "Y" * 35)
    with pytest.raises(NonRetryableError, match="MAX_UNCOMPRESSED_BYTES"):
        validate_zip_archive(z5, base_cfg)


def test_zip_rejects_dir_prefix_conflict_and_ads_colon(tmp_path: Path) -> None:
    with pytest.raises(NonRetryableError, match="alternate data stream"):
        normalize_zip_entry_path("book.xml:Zone.Identifier")

    z1 = tmp_path / "conflict1.zip"
    with zipfile.ZipFile(z1, "w") as zf:
        zf.writestr("dir", "i am a file")
        zf.writestr("dir/book.xml", "<xml/>")
    with pytest.raises(NonRetryableError, match="file-vs-directory"):
        validate_zip_archive(
            z1,
            ZipValidationConfig(10_000, 512, 255, 100, 100_000, 100.0, 1024),
        )

    z2 = tmp_path / "conflict2.zip"
    with zipfile.ZipFile(z2, "w") as zf:
        zf.writestr("dir/book.xml", "<xml/>")
        zf.writestr("dir", "i am a file")
    with pytest.raises(NonRetryableError, match="file-vs-directory"):
        validate_zip_archive(
            z2,
            ZipValidationConfig(10_000, 512, 255, 100, 100_000, 100.0, 1024),
        )

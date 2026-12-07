"""Generate valid, malformed, malicious, duplicate, and still-uploading test ZIPs in the FTP dir."""

from __future__ import annotations

import argparse
import os
import shutil
import stat
import sys
import time
import zipfile
from pathlib import Path

# Allow running directly as `python scripts/generate_dummy_files.py`
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT / "src"))

from onix_automation.config import DummyFtpConfig, load_env  # noqa: E402


# Make sample onix xml.
def _make_sample_onix_xml(book_id: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<ONIXMessage release="3.0">\n'
        f"  <Product><RecordReference>{book_id}</RecordReference></Product>\n"
        "</ONIXMessage>\n"
    )


# Create valid zip.
def _create_valid_zip(path: Path, batch: str, nested: bool = False) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        prefix = f"batch_{batch}/" if nested else ""
        zf.writestr(f"{prefix}codes_{batch}.add", f"ADD|CODE_{batch}|ACTIVE\n")
        zf.writestr(f"{prefix}onix_{batch}.xml", _make_sample_onix_xml(f"BOOK-{batch}-1"))
        if nested:
            zf.writestr(
                f"{prefix}sub/onix_{batch}_extra.xml",
                _make_sample_onix_xml(f"BOOK-{batch}-2"),
            )
        zf.writestr(f"{prefix}ONIX_{batch}.dd", f"DD|{batch}|DEFINITION\n")
        zf.writestr(f"{prefix}ONIX_{batch}.upd", f"UPD|{batch}|DELTA\n")


# Create corrupt zip.
def _create_corrupt_zip(path: Path) -> None:
    path.write_bytes(b"PK\x03\x04CORRUPTED_NOT_A_VALID_ZIP_ARCHIVE_DATA")


# Create zip slip.
def _create_zip_slip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("../evil.txt", "zip-slip payload\n")


# Create backslash traversal.
def _create_backslash_traversal(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for raw_name, payload in [
            ("..\\evil_backslash.txt", "backslash traversal payload\n"),
            ("sub\\..\\..\\evil_nested.txt", "nested backslash traversal\n"),
        ]:
            info = zipfile.ZipInfo("placeholder.txt")
            info.filename = raw_name
            zf.writestr(info, payload)


# Create symlink zip.
def _create_symlink_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        info = zipfile.ZipInfo("evil_symlink.xml")
        info.create_system = 3  # Unix
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(info, "/etc/passwd")


# Create duplicate entry zip.
def _create_duplicate_entry_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("dup.xml", _make_sample_onix_xml("DUP-1"))
        zf.writestr("dup.xml", _make_sample_onix_xml("DUP-2"))


# Create normalized collision zip.
def _create_normalized_collision_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("a/./b.xml", _make_sample_onix_xml("NORM-DOT-1"))
        zf.writestr("a/b.xml", _make_sample_onix_xml("NORM-DOT-2"))
        zf.writestr("CaseFile.XML", _make_sample_onix_xml("NORM-CASE-1"))
        zf.writestr("casefile.xml", _make_sample_onix_xml("NORM-CASE-2"))
        zf.writestr("caf\u00e9.xml", _make_sample_onix_xml("NORM-NFC"))
        zf.writestr("cafe\u0301.xml", _make_sample_onix_xml("NORM-NFD"))


# Create encrypted zip.
def _create_encrypted_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("secret.xml", _make_sample_onix_xml("ENCRYPTED-1"))

    # Python's zipfile.writestr resets flag_bits, so set the encrypted bit (0x1)
    # in both the local file header (+6) and central directory header (+8).
    data = bytearray(path.read_bytes())
    lfh_idx = data.find(b"PK\x03\x04")
    if lfh_idx != -1:
        flags = int.from_bytes(data[lfh_idx + 6 : lfh_idx + 8], "little") | 0x1
        data[lfh_idx + 6 : lfh_idx + 8] = flags.to_bytes(2, "little")
    cdh_idx = data.find(b"PK\x01\x02")
    if cdh_idx != -1:
        flags = int.from_bytes(data[cdh_idx + 8 : cdh_idx + 10], "little") | 0x1
        data[cdh_idx + 8 : cdh_idx + 10] = flags.to_bytes(2, "little")
    path.write_bytes(bytes(data))


# Create zip bomb like.
def _create_zip_bomb_like(path: Path) -> None:
    # 2 MiB of zeros compresses to ~2 KiB -> ratio > 1000:1, > 1 MiB threshold
    payload = b"\x00" * (2 * 1024 * 1024)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("zeros_bomb.xml", payload)


# Set mtime.
def _set_mtime(path: Path, timestamp: float) -> None:
    os.utime(path, (timestamp, timestamp))


# Generate the full suite of Stage 1 dummy test files in target_dir.
def generate_dummy_files(target_dir: Path, clean: bool = False) -> list[Path]:
    """Generate the full suite of Stage 1 dummy test files in target_dir.

    Normal test files receive an mtime 120 seconds in the past so they are immediately
    stable; `still_uploading.zip` keeps a fresh mtime (`now`) to simulate an active upload.
    """
    if clean and target_dir.exists():
        for child in target_dir.iterdir():
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()

    target_dir.mkdir(parents=True, exist_ok=True)
    now = time.time()
    stable_mtime = now - 120.0

    created: list[Path] = []

    valid_specs = [
        ("ONIX_Daily_001.zip", "001", False),
        ("ONIX_Daily_002.zip", "002", True),
        ("ONIX_Daily_003.zip", "003", True),
    ]
    for filename, batch, nested in valid_specs:
        p = target_dir / filename
        _create_valid_zip(p, batch=batch, nested=nested)
        _set_mtime(p, stable_mtime)
        created.append(p)

    # Content-duplicate of ONIX_Daily_001.zip with a different filename
    dup_content = target_dir / "content_duplicate_001.zip"
    shutil.copyfile(target_dir / "ONIX_Daily_001.zip", dup_content)
    _set_mtime(dup_content, stable_mtime)
    created.append(dup_content)

    # Malformed & malicious cases
    special_builders = [
        ("corrupt_bad.zip", _create_corrupt_zip),
        ("zip_slip_traversal.zip", _create_zip_slip),
        ("backslash_traversal.zip", _create_backslash_traversal),
        ("symlink_entry.zip", _create_symlink_zip),
        ("duplicate_entries.zip", _create_duplicate_entry_zip),
        ("normalized_collision.zip", _create_normalized_collision_zip),
        ("encrypted_entry.zip", _create_encrypted_zip),
        ("zip_bomb_like.zip", _create_zip_bomb_like),
    ]
    for filename, builder in special_builders:
        p = target_dir / filename
        builder(p)
        _set_mtime(p, stable_mtime)
        created.append(p)

    # Still-uploading file (fresh mtime)
    still_uploading = target_dir / "still_uploading.zip"
    _create_valid_zip(still_uploading, batch="999", nested=False)
    _set_mtime(still_uploading, time.time())
    created.append(still_uploading)

    return created


# Main command-line entry point for running this tool.
def main() -> None:
    parser = argparse.ArgumentParser(description="Generate dummy ONIX FTP test ZIP files.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Override destination directory (defaults to DUMMY_FTP_ROOT + FTP_REMOTE_DIR).",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Remove existing files in target directory before generating.",
    )
    args = parser.parse_args()

    load_env()
    if args.output_dir is not None:
        target_dir = args.output_dir.resolve()
    else:
        cfg = DummyFtpConfig.from_env()
        target_dir = cfg.root_dir / cfg.remote_dir.lstrip("/")

    files = generate_dummy_files(target_dir, clean=args.clean)
    print(f"Generated {len(files)} dummy files in {target_dir}:")
    for f in files:
        print(f"  - {f.name} ({f.stat().st_size} bytes)")


if __name__ == "__main__":
    main()

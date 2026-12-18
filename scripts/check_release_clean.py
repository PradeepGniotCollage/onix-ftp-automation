"""Verify no .env, .venv, .git, or runtime artifacts are tracked or in release archives."""

from __future__ import annotations

import argparse
import stat
import subprocess
import sys
import zipfile
from pathlib import Path

FORBIDDEN_NAMES = {
    ".env",
    ".venv",
    "venv",
    ".vscode",
    ".git",
    "storage",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    ".coverage",
}


# Is forbidden path.
def _is_forbidden_path(entry_name: str) -> str | None:
    p = Path(entry_name)
    parts = set(p.parts)
    overlap = parts & FORBIDDEN_NAMES
    if overlap:
        return f"forbidden path component {sorted(overlap)}"
    base = p.name
    if base.startswith(".env") and base != ".env.example":
        return f"forbidden env file {base!r}"
    if entry_name.endswith((".log", ".part", ".pyc", ".pyo")):
        return f"forbidden generated/runtime artifact {entry_name!r}"
    return None


# Return any forbidden paths currently tracked by git.
def check_git_tracked_clean(repo_root: Path) -> list[str]:
    """Return any forbidden paths currently tracked by git."""
    res = subprocess.run(
        ["git", "-C", str(repo_root), "ls-files"],
        capture_output=True,
        text=True,
        check=True,
    )
    bad: list[str] = []
    for line in res.stdout.splitlines():
        rel = line.strip()
        if rel and _is_forbidden_path(rel) is not None:
            bad.append(rel)
    return bad


# Return descriptive failure strings for any forbidden or symlink entry in a releas...
def check_release_archive(archive_path: Path) -> list[str]:
    """Return descriptive failure strings for any forbidden or symlink entry in a release ZIP."""
    bad: list[str] = []
    with zipfile.ZipFile(archive_path, "r") as zf:
        for info in zf.infolist():
            mode = info.external_attr >> 16
            if stat.S_ISLNK(mode):
                bad.append(f"{info.filename}: symlink not allowed in release archive")
                continue
            reason = _is_forbidden_path(info.filename)
            if reason is not None:
                bad.append(f"{info.filename}: {reason}")
    return bad


# Package git-tracked release files into output_zip without following symlinks.
def build_release_archive(repo_root: Path, output_zip: Path) -> Path:
    """Package git-tracked release files into output_zip without following symlinks."""
    res = subprocess.run(
        ["git", "-C", str(repo_root), "ls-files"],
        capture_output=True,
        text=True,
        check=True,
    )
    output_zip.parent.mkdir(parents=True, exist_ok=True)
    root_resolved = repo_root.resolve()
    with zipfile.ZipFile(output_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for line in res.stdout.splitlines():
            rel = line.strip()
            if not rel or _is_forbidden_path(rel) is not None:
                continue
            src = repo_root / rel
            if src.is_symlink() or not src.is_file():
                continue
            if not src.resolve().is_relative_to(root_resolved):
                continue
            zf.write(src, arcname=rel)
    return output_zip


def build_git_archive(repo_root: Path, output_zip: Path, ref: str = "HEAD") -> Path:
    """Create a release ZIP directly from committed git *ref* via ``git archive``."""
    output_zip.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        ["git", "-C", str(repo_root), "archive", "--format=zip", f"--output={output_zip}", ref],
        capture_output=True,
        text=True,
        check=True,
    )
    return output_zip


# Main command-line entry point for running this tool.
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate release cleanliness")
    parser.add_argument("--archive", type=Path, default=None, help="Optional release ZIP to check")
    parser.add_argument(
        "--build-archive",
        type=Path,
        default=None,
        help="Build a clean release ZIP from git ls-files and validate it",
    )
    parser.add_argument(
        "--git-archive",
        type=Path,
        default=None,
        help="Build a clean release ZIP from committed git HEAD using git archive and validate it",
    )
    args = parser.parse_args(argv)

    root = Path(__file__).resolve().parent.parent
    bad = check_git_tracked_clean(root)
    if bad:
        print(f"ERROR: Forbidden files tracked in git: {bad}", file=sys.stderr)
        return 1
    dockerignore = (root / ".dockerignore").read_text(encoding="utf-8").splitlines()
    if ".env" not in dockerignore or ".venv/" not in dockerignore or "venv/" not in dockerignore:
        print("ERROR: .dockerignore must exclude .env, .venv/, and venv/", file=sys.stderr)
        return 1

    if args.build_archive is not None:
        build_release_archive(root, args.build_archive)
        bad_built = check_release_archive(args.build_archive)
        if bad_built:
            print(f"ERROR: Built release archive invalid: {bad_built}", file=sys.stderr)
            return 1

    if args.git_archive is not None:
        build_git_archive(root, args.git_archive)
        bad_git = check_release_archive(args.git_archive)
        if bad_git:
            print(f"ERROR: Git release archive invalid: {bad_git}", file=sys.stderr)
            return 1

    if args.archive is not None:
        bad_zip = check_release_archive(args.archive)
        if bad_zip:
            print(f"ERROR: Forbidden files in release archive: {bad_zip}", file=sys.stderr)
            return 1

    print("Release artifact check passed: no .env, .venv, or runtime artifacts present.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

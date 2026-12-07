"""Verify no .env or .venv artifacts are tracked in git or present in release bundles."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

FORBIDDEN_NAMES = {".env", ".venv"}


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
        parts = set(Path(line.strip()).parts)
        if parts & FORBIDDEN_NAMES:
            bad.append(line.strip())
    return bad


def main() -> int:
    root = Path(__file__).resolve().parent.parent
    bad = check_git_tracked_clean(root)
    if bad:
        print(f"ERROR: Forbidden files tracked in git: {bad}", file=sys.stderr)
        return 1
    dockerignore = (root / ".dockerignore").read_text(encoding="utf-8").splitlines()
    if ".env" not in dockerignore or ".venv/" not in dockerignore:
        print("ERROR: .dockerignore must exclude .env and .venv/", file=sys.stderr)
        return 1
    print("Release artifact check passed: no .env or .venv tracked/packaged.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

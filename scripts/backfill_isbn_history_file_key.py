"""Backfill legacy SHA2(FILE_NAME) FILE_KEY rows in tab_isbn_history_nielsen (#22).

Safe by default:
- Runs in --dry-run mode unless --apply is explicitly supplied.
- Classifies each legacy row as matched, unmatched, or ambiguous.
- Never modifies unmatched or ambiguous rows (including unique-key collisions).
- Idempotent: running twice produces 0 additional updates.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import mysql.connector

_SRC = Path(__file__).resolve().parents[1] / "src"
if str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

from onix_automation.adapters.base import compute_idempotency_key  # noqa: E402
from onix_automation.config import BusinessDbConfig, DbConfig, load_env  # noqa: E402
from onix_automation.db import create_direct_connection  # noqa: E402
from onix_automation.tables import TAB_FILE_ITEMS, TAB_FTP_FILES  # noqa: E402


@dataclass
class BackfillReport:
    """JSON-serializable summary of a legacy FILE_KEY backfill pass."""

    dry_run: bool
    matched_files: int = 0
    matched_rows: int = 0
    unmatched_files: int = 0
    unmatched_rows: int = 0
    ambiguous_files: int = 0
    ambiguous_rows: int = 0
    rows_updated: int = 0
    unmatched_names: list[str] | None = None
    ambiguous_names: list[str] | None = None


def _sha256_name(file_name: str) -> str:
    return hashlib.sha256(file_name.encode("utf-8")).hexdigest()


def _load_tracking_keys(
    tracking_conn: Any, *, component_name: str = "ONIX_ENGINE"
) -> dict[str, set[str]]:
    """Map item basename -> set of computed content-based idempotency keys."""
    cur = tracking_conn.cursor()
    try:
        cur.execute(
            f"SELECT fi.NAME, ff.CHECKSUM, fi.PATH_HASH, fi.CHECKSUM "
            f"FROM {TAB_FILE_ITEMS} fi "
            f"JOIN {TAB_FTP_FILES} ff ON ff.FILE_ID = fi.FILE_ID "
            "WHERE fi.KIND IN ('ADD', 'UPD', 'XML') "
            "AND ff.CHECKSUM IS NOT NULL AND ff.CHECKSUM <> '' "
            "AND fi.PATH_HASH IS NOT NULL AND fi.PATH_HASH <> '' "
            "AND fi.CHECKSUM IS NOT NULL AND fi.CHECKSUM <> ''"
        )
        mapping: dict[str, set[str]] = {}
        for name, zip_ck, path_hash, item_ck in cur.fetchall():
            base = os.path.basename(str(name))
            if not base:
                continue
            key = compute_idempotency_key(
                source_zip_checksum=str(zip_ck),
                item_path_hash=str(path_hash),
                item_content_checksum=str(item_ck),
                component_name=component_name,
            )
            mapping.setdefault(base, set()).add(key)
        return mapping
    finally:
        cur.close()


def run_backfill(
    tracking_conn: Any,
    business_conn: Any,
    *,
    apply: bool = False,
    component_name: str = "ONIX_ENGINE",
) -> BackfillReport:
    """Backfill legacy FILE_KEY=SHA2(FILE_NAME, 256) rows safely and idempotently."""
    report = BackfillReport(
        dry_run=not apply,
        unmatched_names=[],
        ambiguous_names=[],
    )
    key_map = _load_tracking_keys(tracking_conn, component_name=component_name)

    cur = business_conn.cursor()
    try:
        cur.execute(
            "SELECT FILE_NAME, FILE_KEY, COUNT(*) "
            "FROM tab_isbn_history_nielsen "
            "WHERE FILE_KEY = SHA2(FILE_NAME, 256) "
            "GROUP BY FILE_NAME, FILE_KEY "
            "ORDER BY FILE_NAME"
        )
        legacy_groups = cur.fetchall()

        to_update: list[tuple[str, str, str]] = []
        for raw_name, raw_old_key, raw_cnt in legacy_groups:
            file_name = str(raw_name)
            old_key = str(raw_old_key)
            row_cnt = int(raw_cnt)
            # Confirm old_key matches SHA-256 of basename
            if old_key != _sha256_name(file_name):
                continue

            candidates = key_map.get(file_name, set())
            if not candidates:
                report.unmatched_files += 1
                report.unmatched_rows += row_cnt
                assert report.unmatched_names is not None
                report.unmatched_names.append(file_name)
                continue
            if len(candidates) > 1:
                report.ambiguous_files += 1
                report.ambiguous_rows += row_cnt
                assert report.ambiguous_names is not None
                report.ambiguous_names.append(file_name)
                continue

            new_key = next(iter(candidates))
            if new_key == old_key:
                continue

            # Guard against colliding with an already-inserted row using new_key
            cur.execute(
                "SELECT 1 FROM tab_isbn_history_nielsen h_old "
                "JOIN tab_isbn_history_nielsen h_new "
                "  ON h_new.ISBN13 = h_old.ISBN13 AND h_new.FILE_KEY = %s "
                "WHERE h_old.FILE_NAME = %s AND h_old.FILE_KEY = %s "
                "LIMIT 1",
                (new_key, file_name, old_key),
            )
            if cur.fetchone() is not None:
                report.ambiguous_files += 1
                report.ambiguous_rows += row_cnt
                assert report.ambiguous_names is not None
                report.ambiguous_names.append(file_name)
                continue

            report.matched_files += 1
            report.matched_rows += row_cnt
            to_update.append((new_key, file_name, old_key))

        if apply and to_update:
            for new_key, file_name, old_key in to_update:
                cur.execute(
                    "UPDATE tab_isbn_history_nielsen "
                    "SET FILE_KEY = %s "
                    "WHERE FILE_NAME = %s AND FILE_KEY = %s",
                    (new_key, file_name, old_key),
                )
                report.rows_updated += int(cur.rowcount or 0)
            business_conn.commit()
    finally:
        cur.close()
    return report


def _connect_business_db(bcfg: BusinessDbConfig) -> Any:
    kwargs: dict[str, Any] = {
        "host": bcfg.host,
        "port": bcfg.port,
        "database": bcfg.database,
        "user": bcfg.user,
        "password": bcfg.password,
        "charset": "utf8mb4",
        "use_unicode": True,
        "autocommit": False,
        "time_zone": "+00:00",
    }
    if bcfg.ssl_ca:
        kwargs["ssl_ca"] = bcfg.ssl_ca
        kwargs["ssl_verify_cert"] = True
        kwargs["ssl_verify_identity"] = bcfg.ssl_verify_identity
    return mysql.connector.connect(**kwargs)


def main(argv: list[str] | None = None) -> int:
    load_env()
    parser = argparse.ArgumentParser(
        description="Backfill legacy SHA2(FILE_NAME) FILE_KEY rows in tab_isbn_history_nielsen."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--dry-run",
        action="store_true",
        help="Report matched/unmatched/ambiguous rows without modifying data (default).",
    )
    group.add_argument(
        "--apply",
        action="store_true",
        help="Apply FILE_KEY updates for unambiguously matched rows only.",
    )
    args = parser.parse_args(argv)
    apply_changes = bool(args.apply)

    db_cfg = DbConfig.from_env(prefer_migrator=True)
    biz_cfg = BusinessDbConfig.from_env_optional()
    if biz_cfg is None:
        print("BUSINESS_DB_* configuration is required", file=sys.stderr)
        return 2

    t_conn = create_direct_connection(db_cfg)
    b_conn = _connect_business_db(biz_cfg)
    try:
        rep = run_backfill(t_conn, b_conn, apply=apply_changes)
        print(json.dumps(asdict(rep), indent=2))
        return 0
    finally:
        b_conn.close()
        t_conn.close()


if __name__ == "__main__":
    raise SystemExit(main())

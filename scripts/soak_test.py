"""Reproducible long-running stability & fault-injection soak test for ONIX FTP Automation.

Usage (2-hour staging soak against isolated test DB + local dummy FTP):
    python scripts/soak_test.py --duration-seconds 7200 --fault-every 5

Usage (quick 5-second smoke check):
    python scripts/soak_test.py --duration-seconds 5 --work-dir ./storage/soak_tmp
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import tracemalloc
import zipfile
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import FTPHandler
from pyftpdlib.servers import FTPServer

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from onix_automation.cleanup import run_cleanup  # noqa: E402
from onix_automation.config import (  # noqa: E402
    AppConfig,
    ComponentConfig,
    DbConfig,
    EmailConfig,
    FtpConfig,
    OperationalConfig,
    OrchestratorConfig,
    ScanScheduleConfig,
    StorageConfig,
    ZipValidationConfig,
)
from onix_automation.db import DatabaseManager  # noqa: E402
from onix_automation.errors import RetryableError  # noqa: E402
from onix_automation.migrations import MigrationRunner  # noqa: E402
from onix_automation.scanner import create_automation_run  # noqa: E402
from onix_automation.worker import Worker, cleanup_orphaned_runs  # noqa: E402


@dataclass
class SoakMetrics:
    """Summary metrics collected during a soak test run."""

    duration_seconds: float
    cycles_completed: int
    files_processed: int
    injected_faults: int
    recovered_errors: int
    unexpected_errors: int
    start_threads: int
    end_threads: int
    peak_tracemalloc_mb: float
    stuck_running_files: int
    stuck_running_runs: int


def _make_sample_zip(path: Path, seq: int) -> None:
    """Create a valid minimal ONIX ZIP archive for soak cycles."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            f"onix_{seq:05d}.add",
            f'<?xml version="1.0" encoding="UTF-8"?>'
            f'<ONIXMessage release="3.0"><Product><RecordReference>SOAK-{seq}</RecordReference>'
            f"</Product></ONIXMessage>",
        )


def _start_local_ftp(ftp_root: Path) -> tuple[FTPServer, threading.Thread, int]:
    """Start an isolated local pyftpdlib server on an ephemeral port."""
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True, exist_ok=True)
    auth = DummyAuthorizer()
    auth.add_user("soak", "SoakPass!1234", str(ftp_root), perm="elradfmwMT")
    handler = FTPHandler
    handler.authorizer = auth
    server = FTPServer(("127.0.0.1", 0), handler)
    port = int(server.socket.getsockname()[1])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, port


def _build_soak_config(
    work_dir: Path,
    *,
    ftp_port: int,
    db_host: str,
    db_port: int,
    db_name: str,
    db_user: str,
    db_password: str,
) -> AppConfig:
    """Build an isolated AppConfig pointing only to work_dir, local FTP, and test DB."""
    return AppConfig(
        db=DbConfig(
            host=db_host,
            port=db_port,
            database=db_name,
            user=db_user,
            password=db_password,
            pool_size=5,
            connect_timeout=5,
            lock_retry_attempts=3,
            lock_retry_base_seconds=0.05,
            migration_lock_timeout=10,
        ),
        ftp=FtpConfig(
            host="127.0.0.1",
            port=ftp_port,
            user="soak",
            password="SoakPass!1234",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=False,
            tls_ca_file=None,
            timeout=10,
            time_source="auto",
            list_timezone="UTC",
            scan_max_seconds=30,
            warn_file_count=5000,
        ),
        orch=OrchestratorConfig(
            max_retries=2,
            backoff_base=1,
            backoff_cap=5,
            lease_timeout_seconds=30,
            heartbeat_seconds=2,
            heartbeat_fail_limit_seconds=6,
            stable_check_seconds=0,
            stable_age_seconds=0,
            ordering_mode="skip_blocked",
        ),
        storage=StorageConfig(
            download_dir=work_dir / "downloads",
            extracted_dir=work_dir / "extracted",
            archive_dir=work_dir / "archive",
            log_dir=work_dir / "logs",
            min_free_disk_bytes=0,
        ),
        zip_val=ZipValidationConfig(10_000_000, 512, 255, 100, 10_000_000, 100.0, 1024),
        components=ComponentConfig(
            ("*.dd", "*.add"),
            ("*.upd", "*.xml"),
            ("ADD", "XML", "DD", "UPD"),
            "onix_automation.adapters.stubs.StubCodeUpdaterAdapter",
            "onix_automation.adapters.stubs.StubOnixEngineAdapter",
            ("ADD", "DD"),
            ("XML", "UPD"),
            False,
            30,
            True,
            True,
            True,
        ),
        ops=OperationalConfig(
            max_files_per_run=20,
            remote_action="none",
            remote_archive_dir="/archive",
            archive_retention_days=1,
            event_retention_days=1,
            cleanup_interval_seconds=60,
            health_max_failed_scans=5,
            download_poll_interval_seconds=1800,
            require_archive_before_complete=True,
            clean_extracted_on_success=True,
            health_max_idle_hours=24,
            alert_webhook_url=None,
            log_level="INFO",
            log_format="text",
        ),
        business_db=None,
        scan_schedule=ScanScheduleConfig(("10:00", "14:00", "18:00"), "Asia/Kolkata", 10, 60),
        email=EmailConfig(
            False,
            True,
            "smtp.gmail.com",
            587,
            "",
            "",
            "mail.bookswagon.in",
            587,
            "pradeep.jaiswal@bookswagon.in",
            "",
            "pradeep.jaiswal@bookswagon.in",
            (),
            (),
            (),
            30,
            True,
        ),
    )


def run_soak(
    *,
    duration_seconds: float,
    cycle_sleep_seconds: float,
    fault_every: int,
    work_dir: Path,
    db_host: str,
    db_port: int,
    db_name: str,
    db_user: str,
    db_password: str,
    run_migrations: bool = False,
    migrator_user: str | None = None,
    migrator_password: str | None = None,
) -> SoakMetrics:
    """Execute bounded soak loop with periodic fault injection and resource checks."""
    tracemalloc.start()
    start_threads = threading.active_count()
    ftp_root = work_dir / "ftp_root"
    server, thread, ftp_port = _start_local_ftp(ftp_root)

    cfg = _build_soak_config(
        work_dir,
        ftp_port=ftp_port,
        db_host=db_host,
        db_port=db_port,
        db_name=db_name,
        db_user=db_user,
        db_password=db_password,
    )
    if run_migrations:
        mig_cfg = DbConfig(
            host=db_host,
            port=db_port,
            database=db_name,
            user=migrator_user or db_user,
            password=migrator_password or db_password,
            pool_size=2,
            connect_timeout=5,
            lock_retry_attempts=3,
            lock_retry_base_seconds=0.05,
            migration_lock_timeout=10,
        )
        MigrationRunner(mig_cfg, PROJECT_ROOT / "db" / "migrations").run()
    db = DatabaseManager(cfg.db)
    cleanup_orphaned_runs(db, lease_timeout_seconds=cfg.orch.lease_timeout_seconds)

    cycles = 0
    files_processed = 0
    injected_faults = 0
    recovered_errors = 0
    unexpected_errors = 0
    start_mono = time.monotonic()

    try:
        while time.monotonic() - start_mono < duration_seconds:
            cycles += 1
            zip_path = ftp_root / "incoming" / f"ONIX_SOAK_{cycles:05d}.zip"
            _make_sample_zip(zip_path, cycles)
            old_ts = datetime.now(UTC).timestamp() - 60
            os.utime(zip_path, (old_ts, old_ts))

            worker = Worker(cfg, db)
            if fault_every > 0 and cycles % fault_every == 0:
                injected_faults += 1
                orig_dl = None
                try:
                    from onix_automation.ftp_client import FtpClient

                    orig_dl = FtpClient.download_file

                    def _fail_once(*_args: Any, **_kwargs: Any) -> None:
                        raise RetryableError("Injected soak FTP disconnect")

                    FtpClient.download_file = _fail_once  # type: ignore[method-assign]
                    run_id, run_ref = create_automation_run(db)
                    worker.run_once(run_id=run_id, run_reference=run_ref)
                except RetryableError:
                    recovered_errors += 1
                except Exception:
                    unexpected_errors += 1
                finally:
                    if orig_dl is not None:
                        from onix_automation.ftp_client import FtpClient

                        FtpClient.download_file = orig_dl  # type: ignore[method-assign]
            else:
                try:
                    run_id, run_ref = create_automation_run(db)
                    summary = worker.run_once(run_id=run_id, run_reference=run_ref)
                    files_processed += summary.files_completed
                except Exception:
                    unexpected_errors += 1

            if cycles % 10 == 0:
                run_cleanup(cfg, db, dry_run=False)

            if cycle_sleep_seconds > 0:
                time.sleep(cycle_sleep_seconds)

        with db.connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute("SELECT COUNT(*) FROM ftp_files WHERE status = 'RUNNING'")
                stuck_files = int(cur.fetchone()[0])
                cur.execute("SELECT COUNT(*) FROM scan_runs WHERE status = 'RUNNING'")
                stuck_runs = int(cur.fetchone()[0])
            finally:
                cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2.0)

    _curr, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    return SoakMetrics(
        duration_seconds=round(time.monotonic() - start_mono, 2),
        cycles_completed=cycles,
        files_processed=files_processed,
        injected_faults=injected_faults,
        recovered_errors=recovered_errors,
        unexpected_errors=unexpected_errors,
        start_threads=start_threads,
        end_threads=threading.active_count(),
        peak_tracemalloc_mb=round(peak / (1024 * 1024), 2),
        stuck_running_files=stuck_files,
        stuck_running_runs=stuck_runs,
    )


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for reproducible soak testing."""
    parser = argparse.ArgumentParser(description="ONIX FTP Automation stability soak test")
    parser.add_argument("--duration-seconds", type=float, default=7200.0)
    parser.add_argument("--cycle-sleep-seconds", type=float, default=2.0)
    parser.add_argument("--fault-every", type=int, default=5)
    parser.add_argument("--work-dir", type=Path, default=None)
    parser.add_argument("--db-host", default=os.getenv("DB_HOST", "127.0.0.1"))
    parser.add_argument("--db-port", type=int, default=int(os.getenv("DB_PORT", "3306")))
    parser.add_argument("--db-name", default="onix_tracking_stage2_test")
    parser.add_argument("--db-user", default=os.getenv("SOAK_DB_USER", "onix_app_s2"))
    parser.add_argument("--db-password", default=os.getenv("SOAK_DB_PASSWORD", "S2App!Pass#2026"))
    parser.add_argument("--migrate", action="store_true")
    parser.add_argument(
        "--migrator-user", default=os.getenv("DB_MIGRATOR_USER", "onix_migrator_s2")
    )
    parser.add_argument(
        "--migrator-password", default=os.getenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026")
    )
    args = parser.parse_args(argv)

    created_tmp = args.work_dir is None
    work_dir = args.work_dir or Path(tempfile.mkdtemp(prefix="onix_soak_"))
    try:
        metrics = run_soak(
            duration_seconds=args.duration_seconds,
            cycle_sleep_seconds=args.cycle_sleep_seconds,
            fault_every=args.fault_every,
            work_dir=work_dir,
            db_host=args.db_host,
            db_port=args.db_port,
            db_name=args.db_name,
            db_user=args.db_user,
            db_password=args.db_password,
            run_migrations=args.migrate,
            migrator_user=args.migrator_user,
            migrator_password=args.migrator_password,
        )
        print(json.dumps(asdict(metrics), indent=2))
        return 0 if metrics.unexpected_errors == 0 and metrics.stuck_running_runs == 0 else 1
    finally:
        if created_tmp:
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())

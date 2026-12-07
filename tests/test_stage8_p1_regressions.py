"""Stage 8 P1 regression tests: P1-5, P1-6, P1-7."""

from __future__ import annotations

import logging
import os
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from scripts.check_release_clean import check_git_tracked_clean
from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

from onix_automation.config import AppConfig, OrchestratorConfig, warn_unknown_env_vars
from onix_automation.db import DatabaseManager
from onix_automation.errors import ConfigError
from onix_automation.ftp_client import RemoteFileInfo
from onix_automation.lock import LockManager
from onix_automation.main import evaluate_healthcheck
from onix_automation.main import main as cli_main
from onix_automation.scanner import create_automation_run, scan_and_register


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


# ---------------------------------------------------------------------------
# P1-5: DB_MIGRATOR_*, LEASE_TIMEOUT_SECONDS truth, unknown env var warnings
# ---------------------------------------------------------------------------
@pytest.mark.mysql_integration
def test_p1_5a_migrate_uses_db_migrator_creds(monkeypatch: pytest.MonkeyPatch) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_PORT", "3306")
    monkeypatch.setenv("DB_NAME", "onix_tracking_stage2_test")
    monkeypatch.setenv("DB_USER", "onix_app_s2")
    monkeypatch.setenv("DB_PASSWORD", "S2App!Pass#2026")
    monkeypatch.setenv("DB_MIGRATOR_USER", "onix_migrator_s2")
    monkeypatch.setenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026")

    assert cli_main(["migrate"]) == 0


@pytest.mark.mysql_integration
def test_p1_5b_lease_timeout_single_source_of_truth_takeover(tmp_path: Path) -> None:
    """LEASE_TIMEOUT_SECONDS=10 takes over killed worker in ~10s even if DB column is 300."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = _make_app_cfg(tmp_path, ftp_port=_free_port())
    short_orch = OrchestratorConfig(
        max_retries=3,
        backoff_base=1,
        backoff_cap=5,
        lease_timeout_seconds=10,
        heartbeat_seconds=1,
        heartbeat_fail_limit_seconds=4,
        stable_check_seconds=0,
        stable_age_seconds=0,
        ordering_mode="skip_blocked",
    )
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # Force DB column to 300 so only env LEASE_TIMEOUT_SECONDS=10 can trigger takeover
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE automation_lock SET lease_timeout_seconds = 300 "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()

        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, "
                "discovered_at, file_status, dedupe_key) "
                "VALUES (%s, 'lease.zip', '/incoming/lease.zip', 100, "
                "UTC_TIMESTAMP(), 'QUEUED', %s)",
                (run_id, "b" * 64),
            )
            fid = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (fid,),
            )
            conn.commit()
            cur.close()

        # Worker 1 acquires lock in a subprocess, then is hard-killed (kill -9 / TerminateProcess)
        env = dict(os.environ)
        env.update(
            {
                "ONIX_SKIP_DOTENV": "1",
                "APP_ENV": "test",
                "PYTHONPATH": str(Path(__file__).resolve().parent.parent / "src"),
                "DB_HOST": app_cfg.db.host,
                "DB_PORT": str(app_cfg.db.port),
                "DB_NAME": app_cfg.db.database,
                "DB_USER": app_cfg.db.user,
                "DB_PASSWORD": app_cfg.db.password,
            }
        )
        script = (
            "import time; "
            "from onix_automation.config import DbConfig, OrchestratorConfig; "
            "from onix_automation.db import DatabaseManager; "
            "from onix_automation.lock import LockManager; "
            "db = DatabaseManager(DbConfig.from_env()); "
            "orch = OrchestratorConfig(3,1,5,10,1,4,0,0,'skip_blocked'); "
            f"LockManager(db, orch, worker_id='dead-w1').acquire_and_pick(run_id={run_id}); "
            "time.sleep(30)"
        )
        proc = subprocess.Popen([sys.executable, "-c", script], env=env)
        try:
            deadline = time.monotonic() + 10.0
            locked = False
            while time.monotonic() < deadline:
                with db.connection() as conn:
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT lock_status FROM automation_lock "
                        "WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
                    )
                    locked = cur.fetchone()[0] == "LOCKED"
                    cur.close()
                if locked:
                    break
                time.sleep(0.1)
            assert locked
        finally:
            proc.kill()
            proc.wait(timeout=5)

        # Before 10s, worker 2 cannot steal; after ~10s, worker 2 takes over!
        lm2 = LockManager(db, short_orch, worker_id="live-w2")
        assert lm2.acquire_and_pick(run_id=run_id) is None

        time.sleep(11.5)
        # First call after lease expiry recovers dead-w1 (schedules retry in backoff_base=1s)
        lm2.acquire_and_pick(run_id=run_id)
        time.sleep(1.5)
        acq2 = lm2.acquire_and_pick(run_id=run_id)
        assert acq2 is not None
        assert acq2.worker_id == "live-w2"
    finally:
        _cleanup_db(db)


def test_p1_5c_warn_unknown_db_ftp_lease_env_vars(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("FTP_TIMOUT", "10")
    monkeypatch.setenv("DB_FOO", "bar")
    monkeypatch.setenv("LEASE_BAR", "1")
    with caplog.at_level(logging.WARNING):
        unknown = warn_unknown_env_vars()
    assert set(unknown) >= {"DB_FOO", "FTP_TIMOUT", "LEASE_BAR"}
    assert "FTP_TIMOUT" in caplog.text


# ---------------------------------------------------------------------------
# P1-6: Clock skew warning/offset + silent-idle & consecutive-failed healthcheck
# ---------------------------------------------------------------------------
@pytest.mark.mysql_integration
def test_p1_6_clock_skew_warning_offset_and_healthcheck_states(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = _make_app_cfg(tmp_path, ftp_port=_free_port())
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # 2h ahead minus 30s -> without offset: +7170s future; with -7200s offset: 30s old (>=10s)
        future_dt = datetime.now(UTC) + timedelta(hours=2) - timedelta(seconds=30)
        entry = RemoteFileInfo(
            name="future.zip",
            remote_path="/incoming/future.zip",
            size=1024,
            modified_at=future_dt,
            time_source="mdtm",
        )
        ftp_mock = MagicMock()
        ftp_mock.list_files.return_value = [entry]

        # 1. Without offset: warns FTP clock skew, skips file, healthcheck flags warning
        run1_id, _ = create_automation_run(db)
        with caplog.at_level(logging.WARNING):
            res1 = scan_and_register(db, ftp_mock, run_id=run1_id, orch_cfg=app_cfg.orch)
        assert res1.newly_registered == 0
        assert res1.clock_skew_count == 1
        assert "FTP clock skew suspected" in caplog.text

        code, payload = evaluate_healthcheck(app_cfg, db)
        assert code == 1
        assert "ftp_clock_skew_suspected" in payload["warnings"]

        # 2. With FTP_CLOCK_OFFSET_SECONDS=-7200: corrects age -> registers file, skew=0
        run2_id, _ = create_automation_run(db)
        res2 = scan_and_register(
            db,
            ftp_mock,
            run_id=run2_id,
            orch_cfg=app_cfg.orch,
            ftp_clock_offset_seconds=-7200,
        )
        assert res2.newly_registered == 1
        assert res2.clock_skew_count == 0

        # 3. scan_sees_nothing warning when entries > 0, discovered=0, and old QUEUED exists
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE ftp_file_registry "
                "SET discovered_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 48 HOUR)"
            )
            run3_id, _ = create_automation_run(db)
            cur.execute(
                "UPDATE automation_runs "
                "SET run_status = 'COMPLETED', completed_at = UTC_TIMESTAMP(), "
                "ftp_entries_seen = 3, files_discovered = 0, clock_skew_count = 0 "
                "WHERE run_id = %s",
                (run3_id,),
            )
            conn.commit()
            cur.close()

        code3, payload3 = evaluate_healthcheck(app_cfg, db)
        assert code3 == 1
        assert "scan_sees_nothing" in payload3["warnings"]

        # 4. consecutive_failed_scans critical
        with db.connection() as conn:
            cur = conn.cursor()
            for i in range(app_cfg.ops.health_max_failed_scans):
                cur.execute(
                    "INSERT INTO automation_runs (run_reference, run_status, started_at, "
                    "completed_at, error_message) "
                    "VALUES (%s, 'FAILED', UTC_TIMESTAMP(), UTC_TIMESTAMP(), 'ftp down')",
                    (f"RUN-FAIL-{i}",),
                )
            conn.commit()
            cur.close()

        code4, payload4 = evaluate_healthcheck(app_cfg, db)
        assert code4 == 2
        assert "consecutive_failed_scans" in payload4["criticals"]
    finally:
        _cleanup_db(db)


# ---------------------------------------------------------------------------
# P1-7: APP_ENV required, production guards, compose/Dockerfile/release checks
# ---------------------------------------------------------------------------
def test_p1_7_app_env_required_and_production_guards(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """run-once/daemon exit 2 when APP_ENV missing; conftest APP_ENV=test does not mask prod."""
    monkeypatch.delenv("APP_ENV", raising=False)
    assert cli_main(["run-once"]) == 2
    assert cli_main(["daemon"]) == 2

    # Explicitly test APP_ENV=production guards
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "db.internal")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)

    with caplog.at_level(logging.ERROR):
        cfg = AppConfig.from_env()
    assert cfg.db.user == "onix_app"
    assert "ALERT_WEBHOOK_URL is unset in production" in caplog.text

    # Reject ONIX_SKIP_DOTENV=1 in production
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "1")
    with pytest.raises(ConfigError, match="ONIX_SKIP_DOTENV"):
        AppConfig.from_env()
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")

    # Reject weak / default passwords in production
    for weak in ("root_secret", "onix_app_password", "change_me_123456", "short"):
        monkeypatch.setenv("DB_PASSWORD", weak)
        with pytest.raises(ConfigError, match="DB_PASSWORD"):
            AppConfig.from_env()
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")

    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    with pytest.raises(ConfigError, match="FTP_PASSWORD"):
        AppConfig.from_env()


def test_p1_7_docker_gitattributes_and_release_clean_check() -> None:
    root = Path(__file__).resolve().parent.parent
    assert check_git_tracked_clean(root) == []

    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    assert 'profiles: ["dev"]' in compose
    assert "stop_grace_period: 120s" in compose
    assert "MYSQL_ROOT_PASSWORD is required" in compose
    assert "DB_PASSWORD is required" in compose
    assert "healthcheck:" in compose

    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM python:3.12.10-slim" in dockerfile
    assert "PYTHONHASHSEED=0" in dockerfile
    assert "COPY tests/" not in dockerfile

    gitattrs = (root / ".gitattributes").read_text(encoding="utf-8")
    for pat in ("*.sh", "Dockerfile", "*.sql", "*.yml"):
        assert pat in gitattrs

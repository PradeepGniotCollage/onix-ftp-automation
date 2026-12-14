"""Regression tests for Stage 22 focused production-readiness fixes (Items 1-9)."""

from __future__ import annotations

import os
import sys
import threading
import time
import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.check_release_clean import check_release_archive
from scripts.check_release_clean import main as release_main

from onix_automation.config import EmailConfig
from onix_automation.db import DatabaseManager
from onix_automation.email_notifier import validate_internal_sender_config
from onix_automation.main import _wait_for_cycle_or_shutdown, evaluate_healthcheck
from onix_automation.queue import build_pick_query, pick_next_candidate
from tests.test_stage18_bugfixes import _cleanup_db, _make_cfg


def test_stage22_1_ci_consolidated_no_hardcoded_passwords() -> None:
    """Single consolidated CI workflow uses ephemeral generated passwords, not hardcoded ones."""
    wf_dir = Path(".github/workflows")
    assert (wf_dir / "ci.yml").is_file()
    assert not (wf_dir / "mysql-integration.yml").exists()
    ci_text = (wf_dir / "ci.yml").read_text(encoding="utf-8")
    assert "openssl rand -hex 16" in ci_text
    assert "S2App!Pass#2026" not in ci_text
    assert "ci_app_password" not in ci_text


def test_stage22_2_email_notifier_uses_allowlists_no_hardcoded_sender() -> None:
    """email_notifier.py validates via EMAIL_ALLOWED_SENDER and SMTP_ALLOWED_HOST."""
    src = Path("src/onix_automation/email_notifier.py").read_text(encoding="utf-8")
    assert "MANDATORY_SENDER_EMAIL" not in src
    assert "MANDATORY_SMTP_SERVER" not in src

    cfg = EmailConfig(
        enabled=True,
        test_mode=False,
        internal_smtp_server="smtp.custom.org",
        internal_smtp_port=587,
        internal_email_user="alerts@custom.org",
        internal_email_pass="StrongPass#2026",
        email_from="alerts@custom.org",
        email_to=("ops@custom.org",),
        smtp_use_tls=True,
    )
    assert validate_internal_sender_config(cfg) is None

    restricted = EmailConfig(
        enabled=True,
        test_mode=False,
        internal_smtp_server="smtp.custom.org",
        internal_smtp_port=587,
        internal_email_user="alerts@custom.org",
        internal_email_pass="StrongPass#2026",
        email_from="alerts@custom.org",
        email_to=("ops@custom.org",),
        smtp_use_tls=True,
        allowed_sender="only@custom.org",
    )
    assert "Unauthorized" in (validate_internal_sender_config(restricted) or "")


def test_stage22_3_b9_healthcheck_active_worker_vs_stuck() -> None:
    """Active worker with fresh heartbeat prevents false daemon_loop_stale; stuck still alerts."""
    app_cfg = MagicMock()
    app_cfg.orch.lease_timeout_seconds = 300
    app_cfg.orch.ordering_mode = "skip_blocked"
    app_cfg.ops.health_max_idle_hours = 24
    app_cfg.ops.health_max_failed_scans = 5

    def _run_hc(hb_tuple: tuple[int, str, int, int]) -> tuple[int, dict]:
        db = MagicMock()
        cur = MagicMock()
        conn = MagicMock()
        conn.cursor.return_value = cur
        db.connection.return_value.__enter__.return_value = conn
        db.connection.return_value.__exit__.return_value = False
        last_sql = {"sql": ""}
        cur.execute.side_effect = lambda sql, _p=None: last_sql.__setitem__("sql", sql)

        def _fetchone():
            s = last_sql["sql"]
            if "last_loop_at" in s:
                return hb_tuple
            if "MAX(completed_at)" in s:
                return (100,)
            if "FROM scan_runs" in s or "FROM app_locks" in s:
                return None
            return (0,)

        cur.fetchone.side_effect = _fetchone
        cur.fetchall.return_value = [("COMPLETED",)]
        return evaluate_healthcheck(app_cfg, db)

    # Active healthy worker (last_loop_at=900s old, LOCKED, heartbeat_at=10s <= lease 300s) -> OK
    code_ok, payload_ok = _run_hc((900, "LOCKED", 10, 300))
    assert code_ok == 0
    assert payload_ok["criticals"] == []

    # Released / idle daemon with stale last_loop_at=900s -> CRITICAL
    code_bad, payload_bad = _run_hc((900, "RELEASED", 900, 300))
    assert code_bad == 2
    assert any(c.startswith("daemon_loop_stale:") for c in payload_bad["criticals"])


def test_stage22_4_sigterm_shutdown_aborts_active_child_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Setting shutdown_event aborts active CliAdapter child process immediately."""
    from onix_automation.errors import LockLostError
    from onix_automation.steps import StepContext
    from onix_automation.steps._component_runner import run_component_step
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    script = tmp_path / "slow_child.py"
    script.write_text("import time; time.sleep(30)\n", encoding="utf-8")
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" "{script}"')

    ext_dir = tmp_path / "extracted" / "5"
    ext_dir.mkdir(parents=True)
    (ext_dir / "item.upd").write_text("<ONIXMessage/>", encoding="utf-8")

    app_cfg = _make_app_cfg(tmp_path)
    db = MagicMock()

    def _run(fn, *, operation_name="op"):
        if operation_name.endswith("_prepare_items"):
            return [(50, "item.upd", "UPD", "item.upd", "h1", "c1")]
        return None

    db.run_with_retry.side_effect = _run

    shutdown_ev = threading.Event()
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=MagicMock(),
        ftp_client=None,
        run_id=1,
        process_id=5,
        file_id=5,
        fencing_token=1,
        remote_file_name="x.upd.zip",
        remote_file_path="/incoming/x.upd.zip",
        expected_file_size=10,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        shutdown_event=shutdown_ev,
    )

    def _trigger_shutdown() -> None:
        time.sleep(0.3)
        shutdown_ev.set()

    t = threading.Thread(target=_trigger_shutdown, daemon=True)
    t.start()
    started = time.monotonic()
    with pytest.raises((Exception, LockLostError)):
        run_component_step(
            ctx,
            component_name="ONIX_ENGINE",
            adapter_path="onix_automation.adapters.cli.CliAdapter",
            accepted_types_order=("UPD",),
        )
    elapsed = time.monotonic() - started
    t.join(timeout=1.0)
    assert elapsed < 5.0


def test_stage22_5_release_build_archive_clean(tmp_path: Path) -> None:
    """check_release_clean.py --build-archive creates a clean ZIP with .env.example."""
    out_zip = tmp_path / "release_test.zip"
    rc = release_main(["--build-archive", str(out_zip)])
    assert rc == 0
    assert out_zip.is_file()
    assert check_release_archive(out_zip) == []
    with zipfile.ZipFile(out_zip, "r") as zf:
        names = set(zf.namelist())
    assert ".env.example" in names
    assert ".env" not in names
    assert not any(n.startswith((".git/", ".venv/", "storage/")) for n in names)


@pytest.mark.mysql_integration
def test_stage22_6_b6_queue_date_seq_daily_reset_mysql(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B6: MySQL queue selection orders by date_seq (daily reset) and ADD before UPD."""
    assert "REGEXP_SUBSTR" in build_pick_query("skip_blocked", key_mode="date_seq")
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    cfg = _make_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)
    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO scan_runs (run_ref, status, started_at) "
                "VALUES ('RUN-B6-SQL', 'RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(cur.lastrowid)
            entries = [
                ("760725_20260515_00001.upd.zip", 1),
                ("760725_20260514_00005.upd.zip", 5),
                ("760725_20260514_00005.add.zip", 5),
            ]
            for fname, seq in entries:
                cur.execute(
                    "INSERT INTO ftp_files "
                    "(run_id, file_name, file_path, file_size, file_seq, found_at, "
                    "file_status, status, retries, max_retries, dedupe_key) "
                    "VALUES (%s, %s, %s, 10, %s, UTC_TIMESTAMP(), 'QUEUED', 'QUEUED', 0, 2, %s)",
                    (run_id, fname, f"/incoming/{fname}", seq, f"dk-{fname}"),
                )
            conn.commit()

            picked_order: list[str] = []
            for _ in range(3):
                cand = pick_next_candidate(cur, "skip_blocked", key_mode="date_seq")
                assert cand is not None
                picked_order.append(cand.remote_file_name)
                cur.execute(
                    "UPDATE ftp_files SET status = 'COMPLETED' WHERE file_id = %s",
                    (cand.file_id,),
                )
            conn.commit()
            cur.close()

        assert picked_order == [
            "760725_20260514_00005.add.zip",
            "760725_20260514_00005.upd.zip",
            "760725_20260515_00001.upd.zip",
        ]
    finally:
        _cleanup_db(db)


def test_stage22_7_b10_wake_event_immediate_wakeup() -> None:
    """_wait_for_cycle_or_shutdown wakes immediately when wake_event is set."""
    shutdown_ev = threading.Event()
    wake_ev = threading.Event()

    def _trigger() -> None:
        time.sleep(0.1)
        wake_ev.set()

    t = threading.Thread(target=_trigger, daemon=True)
    t.start()
    started = time.monotonic()
    _wait_for_cycle_or_shutdown(shutdown_ev, wake_ev, 1800.0)
    elapsed = time.monotonic() - started
    t.join(timeout=1.0)
    assert elapsed < 2.0


def test_stage22_8_b4_webhook_uses_remote_action_skipped_changed(
    tmp_path: Path,
) -> None:
    """B4: _verify_remote_unchanged_before_action sends REMOTE_ACTION_SKIPPED_CHANGED."""
    from onix_automation.steps import StepContext
    from onix_automation.worker import Worker
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    app_cfg = _make_app_cfg(tmp_path)
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: (
        (100, None) if _kw.get("operation_name") == "load_reg_for_remote" else fn(MagicMock())
    )
    ftp_client = MagicMock()
    ftp_client.stat_file.return_value = None
    worker = Worker(app_cfg, db)
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=MagicMock(),
        ftp_client=ftp_client,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="x.zip",
        remote_file_path="/incoming/x.zip",
        expected_file_size=100,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )

    with patch("onix_automation.worker.send_alert_webhook") as mock_wh:
        ok = worker._verify_remote_unchanged_before_action(ctx, action="delete")

    assert ok is False
    assert mock_wh.call_args.kwargs["event_type"] == "REMOTE_ACTION_SKIPPED_CHANGED"


def test_stage22_9_diagnose_smtp_tls_uses_internal_smtp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """scripts/diagnose_smtp_tls.py uses internal_smtp_server and has no gmail_smtp_server."""
    diag_src = Path("scripts/diagnose_smtp_tls.py").read_text(encoding="utf-8")
    assert "gmail_smtp_server" not in diag_src
    assert "internal_smtp_server" in diag_src

    from scripts.diagnose_smtp_tls import main as diag_main

    monkeypatch.setenv("ONIX_SKIP_DOTENV", "1")
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "smtp.example.org")
    monkeypatch.setenv("INTERNAL_SMTP_PORT", "587")
    with patch("scripts.diagnose_smtp_tls.run_tls_diagnostic", return_value=0) as mock_diag:
        rc = diag_main()
    assert rc == 0
    mock_diag.assert_called_once_with("smtp.example.org", 587, timeout=30)

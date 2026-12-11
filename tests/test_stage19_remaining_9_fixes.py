"""Regression tests for the 9 remaining bug fixes (Stage 19)."""

from __future__ import annotations

import ftplib
import ssl
from pathlib import Path

import pytest

from onix_automation.config import FtpConfig
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient


def _make_ftp_cfg(*, time_source: str = "mdtm") -> FtpConfig:
    return FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=False,
        tls_ca_file=None,
        timeout=10,
        time_source=time_source,
        list_timezone="UTC",
    )


def test_item1_list_via_mdtm_invalid_date_and_stat_file_ssl_error() -> None:
    """_list_via_mdtm raises RetryableError on bad MDTM date; stat_file handles OSError/SSLError."""

    class _FakeFtp:
        def cwd(self, _path: str) -> None:
            return None

        def nlst(self) -> list[str]:
            return ["bad_mdtm.add.zip"]

        def voidcmd(self, cmd: str) -> str:
            if cmd == "TYPE I":
                return "200 Type set to I"
            if cmd.startswith("MDTM "):
                return "213 not-a-timestamp"
            return "200 OK"

        def size(self, _name: str) -> int:
            return 123

        def sendcmd(self, cmd: str) -> str:
            if cmd.startswith("MLST "):
                raise ssl.SSLError("tls read failure")
            return "200 OK"

    client = FtpClient(_make_ftp_cfg(time_source="mdtm"))
    client._ftp = _FakeFtp()  # type: ignore[assignment]

    with pytest.raises(RetryableError, match="Invalid MDTM timestamp"):
        client.list_files()

    mlsd_client = FtpClient(_make_ftp_cfg(time_source="mlsd"))
    mlsd_client._ftp = _FakeFtp()  # type: ignore[assignment]
    with pytest.raises(RetryableError, match="FTP stat_file MLST failed"):
        mlsd_client.stat_file("/incoming/bad_mdtm.add.zip")

    # Also verify ftplib.error_temp in MLST raises RetryableError cleanly
    class _TempErrFtp(_FakeFtp):
        def sendcmd(self, cmd: str) -> str:
            if cmd.startswith("MLST "):
                raise ftplib.error_temp("421 Timeout")
            return "200 OK"

    mlsd_client._ftp = _TempErrFtp()  # type: ignore[assignment]
    with pytest.raises(RetryableError, match="FTP stat_file MLST failed"):
        mlsd_client.stat_file("/incoming/bad_mdtm.add.zip")


def test_item2_scheduler_uses_dedicated_db_connection_not_pool(tmp_path: Path) -> None:
    """run_slot() uses create_direct_connection for GET_LOCK/RELEASE_LOCK, not a pooled conn."""
    from datetime import date, datetime
    from typing import Any
    from unittest.mock import MagicMock, patch
    from zoneinfo import ZoneInfo

    from onix_automation.db import DatabaseManager
    from onix_automation.scanner import ScanResult
    from onix_automation.scheduler import ScheduledFtpScanner
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = _make_app_cfg(tmp_path)

    class _DummyDbManager(DatabaseManager):
        def __init__(self) -> None:
            self.pool_connections_entered = 0

        def connection(self):  # type: ignore[override]
            self.pool_connections_entered += 1
            raise AssertionError("Pooled connection must NOT be acquired for scheduler GET_LOCK")

    dummy_db = _DummyDbManager()
    direct_conn = MagicMock()
    executed_sqls: list[str] = []

    def _cur_factory() -> MagicMock:
        cur = MagicMock()

        def _exec(sql: str, _params: Any = None) -> None:
            executed_sqls.append(sql)

        cur.execute.side_effect = _exec
        cur.fetchone.return_value = (1,)
        return cur

    direct_conn.cursor.side_effect = _cur_factory

    ftp_factory = MagicMock()
    ftp_client = MagicMock()
    ftp_factory.return_value = ftp_client

    with (
        patch(
            "onix_automation.scheduler.create_direct_connection", return_value=direct_conn
        ) as mock_direct,
        patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
        patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(101, "RUN-101")),
        patch("onix_automation.scheduler.scan_and_register") as mock_scan,
        patch("onix_automation.scheduler.finalize_scheduled_scan_run"),
        patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
        patch("onix_automation.scheduler.send_alert_email") as mock_email,
    ):

        def _slow_scan(*_a: Any, **_kw: Any) -> ScanResult:
            # Verify direct_conn has not been closed yet and pool was never touched for lock
            direct_conn.close.assert_not_called()
            assert dummy_db.pool_connections_entered == 0
            return ScanResult(
                total_zip_seen=0,
                stable_count=0,
                newly_registered=0,
                skipped_unstable=0,
                already_registered=0,
            )

        mock_scan.side_effect = _slow_scan
        mock_email.return_value = MagicMock(status="TEST_CAPTURED", error=None)

        sched = ScheduledFtpScanner(
            app_cfg,
            dummy_db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            ftp_client_factory=ftp_factory,
        )
        out = sched.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")

    assert out.scan_status == "COMPLETED"
    mock_direct.assert_called_once_with(app_cfg.db)
    assert any("GET_LOCK" in s for s in executed_sqls)
    assert any("RELEASE_LOCK" in s for s in executed_sqls)
    direct_conn.close.assert_called_once()


def test_item3_python_service_strips_secrets_preserves_business_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spawned PythonServiceAdapter child strips secrets while keeping BUSINESS_DB_*."""
    import json
    import os

    from onix_automation.adapters.base import ItemContext
    from onix_automation.adapters.python_service import PythonServiceAdapter

    report_file = tmp_path / "child_env.json"
    mod_file = tmp_path / "env_probe_parser.py"
    mod_file.write_text(
        "import json, os\n"
        "from pathlib import Path\n"
        "def parse_item(item_path, **kwargs):\n"
        f"    Path({str(report_file)!r}).write_text(\n"
        "        json.dumps(dict(os.environ)), encoding='utf-8'\n"
        "    )\n"
        "    return {'status': 'SUCCESS', 'records_processed': 1}\n",
        encoding="utf-8",
    )
    item_file = tmp_path / "sample.xml"
    item_file.write_text("<ONIXMessage/>", encoding="utf-8")

    existing_pp = os.environ.get("PYTHONPATH", "")
    new_pp = f"{tmp_path}{os.pathsep}{existing_pp}" if existing_pp else str(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", new_pp)
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", "env_probe_parser.parse_item")
    monkeypatch.setenv("FTP_USER", "ftp-secret-user")
    monkeypatch.setenv("FTP_PASSWORD", "ftp-secret-pass")
    monkeypatch.setenv("DB_USER", "tracking-user")
    monkeypatch.setenv("DB_PASSWORD", "tracking-pass")
    monkeypatch.setenv("DB_MIGRATOR_USER", "mig-user")
    monkeypatch.setenv("DB_MIGRATOR_PASSWORD", "mig-pass")
    monkeypatch.setenv("DB_REPORT_USER", "rep-user")
    monkeypatch.setenv("DB_REPORT_PASSWORD", "rep-pass")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "smtp-user")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "smtp-pass")
    monkeypatch.setenv("GMAIL_EMAIL_USER", "g-user")
    monkeypatch.setenv("GMAIL_EMAIL_PASS", "g-pass")
    monkeypatch.setenv("BUSINESS_DB_HOST", "biz-db-host")
    monkeypatch.setenv("BUSINESS_DB_PASSWORD", "biz-db-pass")

    adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML"},
        item_timeout_seconds=15,
    )
    res = adapter.process_item(
        ItemContext(
            file_id=1,
            process_id=1,
            item_id=1,
            item_path=item_file,
            item_type="XML",
            idempotency_key="k1",
            fencing_token=42,
            business_db_conn_factory=None,
        )
    )
    assert res.status == "SUCCESS", res.error_message
    child_env = json.loads(report_file.read_text(encoding="utf-8"))
    for secret_key in (
        "FTP_USER",
        "FTP_PASSWORD",
        "DB_USER",
        "DB_PASSWORD",
        "DB_MIGRATOR_USER",
        "DB_MIGRATOR_PASSWORD",
        "DB_REPORT_USER",
        "DB_REPORT_PASSWORD",
        "INTERNAL_EMAIL_USER",
        "INTERNAL_EMAIL_PASS",
        "GMAIL_EMAIL_USER",
        "GMAIL_EMAIL_PASS",
    ):
        assert secret_key not in child_env
    assert child_env.get("BUSINESS_DB_HOST") == "biz-db-host"
    assert child_env.get("BUSINESS_DB_PASSWORD") == "biz-db-pass"


def test_item4_worker_assert_fenced_before_archival(tmp_path: Path) -> None:
    """A stale worker that lost fencing must raise LockLostError before archival."""
    import threading
    from unittest.mock import MagicMock

    from onix_automation.errors import LockLostError
    from onix_automation.lock import LockManager
    from onix_automation.worker import StepContext, Worker
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    app_cfg = _make_app_cfg(tmp_path)
    app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    src_zip = app_cfg.storage.download_dir / "sample.add.zip"
    src_zip.write_bytes(b"PK\x03\x04dummy")

    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())

    lock_mgr = MagicMock(spec=LockManager)
    lock_mgr.assert_fenced.side_effect = LockLostError("lost lock before archival")

    worker = Worker(app_cfg=app_cfg, db=db)
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=lock_mgr,
        ftp_client=None,
        run_id=1,
        process_id=20,
        file_id=10,
        fencing_token=99,
        remote_file_name="sample.add.zip",
        remote_file_path="/incoming/sample.add.zip",
        expected_file_size=len(b"PK\x03\x04dummy"),
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=src_zip,
    )

    with pytest.raises(LockLostError, match="lost lock before archival"):
        worker._archive_local_zip(ctx)

    lock_mgr.assert_fenced.assert_called_once()
    assert src_zip.exists()
    assert not (app_cfg.storage.archive_dir / "sample.add.zip").exists()


def test_item5_manager_report_query_b1_null_run_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Query B1 in manager_report.sql uses LEFT JOIN scan_runs and includes NULL run_id rows."""
    import os

    sql_text = Path("db/queries/manager_report.sql").read_text(encoding="utf-8")
    b1_section = sql_text.split("-- B1.", 1)[1].split("-- B2.", 1)[0]
    assert "LEFT JOIN scan_runs sr ON sr.run_id = fh.run_id" in b1_section
    b1_query = b1_section[b1_section.index("SELECT") :].strip().rstrip(";")

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    from onix_automation.db import DatabaseManager
    from tests.test_stage18_bugfixes import _cleanup_db, _make_cfg

    cfg = _make_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)
    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO scan_runs (run_ref, status, started_at) "
                "VALUES (%s, 'RUNNING', UTC_TIMESTAMP())",
                ("RUN-B1-TEST",),
            )
            run_id = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO ftp_files "
                "(run_id, file_name, file_path, file_size, found_at, file_status, status, "
                "retries, max_retries, dedupe_key) "
                "VALUES (%s, %s, %s, %s, UTC_TIMESTAMP(), 'QUEUED', 'QUEUED', 0, 2, %s)",
                (run_id, "null_run.add.zip", "/incoming/null_run.add.zip", 100, "dk-null-run"),
            )
            file_id = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO file_history "
                "(file_id, run_id, kind, name, attempt_no, status, started_at, message) "
                "VALUES (%s, NULL, 'STEP', 'DOWNLOAD', 1, 'SUCCESS', UTC_TIMESTAMP(), 'ok')",
                (file_id,),
            )
            conn.commit()
            cur.execute(b1_query)
            rows = cur.fetchall()
            cur.close()

        matching = [r for r in rows if r[1] == file_id]
        assert len(matching) == 1
        assert matching[0][0] is None
        assert matching[0][2] == "null_run.add.zip"
        assert matching[0][3] == "DOWNLOAD"
    finally:
        _cleanup_db(db)


def test_item6_docker_no_hardcoded_interval_and_poll_env_control(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dockerfile/compose omit --interval 300; DOWNLOAD_POLL_INTERVAL_SECONDS controls poll."""
    from onix_automation.config import OperationalConfig

    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert '"--interval"' not in dockerfile
    assert '"--interval"' not in compose
    assert 'CMD ["python", "-m", "onix_automation.main", "daemon"]' in dockerfile
    assert 'command: ["python", "-m", "onix_automation.main", "daemon"]' in compose

    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    default_ops = OperationalConfig.from_env()
    assert default_ops.download_poll_interval_seconds == 1800

    monkeypatch.setenv("DOWNLOAD_POLL_INTERVAL_SECONDS", "60")
    ops_60 = OperationalConfig.from_env()
    assert ops_60.download_poll_interval_seconds == 60


def test_item7_email_config_has_no_gmail_fields_and_preserves_internal_smtp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EmailConfig omits unused gmail_* fields while keeping Internal SMTP & sender."""
    from dataclasses import fields

    from onix_automation.config import EmailConfig

    field_names = {f.name for f in fields(EmailConfig)}
    assert not any(name.startswith("gmail_") for name in field_names)
    assert {
        "enabled",
        "test_mode",
        "internal_smtp_server",
        "internal_smtp_port",
        "internal_email_user",
        "internal_email_pass",
        "email_from",
        "email_to",
        "email_cc",
        "email_bcc",
        "smtp_timeout",
        "smtp_use_tls",
    }.issubset(field_names)

    monkeypatch.setenv("EMAIL_ENABLED", "true")
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "mail.bookswagon.in")
    monkeypatch.setenv("INTERNAL_SMTP_PORT", "587")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("EMAIL_FROM", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("EMAIL_TO", "sanjeev.jha@bookswagon.in")
    cfg = EmailConfig.from_env()
    assert cfg.internal_smtp_server == "mail.bookswagon.in"
    assert cfg.internal_smtp_port == 587
    assert cfg.email_from == "pradeep.jaiswal@bookswagon.in"
    assert cfg.email_to == ("sanjeev.jha@bookswagon.in",)
    assert cfg.smtp_use_tls is True


def test_item8_cleanup_single_logger_declaration() -> None:
    """cleanup.py declares logger = logging.getLogger(__name__) only once."""
    src = Path("src/onix_automation/cleanup.py").read_text(encoding="utf-8")
    assert src.count("logger = logging.getLogger(__name__)") == 1


def test_item9_release_archive_excludes_env_and_git_keeps_example_and_src(
    tmp_path: Path,
) -> None:
    """build_release_archive excludes .env/.git/ and keeps .env.example and source."""
    import subprocess
    import zipfile

    from scripts.check_release_clean import build_release_archive, check_release_archive

    repo = tmp_path / "dummy_repo"
    (repo / "src").mkdir(parents=True)
    (repo / "src" / "app.py").write_text("print('ok')\n", encoding="utf-8")
    (repo / ".env").write_text("DB_PASSWORD=supersecret\n", encoding="utf-8")
    (repo / ".env.local").write_text("FTP_PASSWORD=supersecret\n", encoding="utf-8")
    (repo / ".env.example").write_text("DB_PASSWORD=CHANGE_ME\n", encoding="utf-8")

    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "add", "-f", "src/app.py", ".env.example", ".env", ".env.local"],
        cwd=repo,
        check=True,
        capture_output=True,
    )

    out_zip = tmp_path / "release.zip"
    build_release_archive(repo, out_zip)
    assert check_release_archive(out_zip) == []

    with zipfile.ZipFile(out_zip, "r") as zf:
        names = set(zf.namelist())

    assert "src/app.py" in names
    assert ".env.example" in names
    assert ".env" not in names
    assert ".env.local" not in names
    assert not any(n == ".git" or n.startswith(".git/") for n in names)

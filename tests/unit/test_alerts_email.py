"""Feature tests: unit/test_alerts_email.py."""

from __future__ import annotations

import logging
import smtplib
import ssl
import threading
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

from onix_automation.alerts import send_alert_webhook, send_event_alert_email
from onix_automation.config import (
    EmailConfig,
)
from onix_automation.email_notifier import (
    is_internal_smtp_configured,
    send_alert_email,
    send_email_via_smtp,
    validate_internal_sender_config,
)
from onix_automation.main import main as cli_main
from onix_automation.scheduler import ScheduledFtpScanner
from tests.helpers import clear_alert_dedupe_cache, make_scheduler_cfg


def test_email_safety_defaults_and_pytest_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    monkeypatch.delenv("EMAIL_ENABLED", raising=False)
    monkeypatch.delenv("EMAIL_TEST_MODE", raising=False)
    default_cfg = EmailConfig.from_env()
    assert default_cfg.enabled is False
    assert default_cfg.test_mode is True

    # Disabled email sends nothing
    res_disabled = send_alert_email("Subj", "Body", default_cfg)
    assert res_disabled.status == "SKIPPED"
    assert res_disabled.sent is False

    # Test mode captures without calling smtplib.SMTP
    captured: list[dict[str, Any]] = []
    app_cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=True)
    with patch("onix_automation.email_notifier.smtplib.SMTP") as mock_smtp:
        res_test = send_alert_email("Subj", "Body", app_cfg.email, captured_sink=captured)
        mock_smtp.assert_not_called()
    assert res_test.status == "TEST_CAPTURED"
    assert len(captured) == 1

    # Even if test_mode=False in pytest, unmocked real SMTP is blocked
    unsafe_cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=False).email
    res_blocked = send_alert_email("Subj", "Body", unsafe_cfg)
    assert res_blocked.sent is False
    assert res_blocked.status == "FAILED"
    assert "Blocked real SMTP" in (res_blocked.error or "")


def test_smtp_internal_only_success_failure_and_recipients(tmp_path: Any) -> None:
    cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=False).email

    # 1. Internal SMTP succeeds exclusively (never connects to smtp.gmail.com) + TO/CC/BCC check
    smtp_inst = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp_inst
    with patch("onix_automation.email_notifier.smtplib.SMTP", return_value=smtp_cm) as smtp_cls:
        res = send_alert_email("Test Subject", "Test Body", cfg)
    assert res.sent is True and res.provider == "internal"
    smtp_cls.assert_called_once_with("mail.bookswagon.in", 587, timeout=15)
    smtp_inst.starttls.assert_called_once()
    smtp_inst.login.assert_called_once_with("pradeep.jaiswal@bookswagon.in", "internal-pass")
    _, recipients, raw_msg = smtp_inst.sendmail.call_args[0]
    assert set(recipients) == {"to1@example.com", "cc1@example.com", "bcc1@example.com"}
    assert "Bcc:" not in raw_msg

    # 2. Internal SMTP fails -> returns FAILED with no fallback to Gmail or any other provider
    with patch(
        "onix_automation.email_notifier.smtplib.SMTP",
        side_effect=OSError("Internal down"),
    ) as smtp_cls2:
        res2 = send_alert_email("Fail Subject", "Fail Body", cfg)
    assert res2.sent is False and res2.status == "FAILED"
    smtp_cls2.assert_called_once_with("mail.bookswagon.in", 587, timeout=15)


@pytest.mark.parametrize(
    ("fail_at", "exc_factory", "expected_stage"),
    [
        ("connect", lambda: OSError("TCP refused"), "TCP_CONNECT"),
        (
            "ehlo_before",
            lambda: smtplib.SMTPResponseException(421, "Service not available"),
            "EHLO_BEFORE_TLS",
        ),
        (
            "starttls_cmd",
            lambda: smtplib.SMTPResponseException(454, "TLS not available"),
            "TLS_HANDSHAKE",
        ),
        (
            "tls_disconnect",
            lambda: smtplib.SMTPServerDisconnected("Connection unexpectedly closed"),
            "TLS_HANDSHAKE",
        ),
        (
            "tls_cert",
            lambda: ssl.SSLCertVerificationError("certificate verify failed"),
            "TLS_HANDSHAKE",
        ),
        (
            "ehlo_after",
            lambda: smtplib.SMTPServerDisconnected("Closed after TLS"),
            "EHLO_AFTER_TLS",
        ),
        (
            "auth",
            lambda: smtplib.SMTPAuthenticationError(535, b"Username and Password not accepted"),
            "SMTP_AUTH",
        ),
        (
            "sendmail",
            lambda: smtplib.SMTPRecipientsRefused({"to1@example.com": (550, b"User unknown")}),
            "SENDMAIL",
        ),
    ],
)
def test_smtp_step_diagnostics_and_failures(
    tmp_path: Any,
    fail_at: str,
    exc_factory: Any,
    expected_stage: str,
) -> None:
    """Verify exact stage attribution for every SMTP/TLS/Auth/Sendmail failure."""
    import ssl as _ssl  # noqa: F401

    cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=False).email

    if fail_at == "connect":
        with patch("onix_automation.email_notifier.smtplib.SMTP", side_effect=exc_factory()):
            res = send_email_via_smtp(
                cfg.internal_smtp_server,
                cfg.internal_smtp_port,
                cfg.internal_email_user,
                cfg.internal_email_pass,
                cfg.email_to,
                cfg.email_cc,
                MagicMock(),
                from_email=cfg.email_from,
            )
        assert res[0] is False
        assert f"[{expected_stage}]" in res[1]
        return

    smtp_inst = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp_inst

    ehlo_calls = {"count": 0}

    def _ehlo() -> tuple[int, bytes]:
        ehlo_calls["count"] += 1
        if fail_at == "ehlo_before" and ehlo_calls["count"] == 1:
            raise exc_factory()
        if fail_at == "ehlo_after" and ehlo_calls["count"] == 2:
            raise exc_factory()
        return (250, b"OK")

    smtp_inst.ehlo.side_effect = _ehlo
    if fail_at in {"starttls_cmd", "tls_disconnect", "tls_cert"}:
        smtp_inst.starttls.side_effect = exc_factory()
    if fail_at == "auth":
        smtp_inst.login.side_effect = exc_factory()
    if fail_at == "sendmail":
        smtp_inst.sendmail.side_effect = exc_factory()

    with patch("onix_automation.email_notifier.smtplib.SMTP", return_value=smtp_cm):
        ok, detail = send_email_via_smtp(
            cfg.internal_smtp_server,
            cfg.internal_smtp_port,
            cfg.internal_email_user,
            cfg.internal_email_pass,
            cfg.email_to,
            cfg.email_cc,
            MagicMock(),
            from_email=cfg.email_from,
        )
    assert ok is False
    assert f"[{expected_stage}]" in detail


def test_smtp_no_internal_configured_blocks_gmail_and_fails(
    tmp_path: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When INTERNAL_SMTP_SERVER is empty, never attempt Gmail; fail with NOT_CONFIGURED."""
    base = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=False).email
    cfg = EmailConfig(
        enabled=base.enabled,
        test_mode=base.test_mode,
        internal_smtp_server="",
        internal_smtp_port=587,
        internal_email_user="",
        internal_email_pass="",
        email_from=base.email_from,
        email_to=base.email_to,
        email_cc=base.email_cc,
        email_bcc=base.email_bcc,
        smtp_timeout=base.smtp_timeout,
        smtp_use_tls=True,
    )
    with (
        caplog.at_level(logging.ERROR),
        patch("onix_automation.email_notifier.smtplib.SMTP") as smtp_cls,
    ):
        res = send_alert_email("Test", "Body", cfg)

    assert res.sent is False
    assert res.status == "FAILED"
    assert res.error == "INTERNAL_SMTP_NOT_CONFIGURED"
    assert "INTERNAL_SMTP_NOT_CONFIGURED" in caplog.text
    smtp_cls.assert_not_called()


def test_internal_smtp_config_loading_and_partial_config_guard(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify Internal SMTP env loading and that partial config does not connect to any SMTP."""
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "mail.bookswagon.in")
    monkeypatch.setenv("INTERNAL_SMTP_PORT", "587")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "")

    cfg_partial = EmailConfig.from_env()
    assert cfg_partial.internal_smtp_server == "mail.bookswagon.in"
    assert cfg_partial.internal_smtp_port == 587
    assert cfg_partial.internal_email_user == "pradeep.jaiswal@bookswagon.in"
    assert is_internal_smtp_configured(cfg_partial) is False

    full_partial = EmailConfig(
        enabled=True,
        test_mode=False,
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("sanjeev.jha@bookswagon.in",),
    )
    with (
        caplog.at_level(logging.ERROR),
        patch("onix_automation.email_notifier.smtplib.SMTP") as smtp_cls,
    ):
        res = send_alert_email("Subj", "Body", full_partial)
    assert res.sent is False
    assert res.status == "FAILED"
    assert res.error == "Missing INTERNAL_EMAIL_PASS"
    smtp_cls.assert_not_called()
    assert "Missing INTERNAL_EMAIL_PASS" in caplog.text


def test_internal_smtp_only_auth_failure_and_no_gmail_connection(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify only mail.bookswagon.in is selected, no Gmail is attempted, and no real send."""
    cfg = EmailConfig(
        enabled=True,
        test_mode=False,
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("sanjeev.jha@bookswagon.in",),
    )

    internal_inst = MagicMock()
    internal_inst.login.side_effect = smtplib.SMTPAuthenticationError(535, b"Auth failed")
    internal_cm = MagicMock()
    internal_cm.__enter__.return_value = internal_inst

    with (
        caplog.at_level(logging.ERROR),
        patch("onix_automation.email_notifier.smtplib.SMTP", return_value=internal_cm) as smtp_cls,
    ):
        res = send_alert_email("Subj", "Body", cfg)

    assert res.sent is False
    assert res.status == "FAILED"
    assert "[SMTP_AUTH]" in (res.error or "")
    smtp_cls.assert_called_once_with("mail.bookswagon.in", 587, timeout=30)
    internal_inst.starttls.assert_called_once()
    internal_inst.login.assert_called_once_with("pradeep.jaiswal@bookswagon.in", "ipass")
    internal_inst.sendmail.assert_not_called()
    internal_inst.send_message.assert_not_called()

    # Verify test_mode=True never calls sendmail or send_message
    test_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.bookswagon.in",
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("sanjeev.jha@bookswagon.in",),
    )
    with patch("onix_automation.email_notifier.smtplib.SMTP") as mock_smtp:
        res_test = send_alert_email("Subj", "Body", test_cfg)
        mock_smtp.assert_not_called()
        mock_smtp.return_value.__enter__.return_value.sendmail.assert_not_called()
        mock_smtp.return_value.__enter__.return_value.send_message.assert_not_called()
    assert res_test.status == "TEST_CAPTURED"


def test_strict_sender_identity_rejects_mismatches() -> None:
    """Reject any non-authorized sender, server, port, or disabled TLS without calling SMTP."""
    base_kw: dict[str, Any] = {
        "enabled": True,
        "test_mode": False,
        "internal_smtp_server": "mail.bookswagon.in",
        "internal_smtp_port": 587,
        "internal_email_user": "pradeep.jaiswal@bookswagon.in",
        "internal_email_pass": "secret-pass",
        "email_from": "pradeep.jaiswal@bookswagon.in",
        "email_to": ("sanjeev.jha@bookswagon.in",),
        "smtp_use_tls": True,
        "allowed_sender": "pradeep.jaiswal@bookswagon.in",
        "allowed_smtp_host": "mail.bookswagon.in",
    }
    bad_cases = [
        {"internal_email_user": "other@bookswagon.in"},
        {"email_from": "other@bookswagon.in"},
        {"email_from": ""},
        {"internal_email_pass": ""},
        {"internal_smtp_server": "smtp.gmail.com"},
        {"internal_smtp_port": 0},
        {"smtp_use_tls": False},
    ]
    for override in bad_cases:
        kw = {**base_kw, **override}
        cfg = EmailConfig(**kw)
        with patch("onix_automation.email_notifier.smtplib.SMTP") as mock_smtp:
            res = send_alert_email("Subj", "Body", cfg)
            mock_smtp.assert_not_called()
        assert res.sent is False
        assert res.status == "FAILED"


def test_webhook_dedupe_and_failure_safety() -> None:
    clear_alert_dedupe_cache()
    calls: list[str] = []

    class _Resp:
        status = 200

        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *args: object) -> None:
            pass

    def _ok_urlopen(_req: object, timeout: float = 3.0) -> _Resp:
        calls.append(str(timeout))
        return _Resp()

    with patch("urllib.request.urlopen", side_effect=_ok_urlopen):
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9999/hook",
                event_type="WORKER_LOST",
                file_id=42,
                file_name="a.upd.zip",
                error_summary="lost",
                dedupe_key="WORKER_LOST:42:1",
                allow_private=True,
            )
            is True
        )
        # Duplicate suppressed
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9999/hook",
                event_type="WORKER_LOST",
                file_id=42,
                file_name="a.upd.zip",
                error_summary="lost",
                dedupe_key="WORKER_LOST:42:1",
                allow_private=True,
            )
            is False
        )
    assert len(calls) == 1

    # Failure returns False and never raises
    with patch("urllib.request.urlopen", side_effect=OSError("down")):
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9999/hook",
                event_type="FTP_CLOCK_SKEW",
                file_id=0,
                file_name="/incoming",
                error_summary="skew",
                dedupe_key="FTP_CLOCK_SKEW:99",
                allow_private=True,
            )
            is False
        )


def test_email_docstring_and_env_example_no_gmail() -> None:
    assert "gmail" not in (send_alert_email.__doc__ or "").lower()
    env_ex = Path(".env.example").read_text(encoding="utf-8")
    assert "GMAIL_" not in env_ex


def test_email_config_has_no_gmail_fields_and_preserves_internal_smtp(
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


def test_hold_and_worker_lost_email_alerts_dedupe_and_smtp_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """HOLD and WORKER_LOST send deduped email alerts; missing config logs warning."""
    import logging

    from onix_automation.alerts import send_event_alert_email
    from onix_automation.config import EmailConfig
    from tests.helpers import clear_alert_dedupe_cache

    clear_alert_dedupe_cache()
    sink: list[dict] = []
    test_email_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("ops@bookswagon.in",),
    )

    assert (
        send_event_alert_email(
            test_email_cfg,
            event_type="MOVED_TO_HOLD",
            file_id=10,
            file_name="bad.add.zip",
            error_summary="permanent error",
            dedupe_key="MOVED_TO_HOLD:10",
            captured_sink=sink,
        )
        is True
    )
    # Duplicate suppressed
    assert (
        send_event_alert_email(
            test_email_cfg,
            event_type="MOVED_TO_HOLD",
            file_id=10,
            file_name="bad.add.zip",
            error_summary="permanent error",
            dedupe_key="MOVED_TO_HOLD:10",
            captured_sink=sink,
        )
        is False
    )
    assert len(sink) == 1
    assert "MOVED_TO_HOLD" in sink[0]["subject"]

    # WORKER_LOST alert
    assert (
        send_event_alert_email(
            test_email_cfg,
            event_type="WORKER_LOST",
            file_id=11,
            file_name="lost.upd.zip",
            error_summary="lease expired",
            dedupe_key="WORKER_LOST:11:9",
            captured_sink=sink,
        )
        is True
    )
    assert len(sink) == 2
    assert "WORKER_LOST" in sink[1]["subject"]

    # Disabled/missing email config logs clear warning
    with caplog.at_level(logging.WARNING):
        assert (
            send_event_alert_email(
                None,
                event_type="MOVED_TO_HOLD",
                file_id=12,
                file_name="x.zip",
                error_summary="err",
            )
            is False
        )
    assert "email notifications disabled or unconfigured" in caplog.text

    # SMTP failure handled safely without raising
    live_cfg = EmailConfig(
        enabled=True,
        test_mode=False,
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("ops@bookswagon.in",),
    )
    with patch(
        "onix_automation.email_notifier.smtplib.SMTP",
        side_effect=OSError("SMTP unreachable"),
    ):
        assert (
            send_event_alert_email(
                live_cfg,
                event_type="WORKER_LOST",
                file_id=13,
                file_name="z.zip",
                error_summary="crash",
                dedupe_key="WORKER_LOST:13:1",
            )
            is False
        )


def test_email_notifier_uses_allowlists_no_hardcoded_sender() -> None:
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


def test_webhook_uses_remote_action_skipped_changed(
    tmp_path: Path,
) -> None:
    """B4: _verify_remote_unchanged_before_action sends REMOTE_ACTION_SKIPPED_CHANGED."""
    from onix_automation.steps import StepContext
    from onix_automation.worker import Worker
    from tests.helpers import make_scheduler_cfg

    app_cfg = make_scheduler_cfg(tmp_path)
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


def test_diagnose_smtp_tls_uses_internal_smtp(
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


def test_email_no_new_files_modes(tmp_path: Path) -> None:
    from onix_automation.scanner import ScanResult
    from tests.helpers import make_scheduler_cfg

    ist = ZoneInfo("Asia/Kolkata")
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    ftp_factory = MagicMock(return_value=MagicMock())

    def _run_with_mode(mode: str, slot_time: str) -> list[dict[str, Any]]:
        cfg = make_scheduler_cfg(tmp_path)
        cfg = replace(cfg, email=replace(cfg.email, email_no_new_files=mode))
        sink: list[dict[str, Any]] = []
        with (
            patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
            patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(1, "R1")),
            patch(
                "onix_automation.scheduler.scan_and_register",
                return_value=ScanResult(0, 0, 0, 0, 0),
            ),
            patch("onix_automation.scheduler.finalize_scheduled_scan_run"),
            patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
        ):
            sched = ScheduledFtpScanner(
                cfg,
                db,
                now_fn=lambda: datetime(2026, 12, 8, 10, 0, tzinfo=ist),
                ftp_client_factory=ftp_factory,
                captured_email_sink=sink,
            )
            sched.run_slot(slot_date=date(2026, 12, 8), slot_time=slot_time)
        return sink

    assert _run_with_mode("never", "18:00") == []
    assert _run_with_mode("daily_summary", "10:00") == []
    assert _run_with_mode("daily_summary", "14:00") == []
    assert len(_run_with_mode("daily_summary", "18:00")) == 1
    assert len(_run_with_mode("every_scan", "10:00")) == 1


def test_email_subject_newline_sanitized() -> None:
    clear_alert_dedupe_cache()
    sink: list[dict[str, Any]] = []
    cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.example.com",
        internal_email_user="a@example.com",
        internal_email_pass="StrongPass#1234",
        email_from="a@example.com",
        email_to=("ops@example.com",),
    )
    ok = send_event_alert_email(
        cfg,
        event_type="MOVED_TO_HOLD",
        file_id=7,
        file_name="bad\r\nInjected: header.zip",
        error_summary="corrupt",
        captured_sink=sink,
    )
    assert ok is True
    assert "\r" not in sink[0]["subject"]
    assert "\n" not in sink[0]["subject"]
    assert "'bad\\r\\nInjected: header.zip'" in sink[0]["body"]


def test_alert_webhook_and_cli_config_error_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    assert (
        send_alert_webhook(
            None,
            event_type="MOVED_TO_HOLD",
            file_id=1,
            file_name="a.zip",
            error_summary="err",
        )
        is False
    )
    with patch("urllib.request.urlopen", side_effect=OSError("network down")):
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9/hook",
                event_type="MOVED_TO_HOLD",
                file_id=1,
                file_name="a.zip",
                error_summary="err",
            )
            is False
        )

    monkeypatch.delenv("DB_HOST", raising=False)
    assert cli_main(["run-once"]) == 2


def test_smtp_port_465_implicit_ssl_semicolon_recipients_and_cc_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Port 465 uses SMTP_SSL cleanly, semicolon lists parse, and CC-only omits empty To."""
    monkeypatch.setenv("EMAIL_ENABLED", "true")
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "mail.bookswagon.in")
    monkeypatch.setenv("INTERNAL_SMTP_PORT", "465")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "StrongPass#2026")
    monkeypatch.setenv("EMAIL_FROM", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("EMAIL_TO", "a@example.com; b@example.com")
    monkeypatch.setenv("EMAIL_CC", "c@example.com; d@example.com")
    cfg = EmailConfig.from_env()
    assert cfg.email_to == ("a@example.com", "b@example.com")
    assert cfg.email_cc == ("c@example.com", "d@example.com")
    assert validate_internal_sender_config(cfg) is None

    # No recipients fails validation cleanly before SMTP
    no_recip_cfg = replace(cfg, email_to=(), email_cc=(), email_bcc=())
    assert validate_internal_sender_config(no_recip_cfg) == "No email recipients configured"

    # Port 465 unmocked real SMTP_SSL is blocked in pytest
    res_blocked = send_alert_email("Subj", "Body", cfg)
    assert res_blocked.sent is False
    assert "Blocked real SMTP" in (res_blocked.error or "")

    # Mocked SMTP_SSL connects with implicit SSL, skips starttls, and omits empty To if CC-only
    cc_only_cfg = replace(cfg, email_to=(), email_cc=("cc@example.com",))
    ssl_inst = MagicMock()
    ssl_inst.sock.version.return_value = "TLSv1.3"
    ssl_cm = MagicMock()
    ssl_cm.__enter__.return_value = ssl_inst
    with patch("onix_automation.email_notifier.smtplib.SMTP_SSL", return_value=ssl_cm) as ssl_cls:
        res_465 = send_alert_email("Port 465 Test", "Hello TLS", cc_only_cfg)

    assert res_465.sent is True and res_465.status == "SENT"
    assert ssl_cls.call_args.args == ("mail.bookswagon.in", 465)
    ssl_inst.starttls.assert_not_called()
    ssl_inst.ehlo.assert_called_once()
    ssl_inst.login.assert_called_once_with("pradeep.jaiswal@bookswagon.in", "StrongPass#2026")
    _sender, rcpts, raw_msg = ssl_inst.sendmail.call_args.args
    assert rcpts == ["cc@example.com"]
    assert "\nTo:" not in raw_msg


def test_retry_pending_notifications_includes_failed_status_and_rebuilds(
    tmp_path: Any,
) -> None:
    """retry_pending_notifications queries FAILED scan rows and rebuilds CONNECTION_FAILED."""
    app_cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=True)
    sql_log: list[str] = []
    db = MagicMock()

    def _run_retry(fn: Any, *, operation_name: str = "") -> Any:
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur

        def _exec(sql: str, params: Any = None) -> None:
            _ = params
            sql_log.append(sql)

        cur.execute.side_effect = _exec
        if operation_name == "fetch_pending_notifs":
            cur.fetchall.return_value = [
                (
                    77,
                    "2026-12-19",
                    "14:00",
                    "CONNECTION_FAILED",
                    "abc123",
                    "FTP connect timed out",
                )
            ]
        elif operation_name == "is_notification_suppressed":
            cur.fetchone.return_value = (0,)
        elif operation_name == "rebuild_notif_meta":
            cur.fetchone.return_value = ("FTP connect timed out", "2026-12-19", "14:00")
        return fn(conn)

    db.run_with_retry.side_effect = _run_retry
    captured: list[dict[str, Any]] = []
    sched = ScheduledFtpScanner(app_cfg, db, captured_email_sink=captured)
    retried = sched.retry_pending_notifications(max_retries=3)

    assert retried == 1
    assert len(captured) == 1
    assert "Connection Failed" in captured[0]["subject"]
    assert "FTP connect timed out" in captured[0]["body"]
    assert any("STATUS IN ('COMPLETED', 'PARTIAL', 'FAILED')" in s for s in sql_log)

    crit_payload = sched._rebuild_payload_for_run(run_id=77, notif_type="CRITICAL_ERROR")
    assert crit_payload is not None and crit_payload.notification_type == "CRITICAL_ERROR"


def test_scan_empty_suspect_email_alert_sent_and_deduped() -> None:
    """M6: SCAN_EMPTY_SUSPECT is allowed by send_event_alert_email and respects dedupe."""
    from onix_automation.alerts import _ALERT_DEDUPE_CACHE, send_event_alert_email
    from onix_automation.config import EmailConfig

    _ALERT_DEDUPE_CACHE.clear()
    email_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.example.com",
        internal_smtp_port=587,
        internal_email_user="sender@example.com",
        internal_email_pass="StrongPass!1234",
        email_from="sender@example.com",
        email_to=("ops@example.com",),
        email_cc=(),
        email_bcc=(),
        smtp_timeout=10,
        smtp_use_tls=True,
    )
    captured: list[dict[str, Any]] = []
    sent_first = send_event_alert_email(
        email_cfg,
        event_type="SCAN_EMPTY_SUSPECT",
        file_id=0,
        file_name="/incoming",
        error_summary="Zero files returned after previous non-empty scan",
        dedupe_key="empty-suspect-test",
        dedupe_ttl_seconds=300.0,
        captured_sink=captured,
    )
    sent_dup = send_event_alert_email(
        email_cfg,
        event_type="SCAN_EMPTY_SUSPECT",
        file_id=0,
        file_name="/incoming",
        error_summary="Zero files returned after previous non-empty scan",
        dedupe_key="empty-suspect-test",
        dedupe_ttl_seconds=300.0,
        captured_sink=captured,
    )
    assert sent_first is True
    assert sent_dup is False
    assert len(captured) == 1
    assert "SCAN_EMPTY_SUSPECT" in captured[0]["subject"]

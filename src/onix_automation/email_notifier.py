"""Email notification delivery and ONIX scan templates (adapted from mail.py)."""

from __future__ import annotations

import hashlib
import logging
import os
import re
import smtplib
import ssl
import sys
from dataclasses import dataclass
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Any

from onix_automation.config import EmailConfig
from onix_automation.scanner import ScanResult

logger = logging.getLogger(__name__)

_REAL_SMTP_CLS = smtplib.SMTP
_REAL_SMTP_SSL_CLS = smtplib.SMTP_SSL


@dataclass(frozen=True)
class EmailMessagePayload:
    """Constructed email notification ready for delivery or test capture."""

    notification_type: str
    subject: str
    body: str
    fingerprint: str


@dataclass(frozen=True)
class EmailDeliveryResult:
    """Outcome of attempting to deliver an email notification."""

    sent: bool
    status: str  # SENT | FAILED | SKIPPED | TEST_CAPTURED | SUPPRESSED
    provider: str | None = None
    error: str | None = None


def is_internal_smtp_configured(email_cfg: EmailConfig) -> bool:
    """Return True only when Internal SMTP host, user, and password are all configured."""
    return bool(
        email_cfg.internal_smtp_server
        and email_cfg.internal_email_user
        and email_cfg.internal_email_pass
    )


def validate_internal_sender_config(email_cfg: EmailConfig) -> str | None:
    """Validate configured Internal SMTP sender identity, optional allowlists, and TLS."""
    if not email_cfg.internal_smtp_server:
        return "INTERNAL_SMTP_NOT_CONFIGURED"
    if (
        email_cfg.allowed_smtp_host
        and email_cfg.internal_smtp_server.strip().lower()
        != email_cfg.allowed_smtp_host.strip().lower()
    ):
        return (
            f"Unauthorized SMTP server {email_cfg.internal_smtp_server!r}; "
            f"expected {email_cfg.allowed_smtp_host!r}"
        )
    if not (1 <= email_cfg.internal_smtp_port <= 65535):
        return f"Invalid INTERNAL_SMTP_PORT {email_cfg.internal_smtp_port}"
    if not email_cfg.internal_email_user:
        return "Missing INTERNAL_EMAIL_USER"
    if (
        email_cfg.allowed_sender
        and email_cfg.internal_email_user.strip().lower()
        != email_cfg.allowed_sender.strip().lower()
    ):
        return (
            f"Unauthorized INTERNAL_EMAIL_USER {email_cfg.internal_email_user!r}; "
            f"expected {email_cfg.allowed_sender!r}"
        )
    if not email_cfg.internal_email_pass:
        return "Missing INTERNAL_EMAIL_PASS"
    if not email_cfg.email_from:
        return "Missing EMAIL_FROM"
    if (
        email_cfg.allowed_sender
        and email_cfg.email_from.strip().lower() != email_cfg.allowed_sender.strip().lower()
    ):
        return (
            f"Unauthorized EMAIL_FROM {email_cfg.email_from!r}; "
            f"expected {email_cfg.allowed_sender!r}"
        )
    if not email_cfg.smtp_use_tls:
        return "SMTP_USE_TLS must be true"
    if not (email_cfg.email_to or email_cfg.email_cc or email_cfg.email_bcc):
        return "No email recipients configured"
    return None


def compute_notification_fingerprint(notification_type: str, subject: str, body: str) -> str:
    """Compute SHA-256 fingerprint for duplicate notification suppression.

    Strips volatile timestamp lines (e.g. 'Scan Date & Time: ...') so repeated
    identical failures produce the same fingerprint.
    """
    stable_lines = [
        line for line in body.splitlines() if not line.lstrip().startswith("Scan Date & Time:")
    ]
    stable_body = "\n".join(stable_lines)
    raw = f"{notification_type}|{subject}|{stable_body}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def send_email_via_smtp(
    smtp_server: str,
    smtp_port: int,
    email_user: str,
    email_pass: str,
    to_emails: tuple[str, ...] | list[str],
    cc_emails: tuple[str, ...] | list[str],
    msg: MIMEMultipart,
    *,
    bcc_emails: tuple[str, ...] | list[str] = (),
    from_email: str | None = None,
    timeout: int = 30,
    use_tls: bool = True,
) -> tuple[bool, str]:
    """Send a MIME email via SMTP with TLS and login (adapted from mail.py)."""
    if not smtp_server:
        return False, "SMTP server is not configured"

    # Defense-in-depth: never allow unmocked real SMTP connections during pytest.
    use_implicit_ssl = bool(use_tls and smtp_port == 465)
    if os.getenv("PYTEST_CURRENT_TEST"):
        if use_implicit_ssl and smtplib.SMTP_SSL is _REAL_SMTP_SSL_CLS:
            return False, "Blocked real SMTP connection during test execution"
        if not use_implicit_ssl and smtplib.SMTP is _REAL_SMTP_CLS:
            return False, "Blocked real SMTP connection during test execution"

    all_recipients = list(dict.fromkeys([*to_emails, *cc_emails, *bcc_emails]))
    if not all_recipients:
        return False, "No email recipients configured"

    sender = from_email or email_user
    if not sender:
        return False, "Sender email address is not configured"

    stage = "TCP_CONNECT"
    tls_version = "none"
    try:
        logger.info(
            "SMTP stage=%s target=%s:%s python=%s openssl=%s",
            stage,
            smtp_server,
            smtp_port,
            sys.version.split()[0],
            ssl.OPENSSL_VERSION,
        )
        if use_implicit_ssl:
            stage = "TLS_HANDSHAKE"
            tls_ctx = ssl.create_default_context()
            smtp_cm = smtplib.SMTP_SSL(smtp_server, smtp_port, timeout=timeout, context=tls_ctx)
        else:
            smtp_cm = smtplib.SMTP(smtp_server, smtp_port, timeout=timeout)

        with smtp_cm as server:
            if use_implicit_ssl:
                sock = getattr(server, "sock", None)
                if sock is not None and callable(getattr(sock, "version", None)):
                    tls_version = str(sock.version() or "unknown")
                logger.info(
                    "SMTP stage=TLS_HANDSHAKE target=%s:%s tls_version=%s mode=implicit_ssl",
                    smtp_server,
                    smtp_port,
                    tls_version,
                )
                stage = "EHLO_AFTER_TLS"
                server.ehlo()
            else:
                stage = "SMTP_GREETING"
                stage = "EHLO_BEFORE_TLS"
                server.ehlo()

                if use_tls:
                    stage = "STARTTLS_COMMAND"
                    tls_ctx = ssl.create_default_context()
                    stage = "TLS_HANDSHAKE"
                    server.starttls(context=tls_ctx)
                    sock = getattr(server, "sock", None)
                    if sock is not None and callable(getattr(sock, "version", None)):
                        tls_version = str(sock.version() or "unknown")
                    logger.info(
                        "SMTP stage=TLS_HANDSHAKE target=%s:%s tls_version=%s",
                        smtp_server,
                        smtp_port,
                        tls_version,
                    )
                    stage = "EHLO_AFTER_TLS"
                    server.ehlo()

            if email_user and email_pass:
                stage = "SMTP_AUTH"
                server.login(email_user, email_pass)

            stage = "SENDMAIL"
            refused = server.sendmail(sender, all_recipients, msg.as_string())
            if isinstance(refused, dict) and refused:
                return False, f"[SENDMAIL] Recipients refused: {list(refused.keys())}"

            stage = "SMTP_ACCEPTED"
            logger.info(
                "SMTP stage=%s target=%s:%s tls_version=%s recipients=%d",
                stage,
                smtp_server,
                smtp_port,
                tls_version,
                len(all_recipients),
            )
        return True, smtp_server
    except Exception as exc:
        err_detail = f"[{stage}] {type(exc).__name__}: {exc}"
        logger.error(
            "SMTP failure stage=%s target=%s:%s python=%s openssl=%s tls_version=%s error=%s",
            stage,
            smtp_server,
            smtp_port,
            sys.version.split()[0],
            ssl.OPENSSL_VERSION,
            tls_version,
            err_detail,
        )
        return False, err_detail


def send_alert_email(
    subject: str,
    body: str,
    email_cfg: EmailConfig,
    *,
    captured_sink: list[dict[str, Any]] | None = None,
) -> EmailDeliveryResult:
    """Send email using configured Internal SMTP with STARTTLS."""
    if not email_cfg.enabled:
        logger.info("Email notifications disabled (EMAIL_ENABLED=false); skipping %r", subject)
        return EmailDeliveryResult(sent=False, status="SKIPPED", error="EMAIL_ENABLED=false")

    safe_subject = re.sub(r"[\r\n]+", " ", subject).strip()
    sender_header = email_cfg.email_from or email_cfg.internal_email_user

    msg = MIMEMultipart("alternative")
    msg["From"] = sender_header
    if email_cfg.email_to:
        msg["To"] = ", ".join(email_cfg.email_to)
    if email_cfg.email_cc:
        msg["Cc"] = ", ".join(email_cfg.email_cc)
    msg["Subject"] = safe_subject
    msg.attach(MIMEText(body, "plain"))

    if email_cfg.test_mode:
        logger.info(
            "EMAIL_TEST_MODE=true; captured email %r instead of sending via SMTP",
            safe_subject,
        )
        if captured_sink is not None:
            captured_sink.append(
                {
                    "from": sender_header,
                    "to": list(email_cfg.email_to),
                    "cc": list(email_cfg.email_cc),
                    "bcc": list(email_cfg.email_bcc),
                    "subject": safe_subject,
                    "body": body,
                }
            )
        return EmailDeliveryResult(sent=False, status="TEST_CAPTURED", provider="test_sink")

    # Exclusively use configured Internal SMTP with strict sender identity validation.
    validation_error = validate_internal_sender_config(email_cfg)
    if validation_error is not None:
        logger.error("Email sender/SMTP validation failed: %s", validation_error)
        return EmailDeliveryResult(
            sent=False,
            status="FAILED",
            error=validation_error,
        )

    logger.info("Attempting to send email via Internal SMTP (%s)", email_cfg.internal_smtp_server)
    success, result = send_email_via_smtp(
        email_cfg.internal_smtp_server,
        email_cfg.internal_smtp_port,
        email_cfg.internal_email_user,
        email_cfg.internal_email_pass,
        email_cfg.email_to,
        email_cfg.email_cc,
        msg,
        bcc_emails=email_cfg.email_bcc,
        from_email=email_cfg.email_from,
        timeout=email_cfg.smtp_timeout,
        use_tls=email_cfg.smtp_use_tls,
    )
    if success:
        logger.info("Email sent successfully via Internal SMTP (%s): %s", result, subject)
        return EmailDeliveryResult(sent=True, status="SENT", provider="internal")

    logger.error("Internal SMTP delivery failed: %s", result)
    return EmailDeliveryResult(sent=False, status="FAILED", error=result)


def build_new_files_notification(
    scan_result: ScanResult,
    *,
    scan_time_str: str,
    ftp_directory: str,
) -> EmailMessagePayload:
    """Case A: Build consolidated email for newly registered FTP files."""
    subject = "ONIX FTP Scan \u2013 New Files Found"
    lines = [
        f"Scan Date & Time: {scan_time_str}",
        f"FTP Directory: {ftp_directory}",
        f"Newly Registered Files: {scan_result.newly_registered}",
        "Registration Status: SUCCESS",
        "",
        "Registered Files:",
    ]
    for item in scan_result.registered_files:
        seq_str = str(item.filename_sequence) if item.filename_sequence is not None else "N/A"
        ext_str = item.extension or "(none)"
        lines.append(
            f"  - {item.name} | Sequence: {seq_str} | "
            f"Extension: {ext_str} | Size: {item.size} bytes"
        )
    body = "\n".join(lines)
    return EmailMessagePayload(
        notification_type="NEW_FILES",
        subject=subject,
        body=body,
        fingerprint=compute_notification_fingerprint("NEW_FILES", subject, body),
    )


def build_no_new_files_notification() -> EmailMessagePayload:
    """Case B: Build exact notification when no genuinely new eligible files are found."""
    subject = "ONIX FTP Scan \u2013 No New Files Found"
    body = "No new eligible files found during this scheduled FTP scan."
    return EmailMessagePayload(
        notification_type="NO_NEW_FILES",
        subject=subject,
        body=body,
        fingerprint=compute_notification_fingerprint("NO_NEW_FILES", subject, body),
    )


def build_connection_failure_notification(
    *,
    scan_time_str: str,
    ftp_host: str,
    ftp_port: int,
    failed_operation: str,
    error_details: str,
    recovery_status: str = "Will retry on next scheduled scan or recovery window",
) -> EmailMessagePayload:
    """Case C: Build notification for FTP connection failure."""
    subject = "ONIX FTP Scan \u2013 Connection Failed"
    body = "\n".join(
        [
            f"Scan Date & Time: {scan_time_str}",
            f"FTP Server: {ftp_host}:{ftp_port}",
            f"Failed Operation: {failed_operation}",
            f"Error Details: {error_details}",
            f"Retry / Recovery Status: {recovery_status}",
        ]
    )
    return EmailMessagePayload(
        notification_type="CONNECTION_FAILED",
        subject=subject,
        body=body,
        fingerprint=compute_notification_fingerprint("CONNECTION_FAILED", subject, body),
    )


def build_scanner_condition_failure_notification(
    *,
    scan_time_str: str,
    failed_condition: str,
    affected_target: str,
    error_details: str,
    continued: bool,
    recovery_status: str,
) -> EmailMessagePayload:
    """Case D: Build notification for scanner condition failures (listing, stability, etc.)."""
    subject = "ONIX FTP Scan \u2013 Scanner Condition Failure"
    scan_flow = "Continued" if continued else "Stopped"
    body = "\n".join(
        [
            f"Scan Date & Time: {scan_time_str}",
            f"Failed Condition: {failed_condition}",
            f"Affected File / Directory: {affected_target}",
            f"Error Details: {error_details}",
            f"Scan Execution: {scan_flow}",
            f"Recovery Status: {recovery_status}",
        ]
    )
    return EmailMessagePayload(
        notification_type="SCANNER_FAILURE",
        subject=subject,
        body=body,
        fingerprint=compute_notification_fingerprint("SCANNER_FAILURE", subject, body),
    )


def build_partial_registration_notification(
    scan_result: ScanResult,
    *,
    scan_time_str: str,
    ftp_directory: str,
    recovery_status: str = "Failed files remain unregistered and will be retried on next scan",
) -> EmailMessagePayload:
    """Case E: Build notification when some new files registered and others failed."""
    subject = "ONIX FTP Scan \u2013 Partial Registration Failure"
    lines = [
        f"Scan Date & Time: {scan_time_str}",
        f"FTP Directory: {ftp_directory}",
        f"Successfully Registered: {scan_result.newly_registered}",
        f"Failed Registrations: {len(scan_result.failed_registrations)}",
        f"Retry / Recovery Status: {recovery_status}",
        "",
        "Successfully Registered Files:",
    ]
    for item in scan_result.registered_files:
        seq_str = str(item.filename_sequence) if item.filename_sequence is not None else "N/A"
        lines.append(f"  - {item.name} (Sequence: {seq_str}, Size: {item.size} bytes)")
    lines.append("")
    lines.append("Failed File Registrations:")
    for fail in scan_result.failed_registrations:
        lines.append(f"  - {fail.name} ({fail.remote_path}): {fail.error}")
    body = "\n".join(lines)
    return EmailMessagePayload(
        notification_type="PARTIAL_FAILURE",
        subject=subject,
        body=body,
        fingerprint=compute_notification_fingerprint("PARTIAL_FAILURE", subject, body),
    )


def build_critical_error_notification(
    *,
    scan_time_str: str,
    failed_component: str,
    error_description: str,
    traceback_details: str = "",
    recovery_status: str = "Manual investigation may be required if error persists",
) -> EmailMessagePayload:
    """Case F: Build critical internal system error notification (adapted from mail.py)."""
    subject = "ONIX FTP Automation \u2013 Critical System Failure"
    lines = [
        "CRITICAL SYSTEM FAILURE",
        "",
        f"Scan Date & Time: {scan_time_str}",
        f"Failed Component: {failed_component}",
        f"Error Description: {error_description}",
        f"Recovery Status: {recovery_status}",
    ]
    if traceback_details.strip():
        lines.extend(["", "Traceback Details:", traceback_details.strip()[:3000]])
    body = "\n".join(lines)
    return EmailMessagePayload(
        notification_type="CRITICAL_ERROR",
        subject=subject,
        body=body,
        fingerprint=compute_notification_fingerprint("CRITICAL_ERROR", subject, body),
    )


def classify_scan_notification(
    scan_result: ScanResult,
    *,
    scan_time: datetime,
    ftp_directory: str,
) -> EmailMessagePayload:
    """Classify a completed ScanResult into the appropriate Case A/B/D/E email payload."""
    scan_time_str = scan_time.strftime("%Y-%m-%d %H:%M:%S %Z").strip()

    if scan_result.failed_registrations and scan_result.newly_registered > 0:
        return build_partial_registration_notification(
            scan_result,
            scan_time_str=scan_time_str,
            ftp_directory=ftp_directory,
        )

    if scan_result.failed_registrations and scan_result.newly_registered == 0:
        first_err = scan_result.failed_registrations[0]
        return build_scanner_condition_failure_notification(
            scan_time_str=scan_time_str,
            failed_condition="Database registration failure",
            affected_target=first_err.remote_path,
            error_details=first_err.error,
            continued=False,
            recovery_status="Files remain unregistered; will retry on next scan",
        )

    if scan_result.newly_registered > 0:
        return build_new_files_notification(
            scan_result,
            scan_time_str=scan_time_str,
            ftp_directory=ftp_directory,
        )

    if scan_result.skipped_unstable > 0:
        affected = ", ".join(scan_result.unstable_files[:10]) or ftp_directory
        return build_scanner_condition_failure_notification(
            scan_time_str=scan_time_str,
            failed_condition="Incomplete or unstable file detected",
            affected_target=affected,
            error_details=(
                f"{scan_result.skipped_unstable} file(s) failed stability check "
                "and were not registered"
            ),
            continued=True,
            recovery_status="Unstable files will be re-checked on the next scheduled scan",
        )

    return build_no_new_files_notification()

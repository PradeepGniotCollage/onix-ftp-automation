"""Standalone SMTP STARTTLS diagnostic script (no auth, no email sent)."""

from __future__ import annotations

import contextlib
import smtplib
import ssl
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT / "src"))

from onix_automation.config import EmailConfig, load_env  # noqa: E402


def run_tls_diagnostic(server_host: str, server_port: int, timeout: int = 30) -> int:
    """Connect, EHLO, STARTTLS(ssl.create_default_context()), and post-TLS EHLO without auth."""
    print(f"Python version : {sys.version.split()[0]}")
    print(f"OpenSSL version: {ssl.OPENSSL_VERSION}")
    print(f"Target SMTP    : {server_host}:{server_port} (timeout={timeout}s)")

    stage = "TCP_CONNECT"
    smtp: smtplib.SMTP | None = None
    try:
        if server_port == 465:
            stage = "TLS_HANDSHAKE"
            ctx = ssl.create_default_context()
            smtp = smtplib.SMTP_SSL(server_host, server_port, timeout=timeout, context=ctx)
            tls_ver = smtp.sock.version() if hasattr(smtp.sock, "version") else "unknown"
            cipher = smtp.sock.cipher() if hasattr(smtp.sock, "cipher") else None
            print(f"[PASS] IMPLICIT_SSL_CONNECT: tls_version={tls_ver} cipher={cipher}")
            stage = "EHLO_AFTER_TLS"
            code, _ = smtp.ehlo()
            print(f"[PASS] EHLO_AFTER_TLS: code={code}")
            return 0
        smtp = smtplib.SMTP(timeout=timeout)
        stage = "TCP_CONNECT"
        code, greeting = smtp.connect(server_host, server_port)
        stage = "SMTP_GREETING"
        greeting_text = (
            greeting.decode(errors="replace") if isinstance(greeting, bytes) else str(greeting)
        )
        print(f"[PASS] TCP_CONNECT / SMTP_GREETING: code={code} msg={greeting_text}")

        stage = "EHLO_BEFORE_TLS"
        code, ehlo_msg = smtp.ehlo()
        print(f"[PASS] EHLO_BEFORE_TLS: code={code}")

        stage = "STARTTLS_COMMAND"
        ctx = ssl.create_default_context()
        # Separate STARTTLS command from TLS wrap to pinpoint exact failure stage.
        smtp.putcmd("STARTTLS")
        code, resp = smtp.getreply()
        resp_text = resp.decode(errors="replace") if isinstance(resp, bytes) else str(resp)
        if code != 220:
            print(f"[FAIL] STARTTLS_COMMAND: code={code} msg={resp_text}")
            return 1
        print(f"[PASS] STARTTLS_COMMAND: code={code} msg={resp_text}")

        stage = "TLS_HANDSHAKE"
        smtp.sock = ctx.wrap_socket(smtp.sock, server_hostname=server_host)
        smtp.file = None
        smtp.helo_resp = None
        smtp.ehlo_resp = None
        smtp.esmtp_features = {}
        smtp.does_esmtp = False
        tls_ver = smtp.sock.version() if hasattr(smtp.sock, "version") else "unknown"
        cipher = smtp.sock.cipher() if hasattr(smtp.sock, "cipher") else None
        print(f"[PASS] TLS_HANDSHAKE: tls_version={tls_ver} cipher={cipher}")

        stage = "EHLO_AFTER_TLS"
        code, _ = smtp.ehlo()
        print(f"[PASS] EHLO_AFTER_TLS: code={code}")
        return 0
    except Exception as exc:
        print(f"[FAIL] Stage={stage} | {type(exc).__name__}: {exc}")
        return 1
    finally:
        if smtp is not None:
            try:
                smtp.quit()
            except Exception:
                with contextlib.suppress(Exception):
                    smtp.close()


def main() -> int:
    load_env(_PROJECT_ROOT / ".env")
    cfg = EmailConfig.from_env()
    if not cfg.internal_smtp_server:
        print("[FAIL] INTERNAL_SMTP_SERVER is not configured")
        return 2
    return run_tls_diagnostic(
        cfg.internal_smtp_server,
        cfg.internal_smtp_port,
        timeout=cfg.smtp_timeout,
    )


if __name__ == "__main__":
    raise SystemExit(main())

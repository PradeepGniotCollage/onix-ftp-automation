"""Dummy FTP/FTPS server for local development and integration testing.

Reads all configuration from environment / .env via DummyFtpConfig.
Supports plain FTP by default and explicit FTPS (TLS_FTPHandler) when FTP_USE_FTPS=true.
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import FTPHandler, TLS_FTPHandler
from pyftpdlib.servers import FTPServer

# Allow running directly as `python scripts/dummy_ftp_server.py`
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT / "src"))

from onix_automation.config import DummyFtpConfig, load_env  # noqa: E402

logger = logging.getLogger("dummy_ftp_server")


# Generate a self-signed TLS certificate and private key for dev FTPS if missing.
def ensure_self_signed_cert(cert_file: Path, key_file: Path) -> None:
    """Generate a self-signed TLS certificate and private key for dev FTPS if missing."""
    if cert_file.exists() and key_file.exists():
        return

    from OpenSSL import crypto  # imported lazily when FTPS is enabled

    cert_file.parent.mkdir(parents=True, exist_ok=True)
    key_file.parent.mkdir(parents=True, exist_ok=True)

    key = crypto.PKey()
    key.generate_key(crypto.TYPE_RSA, 2048)

    cert = crypto.X509()
    cert.get_subject().CN = "onix-dummy-ftp"
    cert.set_serial_number(1000)
    cert.gmtime_adj_notBefore(0)
    cert.gmtime_adj_notAfter(365 * 24 * 60 * 60)
    cert.set_issuer(cert.get_subject())
    cert.set_pubkey(key)
    cert.sign(key, "sha256")

    cert_file.write_bytes(crypto.dump_certificate(crypto.FILETYPE_PEM, cert))
    key_file.write_bytes(crypto.dump_privatekey(crypto.FILETYPE_PEM, key))
    logger.info("Generated self-signed FTPS certificate at %s", cert_file)


# Create and configure a pyftpdlib FTPServer instance.
def build_ftp_server(cfg: DummyFtpConfig) -> FTPServer:
    """Create and configure a pyftpdlib FTPServer instance."""
    cfg.root_dir.mkdir(parents=True, exist_ok=True)
    incoming_dir = cfg.root_dir / cfg.remote_dir.lstrip("/")
    incoming_dir.mkdir(parents=True, exist_ok=True)

    authorizer = DummyAuthorizer()
    authorizer.add_user(cfg.user, cfg.password, str(cfg.root_dir), perm="elradfmwMT")

    if cfg.use_ftps:
        ensure_self_signed_cert(cfg.cert_file, cfg.key_file)
        handler_cls = TLS_FTPHandler
        handler_cls.certfile = str(cfg.cert_file)
        handler_cls.keyfile = str(cfg.key_file)
        handler_cls.tls_control_required = True
        handler_cls.tls_data_required = True
    else:
        handler_cls = FTPHandler

    handler_cls.authorizer = authorizer
    start_port, end_port = cfg.passive_ports
    handler_cls.passive_ports = range(start_port, end_port + 1)

    server = FTPServer((cfg.host, cfg.port), handler_cls)
    return server


# Main command-line entry point for running this tool.
def main() -> None:
    """Entry point for running the dummy FTP server."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    load_env()
    cfg = DummyFtpConfig.from_env()
    server = build_ftp_server(cfg)
    mode = "FTPS" if cfg.use_ftps else "FTP"
    logger.info(
        "Starting dummy %s server on %s:%s (root=%s, passive=%s-%s)",
        mode,
        cfg.host,
        cfg.port,
        cfg.root_dir,
        cfg.passive_ports[0],
        cfg.passive_ports[1],
    )
    server.serve_forever()


if __name__ == "__main__":
    main()

"""FTP and explicit FTPS client with UTC whole-second timestamp normalization."""

from __future__ import annotations

import contextlib
import ftplib
import logging
import posixpath
import re
import ssl
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from onix_automation.alerts import send_alert_webhook
from onix_automation.config import FtpConfig
from onix_automation.errors import ConfigError, RetryableError

logger = logging.getLogger(__name__)

_UNIX_LIST_RE = re.compile(
    r"^(?P<perms>[bcdlps-][rwxstST-]{9})\s+\d+\s+\S+\s+\S+\s+"
    r"(?P<size>\d+)\s+(?P<month>[A-Za-z]{3})\s+(?P<day>\d{1,2})\s+"
    r"(?P<year_or_time>\d{4}|\d{1,2}:\d{2})\s+(?P<name>.+)$"
)
_DOS_LIST_RE = re.compile(
    r"^(?P<date>\d{2}-\d{2}-\d{2,4})\s+(?P<time>\d{1,2}:\d{2}[AP]M)\s+"
    r"(?P<size_or_dir><DIR>|\d+)\s+(?P<name>.+)$",
    re.IGNORECASE,
)
_MONTH_MAP = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}


class RemoteFileInfo:
    """Metadata for a single remote FTP file, with UTC whole-second mtime."""

    __slots__ = ("name", "remote_path", "size", "modified_at", "time_source")

    # Initialize the object with its configuration and state.
    def __init__(
        self,
        *,
        name: str,
        remote_path: str,
        size: int,
        modified_at: datetime | None,
        time_source: str,
    ) -> None:
        self.name = name
        self.remote_path = remote_path
        self.size = size
        self.modified_at = (
            modified_at.astimezone(UTC).replace(microsecond=0) if modified_at is not None else None
        )
        self.time_source = time_source

    # Return a readable string representation of this object.
    def __repr__(self) -> str:
        return (
            f"RemoteFileInfo(name={self.name!r}, size={self.size}, "
            f"modified_at={self.modified_at!r}, source={self.time_source!r})"
        )


# Parse an MLSD 'modify' fact (YYYYMMDDHHMMSS[.sss]) as UTC whole seconds.
def parse_mlsd_modify(modify_str: str) -> datetime:
    """Parse an MLSD 'modify' fact (YYYYMMDDHHMMSS[.sss]) as UTC whole seconds."""
    base = modify_str.strip().split(".", 1)[0]
    if len(base) != 14 or not base.isdigit():
        raise ValueError(f"Invalid MLSD modify timestamp: {modify_str!r}")
    dt = datetime.strptime(base, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    return dt.replace(microsecond=0)


# Parse an FTP MDTM response ('213 YYYYMMDDHHMMSS[.sss]') as UTC whole seconds.
def parse_mdtm_response(resp: str) -> datetime:
    """Parse an FTP MDTM response ('213 YYYYMMDDHHMMSS[.sss]') as UTC whole seconds."""
    parts = resp.strip().split()
    if len(parts) < 2 or not parts[0].startswith("213"):
        raise ValueError(f"Unexpected MDTM response: {resp!r}")
    return parse_mlsd_modify(parts[1])


# Parse a single Unix or DOS LIST line into (name, size, utc_mtime) or None for dirs.
def parse_list_line(
    line: str,
    list_timezone: str,
    reference_utc: datetime | None = None,
) -> tuple[str, int, datetime | None] | None:
    """Parse a single Unix or DOS LIST line into (name, size, utc_mtime) or None for dirs."""
    tz = ZoneInfo(list_timezone)
    ref_utc = reference_utc or datetime.now(UTC)

    m_unix = _UNIX_LIST_RE.match(line.strip())
    if m_unix:
        if m_unix.group("perms").startswith("d"):
            return None
        name = m_unix.group("name").strip()
        if name in {".", ".."}:
            return None
        size = int(m_unix.group("size"))
        month = _MONTH_MAP.get(m_unix.group("month").lower())
        if month is None:
            return name, size, None
        day = int(m_unix.group("day"))
        yt = m_unix.group("year_or_time")
        if ":" in yt:
            hour, minute = (int(p) for p in yt.split(":", 1))
            ref_local = ref_utc.astimezone(tz)
            year = ref_local.year
            try:
                local_dt = datetime(year, month, day, hour, minute, 0, tzinfo=tz)
                if local_dt - ref_local > timedelta(days=1):
                    local_dt = datetime(year - 1, month, day, hour, minute, 0, tzinfo=tz)
            except ValueError:
                try:
                    local_dt = datetime(year - 1, month, day, hour, minute, 0, tzinfo=tz)
                except ValueError:
                    return name, size, None
        else:
            year = int(yt)
            try:
                local_dt = datetime(year, month, day, 0, 0, 0, tzinfo=tz)
            except ValueError:
                return name, size, None
        return name, size, local_dt.astimezone(UTC).replace(microsecond=0)

    m_dos = _DOS_LIST_RE.match(line.strip())
    if m_dos:
        if m_dos.group("size_or_dir").upper() == "<DIR>":
            return None
        name = m_dos.group("name").strip()
        size = int(m_dos.group("size_or_dir"))
        date_str = m_dos.group("date")
        time_str = m_dos.group("time").upper()
        fmt = "%m-%d-%Y %I:%M%p" if len(date_str.split("-")[-1]) == 4 else "%m-%d-%y %I:%M%p"
        try:
            local_dt = datetime.strptime(f"{date_str} {time_str}", fmt).replace(tzinfo=tz)
        except ValueError:
            return name, size, None
        return name, size, local_dt.astimezone(UTC).replace(microsecond=0)

    return None


class _SessionReuseFTP_TLS(ftplib.FTP_TLS):
    """FTP_TLS subclass that reuses the control connection's TLS session on data sockets."""

    def ntransfercmd(self, cmd: str, rest: int | None = None) -> tuple[Any, int | None]:
        conn, size = ftplib.FTP.ntransfercmd(self, cmd, rest)
        if self._prot_p:
            session = getattr(self.sock, "session", None)
            conn = self.context.wrap_socket(
                conn,
                server_hostname=self.host,
                session=session,
            )
        return conn, size


class FtpClient:
    """Managed FTP / explicit FTPS client."""

    # Initialize the object with its configuration and state.
    def __init__(self, cfg: FtpConfig, *, alert_webhook_url: str | None = None) -> None:
        self.cfg = cfg
        self.alert_webhook_url = alert_webhook_url
        self._ftp: ftplib.FTP | None = None

    # Enter context manager and open the resource.
    def __enter__(self) -> FtpClient:
        self.connect()
        return self

    # Exit context manager and clean up the resource.
    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    # Open a connection and authenticate with the server.
    def connect(self) -> None:
        """Connect, authenticate, enable TLS protection if FTPS, and set passive mode."""
        ftp: ftplib.FTP | None = None
        try:
            if self.cfg.use_ftps:
                if self.cfg.tls_verify:
                    ctx = ssl.create_default_context(cafile=self.cfg.tls_ca_file)
                else:
                    ctx = ssl.create_default_context()
                    ctx.check_hostname = False
                    ctx.verify_mode = ssl.CERT_NONE
                ftp = _SessionReuseFTP_TLS(context=ctx)
            else:
                ftp = ftplib.FTP()

            ftp.connect(self.cfg.host, self.cfg.port, timeout=self.cfg.timeout)
            ftp.login(self.cfg.user, self.cfg.password)
            if self.cfg.use_ftps and isinstance(ftp, ftplib.FTP_TLS):
                ftp.prot_p()
            ftp.set_pasv(self.cfg.passive)
            ftp.voidcmd("TYPE I")
            self._ftp = ftp
        except (*ftplib.all_errors, OSError, ssl.SSLError) as exc:
            if ftp is not None:
                with contextlib.suppress(Exception):
                    ftp.close()
            self.close()
            raise RetryableError(f"FTP connection failed: {exc}") from exc

    # Verify the FTP control connection is alive via NOOP, reconnecting if closed.
    def ensure_connected(self) -> None:
        """Verify the FTP control connection is alive via NOOP, reconnecting if closed."""
        if self._ftp is not None and getattr(self._ftp, "sock", None) is not None:
            try:
                self._ftp.voidcmd("NOOP")
                return
            except (*ftplib.all_errors, OSError, ssl.SSLError, AttributeError) as exc:
                logger.info("FTP control connection lost (%s); reconnecting", exc)
        if self._ftp is not None:
            self.close()
        self.connect()

    # Close the connection cleanly.
    def close(self) -> None:
        """Close the FTP connection cleanly."""
        if self._ftp is not None:
            try:
                self._ftp.quit()
            except Exception:
                with contextlib.suppress(Exception):
                    self._ftp.close()
            self._ftp = None

    # Require conn.
    def _require_conn(self) -> ftplib.FTP:
        if self._ftp is None:
            raise RetryableError("FTP client is not connected")
        return self._ftp

    # List files in remote_dir using FTP_TIME_SOURCE policy (mlsd -> mdtm -> list).
    def list_files(self, remote_dir: str | None = None) -> list[RemoteFileInfo]:
        """List files in remote_dir using FTP_TIME_SOURCE policy (mlsd -> mdtm -> list)."""
        ftp = self._require_conn()
        target_dir = remote_dir or self.cfg.remote_dir
        try:
            ftp.cwd(target_dir)
        except ftplib.all_errors as exc:
            raise RetryableError(f"FTP CWD {target_dir!r} failed: {exc}") from exc

        mode = self.cfg.time_source
        try:
            if mode in {"auto", "mlsd"}:
                try:
                    return self._list_via_mlsd(ftp, target_dir)
                except ftplib.error_perm as exc:
                    if mode == "mlsd":
                        raise RetryableError(f"MLSD failed: {exc}") from exc
                    logger.info("MLSD unavailable (%s); falling back to NLST+MDTM", exc)

            if mode in {"auto", "mdtm"}:
                try:
                    return self._list_via_mdtm(ftp, target_dir)
                except ftplib.error_perm as exc:
                    if mode == "mdtm":
                        raise RetryableError(f"MDTM failed: {exc}") from exc
                    logger.warning(
                        "MDTM unavailable (%s); falling back to LIST with FTP_LIST_TIMEZONE=%s",
                        exc,
                        self.cfg.list_timezone,
                    )

            return self._list_via_list(ftp, target_dir)
        except RetryableError:
            raise
        except (*ftplib.all_errors, OSError, ssl.SSLError) as exc:
            raise RetryableError(f"FTP listing failed in {target_dir!r}: {exc}") from exc

    # List via mlsd.
    def _list_via_mlsd(self, ftp: ftplib.FTP, target_dir: str) -> list[RemoteFileInfo]:
        results: list[RemoteFileInfo] = []
        for name, facts in ftp.mlsd():
            if facts.get("type") != "file":
                continue
            raw_size = facts.get("size")
            if raw_size is None:
                raise RetryableError(f"MLSD entry {name!r} is missing 'size' fact")
            try:
                size = int(raw_size)
            except ValueError as exc:
                raise RetryableError(
                    f"MLSD entry {name!r} has invalid 'size' fact: {raw_size!r}"
                ) from exc
            modify = facts.get("modify")
            try:
                mtime = parse_mlsd_modify(modify) if modify else None
            except ValueError as exc:
                raise RetryableError(
                    f"MLSD entry {name!r} has invalid 'modify' fact: {modify!r}"
                ) from exc
            results.append(
                RemoteFileInfo(
                    name=name,
                    remote_path=posixpath.join(target_dir, name),
                    size=size,
                    modified_at=mtime,
                    time_source="mlsd",
                )
            )
        return results

    # List via mdtm.
    def _list_via_mdtm(self, ftp: ftplib.FTP, target_dir: str) -> list[RemoteFileInfo]:
        try:
            names = ftp.nlst()
        except ftplib.error_perm as exc:
            msg = str(exc).lower()
            if "no files" in msg or "empty" in msg:
                return []
            raise
        ftp.voidcmd("TYPE I")
        results: list[RemoteFileInfo] = []
        failed_entries: list[str] = []
        non_dir_candidates = 0

        for raw_name in names:
            name = posixpath.basename(raw_name.rstrip("/"))
            if not name or name in {".", ".."}:
                continue
            try:
                size = ftp.size(name)
            except ftplib.error_perm as exc:
                is_dir = False
                if "ascii" not in str(exc).lower():
                    try:
                        ftp.cwd(posixpath.join(target_dir, name))
                        ftp.cwd(target_dir)
                        is_dir = True
                    except ftplib.error_perm:
                        is_dir = False
                if is_dir:
                    continue
                non_dir_candidates += 1
                failed_entries.append(f"{name}: {exc}")
                logger.warning("FTP SIZE failed for %s: %s", name, exc)
                continue

            non_dir_candidates += 1
            if size is None:
                failed_entries.append(f"{name}: SIZE returned None")
                continue
            resp = ftp.voidcmd(f"MDTM {name}")
            try:
                mtime = parse_mdtm_response(resp)
            except ValueError as exc:
                raise RetryableError(f"Invalid MDTM timestamp for {name!r}: {resp!r}") from exc
            results.append(
                RemoteFileInfo(
                    name=name,
                    remote_path=posixpath.join(target_dir, name),
                    size=int(size),
                    modified_at=mtime,
                    time_source="mdtm",
                )
            )

        if non_dir_candidates > 0 and not results:
            msg = (
                f"NLST returned {non_dir_candidates} entries in {target_dir!r} "
                f"but 0 files could be stat'd ({'; '.join(failed_entries[:3])})"
            )
            logger.error(msg)
            send_alert_webhook(
                self.alert_webhook_url,
                event_type="SCAN_EMPTY_SUSPECT",
                file_id=0,
                file_name=target_dir,
                error_summary=msg,
            )
            raise RetryableError(msg)

        return results

    # List via list.
    def _list_via_list(self, ftp: ftplib.FTP, target_dir: str) -> list[RemoteFileInfo]:
        if not self.cfg.list_timezone:
            raise ConfigError(
                "FTP_LIST_TIMEZONE (IANA timezone) is required when falling back to FTP LIST"
            )
        logger.warning(
            "Using LIST date parsing with FTP_LIST_TIMEZONE=%s; precision is limited",
            self.cfg.list_timezone,
        )
        lines: list[str] = []
        ftp.retrlines("LIST", lines.append)
        results: list[RemoteFileInfo] = []
        unparsed_lines: list[str] = []
        for line in lines:
            stripped = line.strip()
            if not stripped or stripped.lower().startswith("total "):
                continue
            parsed = parse_list_line(line, self.cfg.list_timezone)
            if parsed is None:
                # Unix directories ('d...') and DOS '<DIR>' legitimately return None
                if not (stripped.startswith("d") or "<DIR>" in stripped.upper()):
                    unparsed_lines.append(stripped)
                continue
            name, size, mtime = parsed
            results.append(
                RemoteFileInfo(
                    name=name,
                    remote_path=posixpath.join(target_dir, name),
                    size=size,
                    modified_at=mtime,
                    time_source="list",
                )
            )
        if unparsed_lines and not results:
            raise RetryableError(
                f"FTP LIST returned {len(unparsed_lines)} unparseable line(s) in {target_dir!r}: "
                f"{unparsed_lines[0][:120]!r}"
            )
        return results

    # Stat via mlst.
    def _stat_via_mlst(self, ftp: ftplib.FTP, remote_path: str) -> RemoteFileInfo | None:
        resp = ftp.sendcmd(f"MLST {remote_path}")
        for line in resp.splitlines():
            stripped = line.strip()
            if "=" not in stripped or ";" not in stripped:
                continue
            facts_part = stripped.split(" ", 1)[0]
            facts: dict[str, str] = {}
            for item in facts_part.split(";"):
                if "=" in item:
                    k, v = item.split("=", 1)
                    facts[k.strip().lower()] = v.strip()
            if facts.get("type") != "file":
                return None
            raw_size = facts.get("size")
            if raw_size is None:
                raise RetryableError(f"MLST entry {remote_path!r} is missing 'size' fact")
            try:
                size = int(raw_size)
            except ValueError as exc:
                raise RetryableError(
                    f"MLST entry {remote_path!r} has invalid 'size' fact: {raw_size!r}"
                ) from exc
            modify = facts.get("modify")
            try:
                mtime = parse_mlsd_modify(modify) if modify else None
            except ValueError as exc:
                raise RetryableError(
                    f"MLST entry {remote_path!r} has invalid 'modify' fact: {modify!r}"
                ) from exc
            return RemoteFileInfo(
                name=posixpath.basename(remote_path),
                remote_path=remote_path,
                size=size,
                modified_at=mtime,
                time_source="mlsd",
            )
        return None

    # Re-stat a single remote file using MLST or SIZE+MDTM (or LIST fallback).
    def stat_file(self, remote_path: str) -> RemoteFileInfo | None:
        """Re-stat a single remote file using MLST or SIZE+MDTM (or LIST fallback)."""
        ftp = self._require_conn()
        remote_dir = posixpath.dirname(remote_path) or "/"
        target_name = posixpath.basename(remote_path)
        mode = self.cfg.time_source

        if mode in {"auto", "mlsd"}:
            try:
                return self._stat_via_mlst(ftp, remote_path)
            except ftplib.error_perm as exc:
                if mode == "mlsd":
                    # Some servers support MLSD but not MLST; preserve mlsd mode behavior
                    try:
                        ftp.cwd(remote_dir)
                        for entry in self._list_via_mlsd(ftp, remote_dir):
                            if entry.name == target_name:
                                return entry
                    except (*ftplib.all_errors, OSError, ssl.SSLError) as mlsd_exc:
                        raise RetryableError(
                            f"FTP stat_file MLSD failed for {remote_path!r}: {mlsd_exc}"
                        ) from mlsd_exc
                    return None
                logger.debug(
                    "MLST unavailable for %s (%s); falling back to SIZE+MDTM", remote_path, exc
                )
            except (*ftplib.all_errors, OSError, ssl.SSLError) as exc:
                raise RetryableError(
                    f"FTP stat_file MLST failed for {remote_path!r}: {exc}"
                ) from exc

        if mode in {"auto", "mdtm"}:
            try:
                ftp.voidcmd("TYPE I")
                size = ftp.size(remote_path)
                if size is None:
                    return None
                resp = ftp.voidcmd(f"MDTM {remote_path}")
            except ftplib.error_perm as exc:
                if mode == "mdtm":
                    return None
                logger.debug("SIZE+MDTM failed for %s (%s); falling back to LIST", remote_path, exc)
            except (*ftplib.all_errors, OSError, ssl.SSLError) as exc:
                raise RetryableError(
                    f"FTP stat_file SIZE+MDTM failed for {remote_path!r}: {exc}"
                ) from exc
            else:
                try:
                    mtime = parse_mdtm_response(resp)
                except ValueError as exc:
                    raise RetryableError(
                        f"Invalid MDTM timestamp for {remote_path!r}: {resp!r}"
                    ) from exc
                return RemoteFileInfo(
                    name=target_name,
                    remote_path=remote_path,
                    size=int(size),
                    modified_at=mtime,
                    time_source="mdtm",
                )

        for entry in self.list_files(remote_dir):
            if entry.name == target_name:
                return entry
        return None

    # Download remote_path into dest_path in binary mode.
    def download_file(self, remote_path: str, dest_path: Path) -> None:
        """Download remote_path into dest_path in binary mode."""
        ftp = self._require_conn()
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with dest_path.open("wb") as fh:
                ftp.retrbinary(f"RETR {remote_path}", fh.write)
        except (*ftplib.all_errors, OSError, ssl.SSLError) as exc:
            raise RetryableError(f"FTP download failed for {remote_path!r}: {exc}") from exc

    # Optionally delete or move the remote FTP file after COMPLETED.
    def apply_remote_action(
        self,
        remote_path: str,
        *,
        action: str,
        archive_dir: str,
    ) -> None:
        """Optionally delete or move the remote FTP file after COMPLETED."""
        if action == "none":
            return
        ftp = self._require_conn()
        if action == "delete":
            ftp.delete(remote_path)
            return
        if action == "move":
            with contextlib.suppress(ftplib.error_perm):
                ftp.mkd(archive_dir)
            base_name = posixpath.basename(remote_path)
            dest = posixpath.join(archive_dir, base_name)
            try:
                if self.stat_file(dest) is not None:
                    stem, dot, ext = base_name.rpartition(".")
                    if dot:
                        unique_name = f"{stem}__{uuid.uuid4().hex[:8]}.{ext}"
                    else:
                        unique_name = f"{base_name}__{uuid.uuid4().hex[:8]}"
                    dest = posixpath.join(archive_dir, unique_name)
            except Exception as exc:
                logger.debug("Could not pre-stat move destination %s (%s)", dest, exc)
            ftp.rename(remote_path, dest)

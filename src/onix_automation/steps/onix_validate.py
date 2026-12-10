"""ONIX .add and .upd file identification and XML validation (post-ZIP_VALIDATE)."""

from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from onix_automation.errors import NonRetryableError

logger = logging.getLogger(__name__)

SKIPPED_NON_XML_FORMAT = "SKIPPED_NON_XML_FORMAT"
SKIPPED_MALFORMED_XML = "SKIPPED_MALFORMED_XML"
SKIPPED_UNEXPECTED_XML_ROOT = "SKIPPED_UNEXPECTED_XML_ROOT"

_ONIX_ROOT_TAGS = {"ONIXMessage", "ONIXmessage"}
_ONIX_NS_PREFIXES = (
    "http://ns.editeur.org/onix/",
    "https://ns.editeur.org/onix/",
    "http://www.editeur.org/onix/",
    "https://www.editeur.org/onix/",
)
_DISALLOWED_XML_DECL_RE = re.compile(rb"<!\s*(DOCTYPE|ENTITY)\b", re.IGNORECASE)


@dataclass(frozen=True)
class ContentDetectionResult:
    """Result of streaming content-format detection on an extracted file."""

    is_valid_onix_xml: bool
    # VALID_ONIX_XML | SKIPPED_NON_XML_FORMAT | SKIPPED_MALFORMED_XML | SKIPPED_UNEXPECTED_XML_ROOT
    status_code: str
    reason: str
    onix_version: str | None = None
    namespace: str | None = None
    product_count: int = 0


def _has_disallowed_xml_decl_streaming(file_path: Path, chunk_size: int = 65536) -> bool:
    """Scan file in bounded chunks for <!DOCTYPE or <!ENTITY without loading full file."""
    overlap = b""
    with file_path.open("rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            window = overlap + chunk
            if _DISALLOWED_XML_DECL_RE.search(window):
                return True
            overlap = window[-32:]
    return False


class _LeadingStripStream:
    """Streaming binary file wrapper that strips leading UTF-8 BOM and whitespace."""

    def __init__(self, raw_fh: Any) -> None:
        self._fh = raw_fh
        self._stripped = False

    def read(self, size: int = -1) -> bytes:
        if self._stripped:
            return self._fh.read(size)
        while True:
            chunk = self._fh.read(size if size and size > 0 else 65536)
            if not chunk:
                self._stripped = True
                return b""
            if chunk.startswith(b"\xef\xbb\xbf"):
                chunk = chunk[3:]
            chunk = chunk.lstrip(b" \t\r\n")
            if chunk:
                self._stripped = True
                return chunk


def detect_onix_xml_file(file_path: Path) -> ContentDetectionResult:
    """Detect actual file format via streaming inspection and validate ONIX XML root.

    Handles UTF-8 BOM, leading whitespace, XML declarations, malformed XML,
    encoding errors, and large files (O(1) memory via ElementTree.iterparse + clear()).
    """
    if not file_path.is_file():
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_NON_XML_FORMAT,
            reason=f"{SKIPPED_NON_XML_FORMAT}: Extracted file missing: {file_path.name}",
        )

    with file_path.open("rb") as fh:
        prefix = fh.read(8192)

    stripped = prefix.lstrip(b"\xef\xbb\xbf").lstrip(b" \t\r\n")
    if not stripped:
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_NON_XML_FORMAT,
            reason=f"{SKIPPED_NON_XML_FORMAT}: File {file_path.name!r} is empty",
        )
    if not stripped.startswith(b"<"):
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_NON_XML_FORMAT,
            reason=(
                f"{SKIPPED_NON_XML_FORMAT}: File {file_path.name!r} does not contain XML "
                "(e.g. TSV/CSV/plain text)"
            ),
        )

    if _has_disallowed_xml_decl_streaming(file_path):
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_MALFORMED_XML,
            reason=(
                f"{SKIPPED_MALFORMED_XML}: File {file_path.name!r} contains disallowed "
                "DOCTYPE/ENTITY declaration"
            ),
        )

    root_found = False
    local_root: str | None = None
    ns: str | None = None
    onix_version: str | None = None
    depth = 0
    product_count = 0

    try:
        with file_path.open("rb") as fh:
            stream = _LeadingStripStream(fh)
            for event, elem in ET.iterparse(stream, events=("start", "end")):
                if event == "start":
                    depth += 1
                    if depth == 1 and not root_found:
                        root_found = True
                        ns, local_root = _split_tag(elem.tag)
                        onix_version = _detect_onix_version(elem, ns)
                    elif depth == 2:
                        _, child_local = _split_tag(elem.tag)
                        if child_local in {"Product", "product"}:
                            product_count += 1
                else:
                    depth -= 1
                    elem.clear()
    except (ET.ParseError, UnicodeDecodeError) as exc:
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_MALFORMED_XML,
            reason=f"{SKIPPED_MALFORMED_XML}: Malformed XML in {file_path.name!r}: {exc}",
        )

    if not root_found or local_root not in _ONIX_ROOT_TAGS:
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_UNEXPECTED_XML_ROOT,
            reason=(
                f"{SKIPPED_UNEXPECTED_XML_ROOT}: File {file_path.name!r} has unexpected root "
                f"element {local_root!r} (expected ONIXMessage)"
            ),
        )

    if ns is not None and not ns.startswith(_ONIX_NS_PREFIXES):
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_UNEXPECTED_XML_ROOT,
            reason=(
                f"{SKIPPED_UNEXPECTED_XML_ROOT}: File {file_path.name!r} has non-ONIX "
                f"XML namespace {ns!r}"
            ),
        )

    return ContentDetectionResult(
        is_valid_onix_xml=True,
        status_code="VALID_ONIX_XML",
        reason=f"ONIX v{onix_version} ({product_count} products)",
        onix_version=onix_version,
        namespace=ns,
        product_count=product_count,
    )


@dataclass(frozen=True)
class OnixFileInfo:
    """Validated ONIX .add or .upd entry inside a ZIP archive."""

    archive_path: str
    kind: str  # ADD | UPD
    onix_version: str
    namespace: str | None
    product_count: int


@dataclass(frozen=True)
class OnixValidationReport:
    """Summary of all identified and validated ONIX files in a ZIP archive."""

    files: tuple[OnixFileInfo, ...]


def _split_tag(tag: str) -> tuple[str | None, str]:
    if tag.startswith("{") and "}" in tag:
        ns, local = tag[1:].split("}", 1)
        return ns, local
    return None, tag


def _detect_onix_version(root: ET.Element, namespace: str | None) -> str:
    release = (root.attrib.get("release") or "").strip()
    if release:
        return release
    if namespace:
        if "/3.1/" in namespace:
            return "3.1"
        if "/3.0/" in namespace:
            return "3.0"
        if "/2.1/" in namespace:
            return "2.1"
    return "2.1"


def validate_onix_xml_bytes(raw_bytes: bytes, *, entry_name: str) -> OnixFileInfo:
    """Safely parse and validate a single .add or .upd file as ONIX XML."""
    if not raw_bytes or not raw_bytes.strip():
        raise NonRetryableError(f"ONIX file {entry_name!r} is empty")

    if _DISALLOWED_XML_DECL_RE.search(raw_bytes):
        raise NonRetryableError(
            f"ONIX file {entry_name!r} contains disallowed DOCTYPE/ENTITY declaration"
        )

    try:
        root = ET.fromstring(raw_bytes)
    except ET.ParseError as exc:
        raise NonRetryableError(f"Malformed XML in ONIX file {entry_name!r}: {exc}") from exc

    ns, local_root = _split_tag(root.tag)
    if local_root not in _ONIX_ROOT_TAGS:
        raise NonRetryableError(
            f"File {entry_name!r} is not valid ONIX XML (unexpected root tag {local_root!r})"
        )

    if ns is not None and not ns.startswith(_ONIX_NS_PREFIXES):
        raise NonRetryableError(f"File {entry_name!r} has non-ONIX XML namespace {ns!r}")

    child_locals = [_split_tag(child.tag)[1] for child in root]
    product_count = sum(1 for c in child_locals if c in {"Product", "product"})
    has_header = any(c in {"Header", "header"} for c in child_locals)
    if product_count == 0 and not has_header:
        raise NonRetryableError(
            f"ONIX file {entry_name!r} is missing expected <Header>/<Product> structure"
        )
    if product_count == 0:
        raise NonRetryableError(f"ONIX file {entry_name!r} contains 0 <Product> records")

    version = _detect_onix_version(root, ns)
    kind = "ADD" if entry_name.lower().endswith(".add") else "UPD"
    return OnixFileInfo(
        archive_path=entry_name,
        kind=kind,
        onix_version=version,
        namespace=ns,
        product_count=product_count,
    )


def identify_and_validate_onix_zip(
    zip_path: Path,
    *,
    max_uncompressed_bytes: int,
) -> OnixValidationReport:
    """Identify all .add and .upd files in a validated ZIP and verify ONIX XML structure."""
    if not zip_path.is_file():
        raise NonRetryableError(f"Validated ZIP not found for ONIX check: {zip_path}")

    validated: list[OnixFileInfo] = []
    total_read = 0

    with zipfile.ZipFile(zip_path, "r") as zf:
        candidates = [
            info
            for info in zf.infolist()
            if not info.is_dir() and info.filename.lower().endswith((".add", ".upd"))
        ]
        if not candidates:
            raise NonRetryableError(f"No .add or .upd ONIX files found in {zip_path.name}")

        for info in candidates:
            with zf.open(info, "r") as member:
                data = member.read(max_uncompressed_bytes - total_read + 1)
            total_read += len(data)
            if total_read > max_uncompressed_bytes:
                raise NonRetryableError(
                    "ONIX .add/.upd contents exceed MAX_UNCOMPRESSED_BYTES limit"
                )
            validated.append(validate_onix_xml_bytes(data, entry_name=info.filename))

    logger.info(
        "Validated %d ONIX .add/.upd file(s) in %s",
        len(validated),
        zip_path.name,
    )
    return OnixValidationReport(files=tuple(validated))

"""ONIX .add and .upd file identification and XML validation (post-ZIP_VALIDATE)."""

from __future__ import annotations

import logging
import re
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass
from pathlib import Path

from onix_automation.errors import NonRetryableError

logger = logging.getLogger(__name__)

_ONIX_ROOT_TAGS = {"ONIXMessage", "ONIXmessage"}
_ONIX_NS_PREFIXES = (
    "http://ns.editeur.org/onix/",
    "https://ns.editeur.org/onix/",
    "http://www.editeur.org/onix/",
    "https://www.editeur.org/onix/",
)
_DISALLOWED_XML_DECL_RE = re.compile(rb"<!\s*(DOCTYPE|ENTITY)\b", re.IGNORECASE)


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

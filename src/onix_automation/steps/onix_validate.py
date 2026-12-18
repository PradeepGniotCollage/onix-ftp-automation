"""ONIX .add and .upd file identification and XML validation (post-ZIP_VALIDATE)."""

from __future__ import annotations

import codecs
import csv
import html.entities
import io
import logging
import re
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from defusedxml import ElementTree as ET
from defusedxml.common import DefusedXmlException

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
# Allow standard external DOCTYPE (Python expat does not fetch external DTDs),
# while rejecting ENTITY declarations and internal DOCTYPE subsets.
_DISALLOWED_XML_DECL_RE = re.compile(rb"<!\s*(?:ENTITY\b|DOCTYPE\b[^>\[]*\[)", re.IGNORECASE)
_NAMED_ENTITY_RE = re.compile(rb"&([A-Za-z][A-Za-z0-9]*);")
_XML_BUILTIN_ENTITIES = frozenset({b"amp", b"lt", b"gt", b"quot", b"apos"})
_XML_ENC_DECL_RE = re.compile(
    rb'^(<\?xml\b[^>]*?\bencoding\s*=\s*["\'])(?:utf-16(?:le|be)?|utf-32(?:le|be)?)(["\'])',
    re.IGNORECASE,
)


def _detect_bom_encoding(prefix: bytes) -> tuple[str, int]:
    """Detect BOM encoding and return (codec_name, bom_byte_length)."""
    if prefix.startswith(b"\xff\xfe\x00\x00"):
        return "utf-32-le", 4
    if prefix.startswith(b"\x00\x00\xfe\xff"):
        return "utf-32-be", 4
    if prefix.startswith(b"\xff\xfe"):
        return "utf-16-le", 2
    if prefix.startswith(b"\xfe\xff"):
        return "utf-16-be", 2
    if prefix.startswith(b"\xef\xbb\xbf"):
        return "utf-8", 3
    return "utf-8", 0


def _replace_known_named_entities(data: bytes) -> bytes:
    """Translate HTML/ONIX 2.1 named entities (e.g. &eacute;) to numeric refs (&#233;)."""

    def _sub(match: re.Match[bytes]) -> bytes:
        name = match.group(1)
        if name in _XML_BUILTIN_ENTITIES:
            return match.group(0)
        cp = html.entities.name2codepoint.get(name.decode("ascii", errors="ignore"))
        if cp is not None:
            return f"&#{cp};".encode("ascii")
        return match.group(0)

    return _NAMED_ENTITY_RE.sub(_sub, data)


@dataclass(frozen=True)
class _ParsedOnixXml:
    root_found: bool
    local_root: str | None
    namespace: str | None
    onix_version: str
    product_count: int
    has_header: bool
    bytes_read: int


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
    has_header: bool = False
    local_root: str | None = None
    is_delimited_text: bool = False
    is_empty: bool = False
    is_binary: bool = False


def _inspect_non_xml_text(prefix: bytes, *, total_size: int) -> tuple[bool, bool, bool]:
    """Return (is_empty, is_binary, is_delimited_text) for non-XML content."""
    if not prefix:
        return True, False, False
    enc, bom_len = _detect_bom_encoding(prefix)
    body = prefix[bom_len:]
    if not body:
        return True, False, False
    try:
        text = body.decode(enc, errors="strict")
    except UnicodeDecodeError:
        # Allow a partial multibyte sequence only at the tail of a prefix buffer
        if total_size > len(prefix) and len(body) > 4:
            try:
                text = body[:-4].decode(enc, errors="strict")
            except UnicodeDecodeError:
                return False, True, False
        else:
            return False, True, False

    if "\x00" in text:
        return False, True, False
    for ch in text:
        code = ord(ch)
        if code < 32 and ch not in ("\t", "\r", "\n"):
            return False, True, False

    stripped = text.strip()
    if not stripped:
        return True, False, False

    raw_lines = [ln for ln in text.splitlines() if ln.strip()]
    if not raw_lines:
        return True, False, False
    # If the prefix truncated mid-file, ignore the final potentially partial line
    sample_lines = (
        raw_lines[:-1] if (total_size > len(prefix) and len(raw_lines) > 1) else raw_lines
    )
    sample_lines = sample_lines[:10]

    for delim in ("\t", ","):
        try:
            rows = list(csv.reader(sample_lines, delimiter=delim))
        except csv.Error:
            continue
        if not rows:
            continue
        col_counts = [len(r) for r in rows]
        if col_counts[0] >= 2 and all(c == col_counts[0] for c in col_counts):
            return False, False, True

    return False, False, False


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

    Handles UTF-8/UTF-16/UTF-32 BOM, leading whitespace, XML declarations, ONIX 2.1
    external DOCTYPE + named entities, malformed XML, and large files (O(1) memory).
    """
    if not file_path.is_file():
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_NON_XML_FORMAT,
            reason=f"{SKIPPED_NON_XML_FORMAT}: Extracted file missing: {file_path.name}",
        )

    with file_path.open("rb") as fh:
        prefix = fh.read(65536)
    file_size = file_path.stat().st_size

    enc, bom_len = _detect_bom_encoding(prefix)
    try:
        decoded_prefix = prefix[bom_len:].decode(enc, errors="ignore").lstrip()
    except LookupError:
        decoded_prefix = ""
    if not decoded_prefix:
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_NON_XML_FORMAT,
            reason=f"{SKIPPED_NON_XML_FORMAT}: File {file_path.name!r} is empty",
            is_empty=True,
        )
    if not decoded_prefix.startswith("<"):
        is_empty, is_binary, is_delimited = _inspect_non_xml_text(prefix, total_size=file_size)
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_NON_XML_FORMAT,
            reason=(
                f"{SKIPPED_NON_XML_FORMAT}: File {file_path.name!r} does not contain XML "
                "(e.g. TSV/CSV/plain text)"
            ),
            is_delimited_text=is_delimited,
            is_empty=is_empty,
            is_binary=is_binary,
        )

    try:
        with file_path.open("rb") as fh:
            parsed = _parse_onix_xml_stream(fh, entry_name=file_path.name)
    except NonRetryableError as exc:
        msg = str(exc)
        if "DOCTYPE/ENTITY" in msg:
            return ContentDetectionResult(
                is_valid_onix_xml=False,
                status_code=SKIPPED_MALFORMED_XML,
                reason=f"{SKIPPED_MALFORMED_XML}: {msg}",
            )
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_MALFORMED_XML,
            reason=f"{SKIPPED_MALFORMED_XML}: Malformed XML in {file_path.name!r}: {msg}",
        )

    if not parsed.root_found or parsed.local_root not in _ONIX_ROOT_TAGS:
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_UNEXPECTED_XML_ROOT,
            reason=(
                f"{SKIPPED_UNEXPECTED_XML_ROOT}: File {file_path.name!r} has unexpected root "
                f"element {parsed.local_root!r} (expected ONIXMessage)"
            ),
            local_root=parsed.local_root,
        )

    if parsed.namespace is not None and not parsed.namespace.startswith(_ONIX_NS_PREFIXES):
        return ContentDetectionResult(
            is_valid_onix_xml=False,
            status_code=SKIPPED_UNEXPECTED_XML_ROOT,
            reason=(
                f"{SKIPPED_UNEXPECTED_XML_ROOT}: File {file_path.name!r} has non-ONIX "
                f"XML namespace {parsed.namespace!r}"
            ),
            local_root=parsed.local_root,
        )

    return ContentDetectionResult(
        is_valid_onix_xml=True,
        status_code="VALID_ONIX_XML",
        reason=f"ONIX v{parsed.onix_version} ({parsed.product_count} products)",
        onix_version=parsed.onix_version,
        namespace=parsed.namespace,
        product_count=parsed.product_count,
        has_header=parsed.has_header,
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


class _BoundedXmlStream:
    """Streaming wrapper for byte limits, BOM/encoding, named entities, and XXE guards."""

    def __init__(self, raw_fh: Any, *, max_bytes: int | None = None) -> None:
        self._fh = raw_fh
        self._max_bytes = max_bytes
        self._stripped = False
        self._overlap = b""
        self._entity_tail = b""
        self._decoder: codecs.IncrementalDecoder | None = None
        self._transcoded = False
        self._eof = False
        self.bytes_read = 0
        self.saw_non_ws = False
        self.disallowed_decl = False

    def read(self, size: int = -1) -> bytes:
        to_read = size if size and size > 0 else 65536
        while True:
            if self._eof:
                if self._entity_tail:
                    tail = _replace_known_named_entities(self._entity_tail)
                    self._entity_tail = b""
                    return tail
                return b""

            raw_chunk = self._fh.read(to_read)
            if not raw_chunk:
                self._eof = True
                if self._decoder is not None:
                    rem = self._decoder.decode(b"", final=True).encode("utf-8")
                    if self._entity_tail or rem:
                        out = _replace_known_named_entities(self._entity_tail + rem)
                        self._entity_tail = b""
                        return out
                if self._entity_tail:
                    tail = _replace_known_named_entities(self._entity_tail)
                    self._entity_tail = b""
                    return tail
                self._stripped = True
                return b""

            self.bytes_read += len(raw_chunk)
            if self._max_bytes is not None and self.bytes_read > self._max_bytes:
                raise NonRetryableError(
                    "ONIX .add/.upd contents exceed MAX_UNCOMPRESSED_BYTES limit"
                )

            if self._decoder is None:
                enc, bom_len = _detect_bom_encoding(raw_chunk)
                self._transcoded = enc != "utf-8"
                self._decoder = codecs.getincrementaldecoder(enc)()
                raw_chunk = raw_chunk[bom_len:]

            if self._transcoded:
                chunk = self._decoder.decode(raw_chunk, final=False).encode("utf-8")
            else:
                chunk = raw_chunk

            if not chunk:
                continue

            if not self._stripped:
                if chunk.startswith(b"\xef\xbb\xbf"):
                    chunk = chunk[3:]
                chunk = chunk.lstrip(b" \t\r\n")
                if not chunk:
                    continue
                if self._transcoded:
                    chunk = _XML_ENC_DECL_RE.sub(rb"\1UTF-8\2", chunk, count=1)
                self._stripped = True

            window = self._overlap + chunk
            if _DISALLOWED_XML_DECL_RE.search(window):
                self.disallowed_decl = True
                raise NonRetryableError("disallowed DOCTYPE/ENTITY declaration")
            self._overlap = window[-64:]

            combined = self._entity_tail + chunk
            # Hold back any incomplete '&name' at the end of the chunk
            amp_idx = combined.rfind(b"&")
            if amp_idx != -1 and b";" not in combined[amp_idx:] and len(combined) - amp_idx <= 16:
                self._entity_tail = combined[amp_idx:]
                combined = combined[:amp_idx]
            else:
                self._entity_tail = b""

            combined = _replace_known_named_entities(combined)
            if combined.strip():
                self.saw_non_ws = True
            if combined:
                return combined


def _parse_onix_xml_stream(
    raw_stream: Any,
    *,
    entry_name: str,
    max_bytes: int | None = None,
) -> _ParsedOnixXml:
    """Shared streaming XML parser for both detect_onix_xml_file and _validate_onix_xml_stream."""
    bounded = _BoundedXmlStream(raw_stream, max_bytes=max_bytes)
    root_found = False
    local_root: str | None = None
    ns: str | None = None
    version = "2.1"
    depth = 0
    product_count = 0
    has_header = False

    try:
        for event, elem in ET.iterparse(bounded, events=("start", "end")):
            if event == "start":
                depth += 1
                if depth == 1 and not root_found:
                    root_found = True
                    ns, local_root = _split_tag(elem.tag)
                    version = _detect_onix_version(elem, ns)
                elif depth == 2:
                    _, child_local = _split_tag(elem.tag)
                    if child_local in {"Product", "product"}:
                        product_count += 1
                    elif child_local in {"Header", "header"}:
                        has_header = True
            else:
                depth -= 1
                elem.clear()
    except NonRetryableError as exc:
        if bounded.disallowed_decl:
            raise NonRetryableError(
                f"ONIX file {entry_name!r} contains disallowed DOCTYPE/ENTITY declaration"
            ) from exc
        raise
    except (DefusedXmlException, ET.ParseError, UnicodeDecodeError) as exc:
        if not bounded.saw_non_ws:
            raise NonRetryableError(f"ONIX file {entry_name!r} is empty") from exc
        raise NonRetryableError(f"Malformed XML in ONIX file {entry_name!r}: {exc}") from exc

    if not bounded.saw_non_ws or not root_found:
        raise NonRetryableError(f"ONIX file {entry_name!r} is empty")

    return _ParsedOnixXml(
        root_found=root_found,
        local_root=local_root,
        namespace=ns,
        onix_version=version,
        product_count=product_count,
        has_header=has_header,
        bytes_read=bounded.bytes_read,
    )


def _validate_onix_xml_stream(
    raw_stream: Any,
    *,
    entry_name: str,
    max_bytes: int | None = None,
) -> tuple[OnixFileInfo, int]:
    """Stream-parse and validate a single .add or .upd stream as ONIX XML (O(1) memory)."""
    parsed = _parse_onix_xml_stream(raw_stream, entry_name=entry_name, max_bytes=max_bytes)

    if parsed.local_root not in _ONIX_ROOT_TAGS:
        raise NonRetryableError(
            f"File {entry_name!r} is not valid ONIX XML (unexpected root tag {parsed.local_root!r})"
        )

    if parsed.namespace is not None and not parsed.namespace.startswith(_ONIX_NS_PREFIXES):
        raise NonRetryableError(
            f"File {entry_name!r} has non-ONIX XML namespace {parsed.namespace!r}"
        )

    if parsed.product_count == 0 and not parsed.has_header:
        raise NonRetryableError(
            f"ONIX file {entry_name!r} is missing expected <Header>/<Product> structure"
        )
    if parsed.product_count == 0:
        raise NonRetryableError(f"ONIX file {entry_name!r} contains 0 <Product> records")

    kind = "ADD" if entry_name.lower().endswith(".add") else "UPD"
    return (
        OnixFileInfo(
            archive_path=entry_name,
            kind=kind,
            onix_version=parsed.onix_version,
            namespace=parsed.namespace,
            product_count=parsed.product_count,
        ),
        parsed.bytes_read,
    )


def validate_onix_xml_bytes(raw_bytes: bytes, *, entry_name: str) -> OnixFileInfo:
    """Safely stream-parse and validate a single .add or .upd byte payload as ONIX XML."""
    if not raw_bytes or not raw_bytes.strip():
        raise NonRetryableError(f"ONIX file {entry_name!r} is empty")
    info, _ = _validate_onix_xml_stream(io.BytesIO(raw_bytes), entry_name=entry_name)
    return info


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
                file_info, bytes_read = _validate_onix_xml_stream(
                    member,
                    entry_name=info.filename,
                    max_bytes=max_uncompressed_bytes - total_read,
                )
            total_read += bytes_read
            validated.append(file_info)

    logger.info(
        "Validated %d ONIX .add/.upd file(s) in %s",
        len(validated),
        zip_path.name,
    )
    return OnixValidationReport(files=tuple(validated))

"""Feature tests: unit/test_onix_validate.py."""

from __future__ import annotations

import zipfile
from pathlib import Path

import pytest

from onix_automation.adapters.cli import parse_cli_json_output
from onix_automation.errors import NonRetryableError
from onix_automation.steps.extract import (
    classify_item,
    classify_item_with_content,
)
from onix_automation.steps.onix_validate import (
    SKIPPED_MALFORMED_XML,
    SKIPPED_NON_XML_FORMAT,
    SKIPPED_UNEXPECTED_XML_ROOT,
    VALID_CODE_TABLE,
    VALID_ONIX_XML,
    classify_extracted_file_content,
    detect_onix_xml_file,
    identify_and_validate_onix_zip,
)
from tests.helpers import validate_onix_xml_bytes

_VALID_ONIX_21_SHORT = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXmessage release="2.1">\n'
    "  <header><m174>Bookswagon</m174></header>\n"
    "  <product><a001>BOOK-002</a001></product>\n"
    "</ONIXmessage>\n"
)

_VALID_ONIX_30 = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">\n'
    "  <Header><Sender><SenderName>Bookswagon</SenderName></Sender></Header>\n"
    "  <Product><RecordReference>BOOK-001</RecordReference></Product>\n"
    "</ONIXMessage>\n"
)


def test_onix_validate_accepts_valid_add_upd_and_multiple_files(tmp_path: Path) -> None:
    zp = tmp_path / "valid_onix.zip"
    with zipfile.ZipFile(zp, "w") as zf:
        zf.writestr("batch/items.add", _VALID_ONIX_30)
        zf.writestr("batch/delta.upd", _VALID_ONIX_21_SHORT)

    rep = identify_and_validate_onix_zip(zp, max_uncompressed_bytes=10_000_000)
    assert len(rep.files) == 2
    assert rep.files[0].kind == "ADD" and rep.files[0].onix_version == "3.0"
    assert rep.files[1].kind == "UPD" and rep.files[1].onix_version == "2.1"


@pytest.mark.parametrize(
    ("filename", "payload", "expected_msg"),
    [
        ("bad.add", "<ONIXMessage><Product></ONIXMessage>", "Malformed XML"),
        ("not_onix.upd", "<html><body>hello</body></html>", "not valid ONIX XML"),
        (
            "wrong_ns.add",
            '<ONIXMessage xmlns="http://example.com/other"><Product/></ONIXMessage>',
            "non-ONIX XML namespace",
        ),
        (
            "xxe.add",
            '<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "1">]>'
            "<ONIXMessage><Product/></ONIXMessage>",
            "DOCTYPE/ENTITY",
        ),
        ("no_products.upd", '<ONIXMessage release="3.0"><Header/></ONIXMessage>', "0 <Product>"),
        ("other_only.xml", _VALID_ONIX_30, "No .add or .upd ONIX files"),
    ],
)
def test_onix_validate_rejects_invalid_and_non_onix_files(
    tmp_path: Path,
    filename: str,
    payload: str,
    expected_msg: str,
) -> None:
    zp = tmp_path / "invalid.zip"
    with zipfile.ZipFile(zp, "w") as zf:
        zf.writestr(filename, payload)

    with pytest.raises(NonRetryableError, match=expected_msg):
        identify_and_validate_onix_zip(zp, max_uncompressed_bytes=10_000_000)


def test_detect_valid_onix_with_bom_whitespace_and_xml_decl(tmp_path: Path) -> None:
    f = tmp_path / "bom.add"
    payload = (
        b"\xef\xbb\xbf  \n\t<?xml version='1.0' encoding='UTF-8'?>\n"
        b'<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">'
        b"<Header/><Product><RecordReference>1</RecordReference></Product>"
        b"</ONIXMessage>"
    )
    f.write_bytes(payload)
    res = detect_onix_xml_file(f)
    assert res.is_valid_onix_xml is True
    assert res.status_code == "VALID_ONIX_XML"
    assert res.onix_version == "3.0"
    assert res.product_count == 1


def test_detect_tsv_csv_malformed_and_unexpected_root(tmp_path: Path) -> None:
    tsv = tmp_path / "data.add"
    tsv.write_text("ORGID\tORGN\tORGAL1\n1\tBookswagon\tIN\n", encoding="utf-8")
    r_tsv = detect_onix_xml_file(tsv)
    assert r_tsv.is_valid_onix_xml is False
    assert r_tsv.status_code == SKIPPED_NON_XML_FORMAT

    csv_f = tmp_path / "data.upd"
    csv_f.write_text("id,name\n1,test\n", encoding="utf-8")
    r_csv = detect_onix_xml_file(csv_f)
    assert r_csv.is_valid_onix_xml is False
    assert r_csv.status_code == SKIPPED_NON_XML_FORMAT

    malformed = tmp_path / "broken.upd"
    malformed.write_text("<ONIXMessage><Product></ONIXMessage>", encoding="utf-8")
    r_mal = detect_onix_xml_file(malformed)
    assert r_mal.is_valid_onix_xml is False
    assert r_mal.status_code == SKIPPED_MALFORMED_XML

    wrong_root = tmp_path / "wrong.add"
    wrong_root.write_text("<Catalog><Book>1</Book></Catalog>", encoding="utf-8")
    r_root = detect_onix_xml_file(wrong_root)
    assert r_root.is_valid_onix_xml is False
    assert r_root.status_code == SKIPPED_UNEXPECTED_XML_ROOT


def test_detect_large_xml_streaming(tmp_path: Path) -> None:
    large = tmp_path / "large.upd"
    product = b"<Product><RecordReference>R1</RecordReference></Product>\n"
    with large.open("wb") as fh:
        fh.write(b'<?xml version="1.0" encoding="UTF-8"?>\n<ONIXMessage release="3.0">\n')
        for _ in range(200_000):  # ~11 MB
            fh.write(product)
        fh.write(b"</ONIXMessage>\n")
    res = detect_onix_xml_file(large)
    assert res.is_valid_onix_xml is True
    assert res.product_count == 200_000


def test_doctype_streaming_and_xxe_protection(tmp_path: Path) -> None:
    doctype_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b"<!DOCTYPE ONIXMessage SYSTEM "
        b'"http://www.editeur.org/onix/2.1/reference/onix-international.dtd">\n'
        b'<ONIXMessage release="2.1"><Header/>'
        b"<Product><RecordReference>1</RecordReference></Product></ONIXMessage>"
    )
    info = validate_onix_xml_bytes(doctype_xml, entry_name="legacy.add")
    assert info.onix_version == "2.1"
    assert info.product_count == 1

    xxe_xml = (
        b'<?xml version="1.0"?>'
        b'<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
        b"<ONIXMessage><Header/><Product/></ONIXMessage>"
    )
    with pytest.raises(Exception, match="DOCTYPE/ENTITY"):
        validate_onix_xml_bytes(xxe_xml, entry_name="xxe.add")

    # Large ZIP entry (~10 MB) validated via streaming iterparse without zf.read()
    zip_path = tmp_path / "large_onix.upd.zip"
    product = b"<Product><RecordReference>R1</RecordReference></Product>\n"
    with (
        zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf,
        zf.open("large.upd", "w") as member,
    ):
        member.write(b'<?xml version="1.0" encoding="UTF-8"?>\n<ONIXMessage release="3.0">\n')
        for _ in range(180_000):
            member.write(product)
        member.write(b"</ONIXMessage>\n")
    rep = identify_and_validate_onix_zip(zip_path, max_uncompressed_bytes=50_000_000)
    assert rep.files[0].product_count == 180_000


def test_classifier_priority_and_cli_json_validation() -> None:
    dd = ("*.dd", "*_dd.xml")
    upd = ("*.upd", "*_upd.xml")
    assert classify_item("sub/ONIX_001.dd", dd_patterns=dd, upd_patterns=upd) == "DD"
    assert classify_item("sub/ONIX_dd.xml", dd_patterns=dd, upd_patterns=upd) == "DD"
    assert classify_item("sub/ONIX_upd.xml", dd_patterns=dd, upd_patterns=upd) == "UPD"
    assert classify_item("codes.ADD", dd_patterns=dd, upd_patterns=upd) == "ADD"
    assert classify_item("book.xml", dd_patterns=dd, upd_patterns=upd) == "XML"
    assert classify_item("readme.txt", dd_patterns=dd, upd_patterns=upd) == "OTHER"

    ok = parse_cli_json_output(
        '{"status":"SUCCESS","counts":[{"target_table":"t1","inserted":2,"updated":1,"skipped":0}],"records_processed":3}'
    )
    assert ok.status == "SUCCESS" and ok.records_processed == 3 and len(ok.counts or []) == 1

    bad = parse_cli_json_output("not-json")
    assert bad.status == "FAILED"


def test_onix_validate_encoding_dtd_and_edge_branches(tmp_path: Path) -> None:
    from onix_automation.errors import NonRetryableError
    from onix_automation.steps.onix_validate import detect_onix_xml_file

    # Missing or empty file
    res_missing = detect_onix_xml_file(tmp_path / "missing.xml")
    assert not res_missing.is_valid_onix_xml
    empty_f = tmp_path / "empty.xml"
    empty_f.write_bytes(b"   \n\t ")
    res_empty = detect_onix_xml_file(empty_f)
    assert not res_empty.is_valid_onix_xml

    # UTF-16BE with BOM and short ONIX 2.1 namespace + named entity (&uuml;)
    xml_short = (
        '<?xml version="1.0" encoding="utf-16"?>'
        '<!DOCTYPE ONIXMessage SYSTEM "http://www.editeur.org/onix/2.1/short/onix-international.dtd">'
        '<ONIXMessage xmlns="http://www.editeur.org/onix/2.1/short">'
        "<header/><product><a001>1</a001><b012>&uuml;</b012></product>"
        "</ONIXMessage>"
    )
    u16be = tmp_path / "be_bom.xml"
    u16be.write_bytes(b"\xfe\xff" + xml_short.encode("utf-16-be"))
    det = detect_onix_xml_file(u16be)
    assert det.is_valid_onix_xml is True
    assert det.onix_version == "2.1"

    # UTF-32BE with BOM and no release attr -> defaults to 3.0 namespace
    xml_30 = (
        '<ONIXMessage xmlns="http://ns.editeur.org/onix/3.0/reference">'
        "<Header/><Product><RecordReference>1</RecordReference></Product></ONIXMessage>"
    )
    u32be = tmp_path / "u32_be.xml"
    u32be.write_bytes(b"\x00\x00\xfe\xff" + xml_30.encode("utf-32-be"))
    det30 = detect_onix_xml_file(u32be)
    assert det30.is_valid_onix_xml is True
    assert det30.onix_version == "3.0"

    # Zip with invalid member missing both <Header> and <Product> -> NonRetryableError
    no_hdr = tmp_path / "no_hdr.zip"
    with zipfile.ZipFile(no_hdr, "w") as zf:
        zf.writestr("001.add", "<ONIXMessage release='3.0'/>")
    with pytest.raises(NonRetryableError, match="missing expected"):
        identify_and_validate_onix_zip(no_hdr, max_uncompressed_bytes=10_000_000)


def test_content_based_classification_all_issue1_cases(tmp_path: Path) -> None:
    """Issue 1 regression: classify by actual file content rather than extension alone."""
    dd_patterns = ("*.dd", "*_dd.xml", "*_dd.txt")
    upd_patterns = ("*.upd", "*_upd.xml", "*_upd.txt")
    onix_30 = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<ONIXMessage release="3.0"><Header/><Product><RecordReference>1</RecordReference>'
        "</Product></ONIXMessage>\n"
    )
    valid_tsv = "ORGID\tORGN\tORGAL1\n385122\tTest Org\tIN\n"

    # 1. .add containing ONIX XML -> ONIX_ENGINE (XML), NOT CODE_UPDATER (ADD)
    add_xml = tmp_path / "760725_00001.add"
    add_xml.write_text(onix_30, encoding="utf-8")
    kind_add_xml, res_add_xml = classify_item_with_content(
        add_xml, rel_path=add_xml.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_add_xml.content_type == "ONIX_XML"
    assert res_add_xml.target_component == "ONIX_ENGINE"
    assert res_add_xml.status_code == VALID_ONIX_XML
    assert res_add_xml.onix_version == "3.0"
    assert kind_add_xml == "XML"

    # 2. .add containing TSV -> detected as CODE_TABLE, safely mapped to OTHER when skipped
    add_tsv = tmp_path / "385122_00001.add"
    add_tsv.write_text(valid_tsv, encoding="utf-8")
    kind_add_tsv, res_add_tsv = classify_item_with_content(
        add_tsv, rel_path=add_tsv.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_add_tsv.content_type == "CODE_TABLE"
    assert res_add_tsv.status_code == VALID_CODE_TABLE
    assert res_add_tsv.tsv_columns == ("ORGID", "ORGN", "ORGAL1")
    assert kind_add_tsv == "OTHER"

    # 3. .del containing ONIX XML -> ONIX_ENGINE (XML, or DD if dd_patterns match)
    del_xml = tmp_path / "760725_00001.del"
    del_xml.write_text(onix_30, encoding="utf-8")
    kind_del_xml, res_del_xml = classify_item_with_content(
        del_xml, rel_path=del_xml.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_del_xml.content_type == "ONIX_XML"
    assert res_del_xml.target_component == "ONIX_ENGINE"
    assert kind_del_xml == "XML"

    # 4. .upd containing ONIX XML -> ONIX_ENGINE (UPD)
    upd_xml = tmp_path / "760725_00001.upd"
    upd_xml.write_text(onix_30, encoding="utf-8")
    kind_upd_xml, res_upd_xml = classify_item_with_content(
        upd_xml, rel_path=upd_xml.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_upd_xml.content_type == "ONIX_XML"
    assert res_upd_xml.target_component == "ONIX_ENGINE"
    assert kind_upd_xml == "UPD"

    # 5. Invalid XML (malformed, missing Header, 0 products) -> INVALID_XML, no parser target
    bad_xml = tmp_path / "broken.add"
    bad_xml.write_text("<ONIXMessage><Product></ONIXMessage>", encoding="utf-8")
    kind_bad_xml, res_bad_xml = classify_item_with_content(
        bad_xml, rel_path=bad_xml.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_bad_xml.content_type == "INVALID_XML"
    assert res_bad_xml.target_component is None
    assert res_bad_xml.status_code == SKIPPED_MALFORMED_XML
    assert kind_bad_xml == "OTHER"

    no_hdr_xml = tmp_path / "no_header.upd"
    no_hdr_xml.write_text('<ONIXMessage release="3.0"><Product/></ONIXMessage>', encoding="utf-8")
    res_no_hdr = classify_extracted_file_content(no_hdr_xml, require_onix_header_and_products=True)
    assert res_no_hdr.content_type == "INVALID_XML"
    assert res_no_hdr.target_component is None

    # 6. Unknown text / CSV / non-ONIX XML root -> UNSUPPORTED, no parser target
    unknown_txt = tmp_path / "notes.add"
    unknown_txt.write_text("arbitrary notes line 1\narbitrary notes line 2\n", encoding="utf-8")
    kind_txt, res_txt = classify_item_with_content(
        unknown_txt, rel_path=unknown_txt.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_txt.content_type == "UNSUPPORTED"
    assert res_txt.target_component is None
    assert res_txt.status_code == SKIPPED_NON_XML_FORMAT
    assert kind_txt == "OTHER"

    csv_file = tmp_path / "table.csv"
    csv_file.write_text("id,name\n1,Alpha\n", encoding="utf-8")
    res_csv = classify_extracted_file_content(csv_file)
    assert res_csv.content_type == "UNSUPPORTED"
    assert res_csv.target_component is None

    wrong_root = tmp_path / "catalog.xml"
    wrong_root.write_text("<Catalog><Book/></Catalog>", encoding="utf-8")
    res_root = classify_extracted_file_content(wrong_root)
    assert res_root.content_type == "UNSUPPORTED"
    assert res_root.status_code == SKIPPED_UNEXPECTED_XML_ROOT
    assert res_root.target_component is None

    # 7. UTF-8 BOM + whitespace for both ONIX XML and TSV code table
    bom_xml = tmp_path / "bom_onix.add"
    bom_xml.write_bytes(b"\xef\xbb\xbf   \n" + onix_30.encode("utf-8"))
    kind_bom_xml, res_bom_xml = classify_item_with_content(
        bom_xml, rel_path=bom_xml.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_bom_xml.content_type == "ONIX_XML"
    assert res_bom_xml.target_component == "ONIX_ENGINE"
    assert kind_bom_xml == "XML"

    bom_tsv = tmp_path / "bom_codes.add"
    bom_tsv.write_bytes(b"\xef\xbb\xbf" + valid_tsv.encode("utf-8"))
    kind_bom_tsv, res_bom_tsv = classify_item_with_content(
        bom_tsv, rel_path=bom_tsv.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_bom_tsv.content_type == "CODE_TABLE"
    assert kind_bom_tsv == "OTHER"

    # 8. Large ONIX XML (~10 MB) -> streamed O(1) without error
    large_xml = tmp_path / "large.add"
    product = b"<Product><RecordReference>R1</RecordReference></Product>\n"
    with large_xml.open("wb") as fh:
        fh.write(b'<?xml version="1.0" encoding="UTF-8"?>\n<ONIXMessage release="3.0"><Header/>\n')
        for _ in range(180_000):
            fh.write(product)
        fh.write(b"</ONIXMessage>\n")
    kind_large, res_large = classify_item_with_content(
        large_xml, rel_path=large_xml.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_large.content_type == "ONIX_XML"
    assert res_large.target_component == "ONIX_ENGINE"
    assert res_large.product_count == 180_000
    assert kind_large == "XML"

    # 9. Empty file (0 bytes and whitespace-only) -> UNSUPPORTED, is_empty=True
    empty_f = tmp_path / "empty.add"
    empty_f.write_bytes(b"")
    kind_empty, res_empty = classify_item_with_content(
        empty_f, rel_path=empty_f.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
    )
    assert res_empty.content_type == "UNSUPPORTED"
    assert res_empty.is_empty is True
    assert res_empty.target_component is None
    assert kind_empty == "OTHER"

    # 10. Incorrect TSV headers & malformed TSV rows -> INVALID_TSV, never CODE_UPDATER
    bad_tsv_cases = [
        "123\t456\n1\t2\n",  # non-identifier header
        "ORGID\t\n1\t2\n",  # empty column name
        "ORGID\torgid\n1\t2\n",  # duplicate column names
        "ORGID\tORGN\n",  # header-only without data rows
        "ORGID\tORGN\tORGAL1\n1\tBW\n",  # column count mismatch
    ]
    for idx, payload in enumerate(bad_tsv_cases):
        bad_tsv = tmp_path / f"bad_tsv_{idx}.add"
        bad_tsv.write_text(payload, encoding="utf-8")
        kind_bad_tsv, res_bad_tsv = classify_item_with_content(
            bad_tsv, rel_path=bad_tsv.name, dd_patterns=dd_patterns, upd_patterns=upd_patterns
        )
        assert res_bad_tsv.content_type == "INVALID_TSV", f"case {idx} got {res_bad_tsv}"
        assert res_bad_tsv.target_component is None
        assert res_bad_tsv.status_code == SKIPPED_NON_XML_FORMAT
        assert kind_bad_tsv == "OTHER"

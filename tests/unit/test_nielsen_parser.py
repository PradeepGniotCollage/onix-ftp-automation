"""Unit, import-safety, mapping-preservation, equivalence, and adapter tests for nielsen_onix."""

from __future__ import annotations

import ast
import hashlib
import json
import os
import subprocess
import sys
import types
from datetime import date
from pathlib import Path
from typing import Any

import mysql.connector
import pytest

from onix_automation.adapters.base import ItemContext, ItemResult, TargetTableCount
from onix_automation.adapters.python_service import PythonServiceAdapter
from onix_automation.parsers import nielsen_onix

_ORIGINAL_NELSON_PATH = Path(
    r"C:\Users\User\.gemini\antigravity\brain\95190399-c3be-49a1-9e28-9fd6a6cfae31"
    r"\scratch\Nelson_combined_code 1.py"
)

_EXPECTED_MAPPING_SHA256 = {
    "LANGUAGE_MAPPING": "d28397f2e811eccb594da1927c65f69c0a90c32b5b3d6f25928487df28ac865e",
    "CONTRIBUTOR_ROLE_MAPPING": "51d7bb00b86d214ac1bfdb26d55c8e03387fc8fdb88c3ddeb2ea371efc04e52d",
    "PRODUCT_FORM_MAPPING": "c1985e1a1bf069e0f30b855814cf7e2afedc1e78299db327fd6b124dc1a14b2d",
    "PRODUCT_FORM_MAPPING_2": "c1985e1a1bf069e0f30b855814cf7e2afedc1e78299db327fd6b124dc1a14b2d",
    "PRODUCT_FORM_MAPPING_3": "71f0cbb99638448dc6d21c065216bcf82e8f5cc6eef558a32da3aaa62d454da9",
    "COUNTRY_ALLOWED_MAPPING": "e2f85145e0790723ae6d2123ab9703c9e7c6c0812c674946b6adfa6d6d0b35ad",
    "PUBLISHING_STATUS_MAPPING": "3c0b30aa61d801a95dfa4180c07c48d8077c40707a9d319be6aa6485e4bb6b68",
    "audience_value_map": "bb11c1139d735567d2b4657ad189ea6fdd47dc3b1ae065fd26acb5ec7b675ab6",
    "edition_type_mapping": "95e23165ac1976d85e693bfb6116f96429a531fe6b0f231a683763ab1f374b98",
    "PRODUCT_AVAILABILITY_MAPPING": (
        "4538a8c7faec2c41aaa946a83bf9f4468083f3da2324980e2639585e26bf9530"
    ),
    "MARKET_PUBLISHING_STATUS_MAPPING": (
        "2c966c6ba259f71e54e96ae1211ce296c74fb8a01f853d105132a6e833421aaa"
    ),
    "MARKET_DATE_ROLE_MAPPING": "1f599fafd52ba61278e7f584846bd958cbbc196368d04d2c210daf8bb1362a7f",
    "SUPPLIER_ROLE_MAPPING": "c019b0c30f6bf880a1264c59f16c13189a281e4f45d0ccb66e3b730c46e8530d",
    "BISAC_CODES": "b31c5efbc9a1f0a09273d7eec0eec3df220cf3f317787a60f254dca26cce6cc8",
    "THEMA_CODES": "76c4da12249ae9241e879a14ff5a4674d20816a20fe1c5270128ce3385620c6b",
}

_SAMPLE_ONIX_MIXED_PRODUCTS = """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage>
  <Header><Sender><SenderName>Nielsen</SenderName></Sender></Header>
  <Product>
    <ProductIdentifier>
      <ProductIDType>03</ProductIDType><IDValue>9780000000001</IDValue>
    </ProductIdentifier>
    <ProductIdentifier>
      <ProductIDType>15</ProductIDType><IDValue>9781234567897</IDValue>
    </ProductIdentifier>
    <ProductIdentifier>
      <ProductIDType>02</ProductIDType><IDValue>123456789X</IDValue>
    </ProductIdentifier>
    <ProductComposition>00</ProductComposition>
    <ProductForm>BB</ProductForm>
    <EditionNumber>2</EditionNumber>
    <EditionType>REV</EditionType>
    <TitleDetail>
      <TitleElement>
        <TitleElementLevel>01</TitleElementLevel>
        <TitlePrefix>The</TitlePrefix>
        <TitleWithoutPrefix>Grand Catalog</TitleWithoutPrefix>
        <Subtitle>Illustrated Guide</Subtitle>
        <PartNumber>Vol 1</PartNumber>
      </TitleElement>
    </TitleDetail>
    <Collection>
      <CollectionSequence>
        <CollectionSequenceType>03</CollectionSequenceType>
        <CollectionSequenceNumber>4</CollectionSequenceNumber>
      </CollectionSequence>
      <TitleDetail>
        <TitleElement>
          <TitleElementLevel>02</TitleElementLevel>
          <TitleWithoutPrefix>Classic Series</TitleWithoutPrefix>
        </TitleElement>
      </TitleDetail>
    </Collection>
    <Contributor>
      <ContributorRole>A01</ContributorRole>
      <PersonName>Alice Author</PersonName>
      <BiographicalNote>Writes books.</BiographicalNote>
    </Contributor>
    <Contributor>
      <ContributorRole_1>B01</ContributorRole_1>
      <NameBeforeKey>Bob</NameBeforeKey>
      <KeyNames>Editor</KeyNames>
    </Contributor>
    <Language><LanguageCode>eng</LanguageCode></Language>
    <Extent><ExtentValue>320</ExtentValue></Extent>
    <Measure><MeasureType>01</MeasureType><Measurement>220</Measurement></Measure>
    <Measure><MeasureType>02</MeasureType><Measurement>140</Measurement></Measure>
    <Measure><MeasureType>03</MeasureType><Measurement>22</Measurement></Measure>
    <Measure><MeasureType>08</MeasureType><Measurement>450</Measurement></Measure>
    <Audience>
      <AudienceCodeType>01</AudienceCodeType><AudienceCodeValue>01</AudienceCodeValue>
    </Audience>
    <AudienceRange>
      <AudienceRangeQualifier>17</AudienceRangeQualifier>
      <AudienceRangeValue>12</AudienceRangeValue>
      <AudienceRangeValue>18</AudienceRangeValue>
    </AudienceRange>
    <Subject>
      <SubjectSchemeIdentifier>10</SubjectSchemeIdentifier>
      <SubjectCode>FIC000000</SubjectCode>
      <SubjectHeadingText>FICTION / General</SubjectHeadingText>
    </Subject>
    <Subject>
      <SubjectSchemeIdentifier>58</SubjectSchemeIdentifier>
      <SubjectCode>FBA</SubjectCode>
      <SubjectHeadingText></SubjectHeadingText>
    </Subject>
    <CollateralDetail>
      <TextContent><TextType>02</TextType><Text>Short summary.</Text></TextContent>
      <TextContent>
        <TextType>03</TextType><Text>Long   multiline\n  description.</Text>
      </TextContent>
    </CollateralDetail>
    <SupportingResource>
      <ResourceLink>https://cdn.example.com/1.jpg</ResourceLink>
    </SupportingResource>
    <Imprint><ImprintName>Nelson Imprint — ÜTF8</ImprintName></Imprint>
    <Publisher><PublisherName>Nelson Pub</PublisherName></Publisher>
    <CountryOfManufacture>GB</CountryOfManufacture>
    <PublishingStatus>04</PublishingStatus>
    <PublishingDate><PublishingDateRole>16</PublishingDateRole><Date>20260115</Date></PublishingDate>
    <PublishingDetail>
      <SalesRights>
        <SalesRightsType>01</SalesRightsType>
        <Territory><CountriesIncluded>US CA GB</CountriesIncluded></Territory>
      </SalesRights>
      <SalesRights>
        <SalesRightsType>03</SalesRightsType>
        <Territory><CountriesIncluded>AU</CountriesIncluded><RegionsIncluded>ROW</RegionsIncluded></Territory>
      </SalesRights>
    </PublishingDetail>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>US GB</CountriesIncluded></Territory></Market>
      <MarketPublishingDetail>
        <MarketPublishingStatus>06</MarketPublishingStatus>
        <MarketDate><MarketDateRole>01</MarketDateRole><Date>202602</Date></MarketDate>
      </MarketPublishingDetail>
      <SupplyDetail>
        <Supplier><SupplierRole>01</SupplierRole><SupplierName>Global Sup</SupplierName></Supplier>
        <ProductAvailability>21</ProductAvailability>
      </SupplyDetail>
    </ProductSupply>
  </Product>
  <Product>
    <ProductIdentifier>
      <ProductIDType>15</ProductIDType><IDValue>9789999999994</IDValue>
    </ProductIdentifier>
    <ProductForm>EA</ProductForm>
    <TitleDetail><TitleStatement>Digital Edition Title</TitleStatement></TitleDetail>
    <Language><LanguageCode>hin</LanguageCode></Language>
    <AudienceDescription>College readers</AudienceDescription>
    <Imprint><ImprintName>Digital Imp</ImprintName></Imprint>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>{long_countries}</CountriesIncluded></Territory></Market>
    </ProductSupply>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>IN</CountriesIncluded></Territory></Market>
      <MarketPublishingDetail>
        <MarketPublishingStatus>02</MarketPublishingStatus>
        <MarketDate><MarketDateRole>01</MarketDateRole><Date>20261201</Date></MarketDate>
      </MarketPublishingDetail>
      <SupplyDetail>
        <Supplier><SupplierRole>08</SupplierRole></Supplier>
        <ProductAvailability>10</ProductAvailability>
      </SupplyDetail>
    </ProductSupply>
  </Product>
  <Product>
    <ProductIdentifier>
      <ProductIDType>15</ProductIDType><IDValue>9787777777777</IDValue>
    </ProductIdentifier>
    <ProductForm>PL</ProductForm>
    <TitleDetail><TitleStatement>Blank SalesRights Item</TitleStatement></TitleDetail>
    <PublishingDetail>
      <SalesRights>
        <SalesRightsType>02</SalesRightsType>
        <Territory></Territory>
      </SalesRights>
    </PublishingDetail>
  </Product>
</ONIXMessage>
"""


def _build_fixture_xml(tmp_path: Path, filename: str) -> Path:
    long_countries = " ".join(["US"] * 200)  # > 500 chars
    xml_path = tmp_path / filename
    xml_path.write_text(
        _SAMPLE_ONIX_MIXED_PRODUCTS.format(long_countries=long_countries),
        encoding="utf-8",
    )
    return xml_path


class _RecordingCursor:
    def __init__(self, conn: _RecordingConnection) -> None:
        self.conn = conn
        self.closed = False
        self.rowcount = 0
        self._fetch_rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        if self.closed:
            raise AssertionError("Cursor already closed")
        self.conn.executed.append(("execute", sql, params))
        if "information_schema.COLUMNS" in sql:
            self._fetch_rows = [
                (tbl, col)
                for tbl, cols in nielsen_onix._REQUIRED_BUSINESS_TABLES.items()
                for col in cols
            ]
            self.rowcount = len(self._fetch_rows)
        elif "SELECT ISBN13, Product_ID FROM tab_product_category_nielsen" in sql:
            self._fetch_rows = [(isbn, idx + 100) for idx, isbn in enumerate(params)]
            self.rowcount = len(self._fetch_rows)
        else:
            self.rowcount = 1

    def executemany(self, sql: str, seq_params: list[tuple[Any, ...]]) -> None:
        if self.closed:
            raise AssertionError("Cursor already closed")
        self.conn.executed.append(("executemany", sql, list(seq_params)))
        self.rowcount = len(seq_params)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._fetch_rows)

    def close(self) -> None:
        self.closed = True


class _RecordingConnection:
    def __init__(self) -> None:
        self.executed: list[tuple[str, str, Any]] = []
        self.cursors: list[_RecordingCursor] = []
        self.commits = 0
        self.rollbacks = 0
        self.closed = False

    def cursor(self) -> _RecordingCursor:
        cur = _RecordingCursor(self)
        self.cursors.append(cur)
        return cur

    def commit(self) -> None:
        self.commits += 1

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


def _load_original_nielsen_extractors() -> types.SimpleNamespace | None:
    """Safely load original parse/dict definitions from Nelson_combined_code 1.py AST."""
    if not _ORIGINAL_NELSON_PATH.is_file():
        return None
    src = _ORIGINAL_NELSON_PATH.read_text(encoding="utf-8")
    tree = ast.parse(src)
    ns: dict[str, Any] = {
        "ET": __import__("xml.etree.ElementTree", fromlist=["parse"]),
        "datetime": __import__("datetime").datetime,
    }
    wanted_assigns = set(_EXPECTED_MAPPING_SHA256.keys())
    wanted_funcs = {"get_edition_details", "parse_xml", "parse_xml_1"}
    safe_nodes: list[ast.stmt] = []
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id in wanted_assigns
        ) or (isinstance(node, ast.FunctionDef) and node.name in wanted_funcs):
            safe_nodes.append(node)
    mod = ast.Module(body=safe_nodes, type_ignores=[])
    exec(compile(mod, str(_ORIGINAL_NELSON_PATH), "exec"), ns)
    return types.SimpleNamespace(**ns)


def test_import_safety_no_db_xml_dir_or_salesrights_side_effects(tmp_path: Path) -> None:
    """Section 16.1: importing nielsen_onix has zero DB, XML, dir scan, or file move effects."""
    probe = (
        "import mysql.connector, xml.etree.ElementTree as ET, os, shutil\n"
        "def boom(*a, **kw): raise AssertionError('unexpected side effect on import')\n"
        "mysql.connector.connect = boom\n"
        "ET.parse = boom\n"
        "os.listdir = boom\n"
        "shutil.move = boom\n"
        "import onix_automation.parsers.nielsen_onix as nx\n"
        "assert hasattr(nx, 'process_nielsen_onix_file')\n"
        "print('IMPORT_CLEAN')\n"
    )
    env = os.environ.copy()
    env["PYTHONPATH"] = str((Path(__file__).resolve().parents[2] / "src").resolve())
    proc = subprocess.run(
        [sys.executable, "-c", probe],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "IMPORT_CLEAN" in proc.stdout


def test_all_15_mapping_dictionaries_preserved_verbatim() -> None:
    """Section 16.2: every single mapping dictionary matches original keys, values, and order."""
    assert len(_EXPECTED_MAPPING_SHA256) == 15
    for name, expected_sha in _EXPECTED_MAPPING_SHA256.items():
        mapping = getattr(nielsen_onix, name)
        actual_sha = hashlib.sha256(
            json.dumps(list(mapping.items()), ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        assert actual_sha == expected_sha, f"Dictionary {name} drifted!"

    orig = _load_original_nielsen_extractors()
    if orig is not None:
        for name in _EXPECTED_MAPPING_SHA256:
            orig_map = getattr(orig, name)
            int_map = getattr(nielsen_onix, name)
            assert int_map == orig_map
            assert list(int_map.items()) == list(orig_map.items())


def test_no_pandas_dependency_and_no_hardcoded_prod_credentials() -> None:
    """Section 5.1 & 17: no pandas import and zero production IPs/passwords in parser module."""
    src_path = (
        Path(__file__).resolve().parents[2]
        / "src"
        / "onix_automation"
        / "parsers"
        / "nielsen_onix.py"
    )
    text = src_path.read_text(encoding="utf-8")
    assert "import pandas" not in text
    assert "192.168.10.175" not in text
    assert "bwgapp" not in text
    assert "DB_CONFIG" not in text
    assert "Rejected File" not in text


def test_extraction_equivalence_and_quirk_preservation(tmp_path: Path) -> None:
    """Section 15 & 16.3: exact output equivalence across parse_xml, parse_xml_1 & quirks."""
    xml_path = _build_fixture_xml(tmp_path, "sample_2026.add")

    got_main = nielsen_onix.parse_xml(str(xml_path))
    got_cat = nielsen_onix.parse_xml_1(str(xml_path))

    # Double append preserved for physical book (BB): 9781234567897 has ISBN13_0 & ISBN13_1 twice
    isbn1_rows = [r for r in got_main if r.get("ISBN13_0") == "9781234567897"]
    assert len(isbn1_rows) == 2
    assert isbn1_rows[0]["Title_0"] == "The Grand Catalog: Illustrated Guide: 4 (Classic Series)"
    assert isbn1_rows[0]["Edition_1"] == "2 Revised Edition"
    assert isbn1_rows[0]["Language_1"] == "English"
    # ContributorRole_1 preserved verbatim: Alice (<ContributorRole>) gets no role, Bob gets Editor
    assert isbn1_rows[0]["Author_1"] == "Alice Author, Bob Editor (Editor)"
    assert isbn1_rows[0]["Audience_1"] == "General/Trade / Age 12-18"
    assert isbn1_rows[0]["Long_Description_1"] == "Long multiline description."

    # Non-physical book (EA) mapped with PRODUCT_FORM_MAPPING_3 & COUNTRY_ALLOWED_MAPPING
    non_phys = [r for r in got_main if r.get("ISBN13_2") == "9789999999994"]
    assert len(non_phys) == 1
    assert non_phys[0]["Binding_2"] == "Digital (delivered electronically)"
    assert non_phys[0]["Country_Allowed_To_List_2"] == nielsen_onix.COUNTRY_ALLOWED_MAPPING["EA"]
    assert non_phys[0]["Audience_2"] == "College readers"

    # ProductSupply >500-char CountriesIncluded skipped, valid IN supply kept with YYYYMMDD
    supply_rows = [r for r in got_main if "ISBN13_3" in r]
    assert len(supply_rows) == 2
    assert supply_rows[0]["MarketDate_3"] == date(2026, 2, 1)
    assert supply_rows[1]["MarketCountries_3"] == "IN"
    assert supply_rows[1]["MarketDate_3"] == date(2026, 12, 1)

    # Empty SubjectHeadingText -> "" (preserved, not skipped)
    assert len(got_cat) == 1
    assert got_cat[0]["BISAC_Subjects"][0]["Product_Category"] == "FICTION / General"
    assert got_cat[0]["THEMA_Subjects"][0]["Product_Category"] == ""

    # Compare live against untouched original Nelson_combined_code 1.py AST when available
    orig = _load_original_nielsen_extractors()
    if orig is not None:
        assert got_main == orig.parse_xml(str(xml_path))
        assert got_cat == orig.parse_xml_1(str(xml_path))


def test_db_writes_connection_ownership_empty_isbn_and_salesrights(tmp_path: Path) -> None:
    """Section 6.1, 7, 13: connection injected, cursors closed, empty ISBN safe, SR rules."""
    add_path = _build_fixture_xml(tmp_path, "760725_001.add")
    upd_path = _build_fixture_xml(tmp_path, "760725_002.upd")
    xml_path = _build_fixture_xml(tmp_path, "760725_003.xml")

    # 1. Empty ISBN guard in BISAC / THEMA does not execute invalid IN () SQL
    conn_empty = _RecordingConnection()
    assert nielsen_onix.insert_bisac_data([], conn_empty) == 0
    assert nielsen_onix.insert_thema_data([], conn_empty) == 0
    assert conn_empty.executed == []
    assert conn_empty.closed is False

    # 2. Individual write helpers never close caller-owned connection & close every cursor
    conn_helper = _RecordingConnection()
    data = nielsen_onix.parse_xml(str(add_path))
    nielsen_onix.insert_or_update_data_tab_metadata(data, conn_helper)
    assert conn_helper.closed is False
    assert conn_helper.commits == 1
    assert all(c.closed for c in conn_helper.cursors)
    assert "COALESCE(VALUES(Weight), Weight)" in conn_helper.executed[0][1]

    # 3. Full process_nielsen_onix_file on .add runs all 8 tables + SalesRights basename
    created_conns: list[_RecordingConnection] = []

    def _factory() -> _RecordingConnection:
        c = _RecordingConnection()
        created_conns.append(c)
        return c

    res_add = nielsen_onix.process_nielsen_onix_file(
        str(add_path),
        item_type="XML",
        idempotency_key="k" * 64,
        fencing_token=1,
        db_conn_factory=_factory,
    )
    assert res_add.status == "SUCCESS"
    assert res_add.counts is not None
    tables = [c.target_table for c in res_add.counts]
    assert tables == [
        "tab_metadata_nielsen",
        "tab_metadata_extra_nielsen",
        "tab_metadata_extra_non_physical_books_nielsen",
        "tab_product_supply_nielsen",
        "tab_product_category_nielsen",
        "tab_product_category_bisac_nielsen",
        "tab_product_category_thema_nielsen",
        "tab_salerights_nielsen",
        "tab_isbn_history_nielsen",
    ]
    by_table = {c.target_table: c for c in res_add.counts}
    # Fake _RecordingCursor returns rowcount=len(seq_params) for executemany
    assert by_table["tab_isbn_history_nielsen"].inserted == 3
    assert by_table["tab_isbn_history_nielsen"].updated == 0
    assert by_table["tab_isbn_history_nielsen"].skipped == 0
    assert by_table["tab_product_category_nielsen"].inserted == 1
    assert by_table["tab_product_category_nielsen"].skipped == 0
    conn_add = created_conns[0]
    assert conn_add.closed is True
    assert all(c.closed for c in conn_add.cursors)

    # Verify exact SalesRights rows (GB/ROW -> UK_ALLOWED='NO'; all blank -> 'NO')
    sr_calls = [e for e in conn_add.executed if "tab_salerights_nielsen" in e[1]]
    assert len(sr_calls) == 2
    assert sr_calls[0][2][0] == "9781234567897"
    assert sr_calls[0][2][1] == "NO"
    assert sr_calls[0][2][2] == "NO"
    assert sr_calls[0][2][3] == "US CA GB"  # Col_01
    assert sr_calls[0][2][5] == "AU"  # Col_03
    assert sr_calls[0][2][9] == "ROW"  # Region
    assert sr_calls[0][2][10] == "760725_001.add"  # basename FILENAME
    assert sr_calls[1][2][0] == "9787777777777"
    assert sr_calls[1][2][1] == "NO"  # All blank -> NO

    # 4. .upd also triggers SalesRights with .upd basename
    res_upd = nielsen_onix.process_nielsen_onix_file(
        str(upd_path),
        item_type="UPD",
        idempotency_key="u" * 64,
        fencing_token=2,
        db_conn_factory=_factory,
    )
    assert res_upd.status == "SUCCESS"
    sr_upd_calls = [e for e in created_conns[1].executed if "tab_salerights_nielsen" in e[1]]
    assert len(sr_upd_calls) == 2
    assert sr_upd_calls[0][2][10] == "760725_002.upd"

    # 5. Plain .xml executes metadata/supply/categories, skips SalesRights SQL cleanly
    res_xml = nielsen_onix.process_nielsen_onix_file(
        str(xml_path),
        item_type="XML",
        idempotency_key="x" * 64,
        fencing_token=3,
        db_conn_factory=_factory,
    )
    assert res_xml.status == "SUCCESS"
    assert "tab_salerights_nielsen" not in [c.target_table for c in (res_xml.counts or [])]
    assert not any("tab_salerights_nielsen" in e[1] for e in created_conns[2].executed)


def test_mysql_error_rollback_and_propagation() -> None:
    """Section 8: transient MySQL errors and permanent SQL errors roll back & propagate."""
    for err_no in (1205, 1213, 2006, 2013, 2055, 1146):
        conn = _RecordingConnection()

        class _ErrCur(_RecordingCursor):
            def __init__(self, c: _RecordingConnection, code: int = err_no) -> None:
                super().__init__(c)
                self._code = code

            def executemany(self, sql: str, seq_params: list[tuple[Any, ...]]) -> None:
                _ = (sql, seq_params)
                raise mysql.connector.Error(msg="db err", errno=self._code)

        conn.cursor = lambda c=conn: _ErrCur(c)  # type: ignore[method-assign]
        with pytest.raises(mysql.connector.Error) as exc_info:
            nielsen_onix.insert_or_update_data_tab_metadata(
                [{"ISBN13_0": "9781234567897", "Title_0": "T"}],
                conn,
            )
        assert exc_info.value.errno == err_no
        assert conn.rollbacks == 1
        assert conn.closed is False  # caller owns conn


def test_salesrights_error_propagation_and_rollback(tmp_path: Path) -> None:
    """Section 8: SalesRights rolls back and propagates MySQL errors (never fake SUCCESS)."""
    add_path = _build_fixture_xml(tmp_path, "err.add")
    conn = _RecordingConnection()

    class _SrErrCur(_RecordingCursor):
        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
            _ = (sql, params)
            raise mysql.connector.Error(msg="Deadlock", errno=1213)

    cur = _SrErrCur(conn)
    conn.cursor = lambda: cur  # type: ignore[method-assign]
    with pytest.raises(mysql.connector.Error) as exc_info:
        nielsen_onix.insert_or_update_data_tab_salerights(str(add_path), conn)
    assert exc_info.value.errno == 1213
    assert conn.rollbacks == 1
    assert cur.closed is True


def test_entry_point_validation_and_python_service_adapter_spawn(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Section 9, 10, 16.4: unsupported DD/missing/factory checks & child spawn execution."""
    xml_path = _build_fixture_xml(tmp_path, "single.add")
    (tmp_path / "neighbor.upd").write_text("<ONIXMessage/>", encoding="utf-8")

    # 1. DD never returns fake SUCCESS
    res_dd = nielsen_onix.process_nielsen_onix_file(
        str(xml_path),
        item_type="DD",
        idempotency_key="d" * 64,
        fencing_token=1,
        db_conn_factory=lambda: _RecordingConnection(),
    )
    assert res_dd.status == "FAILED"
    assert res_dd.retryable is False
    assert "DD" in (res_dd.error_message or "")

    # 2. Missing file returns non-retryable FAILED
    res_missing = nielsen_onix.process_nielsen_onix_file(
        str(tmp_path / "missing.xml"),
        item_type="XML",
        idempotency_key="m" * 64,
        fencing_token=1,
        db_conn_factory=lambda: _RecordingConnection(),
    )
    assert res_missing.status == "FAILED"
    assert res_missing.retryable is False

    # 3. Missing db_conn_factory returns non-retryable FAILED
    res_nofac = nielsen_onix.process_nielsen_onix_file(
        str(xml_path),
        item_type="XML",
        idempotency_key="n" * 64,
        fencing_token=1,
        db_conn_factory=None,
    )
    assert res_nofac.status == "FAILED"
    assert res_nofac.retryable is False

    # 4. PythonServiceAdapter executes in spawn child process cleanly for DD failure case
    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        "onix_automation.parsers.nielsen_onix.process_nielsen_onix_file",
    )
    monkeypatch.setenv("PYTHON_SERVICE_REQUIRES_BUSINESS_DB", "false")
    adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML", "DD", "UPD"},
        item_timeout_seconds=15,
        business_db_cfg=None,
    )
    ctx_dd = ItemContext(
        file_id=1,
        process_id=1,
        item_id=1,
        item_path=xml_path,
        item_type="DD",
        idempotency_key="d" * 64,
        fencing_token=1,
        business_db_conn_factory=None,
    )
    res_spawn_dd = adapter.process_item(ctx_dd)
    assert res_spawn_dd.status == "FAILED"
    assert res_spawn_dd.retryable is False

    # 5. DB connection failure propagates to PythonServiceAdapter as FAILED (no fake SUCCESS)
    from onix_automation.config import BusinessDbConfig

    bad_db_cfg = BusinessDbConfig(
        host="127.0.0.1",
        port=1,
        database="missing_db",
        user="u",
        password="p",
    )
    adapter_bad_db = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML", "DD", "UPD"},
        item_timeout_seconds=10,
        business_db_cfg=bad_db_cfg,
    )
    ctx_xml = ItemContext(
        file_id=2,
        process_id=2,
        item_id=2,
        item_path=xml_path,
        item_type="XML",
        idempotency_key="x" * 64,
        fencing_token=2,
        business_db_conn_factory=None,
    )
    res_bad_db = adapter_bad_db.process_item(ctx_xml)
    assert res_bad_db.status == "FAILED"
    assert res_bad_db.error_message is not None
    assert TargetTableCount("t", None, None, None).inserted is None
    assert isinstance(res_spawn_dd, ItemResult)


def _spawn_permanent_mysql_target(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: Any,
) -> ItemResult:
    """Spawn helper exercising process_nielsen_onix_file on permanent MySQL error 1146."""
    _ = db_conn_factory

    def _perm_factory() -> _RecordingConnection:
        c = _RecordingConnection()

        class _Cur1146(_RecordingCursor):
            def executemany(self, sql: str, seq_params: list[tuple[Any, ...]]) -> None:
                _ = (sql, seq_params)
                raise mysql.connector.Error(
                    msg="Table 'biz.tab_metadata_nielsen' doesn't exist",
                    errno=1146,
                )

        c.cursor = lambda conn=c: _Cur1146(conn)  # type: ignore[method-assign]
        return c

    return nielsen_onix.process_nielsen_onix_file(
        item_path,
        item_type=item_type,
        idempotency_key=idempotency_key,
        fencing_token=fencing_token,
        db_conn_factory=_perm_factory,
    )


def _spawn_generic_error_target(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: Any,
) -> ItemResult:
    """Spawn helper exercising generic non-MySQL exception propagation."""
    _ = db_conn_factory

    def _boom_factory() -> _RecordingConnection:
        c = _RecordingConnection()

        class _GenericBoomCur(_RecordingCursor):
            def executemany(self, sql: str, seq_params: list[tuple[Any, ...]]) -> None:
                _ = (sql, seq_params)
                raise RuntimeError("unexpected non-mysql failure")

        c.cursor = lambda conn=c: _GenericBoomCur(conn)  # type: ignore[method-assign]
        return c

    return nielsen_onix.process_nielsen_onix_file(
        item_path,
        item_type=item_type,
        idempotency_key=idempotency_key,
        fencing_token=fencing_token,
        db_conn_factory=_boom_factory,
    )


def test_mysql_error_retryable_classification_and_generic_exception_preservation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Classify transient vs permanent MySQL errnos while preserving generic exceptions."""
    add_path = _build_fixture_xml(tmp_path, "classify.add")

    # Transient MySQL errors -> retryable=True
    for transient_errno in (1213, 1205, 2006, 2013, 2055, 1062):
        conns: list[_RecordingConnection] = []

        def _transient_factory(code: int = transient_errno, sink: list[Any] = conns) -> Any:
            c = _RecordingConnection()

            class _TransientCur(_RecordingCursor):
                def executemany(self, sql: str, seq_params: list[tuple[Any, ...]]) -> None:
                    _ = (sql, seq_params)
                    raise mysql.connector.Error(msg=f"transient {code}", errno=code)

            c.cursor = lambda conn=c: _TransientCur(conn)  # type: ignore[method-assign]
            sink.append(c)
            return c

        res = nielsen_onix.process_nielsen_onix_file(
            str(add_path),
            item_type="XML",
            idempotency_key="t" * 64,
            fencing_token=1,
            db_conn_factory=_transient_factory,
        )
        assert res.status == "FAILED"
        assert res.retryable is True, f"Expected retryable=True for errno {transient_errno}"
        assert str(transient_errno) in (res.error_message or "")
        assert conns[0].closed is True

    # Permanent MySQL errors -> retryable=False
    for perm_errno in (1146, 1054, 1366, 1406, 1364, 1264, 1451, 1452):
        conns_p: list[_RecordingConnection] = []

        def _perm_factory(code: int = perm_errno, sink: list[Any] = conns_p) -> Any:
            c = _RecordingConnection()

            class _PermCur(_RecordingCursor):
                def executemany(self, sql: str, seq_params: list[tuple[Any, ...]]) -> None:
                    _ = (sql, seq_params)
                    raise mysql.connector.Error(msg=f"permanent {code}", errno=code)

            c.cursor = lambda conn=c: _PermCur(conn)  # type: ignore[method-assign]
            sink.append(c)
            return c

        res = nielsen_onix.process_nielsen_onix_file(
            str(add_path),
            item_type="XML",
            idempotency_key="p" * 64,
            fencing_token=1,
            db_conn_factory=_perm_factory,
        )
        assert res.status == "FAILED"
        assert res.retryable is False, f"Expected retryable=False for errno {perm_errno}"
        assert str(perm_errno) in (res.error_message or "")
        assert conns_p[0].closed is True

    # Generic non-MySQL exception -> propagates directly (existing behavior preserved)
    boom_conns: list[_RecordingConnection] = []

    def _generic_boom_factory() -> _RecordingConnection:
        c = _RecordingConnection()

        class _BoomCur(_RecordingCursor):
            def executemany(self, sql: str, seq_params: list[tuple[Any, ...]]) -> None:
                _ = (sql, seq_params)
                raise RuntimeError("non-mysql crash")

        c.cursor = lambda conn=c: _BoomCur(conn)  # type: ignore[method-assign]
        boom_conns.append(c)
        return c

    with pytest.raises(RuntimeError, match="non-mysql crash"):
        nielsen_onix.process_nielsen_onix_file(
            str(add_path),
            item_type="XML",
            idempotency_key="g" * 64,
            fencing_token=1,
            db_conn_factory=_generic_boom_factory,
        )
    assert boom_conns[0].closed is True

    # Spawn-mode PythonServiceAdapter preserves retryable=False for permanent SQL errors
    # and preserves generic exception -> retryable=True behavior
    monkeypatch.setenv("PYTHON_SERVICE_REQUIRES_BUSINESS_DB", "false")
    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        f"{__name__}._spawn_permanent_mysql_target",
    )
    adapter_perm = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML", "DD", "UPD"},
        item_timeout_seconds=15,
        business_db_cfg=None,
    )
    res_spawn_perm = adapter_perm.process_item(
        ItemContext(
            file_id=3,
            process_id=3,
            item_id=3,
            item_path=add_path,
            item_type="XML",
            idempotency_key="p" * 64,
            fencing_token=3,
            business_db_conn_factory=None,
        )
    )
    assert res_spawn_perm.status == "FAILED"
    assert res_spawn_perm.retryable is False
    assert "1146" in (res_spawn_perm.error_message or "")

    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        f"{__name__}._spawn_generic_error_target",
    )
    adapter_gen = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML", "DD", "UPD"},
        item_timeout_seconds=15,
        business_db_cfg=None,
    )
    res_spawn_gen = adapter_gen.process_item(
        ItemContext(
            file_id=4,
            process_id=4,
            item_id=4,
            item_path=add_path,
            item_type="XML",
            idempotency_key="g" * 64,
            fencing_token=4,
            business_db_conn_factory=None,
        )
    )
    assert res_spawn_gen.status == "FAILED"
    assert res_spawn_gen.retryable is True
    assert "RuntimeError: unexpected non-mysql failure" in (res_spawn_gen.error_message or "")


def test_insert_isbn_history_counts_idempotency_and_cursor_cleanup() -> None:
    """insert_isbn_history counts only ISBN13_0 rows, skips blanks, batches, and cleans cursor."""
    from datetime import date

    from onix_automation.parsers import nielsen_onix

    sample_rows = [
        {"ISBN13_0": "9781111111111"},
        {"ISBN13_1": "9781111111111"},  # physical fan-out must NOT be counted
        {"ISBN13_2": "9781111111111"},  # non-physical fan-out must NOT be counted
        {"ISBN13_3": "9781111111111"},  # supply fan-out must NOT be counted
        {"ISBN13_0": "9781111111111"},  # duplicate Product block in same file
        {"ISBN13_0": " 9782222222222 "},  # stripped cleanly
        {"ISBN13_0": ""},  # blank skipped
        {"ISBN13_0": None},  # null skipped
        {"ISBN13_0": "   "},  # whitespace skipped
    ]
    conn = _RecordingConnection()
    affected = nielsen_onix.insert_isbn_history(
        sample_rows,
        "/tmp/extract/760725_001.upd",
        conn,
        event_date=date(2026, 12, 22),
    )
    assert affected == 2
    assert conn.closed is False  # caller owns connection
    assert conn.commits == 1
    assert all(c.closed for c in conn.cursors)
    hist_calls = [e for e in conn.executed if "tab_isbn_history_nielsen" in e[1]]
    assert len(hist_calls) == 1
    _, sql, params = hist_calls[0]
    assert "ON DUPLICATE KEY UPDATE" in sql
    assert "COUNT_IN_FILE = VALUES(COUNT_IN_FILE)" in sql
    assert sorted(params) == [
        ("9781111111111", params[0][1], "760725_001.upd", "2026-12-22", 2),
        ("9782222222222", params[1][1], "760725_001.upd", "2026-12-22", 1),
    ]

    # Empty / blank-only input returns 0 without executing SQL
    conn_empty = _RecordingConnection()
    assert (
        nielsen_onix.insert_isbn_history(
            [{"ISBN13_0": ""}, {"ISBN13_1": "9789999999999"}],
            "empty.upd",
            conn_empty,
        )
        == 0
    )
    assert conn_empty.executed == []


def test_store_upsert_and_ignore_stats_exact_math() -> None:
    """Verify exact inserted/updated/skipped calculation for MySQL rowcount semantics."""
    from onix_automation.parsers import nielsen_onix

    # INSERT IGNORE: 5 rows sent, 3 inserted -> 0 updated, 2 skipped
    ig: dict[str, int | None] = {}
    nielsen_onix._store_ignore_stats(ig, total_rows=5, rowcount=3)
    assert ig == {"inserted": 3, "updated": 0, "skipped": 2}

    # ON DUPLICATE KEY UPDATE: 3 rows -> 1 new (rc=1), 1 changed (rc=2), 1 unchanged (rc=0)
    values = [("9780000000001", "A"), ("9780000000002", "B"), ("9780000000003", "C")]
    existing = {("9780000000002",), ("9780000000003",)}
    up: dict[str, int | None] = {}
    nielsen_onix._store_upsert_stats(up, values, (0,), existing, rowcount=3)
    assert up == {"inserted": 1, "updated": 1, "skipped": 1}

    # Duplicate key inside same batch: rowcount=1+0=1 -> 1 inserted, 0 updated, 1 skipped
    dup_vals = [("9780000000009", "X"), ("9780000000009", "X")]
    dp: dict[str, int | None] = {}
    nielsen_onix._store_upsert_stats(dp, dup_vals, (0,), set(), rowcount=1)
    assert dp == {"inserted": 1, "updated": 0, "skipped": 1}

    # Inconsistent rowcount falls back safely to None rather than fabricating numbers
    bad: dict[str, int | None] = {}
    nielsen_onix._store_upsert_stats(bad, values, (0,), existing, rowcount=2)
    assert bad == {"inserted": None, "updated": None, "skipped": None}


def test_preflight_blocks_all_writes_when_history_table_missing(tmp_path: Path) -> None:
    """M5: missing tab_isbn_history_nielsen fails preflight with 1146 and zero writes."""
    add_path = _build_fixture_xml(tmp_path, "760725_preflight.add")

    class _MissingHistoryCursor(_RecordingCursor):
        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
            super().execute(sql, params)
            if "information_schema.COLUMNS" in sql:
                self._fetch_rows = [
                    (tbl, col)
                    for tbl, cols in nielsen_onix._REQUIRED_BUSINESS_TABLES.items()
                    if tbl != "tab_isbn_history_nielsen"
                    for col in cols
                ]

    class _MissingHistoryConn(_RecordingConnection):
        def cursor(self) -> _MissingHistoryCursor:
            cur = _MissingHistoryCursor(self)
            self.cursors.append(cur)
            return cur

    conn = _MissingHistoryConn()
    res = nielsen_onix.process_nielsen_onix_file(
        str(add_path),
        item_type="XML",
        idempotency_key="p" * 64,
        fencing_token=1,
        db_conn_factory=lambda: conn,
    )
    assert res.status == "FAILED"
    assert res.retryable is False
    assert "tab_isbn_history_nielsen" in (res.error_message or "")
    assert "1146" in (res.error_message or "")
    # Zero INSERT/UPDATE/executemany statements executed before failure
    assert not any("INSERT" in sql.upper() for _, sql, _ in conn.executed)
    assert conn.closed is True


def test_product_level_isbn_counting_with_multiple_subjects_and_file_key(
    tmp_path: Path,
) -> None:
    """M7 + COUNT_IN_FILE: multiple Subjects in 1 Product count as 1; same filename distinct."""
    xml_text = """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage>
  <Header><Sender><SenderName>Nielsen</SenderName></Sender></Header>
  <Product>
    <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9781234567111</IDValue></ProductIdentifier>
    <ProductForm>BC</ProductForm>
    <Subject><SubjectSchemeIdentifier>10</SubjectSchemeIdentifier><SubjectCode>FIC000000</SubjectCode><SubjectHeadingText>Fiction</SubjectHeadingText></Subject>
    <Subject><SubjectSchemeIdentifier>10</SubjectSchemeIdentifier><SubjectCode>FIC019000</SubjectCode><SubjectHeadingText>Literary</SubjectHeadingText></Subject>
    <Subject><SubjectSchemeIdentifier>93</SubjectSchemeIdentifier><SubjectCode>FBA</SubjectCode><SubjectHeadingText>Modern</SubjectHeadingText></Subject>
  </Product>
  <Product>
    <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9781234567222</IDValue></ProductIdentifier>
    <ProductForm>BC</ProductForm>
    <Subject><SubjectSchemeIdentifier>10</SubjectSchemeIdentifier><SubjectCode>BUS000000</SubjectCode><SubjectHeadingText>Business</SubjectHeadingText></Subject>
  </Product>
  <Product>
    <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9781234567222</IDValue></ProductIdentifier>
    <ProductForm>BC</ProductForm>
    <Subject><SubjectSchemeIdentifier>10</SubjectSchemeIdentifier><SubjectCode>BUS010000</SubjectCode><SubjectHeadingText>Management</SubjectHeadingText></Subject>
  </Product>
</ONIXMessage>
"""
    xml_path = tmp_path / "same_name.upd"
    xml_path.write_text(xml_text, encoding="utf-8")

    extracted = nielsen_onix.parse_xml(str(xml_path))
    categories = nielsen_onix.parse_xml_1(str(xml_path))
    # Verify Subject rows are still preserved in parse_xml_1()
    by_isbn_cat = {r["ISBN13"]: r for r in categories}
    assert len(by_isbn_cat["9781234567111"]["BISAC_Subjects"]) == 2

    # Distinct physical files with identical filename get distinct FILE_KEY values
    c1 = _RecordingConnection()
    nielsen_onix.insert_isbn_history(extracted, "same_name.upd", c1, file_key="a" * 64)
    c2 = _RecordingConnection()
    nielsen_onix.insert_isbn_history(extracted, "same_name.upd", c2, file_key="b" * 64)
    rows1 = [e[2] for e in c1.executed if e[0] == "executemany"][0]
    rows2 = [e[2] for e in c2.executed if e[0] == "executemany"][0]
    map1 = {r[0]: (r[1], r[2], r[4]) for r in rows1}
    map2 = {r[0]: (r[1], r[2], r[4]) for r in rows2}
    # 1 Product with 3 Subjects -> COUNT_IN_FILE=1; 2 Products with same ISBN -> COUNT_IN_FILE=2
    assert map1["9781234567111"] == ("a" * 64, "same_name.upd", 1)
    assert map1["9781234567222"] == ("a" * 64, "same_name.upd", 2)
    assert map2["9781234567111"] == ("b" * 64, "same_name.upd", 1)
    assert map1["9781234567111"][0] != map2["9781234567111"][0]


def _extract_history_counts(tmp_path: Path, filename: str, body_xml: str) -> dict[str, int]:
    """Helper to parse ONIX XML and return {ISBN13: COUNT_IN_FILE} from insert_isbn_history."""
    xml_path = tmp_path / filename
    xml_path.write_text(
        f'<?xml version="1.0" encoding="UTF-8"?><ONIXMessage>{body_xml}</ONIXMessage>',
        encoding="utf-8",
    )
    extracted = nielsen_onix.parse_xml(str(xml_path))
    conn = _RecordingConnection()
    nielsen_onix.insert_isbn_history(extracted, filename, conn, file_key="k" * 64)
    exec_calls = [e[2] for e in conn.executed if e[0] == "executemany"]
    if not exec_calls:
        return {}
    return {row[0]: row[4] for row in exec_calls[0]}


def test_related_product_and_related_material_isbn_isolation(tmp_path: Path) -> None:
    """Bugs 1-6 (Cases 7-15): only direct Main Product ProductIdentifier enters ISBN13_0."""
    # Case 7: Main ISBN + one RelatedProduct ISBN
    assert _extract_history_counts(
        tmp_path,
        "case7.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000001</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000099</IDValue></ProductIdentifier>
          </RelatedProduct>
        </Product>
        """,
    ) == {"9780000000001": 1}

    # Case 8: Main ISBN + multiple RelatedProduct ISBNs
    assert _extract_history_counts(
        tmp_path,
        "case8.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000001</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000098</IDValue></ProductIdentifier>
          </RelatedProduct>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000099</IDValue></ProductIdentifier>
          </RelatedProduct>
        </Product>
        """,
    ) == {"9780000000001": 1}

    # Case 9 (Bug 1): Main ISBN missing + RelatedProduct type 15
    assert (
        _extract_history_counts(
            tmp_path,
            "case9.add",
            """
        <Product>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000099</IDValue></ProductIdentifier>
          </RelatedProduct>
        </Product>
        """,
        )
        == {}
    )

    # Case 10 (Bug 2): Main type 03 + RelatedProduct type 15
    # (keep main 03 fallback, ignore related 15)
    assert _extract_history_counts(
        tmp_path,
        "case10.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>03</ProductIDType><IDValue>9780000000003</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000099</IDValue></ProductIdentifier>
          </RelatedProduct>
        </Product>
        """,
    ) == {"9780000000003": 1}

    # Case 11: Multiple main identifiers (03 then 15 then 15) -> first 15 wins
    assert _extract_history_counts(
        tmp_path,
        "case11.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>03</ProductIDType><IDValue>9780000000003</IDValue></ProductIdentifier>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000015</IDValue></ProductIdentifier>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000016</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        """,
    ) == {"9780000000015": 1}

    # Case 12 (Bug 3): RelatedProduct multiple identifiers (no main)
    assert (
        _extract_history_counts(
            tmp_path,
            "case12.add",
            """
        <Product>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>03</ProductIDType><IDValue>9780000000097</IDValue></ProductIdentifier>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000098</IDValue></ProductIdentifier>
          </RelatedProduct>
        </Product>
        """,
        )
        == {}
    )

    # Case 13 (Bug 4): Nested RelatedProduct levels (no main)
    assert (
        _extract_history_counts(
            tmp_path,
            "case13.add",
            """
        <Product>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <RelatedProduct>
              <RelatedProduct>
                <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000099</IDValue></ProductIdentifier>
              </RelatedProduct>
            </RelatedProduct>
          </RelatedProduct>
        </Product>
        """,
        )
        == {}
    )

    # Case 14 (Bug 5): RelatedMaterial with multiple nested relationships (no main)
    assert (
        _extract_history_counts(
            tmp_path,
            "case14.add",
            """
        <Product>
          <ProductForm>BC</ProductForm>
          <RelatedMaterial>
            <RelatedProduct>
              <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000091</IDValue></ProductIdentifier>
              <RelatedProduct>
                <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000092</IDValue></ProductIdentifier>
              </RelatedProduct>
            </RelatedProduct>
            <RelatedWork>
              <WorkIdentifier><WorkIDType>15</WorkIDType><IDValue>9780000000093</IDValue></WorkIdentifier>
            </RelatedWork>
          </RelatedMaterial>
        </Product>
        """,
        )
        == {}
    )

    # Case 15 (Bug 6): RelatedProduct ISBN same as another Product's Main ISBN -> count 1, not 2
    assert _extract_history_counts(
        tmp_path,
        "case15.add",
        """
        <Product>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000002</IDValue></ProductIdentifier>
          </RelatedProduct>
        </Product>
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000002</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        """,
    ) == {"9780000000002": 1}


def test_empty_and_missing_product_identifier_fields_do_not_crash(tmp_path: Path) -> None:
    """Bugs 7 & 8 (Case 16 + extra): malformed ProductIdentifier tags are skipped safely."""
    bad_variants = [
        ("self_closing", "<ProductIDType>15</ProductIDType><IDValue/>"),
        ("empty_pair", "<ProductIDType>15</ProductIDType><IDValue></IDValue>"),
        ("spaces", "<ProductIDType>15</ProductIDType><IDValue>   </IDValue>"),
        ("newline", "<ProductIDType>15</ProductIDType><IDValue>\n</IDValue>"),
        ("missing_id_value", "<ProductIDType>15</ProductIDType>"),
        ("missing_id_type", "<IDValue>9780000000001</IDValue>"),
        ("empty_identifier", ""),
    ]
    for name, inner_xml in bad_variants:
        result = _extract_history_counts(
            tmp_path,
            f"bad_{name}.add",
            f"""
            <Product>
              <ProductIdentifier>{inner_xml}</ProductIdentifier>
              <ProductForm>BC</ProductForm>
            </Product>
            """,
        )
        assert result == {}, f"Expected empty history for {name}, got {result}"


def test_isbn_counting_object_identity_and_mixed_valid_invalid_products(tmp_path: Path) -> None:
    """Cases 1-6, 20 + additional malformed/valid mixed product regression scenarios."""
    # Main 03 with no 15
    assert _extract_history_counts(
        tmp_path,
        "only_03.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>03</ProductIDType><IDValue>9780000000003</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        """,
    ) == {"9780000000003": 1}

    # Main 03 then 15
    assert _extract_history_counts(
        tmp_path,
        "03_then_15.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>03</ProductIDType><IDValue>9780000000003</IDValue></ProductIdentifier>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000015</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        """,
    ) == {"9780000000015": 1}

    # Main 15 then 15 (first 15 preserved)
    assert _extract_history_counts(
        tmp_path,
        "15_then_15.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000015</IDValue></ProductIdentifier>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000016</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        """,
    ) == {"9780000000015": 1}

    # Invalid Product / empty ProductIdentifier followed by valid Products,
    # plus repeated main ISBNs (Cases 4, 5, 6, 20)
    assert _extract_history_counts(
        tmp_path,
        "mixed_products.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue/></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        <Product>
          <ProductIdentifier/>
          <ProductForm>BC</ProductForm>
        </Product>
        <Product>
          <ProductForm>BC</ProductForm>
        </Product>
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000001</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000001</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000002</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
          <RelatedProduct>
            <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000001</IDValue></ProductIdentifier>
          </RelatedProduct>
        </Product>
        """,
    ) == {"9780000000001": 2, "9780000000002": 1}


def test_remaining_audit_scenarios_1_3_6_17_19(tmp_path: Path) -> None:
    """Automated regression tests for Cases 1, 3, 6, 17, and 19 from the 20-scenario audit."""
    # Case 1: One Product, one Main ISBN
    assert _extract_history_counts(
        tmp_path,
        "case1.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000001</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        """,
    ) == {"9780000000001": 1}

    # Case 3: Physical book appends same row dict twice -> id(row) deduplicates to COUNT_IN_FILE=1
    case3_path = tmp_path / "case3.add"
    case3_path.write_text(
        """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage>
  <Product>
    <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000001</IDValue></ProductIdentifier>
    <ProductForm>BC</ProductForm>
  </Product>
</ONIXMessage>""",
        encoding="utf-8",
    )
    extracted_c3 = nielsen_onix.parse_xml(str(case3_path))
    isbn0_refs = [r for r in extracted_c3 if "ISBN13_0" in r]
    assert len(isbn0_refs) == 2
    assert len({id(r) for r in isbn0_refs}) == 1
    c3_conn = _RecordingConnection()
    nielsen_onix.insert_isbn_history(extracted_c3, "case3.add", c3_conn, file_key="c" * 64)
    c3_params = [e[2] for e in c3_conn.executed if e[0] == "executemany"][0]
    assert [(r[0], r[4]) for r in c3_params] == [("9780000000001", 1)]

    # Case 6: Three Products with repeated Main ISBNs
    assert _extract_history_counts(
        tmp_path,
        "case6.add",
        """
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>135645645645456456</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>135645645645456456</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        <Product>
          <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>1356456456767456</IDValue></ProductIdentifier>
          <ProductForm>BC</ProductForm>
        </Product>
        """,
    ) == {"135645645645456456": 2, "1356456456767456": 1}

    # Case 17: Same file processed twice (same FILE_KEY) uses ON DUPLICATE KEY UPDATE idempotently
    c17 = _RecordingConnection()
    nielsen_onix.insert_isbn_history(extracted_c3, "same.upd", c17, file_key="s" * 64)
    nielsen_onix.insert_isbn_history(extracted_c3, "same.upd", c17, file_key="s" * 64)
    c17_calls = [e for e in c17.executed if e[0] == "executemany"]
    assert len(c17_calls) == 2
    assert "ON DUPLICATE KEY UPDATE" in c17_calls[0][1]
    assert "COUNT_IN_FILE = VALUES(COUNT_IN_FILE)" in c17_calls[0][1]
    assert c17_calls[0][2][0][1] == c17_calls[1][2][0][1] == "s" * 64
    assert c17_calls[0][2][0][4] == c17_calls[1][2][0][4] == 1

    # Case 19: Two different files containing the same ISBN get distinct FILE_KEYs
    c19 = _RecordingConnection()
    nielsen_onix.insert_isbn_history(extracted_c3, "day1.add", c19, file_key="1" * 64)
    nielsen_onix.insert_isbn_history(extracted_c3, "day2.upd", c19, file_key="2" * 64)
    c19_calls = [e[2] for e in c19.executed if e[0] == "executemany"]
    assert (c19_calls[0][0][0], c19_calls[0][0][1], c19_calls[0][0][2], c19_calls[0][0][4]) == (
        "9780000000001",
        "1" * 64,
        "day1.add",
        1,
    )
    assert (c19_calls[1][0][0], c19_calls[1][0][1], c19_calls[1][0][2], c19_calls[1][0][4]) == (
        "9780000000001",
        "2" * 64,
        "day2.upd",
        1,
    )


def test_all_remaining_sections_isolate_direct_product_identifiers(tmp_path: Path) -> None:
    """Lines 1305, 1519, 1609, 2204: no RelatedProduct/RelatedMaterial leakage in any section."""
    # 1. Main Product has NO direct ISBN; RelatedProduct / RelatedMaterial has ISBNs
    no_main_path = tmp_path / "no_main_all_sections.add"
    no_main_path.write_text(
        """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage>
  <Product>
    <ProductForm>EB</ProductForm>
    <RelatedProduct>
      <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000201</IDValue></ProductIdentifier>
      <ProductIdentifier><ProductIDType>02</ProductIDType><IDValue>0000000201</IDValue></ProductIdentifier>
    </RelatedProduct>
    <Subject>
      <SubjectSchemeIdentifier>10</SubjectSchemeIdentifier>
      <SubjectCode>FIC000000</SubjectCode>
      <SubjectHeadingText>Fiction</SubjectHeadingText>
    </Subject>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>GB</CountriesIncluded></Territory></Market>
    </ProductSupply>
  </Product>
  <Product>
    <ProductForm>BC</ProductForm>
    <RelatedMaterial>
      <RelatedProduct>
        <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000202</IDValue></ProductIdentifier>
      </RelatedProduct>
    </RelatedMaterial>
    <PublishingDetail>
      <SalesRights>
        <SalesRightsType>01</SalesRightsType>
        <Territory><CountriesIncluded>GB</CountriesIncluded></Territory>
      </SalesRights>
    </PublishingDetail>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>US</CountriesIncluded></Territory></Market>
    </ProductSupply>
  </Product>
</ONIXMessage>""",
        encoding="utf-8",
    )
    rows_no_main = nielsen_onix.parse_xml(str(no_main_path))
    assert [r["ISBN13_0"] for r in rows_no_main if "ISBN13_0" in r] == []
    assert [r["ISBN13_1"] for r in rows_no_main if "ISBN13_1" in r] == []
    assert [r["ISBN10_1"] for r in rows_no_main if "ISBN10_1" in r] == []
    assert [r["ISBN13_2"] for r in rows_no_main if "ISBN13_2" in r] == []
    assert [r["ISBN10_2"] for r in rows_no_main if "ISBN10_2" in r] == []
    assert [r["ISBN13_3"] for r in rows_no_main if "ISBN13_3" in r] == []
    assert [c["ISBN13"] for c in nielsen_onix.parse_xml_1(str(no_main_path))] == []
    sr_conn_empty = _RecordingConnection()
    assert nielsen_onix.insert_or_update_data_tab_salerights(str(no_main_path), sr_conn_empty) == 0
    assert [
        params[0]
        for _, sql, params in sr_conn_empty.executed
        if "tab_salerights_nielsen" in sql and params
    ] == []

    # 2. Main Product HAS direct ISBN and RelatedProduct has another ISBN -> only Main extracted
    with_main_path = tmp_path / "with_main_all_sections.add"
    with_main_path.write_text(
        """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage>
  <Product>
    <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000101</IDValue></ProductIdentifier>
    <ProductIdentifier><ProductIDType>02</ProductIDType><IDValue>0000000101</IDValue></ProductIdentifier>
    <ProductForm>EB</ProductForm>
    <RelatedProduct>
      <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000901</IDValue></ProductIdentifier>
      <ProductIdentifier><ProductIDType>02</ProductIDType><IDValue>0000000901</IDValue></ProductIdentifier>
    </RelatedProduct>
    <Subject>
      <SubjectSchemeIdentifier>10</SubjectSchemeIdentifier>
      <SubjectCode>FIC000000</SubjectCode>
      <SubjectHeadingText>Fiction</SubjectHeadingText>
    </Subject>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>GB</CountriesIncluded></Territory></Market>
    </ProductSupply>
  </Product>
  <Product>
    <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000102</IDValue></ProductIdentifier>
    <ProductForm>BC</ProductForm>
    <RelatedMaterial>
      <RelatedProduct>
        <ProductIdentifier><ProductIDType>15</ProductIDType><IDValue>9780000000902</IDValue></ProductIdentifier>
      </RelatedProduct>
    </RelatedMaterial>
    <PublishingDetail>
      <SalesRights>
        <SalesRightsType>01</SalesRightsType>
        <Territory><CountriesIncluded>GB</CountriesIncluded></Territory>
      </SalesRights>
    </PublishingDetail>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>US</CountriesIncluded></Territory></Market>
    </ProductSupply>
  </Product>
</ONIXMessage>""",
        encoding="utf-8",
    )
    rows_with_main = nielsen_onix.parse_xml(str(with_main_path))
    assert [r["ISBN13_2"] for r in rows_with_main if "ISBN13_2" in r] == ["9780000000101"]
    assert [r["ISBN10_2"] for r in rows_with_main if "ISBN10_2" in r] == ["0000000101"]
    assert [r["ISBN13_3"] for r in rows_with_main if "ISBN13_3" in r] == [
        "9780000000101",
        "9780000000102",
    ]
    assert [c["ISBN13"] for c in nielsen_onix.parse_xml_1(str(with_main_path))] == [
        "9780000000101",
    ]
    sr_conn_main = _RecordingConnection()
    assert nielsen_onix.insert_or_update_data_tab_salerights(str(with_main_path), sr_conn_main) == 1
    assert [
        params[0]
        for _, sql, params in sr_conn_main.executed
        if "tab_salerights_nielsen" in sql and params
    ] == ["9780000000102"]

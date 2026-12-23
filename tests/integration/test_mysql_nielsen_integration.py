"""MySQL integration and Dummy FTP E2E tests for the Nelson ONIX parser integration."""

from __future__ import annotations

import os
import re
import sqlite3
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import mysql.connector
import pytest

from onix_automation.adapters.base import ComponentAdapter, ItemContext, ItemResult
from onix_automation.adapters.python_service import PythonServiceAdapter
from onix_automation.config import AppConfig, BusinessDbConfig
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.parsers import nielsen_onix
from onix_automation.scanner import create_automation_run
from onix_automation.tables import TAB_FILE_HISTORY, TAB_FILE_ITEMS, TAB_FTP_FILES, TAB_UPDATE_LOGS
from onix_automation.worker import Worker
from tests.helpers import cleanup_db, make_env_cfg, running_dummy_ftp, write_zip_entries

_NELSON_TABLES = (
    "tab_metadata_nielsen",
    "tab_metadata_extra_nielsen",
    "tab_metadata_extra_non_physical_books_nielsen",
    "tab_product_supply_nielsen",
    "tab_product_category_nielsen",
    "tab_product_category_bisac_nielsen",
    "tab_product_category_thema_nielsen",
    "tab_salerights_nielsen",
    "tab_isbn_history_nielsen",
)

_FIXTURE_ADD_XML = """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage>
  <Header><Sender><SenderName>Nielsen</SenderName></Sender></Header>
  <Product>
    <ProductIdentifier>
      <ProductIDType>15</ProductIDType><IDValue>9781111111111</IDValue>
    </ProductIdentifier>
    <DescriptiveDetail>
      <ProductComposition>00</ProductComposition>
      <ProductForm>BB</ProductForm>
      <Measure><MeasureType>08</MeasureType><Measurement>420</Measurement></Measure>
      <TitleDetail>
        <TitleElement>
          <TitleElementLevel>01</TitleElementLevel>
          <TitleWithoutPrefix>Nelson Integration Test Book</TitleWithoutPrefix>
        </TitleElement>
      </TitleDetail>
      <Language><LanguageRole>01</LanguageRole><LanguageCode>eng</LanguageCode></Language>
      <Subject>
        <SubjectSchemeIdentifier>10</SubjectSchemeIdentifier>
        <SubjectCode>FIC000000</SubjectCode>
        <SubjectHeadingText>FICTION / General</SubjectHeadingText>
      </Subject>
      <Subject>
        <SubjectSchemeIdentifier>58</SubjectSchemeIdentifier>
        <SubjectCode>FB</SubjectCode>
        <SubjectHeadingText>Fiction</SubjectHeadingText>
      </Subject>
    </DescriptiveDetail>
    <PublishingDetail>
      <Imprint><ImprintName>Nelson Test Press</ImprintName></Imprint>
      <SalesRights>
        <SalesRightsType>01</SalesRightsType>
        <Territory><CountriesIncluded>US GB</CountriesIncluded></Territory>
      </SalesRights>
    </PublishingDetail>
    <ProductSupply>
      <Market><Territory><CountriesIncluded>IN</CountriesIncluded></Territory></Market>
      <MarketPublishingDetail>
        <MarketPublishingStatus>04</MarketPublishingStatus>
        <MarketDate><MarketDateRole>01</MarketDateRole><Date>20260401</Date></MarketDate>
      </MarketPublishingDetail>
      <SupplyDetail>
        <Supplier><SupplierRole>01</SupplierRole><SupplierName>Test Dist</SupplierName></Supplier>
        <ProductAvailability>20</ProductAvailability>
      </SupplyDetail>
    </ProductSupply>
  </Product>
  <Product>
    <ProductIdentifier>
      <ProductIDType>15</ProductIDType><IDValue>9782222222222</IDValue>
    </ProductIdentifier>
    <DescriptiveDetail>
      <ProductComposition>00</ProductComposition>
      <ProductForm>EA</ProductForm>
      <TitleDetail>
        <TitleElement>
          <TitleElementLevel>01</TitleElementLevel>
          <TitleWithoutPrefix>Digital Companion Book</TitleWithoutPrefix>
        </TitleElement>
      </TitleDetail>
    </DescriptiveDetail>
    <PublishingDetail>
      <Imprint><ImprintName>Nelson Digital Press</ImprintName></Imprint>
    </PublishingDetail>
  </Product>
</ONIXMessage>
"""

_FIXTURE_UPD_XML = """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage>
  <Header><Sender><SenderName>Nielsen</SenderName></Sender></Header>
  <Product>
    <ProductIdentifier>
      <ProductIDType>15</ProductIDType><IDValue>9781111111111</IDValue>
    </ProductIdentifier>
    <DescriptiveDetail>
      <ProductComposition>00</ProductComposition>
      <ProductForm>BB</ProductForm>
      <Measure><MeasureType>08</MeasureType><Measurement>450</Measurement></Measure>
      <TitleDetail>
        <TitleElement>
          <TitleElementLevel>01</TitleElementLevel>
          <TitleWithoutPrefix>Nelson Integration Test Book Updated</TitleWithoutPrefix>
        </TitleElement>
      </TitleDetail>
    </DescriptiveDetail>
    <PublishingDetail>
      <Imprint><ImprintName>Nelson Test Press</ImprintName></Imprint>
      <SalesRights>
        <SalesRightsType>01</SalesRightsType>
        <Territory><CountriesIncluded>US CA</CountriesIncluded></Territory>
      </SalesRights>
    </PublishingDetail>
  </Product>
</ONIXMessage>
"""

_VALID_DD_XML = """<?xml version="1.0" encoding="UTF-8"?>
<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">
  <Header><Sender><SenderName>Nielsen</SenderName></Sender></Header>
  <Product><RecordReference>DD-001</RecordReference></Product>
</ONIXMessage>
"""


def _init_sqlite_nelson_schema(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS tab_metadata_nielsen (
                ISBN13 TEXT PRIMARY KEY,
                Weight TEXT,
                Publisher TEXT,
                Title TEXT
            );
            CREATE TABLE IF NOT EXISTS tab_metadata_extra_nielsen (
                ISBN13 TEXT PRIMARY KEY,
                Language TEXT,
                Image_Link TEXT,
                Imprint TEXT,
                PublisherDate TEXT,
                NOP TEXT,
                Height TEXT,
                Width TEXT,
                Thickness TEXT,
                Country_Of_Origin TEXT,
                Binding TEXT,
                Product_Composition TEXT,
                Publishing_Status TEXT,
                Short_Description TEXT,
                Long_Description TEXT,
                Author TEXT,
                Edition_Number TEXT,
                ISBN10 TEXT,
                Audience TEXT,
                About_the_Author TEXT
            );
            CREATE TABLE IF NOT EXISTS tab_metadata_extra_non_physical_books_nielsen (
                ISBN13 TEXT PRIMARY KEY,
                Language TEXT,
                Image_Link TEXT,
                Imprint TEXT,
                PublisherDate TEXT,
                NOP TEXT,
                Height TEXT,
                Width TEXT,
                Thickness TEXT,
                Country_Of_Origin TEXT,
                Binding TEXT,
                Product_Composition TEXT,
                Publishing_Status TEXT,
                Short_Description TEXT,
                Long_Description TEXT,
                Author TEXT,
                Edition_Number TEXT,
                ISBN10 TEXT,
                Audience TEXT,
                About_the_Author TEXT,
                Country_Allowed_To_List TEXT
            );
            CREATE TABLE IF NOT EXISTS tab_product_supply_nielsen (
                ISBN13 TEXT,
                MarketCountries TEXT,
                Market_Publishing_Status TEXT,
                Market_Date_Role TEXT,
                Market_Date TEXT,
                Supplier_Name TEXT,
                Supplier_Role TEXT,
                Product_Availability TEXT,
                updated_at TEXT,
                PRIMARY KEY (ISBN13, MarketCountries)
            );
            CREATE TABLE IF NOT EXISTS tab_product_category_nielsen (
                Product_ID INTEGER PRIMARY KEY AUTOINCREMENT,
                ISBN13 TEXT UNIQUE
            );
            CREATE TABLE IF NOT EXISTS tab_product_category_bisac_nielsen (
                Product_ID INTEGER,
                SubjectSchemeIdentifier TEXT,
                SubjectCode TEXT,
                Product_Category TEXT,
                PRIMARY KEY (Product_ID, SubjectCode)
            );
            CREATE TABLE IF NOT EXISTS tab_product_category_thema_nielsen (
                Product_ID INTEGER,
                SubjectSchemeIdentifier TEXT,
                SubjectCode TEXT,
                Product_Category TEXT,
                PRIMARY KEY (Product_ID, SubjectCode)
            );
            CREATE TABLE IF NOT EXISTS tab_salerights_nielsen (
                ISBN13 TEXT PRIMARY KEY,
                UK_ALLOWED TEXT,
                UK_TITLE_CONFLICT TEXT,
                Col_01 TEXT,
                Col_02 TEXT,
                Col_03 TEXT,
                Col_04 TEXT,
                Col_05 TEXT,
                Col_06 TEXT,
                Region TEXT,
                FILENAME TEXT,
                UPDATED_AT TEXT
            );
            CREATE TABLE IF NOT EXISTS tab_isbn_history_nielsen (
                ID INTEGER PRIMARY KEY AUTOINCREMENT,
                ISBN13 TEXT NOT NULL,
                FILE_KEY TEXT NOT NULL,
                FILE_NAME TEXT NOT NULL,
                EVENT_DATE TEXT NOT NULL,
                COUNT_IN_FILE INTEGER NOT NULL DEFAULT 1,
                CREATED_AT TEXT DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (ISBN13, FILE_KEY)
            );
            CREATE VIEW IF NOT EXISTS vw_isbn_overall_nielsen AS
            SELECT
                ISBN13,
                COUNT(*) AS TOTAL_FILES,
                SUM(COUNT_IN_FILE) AS TOTAL_COUNT,
                MIN(EVENT_DATE) AS FIRST_DATE,
                MAX(EVENT_DATE) AS LAST_DATE
            FROM tab_isbn_history_nielsen
            GROUP BY ISBN13;
            """
        )
        conn.commit()
    finally:
        conn.close()


def _translate_mysql_to_sqlite(sql: str) -> str:
    """Translate Nelson MySQL upsert/ignore statements for local SQLite execution."""
    out = sql.strip().rstrip(";")
    out = out.replace("%s", "?")
    out = re.sub(r"\bNOW\(\)", "CURRENT_TIMESTAMP", out, flags=re.IGNORECASE)
    out = re.sub(r"\bINSERT\s+IGNORE\s+INTO\b", "INSERT OR IGNORE INTO", out, flags=re.IGNORECASE)

    if "ON DUPLICATE KEY UPDATE" not in out.upper():
        return out

    prefix, update_part = re.split(
        r"\bON\s+DUPLICATE\s+KEY\s+UPDATE\b", out, maxsplit=1, flags=re.IGNORECASE
    )
    if "tab_product_supply_nielsen" in prefix:
        conflict_cols = "(ISBN13, MarketCountries)"
    elif "tab_isbn_history_nielsen" in prefix:
        conflict_cols = "(ISBN13, FILE_KEY)"
    else:
        conflict_cols = "(ISBN13)"

    if "tab_salerights_nielsen" in prefix:
        return (
            f"{prefix.strip()} ON CONFLICT{conflict_cols} DO UPDATE SET " f"{update_part.strip()}"
        )

    rewritten_update = re.sub(
        r"VALUES\(([^)]+)\)",
        r"excluded.\1",
        update_part.strip(),
        flags=re.IGNORECASE,
    )
    return f"{prefix.strip()} ON CONFLICT{conflict_cols} DO UPDATE SET {rewritten_update}"


def _adapt_sqlite_params(params: Any) -> Any:
    if isinstance(params, list | tuple):
        return tuple(
            p.isoformat() if hasattr(p, "isoformat") and type(p).__name__ == "date" else p
            for p in params
        )
    return params


class _SqliteMysqlCompatCursor:
    def __init__(self, conn: _SqliteMysqlCompatConnection) -> None:
        self._conn = conn
        self._cur = conn._raw.cursor()
        self.rowcount = 0
        self._override_rows: list[tuple[Any, ...]] | None = None

    def execute(self, sql: str, params: Any = ()) -> None:
        self._override_rows = None
        if self._conn.inject_errno is not None and self._conn.inject_table in sql:
            errno_to_raise = self._conn.inject_errno
            self._conn.inject_errno = None
            raise mysql.connector.Error(msg="injected transient error", errno=errno_to_raise)
        if "information_schema.COLUMNS" in sql:
            rows: list[tuple[Any, ...]] = []
            for tbl in params:
                self._cur.execute(f"PRAGMA table_info({tbl})")
                for col_info in self._cur.fetchall():
                    rows.append((tbl, col_info[1]))
            self._override_rows = rows
            self.rowcount = len(rows)
            return
        sqlite_sql = _translate_mysql_to_sqlite(sql)
        self._cur.execute(sqlite_sql, _adapt_sqlite_params(params))
        self.rowcount = int(self._cur.rowcount or 0)

    def executemany(self, sql: str, seq_params: list[Any]) -> None:
        self._override_rows = None
        if self._conn.inject_errno is not None and self._conn.inject_table in sql:
            errno_to_raise = self._conn.inject_errno
            self._conn.inject_errno = None
            raise mysql.connector.Error(msg="injected transient error", errno=errno_to_raise)
        sqlite_sql = _translate_mysql_to_sqlite(sql)
        self._cur.executemany(sqlite_sql, [_adapt_sqlite_params(p) for p in seq_params])
        self.rowcount = int(self._cur.rowcount or 0)

    def fetchall(self) -> list[tuple[Any, ...]]:
        if self._override_rows is not None:
            return list(self._override_rows)
        return self._cur.fetchall()

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._cur.fetchone()

    def close(self) -> None:
        self._cur.close()


class _SqliteMysqlCompatConnection:
    def __init__(
        self,
        db_path: Path,
        *,
        inject_table: str = "",
        inject_errno: int | None = None,
    ) -> None:
        self._raw = sqlite3.connect(str(db_path))
        self.inject_table = inject_table
        self.inject_errno = inject_errno

    def cursor(self) -> _SqliteMysqlCompatCursor:
        return _SqliteMysqlCompatCursor(self)

    def commit(self) -> None:
        self._raw.commit()

    def rollback(self) -> None:
        self._raw.rollback()

    def close(self) -> None:
        self._raw.close()


class SqliteNielsenOnixAdapter(ComponentAdapter):
    """Bridge ComponentAdapter for MySQL worker integration tests against SQLite 8-table DB."""

    db_path: Path | None = None
    fail_plan: list[tuple[str, int]] = []
    calls: list[tuple[str, str]] = []

    def process_item(self, ctx: ItemContext) -> ItemResult:
        assert SqliteNielsenOnixAdapter.db_path is not None
        SqliteNielsenOnixAdapter.calls.append((ctx.item_path.name, ctx.item_type))
        inject_table = ""
        inject_errno: int | None = None
        if SqliteNielsenOnixAdapter.fail_plan:
            inject_table, inject_errno = SqliteNielsenOnixAdapter.fail_plan.pop(0)

        def _factory() -> _SqliteMysqlCompatConnection:
            assert SqliteNielsenOnixAdapter.db_path is not None
            return _SqliteMysqlCompatConnection(
                SqliteNielsenOnixAdapter.db_path,
                inject_table=inject_table,
                inject_errno=inject_errno,
            )

        return nielsen_onix.process_nielsen_onix_file(
            str(ctx.item_path),
            item_type=ctx.item_type,
            idempotency_key=ctx.idempotency_key,
            fencing_token=ctx.fencing_token,
            db_conn_factory=_factory,
        )


def _age_ftp_tree(root: Path, minutes: int = 3) -> None:
    import time

    ts = time.time() - (minutes * 60)
    for p in root.rglob("*.zip"):
        os.utime(p, (ts, ts))


@pytest.mark.mysql_integration
def test_local_test_db_lacks_business_tables_and_propagates_1146(tmp_path: Path) -> None:
    """Section 14 & 16.5: never auto-create tables; missing business table 1146 fails loudly."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    cfg = make_env_cfg(tmp_path, ftp_port=2121, monkeypatch=pytest.MonkeyPatch())
    conn = create_direct_connection(cfg.db)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SHOW TABLES")
            tables = {str(row[0]).lower() for row in cur.fetchall()}
        finally:
            cur.close()
    finally:
        conn.close()

    # Tracking tables exist; 8 Nelson business tables must not be auto-created
    assert "tab_ftp_files" in tables
    assert "tab_file_items" in tables
    assert "tab_update_logs" in tables
    for business_tbl in _NELSON_TABLES:
        assert business_tbl not in tables

    add_file = tmp_path / "760725_missing.add"
    add_file.write_text(_FIXTURE_ADD_XML, encoding="utf-8")

    # Exercise real PythonServiceAdapter spawn against local test DB (missing -> errno 1146)
    mp = pytest.MonkeyPatch()
    mp.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        "onix_automation.parsers.nielsen_onix.process_nielsen_onix_file",
    )
    mp.setenv("PYTHON_SERVICE_REQUIRES_BUSINESS_DB", "true")
    try:
        biz_cfg = BusinessDbConfig(
            host=cfg.db.host,
            port=cfg.db.port,
            database=cfg.db.database,
            user=cfg.db.user,
            password=cfg.db.password,
        )
        adapter = PythonServiceAdapter(
            name="ONIX_ENGINE",
            accepted_item_types={"XML", "DD", "UPD"},
            item_timeout_seconds=30,
            business_db_cfg=biz_cfg,
        )
        res = adapter.process_item(
            ItemContext(
                file_id=10,
                process_id=10,
                item_id=10,
                item_path=add_file,
                item_type="XML",
                idempotency_key="a" * 64,
                fencing_token=1,
                business_db_conn_factory=None,
            )
        )
        assert res.status == "FAILED"
        assert res.retryable is False
        assert res.error_message is not None
        assert "1146" in res.error_message or "tab_metadata_nielsen" in res.error_message
    finally:
        mp.undo()


@pytest.mark.mysql_integration
def test_worker_nielsen_retries_transient_db_errors_and_recovers_idempotently(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Section 12 & 16.5: transient 1213 deadlock after partial writes retries and converges."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    biz_db = tmp_path / "nielsen_biz.sqlite"
    _init_sqlite_nelson_schema(biz_db)
    SqliteNielsenOnixAdapter.db_path = biz_db
    SqliteNielsenOnixAdapter.calls = []
    # Inject MySQL deadlock errno 1213 on SalesRights after earlier 7 tables committed
    SqliteNielsenOnixAdapter.fail_plan = [("tab_salerights_nielsen", 1213)]

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    write_zip_entries(incoming / "760725_retry.add.zip", {"760725_r1.add": _FIXTURE_ADD_XML})
    _age_ftp_tree(incoming)

    with running_dummy_ftp(ftp_root) as port:
        cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
        monkeypatch.setenv("BACKOFF_BASE", "60")
        monkeypatch.setenv("BACKOFF_CAP", "300")
        monkeypatch.setenv("MAX_RETRIES", "2")
        monkeypatch.setenv(
            "CODE_UPDATER_ADAPTER",
            "onix_automation.adapters.disabled.DisabledCodeUpdaterAdapter",
        )
        monkeypatch.setenv(
            "ONIX_ENGINE_ADAPTER",
            f"{__name__}.SqliteNielsenOnixAdapter",
        )
        cfg = AppConfig.from_env()
        db = DatabaseManager(cfg.db)
        cleanup_db(db)
        try:
            run_id, run_ref = create_automation_run(db)
            worker = Worker(cfg, db)
            # Run 1: fails on SalesRights with 1213 -> retries cleanly without HOLD
            worker.run_once(run_id=run_id, run_reference=run_ref)

            with db.connection() as conn:
                cur = conn.cursor()
                try:
                    cur.execute(f"SELECT STATUS, RETRIES FROM {TAB_FTP_FILES}")
                    st1, retries1 = cur.fetchone()
                    assert st1 == "FAILED"
                    assert int(retries1) == 1
                    cur.execute(f"UPDATE {TAB_FTP_FILES} SET RETRY_AT = UTC_TIMESTAMP()")
                    conn.commit()
                finally:
                    cur.close()

            # Run 2: succeeds idempotently across all 8 tables
            run_id2, run_ref2 = create_automation_run(db)
            worker.run_once(run_id=run_id2, run_reference=run_ref2)

            with db.connection() as conn:
                cur = conn.cursor()
                try:
                    cur.execute(f"SELECT STATUS, FILE_STATUS FROM {TAB_FTP_FILES}")
                    st2, fst2 = cur.fetchone()
                    assert st2 == "COMPLETED"
                    assert fst2 == "DOWNLOADED"

                    cur.execute(
                        f"SELECT TARGET_TABLE, INSERTED, UPDATED, SKIPPED, STATUS "
                        f"FROM {TAB_UPDATE_LOGS} WHERE STATUS = 'SUCCESS'"
                    )
                    rows = cur.fetchall()
                    assert len(rows) == 9
                    # On SQLite retry, rowcount differs from MySQL's 1/2/0 upsert semantics,
                    # so our guard safely returns None for ambiguous rows and real counts otherwise.
                    assert any(r[1] is not None for r in rows)

                    # Verify manager_report.sql Query B3 executes cleanly against reported rows
                    cur.execute(
                        f"SELECT ul.COMPONENT, COALESCE(ul.TARGET_TABLE, '(unreported)'), "
                        "COUNT(DISTINCT ul.ITEM_ID), COALESCE(SUM(COALESCE(ul.INSERTED, 0)), 0) "
                        f"FROM {TAB_UPDATE_LOGS} ul "
                        "JOIN ("
                        "  SELECT ITEM_ID, COMPONENT, MAX(HISTORY_ID) AS mid "
                        f"  FROM {TAB_UPDATE_LOGS} "
                        "  WHERE ITEM_ID IS NOT NULL AND STATUS IN ('SUCCESS', 'PARTIAL') "
                        "  GROUP BY ITEM_ID, COMPONENT"
                        ") latest_ok ON latest_ok.ITEM_ID = ul.ITEM_ID "
                        "AND latest_ok.COMPONENT = ul.COMPONENT "
                        "AND latest_ok.mid = ul.HISTORY_ID "
                        "GROUP BY ul.COMPONENT, COALESCE(ul.TARGET_TABLE, '(unreported)')"
                    )
                    b3_rows = cur.fetchall()
                    assert len(b3_rows) == 9
                    assert all(int(r[2]) == 1 for r in b3_rows)
                finally:
                    cur.close()
        finally:
            cleanup_db(db)

    # Check actual SQLite business DB contains 1 deduplicated record with expected SalesRights
    bconn = sqlite3.connect(str(biz_db))
    try:
        meta = bconn.execute(
            "SELECT ISBN13, Weight, Publisher, Title FROM tab_metadata_nielsen ORDER BY ISBN13"
        ).fetchall()
        assert meta == [
            ("9781111111111", "420", "Nelson Test Press", "Nelson Integration Test Book"),
            ("9782222222222", None, "Nelson Digital Press", "Digital Companion Book"),
        ]
        sr = bconn.execute(
            "SELECT ISBN13, UK_ALLOWED, Col_01, FILENAME FROM tab_salerights_nielsen"
        ).fetchall()
        assert sr == [("9781111111111", "NO", "US GB", "760725_r1.add")]
        assert bconn.execute("SELECT COUNT(*) FROM tab_product_category_nielsen").fetchone() == (1,)
        assert bconn.execute(
            "SELECT COUNT(*) FROM tab_product_category_bisac_nielsen"
        ).fetchone() == (1,)
        assert bconn.execute(
            "SELECT COUNT(*) FROM tab_product_category_thema_nielsen"
        ).fetchone() == (1,)
    finally:
        bconn.close()


@pytest.mark.mysql_integration
def test_dummy_ftp_end_to_end_nielsen_pipeline_all_file_types(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Section 16.6 & 16.7: Dummy FTP -> Worker -> Nelson -> VERIFY -> COMPLETED/SKIPPED/HOLD."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    biz_db = tmp_path / "nielsen_e2e.sqlite"
    _init_sqlite_nelson_schema(biz_db)
    SqliteNielsenOnixAdapter.db_path = biz_db
    SqliteNielsenOnixAdapter.fail_plan = []
    SqliteNielsenOnixAdapter.calls = []

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    write_zip_entries(incoming / "760725_add.add.zip", {"760725_001.add": _FIXTURE_ADD_XML})
    write_zip_entries(incoming / "760725_upd.upd.zip", {"760725_002.upd": _FIXTURE_UPD_XML})
    write_zip_entries(
        incoming / "385122_tsv.add.zip",
        {"385122_003.add": "ORG_CODE\tORG_NAME\nA01\tBookswagon\n"},
    )
    write_zip_entries(incoming / "999000_dd.zip", {"999000_004.dd": _VALID_DD_XML})
    _age_ftp_tree(incoming)
    incoming_before = sorted(p.name for p in incoming.iterdir())

    with running_dummy_ftp(ftp_root) as port:
        make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
        monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
        monkeypatch.setenv("MAX_RETRIES", "1")
        monkeypatch.setenv("BACKOFF_BASE", "1")
        monkeypatch.setenv("BACKOFF_CAP", "1")
        monkeypatch.setenv(
            "CODE_UPDATER_ADAPTER",
            "onix_automation.adapters.disabled.DisabledCodeUpdaterAdapter",
        )
        monkeypatch.setenv(
            "ONIX_ENGINE_ADAPTER",
            f"{__name__}.SqliteNielsenOnixAdapter",
        )
        cfg = AppConfig.from_env()
        db = DatabaseManager(cfg.db)
        cleanup_db(db)
        try:
            run_id, run_ref = create_automation_run(db)
            Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

            with db.connection() as conn:
                cur = conn.cursor()
                try:
                    cur.execute(
                        "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, FILE_STATUS, "
                        f"ERROR_MSG FROM {TAB_FTP_FILES} ORDER BY FILE_PATH"
                    )
                    by_name = {row[0]: row for row in cur.fetchall()}

                    # TSV skipped at EXTRACT, never reaches Nelson
                    assert by_name["385122_tsv.add.zip"][1] == "SKIPPED"

                    # .add and .upd ONIX XML processed ONCE and COMPLETED
                    assert by_name["760725_add.add.zip"][1] == "COMPLETED"
                    assert by_name["760725_add.add.zip"][2] == "DOWNLOADED"
                    assert by_name["760725_upd.upd.zip"][1] == "COMPLETED"
                    assert by_name["760725_upd.upd.zip"][2] == "DOWNLOADED"

                    # DD never returns fake SUCCESS -> moved to HOLD (non-retryable FAILED)
                    assert by_name["999000_dd.zip"][1] == "HOLD"
                    assert "DD" in str(by_name["999000_dd.zip"][3])

                    # Verify .add and .upd ran once each and .tsv never called Nelson
                    called_names = [c[0] for c in SqliteNielsenOnixAdapter.calls]
                    assert "385122_003.add" not in called_names
                    assert called_names.count("760725_001.add") == 1
                    assert called_names.count("760725_002.upd") == 1

                    # Confirm tracking history recorded VERIFY for COMPLETED files
                    cur.execute(
                        f"SELECT COUNT(*) FROM {TAB_FILE_HISTORY} "
                        "WHERE KIND = 'STEP' AND NAME = 'VERIFY' AND STATUS = 'SUCCESS'"
                    )
                    assert int(cur.fetchone()[0]) == 2

                    cur.execute(
                        f"SELECT NAME, KIND, STATUS FROM {TAB_FILE_ITEMS} "
                        "WHERE NAME = '999000_004.dd'"
                    )
                    dd_item = cur.fetchone()
                    assert dd_item is not None and dd_item[2] == "FAILED"
                finally:
                    cur.close()
        finally:
            cleanup_db(db)

    # Read-only FTP guarantee: incoming directory contents unchanged
    assert sorted(p.name for p in incoming.iterdir()) == incoming_before

    # Business DB reflects final .upd state (updated title/weight + UK_ALLOWED='YES')
    bconn = sqlite3.connect(str(biz_db))
    try:
        meta = bconn.execute(
            "SELECT ISBN13, Weight, Title FROM tab_metadata_nielsen ORDER BY ISBN13"
        ).fetchall()
        assert meta == [
            ("9781111111111", "450", "Nelson Integration Test Book Updated"),
            ("9782222222222", None, "Digital Companion Book"),
        ]
        sr = bconn.execute(
            "SELECT ISBN13, UK_ALLOWED, Col_01, FILENAME FROM tab_salerights_nielsen"
        ).fetchall()
        assert sr == [("9781111111111", "YES", "US CA", "760725_002.upd")]
    finally:
        bconn.close()


@pytest.mark.mysql_integration
def test_tracking_db_failure_after_business_commit_recovers_idempotently(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Section 12 Scenario B & D: tracking failure after business commit re-runs idempotently."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    biz_db = tmp_path / "nielsen_track_fail.sqlite"
    _init_sqlite_nelson_schema(biz_db)
    SqliteNielsenOnixAdapter.db_path = biz_db
    SqliteNielsenOnixAdapter.fail_plan = []
    SqliteNielsenOnixAdapter.calls = []

    class _TrackingFailAfterBizCommitAdapter(SqliteNielsenOnixAdapter):
        _failed_once = False

        def process_item(self, ctx: ItemContext) -> ItemResult:
            res = super().process_item(ctx)
            if not _TrackingFailAfterBizCommitAdapter._failed_once:
                _TrackingFailAfterBizCommitAdapter._failed_once = True
                # Simulate worker crash/tracking-commit loss right after business DB commit
                raise RuntimeError("simulated tracking persistence loss after business commit")
            return res

    monkeypatch.setattr(
        sys.modules[__name__],
        "_TrackingFailAfterBizCommitAdapter",
        _TrackingFailAfterBizCommitAdapter,
        raising=False,
    )

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    write_zip_entries(incoming / "760725_idem.add.zip", {"760725_id.add": _FIXTURE_ADD_XML})
    _age_ftp_tree(incoming)

    with running_dummy_ftp(ftp_root) as port:
        make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
        monkeypatch.setenv("BACKOFF_BASE", "60")
        monkeypatch.setenv("BACKOFF_CAP", "300")
        monkeypatch.setenv("MAX_RETRIES", "2")
        monkeypatch.setenv(
            "ONIX_ENGINE_ADAPTER",
            f"{__name__}._TrackingFailAfterBizCommitAdapter",
        )
        cfg = AppConfig.from_env()
        db = DatabaseManager(cfg.db)
        cleanup_db(db)
        try:
            run_id, run_ref = create_automation_run(db)
            worker = Worker(cfg, db)
            worker.run_once(run_id=run_id, run_reference=run_ref)

            with db.connection() as conn:
                cur = conn.cursor()
                try:
                    cur.execute(f"SELECT STATUS, RETRIES FROM {TAB_FTP_FILES}")
                    st1, retries1 = cur.fetchone()
                    assert st1 == "FAILED"
                    assert int(retries1) == 1
                    cur.execute(f"UPDATE {TAB_FTP_FILES} SET RETRY_AT = UTC_TIMESTAMP()")
                    conn.commit()
                finally:
                    cur.close()

            run_id2, run_ref2 = create_automation_run(db)
            worker.run_once(run_id=run_id2, run_reference=run_ref2)
            with db.connection() as conn:
                cur = conn.cursor()
                try:
                    cur.execute(f"SELECT STATUS FROM {TAB_FTP_FILES}")
                    assert cur.fetchone()[0] == "COMPLETED"
                finally:
                    cur.close()
        finally:
            cleanup_db(db)

    # Invoked twice against business DB -> still exactly 2 deduplicated metadata rows (1 SR row)
    assert len(SqliteNielsenOnixAdapter.calls) == 2
    bconn = sqlite3.connect(str(biz_db))
    try:
        assert bconn.execute("SELECT COUNT(*) FROM tab_metadata_nielsen").fetchone() == (2,)
        assert bconn.execute("SELECT COUNT(*) FROM tab_product_category_nielsen").fetchone() == (1,)
        assert bconn.execute("SELECT COUNT(*) FROM tab_salerights_nielsen").fetchone() == (1,)
    finally:
        bconn.close()


@pytest.mark.mysql_integration
def test_worker_permanent_sql_errors_go_directly_to_hold_without_retries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Permanent MySQL errors (1146/1054/1366/1406) move directly to HOLD with RETRIES=0."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    biz_db = tmp_path / "nielsen_perm.sqlite"
    _init_sqlite_nelson_schema(biz_db)
    SqliteNielsenOnixAdapter.db_path = biz_db
    SqliteNielsenOnixAdapter.calls = []
    # 1054 (Unknown column) on first run -> must go straight to HOLD even when MAX_RETRIES=3
    SqliteNielsenOnixAdapter.fail_plan = [("tab_metadata_nielsen", 1054)]

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    write_zip_entries(incoming / "760725_perm.add.zip", {"760725_p1.add": _FIXTURE_ADD_XML})
    _age_ftp_tree(incoming)

    with running_dummy_ftp(ftp_root) as port:
        make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
        monkeypatch.setenv("BACKOFF_BASE", "1")
        monkeypatch.setenv("BACKOFF_CAP", "1")
        monkeypatch.setenv("MAX_RETRIES", "3")
        monkeypatch.setenv(
            "CODE_UPDATER_ADAPTER",
            "onix_automation.adapters.disabled.DisabledCodeUpdaterAdapter",
        )
        monkeypatch.setenv(
            "ONIX_ENGINE_ADAPTER",
            f"{__name__}.SqliteNielsenOnixAdapter",
        )
        cfg = AppConfig.from_env()
        db = DatabaseManager(cfg.db)
        cleanup_db(db)
        try:
            run_id, run_ref = create_automation_run(db)
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
            assert summary.files_completed == 0

            with db.connection() as conn:
                cur = conn.cursor()
                try:
                    cur.execute(f"SELECT STATUS, RETRIES, RETRY_AT, ERROR_MSG FROM {TAB_FTP_FILES}")
                    st, retries, retry_at, err_msg = cur.fetchone()
                    assert st == "HOLD"
                    assert int(retries) == 0
                    assert retry_at is None
                    assert "1054" in str(err_msg)

                    cur.execute(
                        f"SELECT NAME FROM {TAB_FILE_HISTORY} "
                        "WHERE KIND = 'EVENT' ORDER BY HISTORY_ID ASC"
                    )
                    events = [row[0] for row in cur.fetchall()]
                    assert "MOVED_TO_HOLD" in events
                    assert "RETRY_SCHEDULED" not in events
                finally:
                    cur.close()
        finally:
            cleanup_db(db)

    # Parser invoked strictly once — did not burn MAX_RETRIES=3 attempts
    assert len(SqliteNielsenOnixAdapter.calls) == 1


@pytest.mark.mysql_integration
def test_live_mysql_business_tables_if_configured(tmp_path: Path) -> None:
    """Section 16.5: real 8-table MySQL Business DB test when pre-provisioned in test DB."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    cfg = make_env_cfg(tmp_path, ftp_port=2121, monkeypatch=pytest.MonkeyPatch())
    biz_name = os.getenv("TEST_BUSINESS_DB_NAME", "").strip()
    if not biz_name:
        pytest.skip(
            "8 Nelson business tables not pre-provisioned in isolated TEST_BUSINESS_DB_NAME "
            "(auto-creation prohibited by Section 14)"
        )

    biz_db_cfg = replace(cfg.db, database=biz_name, pool_size=1, connect_timeout=5)
    conn = create_direct_connection(biz_db_cfg)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SHOW TABLES")
            tables = {str(r[0]).lower() for r in cur.fetchall()}
        finally:
            cur.close()
    finally:
        conn.close()

    missing = [t for t in _NELSON_TABLES if t not in tables]
    if missing:
        pytest.skip(f"Business DB {biz_name!r} missing Nelson tables: {missing}")

    add_file = tmp_path / "760725_live.add"
    add_file.write_text(_FIXTURE_ADD_XML, encoding="utf-8")
    res = nielsen_onix.process_nielsen_onix_file(
        str(add_file),
        item_type="XML",
        idempotency_key="l" * 64,
        fencing_token=1,
        db_conn_factory=lambda: create_direct_connection(biz_db_cfg),
    )
    assert res.status == "SUCCESS"

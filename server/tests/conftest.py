"""测试环境：临时 warehouse（DuckDB 生成的小样本）+ 临时数据目录。必须在 import dataserver 之前设置环境变量。"""
import os
import tempfile
from pathlib import Path

import duckdb
import pytest

ROOT = Path(tempfile.mkdtemp(prefix="dataserver-test-"))
WH = ROOT / "warehouse"
os.environ.update(
    DS_WAREHOUSE=str(WH),
    DS_DATA_DIR=str(ROOT / "data"),
    DS_PIPELINE_DATASETS=str(Path(__file__).with_name("fake_datasets.py")),
    DS_CATALOG_DIR=str(Path(__file__).resolve().parents[2] / "catalog"),
    DS_EXPORT_TTL_MIN="15",
)

CODES = ["000001.SZ", "600000.SH", "300750.SZ"]


def _make_warehouse():
    con = duckdb.connect()
    (WH / "cn_stock/daily").mkdir(parents=True, exist_ok=True)
    (WH / "cn_stock/min1/2024").mkdir(parents=True, exist_ok=True)
    codes = "[" + ", ".join(f"'{c}'" for c in CODES) + "]"
    con.execute(f"""
        COPY (SELECT unnest({codes}) AS ts_code, 'name' AS name, DATE '2000-01-01' AS list_date)
        TO '{WH}/cn_stock/stock_basic.parquet' (FORMAT parquet)""")
    for year in (2023, 2024):
        con.execute(f"""
            COPY (
              SELECT c AS ts_code, d::DATE AS trade_date, 10.0 AS open, 11.0 AS high, 9.0 AS low,
                     10.5 AS close, 100.0 AS vol, 1000.0 AS amount
              FROM unnest({codes}) t(c),
                   generate_series(DATE '{year}-01-01', DATE '{year}-12-31', INTERVAL 1 DAY) g(d)
              WHERE dayofweek(d) BETWEEN 1 AND 5
              ORDER BY ts_code, trade_date
            ) TO '{WH}/cn_stock/daily/{year}.parquet' (FORMAT parquet)""")
    for month in ("01", "02"):
        con.execute(f"""
            COPY (
              SELECT c AS ts_code, d::DATE AS trade_date, d + INTERVAL (m) MINUTE AS trade_time,
                     1.0 AS close, 2.0 AS vol
              FROM unnest({codes}) t(c),
                   generate_series(DATE '2024-{month}-01', DATE '2024-{month}-10', INTERVAL 1 DAY) g(d),
                   range(0, 5) r(m)
              ORDER BY ts_code, trade_time
            ) TO '{WH}/cn_stock/min1/2024/2024-{month}.parquet' (FORMAT parquet)""")
    con.close()


_make_warehouse()


@pytest.fixture(scope="session")
def app_env():
    from dataserver import db
    from dataserver.catalog import CATALOG
    db.init()
    CATALOG.refresh()
    return ROOT

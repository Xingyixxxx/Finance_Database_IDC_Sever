"""把 /Volumes/XY/A股数据 里已核对过的历史分钟线迁移到 warehouse（只做一次）。

- A 股 1/5/15/30/60 分钟：2010-01 ~ 2026-09-18，抽查与接口一致，全部迁移。
- 指数 1/5/15/30/60 分钟：2026-07 下旬起与接口不一致，只迁移 2026-06-01 之前，之后由接口重拉。
迁移结果直接写成目标分区文件；之后接口拉的数据合并时优先级更高。
"""
import logging
import shutil
import sys
from pathlib import Path

import duckdb

from . import config, store

log = logging.getLogger("tsdb")
LEGACY = Path("/Volumes/XY/A股数据")
INDEX_CUTOFF = "2026-06-01"
FREQS = [("1", "1m_price", "index_1min"), ("5", "5m_price", "index_5min"), ("15", "15m_price", "index_15min"),
         ("30", "30m_price", "index_30min"), ("60", "60m_price", "index_60min")]


def _con():
    con = duckdb.connect()
    con.execute(f"SET temp_directory='{config.TMP}'")
    con.execute("SET memory_limit='24GB'")
    con.execute("SET threads=10")
    return con


def _lst(files):
    return "[" + ", ".join("'" + str(f) + "'" for f in files) + "]"


def migrate_stock(freq: str, folder: str):
    name = f"cn_stock/min{freq}"
    src = LEGACY / "A股分钟" / folder
    months = {}
    for ydir in sorted(p for p in src.iterdir() if p.is_dir() and not p.name.startswith(".")):
        for f in sorted(ydir.glob("[0-9]*.parquet")):
            months.setdefault(f"{f.name[:4]}/{f.name[:4]}-{f.name[4:6]}", []).append(f)
    con = _con()
    total = 0
    for part, files in sorted(months.items()):
        target = config.WH / name / f"{part}.parquet"
        if target.exists():
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + ".tmp")
        con.execute(f"""
        COPY (
          SELECT code AS ts_code, strptime("date", '%Y%m%d')::DATE AS trade_date, trade_time::TIMESTAMP AS trade_time,
                 round(close::DOUBLE, 3) AS close, round(open::DOUBLE, 3) AS open, round(high::DOUBLE, 3) AS high,
                 round(low::DOUBLE, 3) AS low, round(vol::DOUBLE, 0) AS vol, round(amount::DOUBLE, 2) AS amount
          FROM read_parquet({_lst(files)}, union_by_name=true)
          QUALIFY row_number() OVER (PARTITION BY code, trade_time) = 1
          ORDER BY ts_code, trade_time
        ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)""")
        n_src = con.execute(f"SELECT count(*) FROM read_parquet({_lst(files)})").fetchone()[0]
        n_out = con.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
        tmp.replace(target)
        total += n_out
        log.info("迁移 %s/%s：%d 个交易日，源 %d 行 → %d 行%s", name, part, len(files), n_src, n_out,
                 "" if n_src == n_out else f"（去重 {n_src - n_out}）")
    store.sweep_appledouble(config.WH / name)
    log.info("== %s 迁移完成，共 %d 行", name, total)


def migrate_index(freq: str, folder: str):
    name = f"cn_index/min{freq}"
    files = sorted((LEGACY / "指数数据" / "指数数据更新至2026.9.11" / folder).glob("[0-9]*.parquet"))
    tmpdir = config.TMP / f"legacy_{name.replace('/', '_')}"
    shutil.rmtree(tmpdir, ignore_errors=True)
    con = _con()
    con.execute(f"""
    COPY (
      SELECT ts_code, trade_date::DATE AS trade_date, trade_time::TIMESTAMP AS trade_time,
             open, high, low, close, vol, amount, strftime(trade_date, '%Y-%m') AS ym
      FROM read_parquet({_lst(files)}, union_by_name=true)
      WHERE trade_date < DATE '{INDEX_CUTOFF}'
    ) TO '{tmpdir}' (FORMAT parquet, PARTITION_BY (ym), COMPRESSION zstd)""")
    total = 0
    for d in sorted(x for x in tmpdir.iterdir() if x.is_dir() and not x.name.startswith('.')):
        ym = d.name.split("=", 1)[1]
        target = config.WH / name / ym[:4] / f"{ym}.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + ".tmp")
        con.execute(f"""
        COPY (
          SELECT * FROM read_parquet({_lst(sorted(x for x in d.glob("*.parquet") if not x.name.startswith("._")))})
          QUALIFY row_number() OVER (PARTITION BY ts_code, trade_time) = 1
          ORDER BY ts_code, trade_time
        ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)""")
        total += con.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
        tmp.replace(target)
    shutil.rmtree(tmpdir, ignore_errors=True)
    store.sweep_appledouble(config.WH / name)
    log.info("== %s 迁移完成（%d 个指数，截至 %s 之前），共 %d 行", name, len(files), INDEX_CUTOFF, total)


def main(which: str):
    for freq, sfolder, ifolder in FREQS:
        if which in ("stock", "all"):
            migrate_stock(freq, sfolder)
        if which in ("index", "all"):
            migrate_index(freq, ifolder)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.FileHandler(config.LOGS / "legacy_migration.log", encoding="utf-8"),
                                  logging.StreamHandler(sys.stdout)])
    main(sys.argv[1] if len(sys.argv) > 1 else "all")

"""三类拉取器 + 并发执行 + 断点续传。"""
import bisect
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from . import config, store
from .client import Client, PermanentError, QuotaError
from .datasets import Spec, TRIAL_FLOOR

log = logging.getLogger("tsdb")
LISTS = Path(__file__).parent / "lists"


def d8(x: date) -> str:
    return x.strftime("%Y%m%d")


def p8(s: str) -> date:
    return datetime.strptime(s, "%Y%m%d").date()


def yesterday() -> date:
    return date.today() - timedelta(days=1)


def _read(name):
    return pq.read_table(config.WH / f"{name}.parquet").to_pandas()


# ------------------------------------------------------------------ 代码来源
def _with_dates(df, code="ts_code", ld="list_date", dd="delist_date"):
    out = []
    for r in df.itertuples(index=False):
        out.append((getattr(r, code), getattr(r, ld, None), getattr(r, dd, None)))
    return out


def codes_cn_stock(c):
    return _with_dates(_read("cn_stock/stock_basic"))


def codes_index_min(c):
    return [(x.strip(), None, None) for x in (LISTS / "index_min_codes.txt").read_text().split() if x.strip()]


def codes_futures(c):
    df = _read("futures/fut_basic")
    if "fut_type" in df:
        df = df[df.fut_type.astype(str) == "1"]
    return _with_dates(df, dd="delist_date")


def codes_etf(c):
    df = _read("cn_etf/etf_basic")
    return _with_dates(df)


def codes_hk(c):
    return _with_dates(_read("hk/hk_basic"))


def codes_fx(c):
    return [(x, None, None) for x in _read("fx/fx_obasic").ts_code]


def codes_nh(c):
    df = _read("cn_index/index_basic")
    return [(x, None, None) for x in df[df.market == "NH"].ts_code]


def codes_index_global(c: Client):
    seen = set()
    for d in ("20261208", "20200103", "20100104", "20000104"):
        seen |= set(c.call("index_global", trade_date=d).get("ts_code", []))
    return [(x, None, None) for x in sorted(seen)]


CODE_SOURCES = {"cn_stock": codes_cn_stock, "index_min": codes_index_min, "futures": codes_futures,
                "etf": codes_etf, "hk": codes_hk, "fx": codes_fx, "nh_index": codes_nh,
                "index_global": codes_index_global}


# ------------------------------------------------------------------ 执行器
def execute(spec: Spec, state: store.State, tasks: list, flush_rows=1_500_000):
    """tasks: [(key, recent:bool, fn)]；fn() -> DataFrame。结果分批暂存，暂存后才记为完成。"""
    done = state.finished(spec.name)
    todo = [t for t in tasks if t[0] not in done]
    log.info("%s：共 %d 个任务，已完成 %d，待拉 %d", spec.name, len(tasks), len(tasks) - len(todo), len(todo))
    if not todo:
        return 0
    buf, marks, nbuf, total, t0, last_log, last_flush = [], [], 0, 0, time.time(), time.time(), time.time()
    finished = 0

    def flush():
        nonlocal buf, marks, nbuf
        if buf:
            t = store.to_table(pd.concat(buf, ignore_index=True))
            store.stage(spec.name, t, spec.partition, spec.date_col)
        state.mark(spec.name, marks)
        buf, marks, nbuf = [], [], 0

    with ThreadPoolExecutor(config.THREADS) as ex:
        futs = {ex.submit(fn): (key, recent) for key, recent, fn in todo}
        try:
            for f in as_completed(futs):
                key, recent = futs[f]
                finished += 1
                try:
                    df = f.result()
                except PermanentError as e:
                    marks.append((key, 0, "fail", str(e)[:300]))
                    log.warning("%s %s 永久失败：%s", spec.name, key, str(e)[:120])
                    continue
                except QuotaError:
                    raise
                except Exception as e:
                    marks.append((key, 0, "error", str(e)[:300]))
                    log.error("%s %s 出错：%s", spec.name, key, str(e)[:200])
                    continue
                n = len(df)
                if n:
                    buf.append(df)
                    nbuf += n
                    total += n
                marks.append((key, n, "recent" if recent else "done", ""))
                if nbuf >= flush_rows or time.time() - last_flush > 300:
                    flush()
                    last_flush = time.time()
                if time.time() - last_log > 60:
                    el = time.time() - t0
                    log.info("%s 进度 %d/%d，%d 行，%.0f 任务/分钟，预计还需 %.0f 分钟", spec.name, finished,
                             len(todo), total, finished / el * 60, (len(todo) - finished) / max(finished, 1) * el / 60)
                    last_log = time.time()
        except (QuotaError, KeyboardInterrupt):
            ex.shutdown(cancel_futures=True)
            flush()
            raise
    flush()
    log.info("%s 拉取完成：%d 行，用时 %.1f 分钟", spec.name, total, (time.time() - t0) / 60)
    return total


def _post(spec: Spec, df: pd.DataFrame) -> pd.DataFrame:
    if spec.kind == "by_code" and len(df):
        tt = pd.to_datetime(df["trade_time"])
        df = df.copy()
        df.insert(1, "trade_date", store.bar_trade_date(tt, spec.cal))
        df["trade_date"] = df["trade_date"].dt.strftime("%Y%m%d")
    return df


def run_spec(spec: Spec, client: Client, state: store.State, start: str | None = None, end: str | None = None):
    end_d = p8(end) if end else yesterday()
    recent_cut = date.today() - timedelta(days=4)
    kw = {"fields": spec.fields} if spec.fields else {}

    if spec.kind == "snapshot":
        frames = []
        for ps in spec.param_sets or [{}]:
            frames.append(client.call_paged(spec.api, **ps, **spec.params, **kw))
        df = pd.concat([f for f in frames if len(f)], ignore_index=True)
        store.write_snapshot(spec.name, store.to_table(df), list(spec.sort))
        return len(df)

    start_d = max(p8(start or spec.start), p8(spec.start))

    if spec.kind == "by_date":
        tasks = []
        for d in store.dates_between(spec.cal, start_d, end_d):
            def fn(d=d):
                if not spec.param_sets:
                    return client.call_paged(spec.api, **{spec.date_param: d8(d)}, **spec.params, **kw)
                parts = [client.call_paged(spec.api, **{spec.date_param: d8(d)}, **ps, **spec.params, **kw)
                         for ps in spec.param_sets]
                df = pd.concat([x for x in parts if len(x)], ignore_index=True) if any(len(x) for x in parts) \
                    else pd.DataFrame()
                if spec.pivot and len(df):
                    idx, col, val = spec.pivot
                    # 个别因子值超出 int64（上游返回大整数），统一转 float64
                    df[val] = pd.to_numeric(df[val], errors="coerce").astype("float64")
                    df = (df.pivot_table(index=list(idx), columns=col, values=val, aggfunc="last")
                          .reset_index().rename_axis(None, axis=1))
                return df
            tasks.append((d8(d), d >= recent_cut, fn))
        n = execute(spec, state, tasks)

    elif spec.kind == "by_code_hist":
        tasks = []
        for code, _, _ in CODE_SOURCES[spec.codes](client):
            def fn(code=code):
                return client.call_paged(spec.api, ts_code=code, start_date=d8(start_d), end_date=d8(end_d),
                                         **spec.params, **kw)
            tasks.append((f"{code}|{d8(start_d)}|{d8(end_d)}", end_d >= recent_cut, fn))
        n = execute(spec, state, tasks)

    elif spec.kind == "by_code":
        cal = store.trade_dates(spec.cal)
        per = max(1, int(spec.cap * 0.85) // spec.bars)
        night = spec.cal not in ("SSE", "SZSE", "HK")

        def fetch(code, days):
            s, e = days[0], days[-1]
            if night:
                i = bisect.bisect_left(cal, s)
                s_str = f"{cal[i - 1] if i > 0 else s - timedelta(days=1)} 18:00:00"
                floor = datetime.strptime(TRIAL_FLOOR, "%Y%m%d").strftime("%Y-%m-%d 00:00:00")
                s_str = max(s_str, floor)  # 试用期下限：首个窗口的前夜盘不可取
            else:
                s_str = f"{s} 00:00:00"
            df = client.call(spec.api, ts_code=code, freq=spec.freq, start_date=s_str, end_date=f"{e} 23:59:59")
            if len(df) >= spec.cap:
                if len(days) == 1:
                    log.warning("%s %s %s 单日即触顶 %d 行", spec.name, code, s, len(df))
                    return df
                h = len(days) // 2
                return pd.concat([fetch(code, days[:h]), fetch(code, days[h:])], ignore_index=True)
            return df

        tasks = []
        for code, ld, dd in CODE_SOURCES[spec.codes](client):
            lo = max(start_d, ld) if isinstance(ld, date) else start_d
            hi = min(end_d, dd) if isinstance(dd, date) else end_d
            days = [d for d in cal if lo <= d <= hi]
            for i in range(0, len(days), per):
                w = days[i:i + per]
                def fn(code=code, w=w):
                    return _post(spec, fetch(code, w))
                tasks.append((f"{code}|{d8(w[0])}|{d8(w[-1])}", w[-1] >= recent_cut, fn))
        n = execute(spec, state, tasks)
    else:
        raise ValueError(spec.kind)

    store.compact(spec.name, list(spec.unit), list(spec.sort), spec.mode)
    return n

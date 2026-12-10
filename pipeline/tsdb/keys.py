"""多密钥：读取密钥清单、探测每个密钥能用哪些接口。

密钥清单（JSON，文件权限 600）由环境变量 TSDB_KEYS_FILE 指定，格式：
  [{"name": "公司试用", "token": "...", "rate": 480, "caps": {"stk_mins": "ok", "factor_value": "denied", ...}}, ...]
没有设置时退回单个 token 文件（config.TOKEN_FILE）。

caps 由 probe() 生成：每个接口 "ok" / "slow"（每分钟只能调几次）/ "denied"（无权限、积分不足）/
"error"（探测时出错，运行时仍会尝试）。"_rate"：探测中遇到的限频上限 {接口: 次/分钟}。
另有 "_floor"：{接口: "20201101"}，表示该密钥这个接口只能取到此日之后（试用账号）。
"""
import json
import re
import os
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import tushare as ts

from . import config
from .datasets import SPECS, TRIAL_FLOOR

DENIED_MARKERS = ("没有接口访问权限", "无权限", "权限不足", "积分不足", "请指定正确的接口名")
DENIED_RE = re.compile(r"没有接口\(?[\w.]*\)?访问权限|无权限|权限不足|积分不足|请指定正确的接口名")
TRIAL_MARKER = "试用期"


def load_keys() -> list[dict]:
    f = os.environ.get("TSDB_KEYS_FILE")
    if f and Path(f).exists():
        keys = [k for k in json.loads(Path(f).read_text()) if k.get("enabled", True) and k.get("token")]
        if keys:
            return keys
    return [{"name": "default", "token": config.token()}]


def mask(token: str) -> str:
    return "…" + token[-4:] if token else ""


# ---------------------------------------------------------------- 探测
def _last_trade_day(cal: str) -> date:
    from . import store
    days = store.trade_dates(cal)
    y = date.today() - timedelta(days=1)
    return max(d for d in days if d <= y)


def _sample_code(name: str) -> str | None:
    d = config.WH / name
    files = sorted(p for p in d.rglob("*.parquet") if not p.name.startswith("._")) if d.is_dir() else []
    for f in reversed(files):
        t = pq.read_table(f, columns=["ts_code"])
        if t.num_rows:
            return t.column(0)[t.num_rows // 2].as_py()
    return None


def probe_calls() -> list[tuple[str, dict, dict | None]]:
    """每个接口一条最小探测调用：(api, 近期参数, 早期参数或 None)。早期参数用于判断是否试用账号。"""
    out, seen = [], set()
    early = date(2019, 6, 3)
    for s in SPECS:
        if s.api in seen:
            continue
        seen.add(s.api)
        extra = dict(s.params)
        if s.param_sets:
            extra.update(s.param_sets[0])
        if s.kind == "snapshot":
            out.append((s.api, extra, None))
            continue
        d = _last_trade_day(s.cal)
        if s.kind == "by_date":
            recent = {s.date_param: d.strftime("%Y%m%d"), **extra}
            old = {s.date_param: early.strftime("%Y%m%d"), **extra} if s.start == TRIAL_FLOOR else None
        elif s.kind == "by_code_hist":
            code = _sample_code(s.name)
            if not code:
                continue
            recent = {"ts_code": code, "start_date": (d - timedelta(days=10)).strftime("%Y%m%d"),
                      "end_date": d.strftime("%Y%m%d"), **extra}
            old = None
        else:  # by_code 分钟线
            code = _sample_code(s.name)
            if not code:
                continue
            recent = {"ts_code": code, "freq": s.freq, "start_date": f"{d} 09:00:00", "end_date": f"{d} 15:00:00"}
            old = {**recent, "start_date": f"{early} 09:00:00", "end_date": f"{early} 15:00:00"}
        out.append((s.api, recent, old))
    return out


def _classify(msg: str) -> str:
    if TRIAL_MARKER in msg:
        return "trial"
    if DENIED_RE.search(msg):
        return "denied"
    return "error"


RATE_RE = re.compile(r"(\d+)\s*次/(分钟|小时|天)")


def per_minute(msg: str) -> float | None:
    """从「频率超限(300次/分钟)」「(1次/小时)」之类的报错里读出每分钟上限。"""
    m = RATE_RE.search(msg)
    if not m:
        return None
    return int(m.group(1)) / {"分钟": 1, "小时": 60, "天": 1440}[m.group(2)]
SLOW_BELOW = 50   # 每分钟低于这个次数的接口视为「慢」：只在没有其他密钥可用时才用


def probe(token: str, pause: float = 0.15) -> dict:
    """逐个接口试调用。返回 {"caps": {api: ok/slow/denied/error}, "_floor": {api: 日期},
    "_rate": {api: 每分钟上限}, "detail": {...}, "ms": 平均耗时}。"""
    config.setup_direct()
    pro = ts.pro_api(token)
    caps, floor, rate, detail, ms = {}, {}, {}, {}, []

    def note_rate(api, msg) -> bool:
        r = per_minute(msg)
        if r is None or not ("超限" in msg or "最多访问" in msg):
            return False
        rate[api] = round(r, 3)
        if r < SLOW_BELOW:
            caps[api] = "slow"
        return True

    for api, recent, old in probe_calls():
        t = time.time()
        try:
            df = pro.query(api, limit=5, **recent)
            caps[api] = "ok"
            detail[api] = f"{0 if df is None else len(df)} 行"
            ms.append((time.time() - t) * 1000)
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            caps[api] = "denied" if _classify(msg) in ("denied", "trial") else "error"
            note_rate(api, msg)
            detail[api] = msg[:120]
        time.sleep(pause)
        if old and caps[api] == "ok":
            try:
                pro.query(api, limit=5, **old)
            except Exception as e:  # noqa: BLE001
                msg = str(e)
                if _classify(msg) == "trial":
                    floor[api] = TRIAL_FLOOR
                elif note_rate(api, msg) and caps[api] == "slow":
                    detail[api] = f"每分钟只能调 {rate[api]} 次"
            time.sleep(pause)
    return {"caps": caps, "_floor": floor, "_rate": rate, "detail": detail,
            "ms": round(sum(ms) / len(ms)) if ms else None,
            "checked_at": datetime.now().isoformat(timespec="seconds")}


def summarize(result: dict) -> dict:
    """给页面用的概要：可用接口数、分钟线/因子/港美股的能力。"""
    caps = result.get("caps", {})
    floor = result.get("_floor", {})
    ok = [a for a, v in caps.items() if v == "ok"]
    slow = [a for a, v in caps.items() if v == "slow"]

    def one(apis):
        got = [a for a in apis if caps.get(a) == "ok"]
        if not got:
            slow_ = [a for a in apis if caps.get(a) == "slow"]
            if slow_:
                r = min(result.get("_rate", {}).get(a) or 1 for a in slow_)
                per = f"每小时约 {r * 60:.0f} 次" if r < 1 else f"每分钟约 {r:.0f} 次"
                return f"很慢（{per}，不适合批量）"
            return "无权限"
        fl = {floor.get(a) for a in got}
        return "可用" + ("（2020-11 起）" if TRIAL_FLOOR in fl else "（全历史）") if len(got) == len(apis) \
            else f"部分可用 {len(got)}/{len(apis)}"

    return {
        "ok": len(ok), "slow": len(slow), "total": len(caps),
        "minute": one(["stk_mins", "idx_mins", "etf_mins", "ft_mins", "hk_mins"]),
        "factor": one(["stk_factor_pro", "factor_value"]),
        "daily": one(["daily", "adj_factor", "daily_basic"]),
        "global": one(["hk_daily", "us_daily"]),
        "ms": result.get("ms"),
    }

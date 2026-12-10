"""数据集清单。新增数据集只需在这里加一条 Spec（agent 维护时也只改这里）。

kind:
  snapshot  —— 整表快照，每次覆盖（基础信息、日历）
  by_date   —— 按交易日逐日拉全市场（日线、指标、两融…）
  by_code   —— 按代码分时间窗拉（分钟线），自动按行数上限拆窗
  by_code_hist —— 按代码拉全历史（国际指数等代码少的数据）
"""
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

TRIAL_FLOOR = "20201101"  # 试用账号：分钟线/港美股日线只能取到此日之后


@dataclass
class Spec:
    name: str                      # 存储路径，如 cn_stock/daily
    api: str
    kind: str
    group: str
    partition: str = "year"
    date_col: str = "trade_date"
    unit: tuple = ("trade_date",)  # replace_unit：按交易日整组替换
    mode: str = "replace_unit"
    sort: tuple = ("ts_code", "trade_date")
    params: dict = field(default_factory=dict)
    param_sets: list | None = None
    fields: str | None = None
    start: str = "19901219"
    cal: str = "SSE"
    date_param: str = "trade_date"
    # by_code
    freq: str | None = None
    bars: int = 241                # 每个交易日大约多少根 K 线（用于估算窗口）
    cap: int = 8000                # 单次返回行数上限
    codes: str | None = None       # 代码来源，见 runner.CODE_SOURCES
    # by_date：每个交易日按 param_sets 逐组请求后合并；pivot=(行键…, 列名字段, 值字段) 时把长表转成宽表
    pivot: tuple | None = None
    note: str = ""


SPECS: list[Spec] = []


def add(*a, **k):
    SPECS.append(Spec(*a, **k))


# ------------------------------------------------------------------ 基础/日历
add("meta/trade_cal", "trade_cal", "snapshot", "meta", partition="none",
    param_sets=[{"exchange": x, "start_date": "19900101", "end_date": "20271231"}
                for x in ("SSE", "SZSE", "BSE", "CFFEX", "SHFE", "CZCE", "DCE", "INE", "GFEX")],
    sort=("exchange", "cal_date"))
add("meta/hk_tradecal", "hk_tradecal", "snapshot", "meta", partition="none",
    param_sets=[{"start_date": "19900101", "end_date": "20271231"}], sort=("cal_date",))
add("meta/us_tradecal", "us_tradecal", "snapshot", "meta", partition="none",
    param_sets=[{"start_date": "19900101", "end_date": "20271231"}], sort=("cal_date",))

# ------------------------------------------------------------------ A 股
STOCK_FIELDS = ("ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,exchange,curr_type,"
                "list_status,list_date,delist_date,is_hs,act_name,act_ent_type")
add("cn_stock/stock_basic", "stock_basic", "snapshot", "cn_meta", partition="none", fields=STOCK_FIELDS,
    param_sets=[{"list_status": s} for s in ("L", "D", "P")], sort=("ts_code",))
add("cn_stock/namechange", "namechange", "snapshot", "cn_meta", partition="none",
    param_sets=[{}], sort=("ts_code", "start_date"))
add("cn_stock/stock_st", "stock_st", "by_date", "cn_daily", start="20160101", sort=("ts_code", "trade_date"))
for n in ("daily", "adj_factor", "daily_basic", "suspend_d"):
    add(f"cn_stock/{n}", n, "by_date", "cn_daily")
add("cn_stock/stk_limit", "stk_limit", "by_date", "cn_daily", start="20070101")
add("cn_stock/margin_detail", "margin_detail", "by_date", "cn_daily", start="20100331")
add("cn_stock/margin", "margin", "by_date", "cn_daily", start="20100331", sort=("exchange_id", "trade_date"))

for f, bars in (("1min", 241), ("5min", 49), ("15min", 17), ("30min", 9), ("60min", 5)):
    add(f"cn_stock/min{f[:-3]}", "stk_mins", "by_code", "cn_min", partition="month", freq=f, bars=bars,
        unit=("ts_code", "trade_time"), mode="key", sort=("ts_code", "trade_time"),
        start=TRIAL_FLOOR, codes="cn_stock")

# 因子类（先评估体量再决定是否全量）
add("cn_stock/stk_factor", "stk_factor", "by_date", "cn_factor", start="20050101", note="技术因子约 0.9MB/日")
add("cn_stock/moneyflow", "moneyflow", "by_date", "cn_factor", start="20100101")
add("cn_stock/cyq_perf", "cyq_perf", "by_date", "cn_factor", start="20180101")
add("cn_stock/stk_nineturn", "stk_nineturn", "by_date", "cn_factor", start="20200101")
add("cn_stock/stk_factor_pro", "stk_factor_pro", "by_date", "cn_factor_big", start="20050101",
    note="261 列，约 9.7MB/日")
# factor_value 是长表（股票×日期×因子），每次请求最多 6000 行；按“交易日×因子”逐个请求，再转成宽表存储
FACTOR_NAMES = [x for x in (Path(__file__).parent / "lists" / "factor_value_names.txt").read_text().split() if x]
add("cn_stock/factor_value", "factor_value", "by_date", "cn_factor_big", start=TRIAL_FLOOR,
    param_sets=[{"factor_name": f} for f in FACTOR_NAMES],
    pivot=(("ts_code", "trade_date"), "factor_name", "factor_value"),
    note="301 个因子（宽表，每个因子一列）；每个交易日 301 次请求")

# ------------------------------------------------------------------ 指数
add("cn_index/index_basic", "index_basic", "snapshot", "index_meta", partition="none",
    param_sets=[{}], sort=("ts_code",))
add("cn_index/index_classify", "index_classify", "snapshot", "index_meta", partition="none",
    param_sets=[{"src": "SW2014"}, {"src": "SW2021"}], sort=("index_code",))
add("cn_index/index_daily", "index_daily", "by_date", "index_daily")
add("cn_index/index_dailybasic", "index_dailybasic", "by_date", "index_daily", start="20040101")
add("cn_index/sw_daily", "sw_daily", "by_date", "index_daily", start="19991201")
add("cn_index/ci_daily", "ci_daily", "by_date", "index_daily", start="20041201")
add("cn_index/index_global", "index_global", "by_code_hist", "index_daily", codes="index_global",
    unit=("ts_code", "trade_date"), mode="key", start="19900101")
for f, bars in (("1min", 241), ("5min", 49), ("15min", 17), ("30min", 9), ("60min", 5)):
    add(f"cn_index/min{f[:-3]}", "idx_mins", "by_code", "index_min", partition="month", freq=f, bars=bars,
        unit=("ts_code", "trade_time"), mode="key", sort=("ts_code", "trade_time"),
        start=TRIAL_FLOOR, codes="index_min")

# ------------------------------------------------------------------ 期货
add("futures/fut_basic", "fut_basic", "snapshot", "fut_meta", partition="none",
    param_sets=[{"exchange": x} for x in ("CFFEX", "DCE", "CZCE", "SHFE", "INE", "GFEX")], sort=("ts_code",))
for n, st in (("fut_daily", "19950101"), ("fut_mapping", "19950101"), ("fut_holding", "20020101"),
              ("fut_wsr", "20060101"), ("fut_settle", "20100101"), ("ft_limit", "20100101")):
    add(f"futures/{n}", n, "by_date", "fut_daily", start=st, cal="SHFE",
        sort=("ts_code", "trade_date") if n not in ("fut_holding", "fut_wsr") else ("trade_date",))
add("futures/fut_index_daily", "index_daily", "by_code_hist", "fut_daily", codes="nh_index",
    unit=("ts_code", "trade_date"), mode="key", start="19900101", note="南华期货指数（走 index_daily 接口）")
for f, bars in (("1min", 560), ("5min", 115), ("15min", 40), ("30min", 20), ("60min", 11)):
    add(f"futures/min{f[:-3]}", "ft_mins", "by_code", "fut_min", partition="month", freq=f, bars=bars,
        unit=("ts_code", "trade_time"), mode="key", sort=("ts_code", "trade_time"),
        start=TRIAL_FLOOR, cal="SHFE", codes="futures")

# ------------------------------------------------------------------ 期权 / 外汇 / 现货 / 可转债
add("options/opt_basic", "opt_basic", "snapshot", "opt", partition="none",
    param_sets=[{"exchange": x} for x in ("SSE", "SZSE", "CFFEX", "DCE", "CZCE", "SHFE", "INE", "GFEX")],
    sort=("ts_code",))
add("options/opt_daily", "opt_daily", "by_date", "opt", start="20150201", cal="SHFE")
add("fx/fx_obasic", "fx_obasic", "snapshot", "fx", partition="none", param_sets=[{}], sort=("ts_code",))
add("fx/fx_daily", "fx_daily", "by_code_hist", "fx", codes="fx", unit=("ts_code", "trade_date"), mode="key",
    start="19900101")
add("spot/sge_daily", "sge_daily", "by_date", "fx", start="20040101")
add("bond/cb_basic", "cb_basic", "snapshot", "bond", partition="none", param_sets=[{}], sort=("ts_code",))
add("bond/cb_daily", "cb_daily", "by_date", "bond", start="20030101")

# ------------------------------------------------------------------ ETF
add("cn_etf/fund_basic", "fund_basic", "snapshot", "etf", partition="none",
    param_sets=[{"market": "E", "status": s} for s in ("L", "D", "I")], sort=("ts_code",))
add("cn_etf/etf_basic", "etf_basic", "snapshot", "etf", partition="none", param_sets=[{}], sort=("ts_code",))
add("cn_etf/fund_daily", "fund_daily", "by_date", "etf", start="20040101")
add("cn_etf/fund_adj", "fund_adj", "by_date", "etf", start="20040101")
for f, bars in (("1min", 241), ("5min", 49), ("15min", 17), ("30min", 9), ("60min", 5)):
    add(f"cn_etf/min{f[:-3]}", "etf_mins", "by_code", "etf_min", partition="month", freq=f, bars=bars,
        unit=("ts_code", "trade_time"), mode="key", sort=("ts_code", "trade_time"),
        start=TRIAL_FLOOR, codes="etf")

# ------------------------------------------------------------------ 港股 / 美股
add("hk/hk_basic", "hk_basic", "snapshot", "hk", partition="none", param_sets=[{}], sort=("ts_code",))
add("hk/hk_daily", "hk_daily", "by_date", "hk", start=TRIAL_FLOOR, cal="HK")
add("hk/hk_adjfactor", "hk_adjfactor", "by_date", "hk", start=TRIAL_FLOOR, cal="HK")
add("hk/min1", "hk_mins", "by_code", "hk_min", partition="month", freq="1min", bars=332,
    unit=("ts_code", "trade_time"), mode="key", sort=("ts_code", "trade_time"), start=TRIAL_FLOOR,
    cal="HK", codes="hk")
add("us/us_basic", "us_basic", "snapshot", "us", partition="none", param_sets=[{}], sort=("ts_code",))
add("us/us_daily", "us_daily", "by_date", "us", start=TRIAL_FLOOR, cal="US")
add("us/us_adjfactor", "us_adjfactor", "by_date", "us", start=TRIAL_FLOOR, cal="US")

BY_NAME = {s.name: s for s in SPECS}


def select(names: list[str]) -> list[Spec]:
    """参数可以是数据集名（cn_stock/daily）或组名（cn_daily）。"""
    out = []
    for n in names:
        hit = [s for s in SPECS if s.name == n or s.group == n]
        if not hit:
            raise SystemExit(f"未知数据集或组：{n}")
        out += [s for s in hit if s not in out]
    return out

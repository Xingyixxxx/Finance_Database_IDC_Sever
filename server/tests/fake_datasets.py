"""测试用的最小 Spec 清单（结构与 pipeline/tsdb/datasets.py 一致）。"""
from dataclasses import dataclass


@dataclass
class Spec:
    name: str
    api: str
    kind: str
    group: str
    partition: str = "year"
    date_col: str = "trade_date"
    sort: tuple = ("ts_code", "trade_date")
    freq: str | None = None
    note: str = ""


SPECS = [
    Spec("cn_stock/stock_basic", "stock_basic", "snapshot", "cn_meta", partition="none", sort=("ts_code",)),
    Spec("cn_stock/daily", "daily", "by_date", "cn_daily"),
    Spec("cn_stock/min1", "stk_mins", "by_code", "cn_min", partition="month",
         sort=("ts_code", "trade_time"), freq="1min"),
]

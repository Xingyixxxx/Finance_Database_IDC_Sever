"""限速 + 重试 + 自动翻页的 Tushare 客户端（线程安全）。"""
import logging
import threading
import time

import pandas as pd
import tushare as ts

from . import config

log = logging.getLogger("tsdb")


class PermanentError(Exception):
    """参数越界 / 无权限 / 接口不存在：重试无意义。"""


class QuotaError(Exception):
    """当日调用额度用完：整批停止。"""


PERMANENT_MARKERS = ("试用期", "参数校验失败", "至少输入", "没有接口访问权限", "无权限", "请指定正确的接口名", "参数错误", "不存在")
QUOTA_MARKERS = ("每天最多", "每日最多")
RATE_MARKERS = ("每分钟", "最多访问", "频率", "too many")


class Client:
    """Tushare 按接口分别限频（实测多数接口 500 次/分钟），这里每个接口单独限速。"""

    def __init__(self, rate_per_min: int = config.RATE_PER_MIN):
        config.setup_direct()
        self.pro = ts.pro_api(config.token())
        self.interval = 60.0 / rate_per_min
        self._lock = threading.Lock()
        self._next: dict[str, float] = {}
        self.calls = 0

    def _throttle(self, api: str):
        with self._lock:
            now = time.monotonic()
            t = max(now, self._next.get(api, 0.0))
            self._next[api] = t + self.interval
            self.calls += 1
        if t > now:
            time.sleep(t - now)

    def call(self, api: str, **params) -> pd.DataFrame:
        params = {k: v for k, v in params.items() if v is not None}
        for attempt in range(10):
            self._throttle(api)
            try:
                df = self.pro.query(api, **params)
                return df if df is not None else pd.DataFrame()
            except Exception as e:  # tushare 把服务端错误也作为 Exception 抛出
                msg = str(e)
                if any(m in msg for m in PERMANENT_MARKERS):
                    raise PermanentError(msg) from None
                if any(m in msg for m in QUOTA_MARKERS):
                    raise QuotaError(msg) from None
                wait = 65 if any(m in msg for m in RATE_MARKERS) else min(2 ** attempt, 60)
                log.warning("%s %s 失败（%s），%ss 后重试", api, params, msg[:150], wait)
                time.sleep(wait)
        raise RuntimeError(f"{api} {params} 多次重试仍失败")

    def call_paged(self, api: str, **params) -> pd.DataFrame:
        """返回行数是 1000 的整数倍时，视为触顶，用 offset 继续翻页。"""
        pages, off, first = [], 0, None
        while True:
            df = self.call(api, offset=off or None, **params)
            if off and len(df) and first is not None and tuple(df.iloc[0].astype(str)) == first:
                log.warning("%s 不支持 offset 翻页，已停止（%s）", api, params)
                break
            pages.append(df)
            if first is None and len(df):
                first = tuple(df.iloc[0].astype(str))
            if len(df) == 0 or len(df) % 1000:
                break
            off += len(df)
        pages = [p for p in pages if len(p)]
        if not pages:
            return pd.DataFrame()
        return pd.concat(pages, ignore_index=True) if len(pages) > 1 else pages[0]

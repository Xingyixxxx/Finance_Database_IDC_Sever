"""限速 + 重试 + 自动翻页 + 多密钥分工的 Tushare 客户端（线程安全）。

多密钥分工：
  - 每个「密钥 × 接口」是一条通道，各自限速（Tushare 按密钥、按接口限频）。
  - 一次调用只会发给对该接口有权限的密钥（keys.json 里的 caps），在这些通道里选最早空闲的一条，
    所以低积分密钥自动只承担它能调的简单接口，高频接口在多个有权限的密钥之间均摊。
  - 遇到「频率超限」时把该通道降速 20% 并冷却几秒（同一时刻在途请求的连带报错只算一次），请求改走其他通道；
    之后每 30 秒没再超限就提速 10%，直到配置上限 / 报错里的 N 次每分钟——自动找到实际可持续的速度。
    遇到无权限 / 当日额度用完，把该通道关掉，本次运行不再使用。
"""
import logging
import threading
import time
from collections import Counter

import pandas as pd
import tushare as ts

from . import config
from .keys import DENIED_RE, TRIAL_MARKER, load_keys, per_minute

log = logging.getLogger("tsdb")


class PermanentError(Exception):
    """参数越界 / 无权限 / 接口不存在：重试无意义。"""


class QuotaError(Exception):
    """当日调用额度用完（且没有其他密钥可用）：整批停止。"""


PERMANENT_MARKERS = ("参数校验失败", "至少输入", "参数错误", "不存在")
QUOTA_MARKERS = ("每天最多", "每日最多")
RATE_MARKERS = ("每分钟", "最多访问", "频率", "too many")


CUT_FACTOR = 1.25      # 超限时间隔 ×1.25（速度约 -20%）
CUT_QUIET_S = 10       # 一次降速后 10 秒内的其他超限视为同一批在途请求，不再重复降速
RAISE_EVERY_S = 30     # 连续 30 秒没超限就提速
RAISE_FACTOR = 1.1


class _Lane:
    __slots__ = ("key", "api", "interval", "min_interval", "next", "dead", "calls", "last_cut", "last_raise")

    def __init__(self, key: dict, api: str, rate: float):
        self.key, self.api = key, api
        self.interval = self.min_interval = 60.0 / rate
        self.next = 0.0
        self.dead = ""
        self.calls = 0
        self.last_cut = self.last_raise = 0.0

    def on_rate_error(self, per_min: float | None) -> bool:
        """返回 True 表示这次确实降速了（用于日志）。调用方持锁。"""
        now = time.monotonic()
        if per_min:
            self.min_interval = max(self.min_interval, 60.0 / (per_min * 0.95))
        if now - self.last_cut < CUT_QUIET_S:
            return False
        self.interval = max(self.interval * CUT_FACTOR, self.min_interval)
        self.last_cut = now
        self.next = max(self.next, now + 3)
        return True

    def on_success(self) -> None:
        now = time.monotonic()
        if (self.interval > self.min_interval and now - self.last_cut > RAISE_EVERY_S
                and now - self.last_raise > RAISE_EVERY_S):
            self.interval = max(self.interval / RAISE_FACTOR, self.min_interval)
            self.last_raise = now


class Client:
    def __init__(self, keys: list[dict] | None = None, rate_per_min: int = config.RATE_PER_MIN):
        config.setup_direct()
        self.keys = keys or load_keys()
        for k in self.keys:
            k["_pro"] = ts.pro_api(k["token"])
        self.default_rate = rate_per_min
        self._lock = threading.Lock()
        self._lanes: dict[tuple[str, str], _Lane] = {}
        self.calls = 0

    # ------------------------------------------------------------ 通道
    def _lane(self, key: dict, api: str) -> _Lane:
        k = (key["name"], api)
        if k not in self._lanes:
            rate = min(float(key.get("rate") or self.default_rate), self.default_rate)
            known = (key.get("_rate") or {}).get(api)
            if known:
                rate = min(rate, known * 0.9)
            self._lanes[k] = _Lane(key, api, max(rate, 0.5))
        return self._lanes[k]

    def _eligible(self, api: str, exclude: set) -> list[_Lane]:
        """有权限的通道；「慢」通道（每分钟只能调几次）只在没有其他通道时使用。"""
        fast, slow = [], []
        for key in self.keys:
            cap = key.get("caps", {}).get(api, "ok")
            if key["name"] in exclude or cap == "denied":
                continue
            lane = self._lane(key, api)
            if not lane.dead:
                (slow if cap == "slow" else fast).append(lane)
        return fast or slow

    def _acquire(self, api: str, exclude: set) -> _Lane:
        with self._lock:
            lanes = self._eligible(api, exclude)
            if not lanes:
                return None
            now = time.monotonic()
            lane = min(lanes, key=lambda x: max(x.next, now))
            t = max(now, lane.next)
            lane.next = t + lane.interval
            lane.calls += 1
            self.calls += 1
        if t > now:
            time.sleep(t - now)
        return lane

    def usage(self) -> dict[str, int]:
        c = Counter()
        for (name, _), lane in self._lanes.items():
            c[name] += lane.calls
        return dict(c)

    # ------------------------------------------------------------ 调用
    def call(self, api: str, **params) -> pd.DataFrame:
        params = {k: v for k, v in params.items() if v is not None}
        tried_perm: set[str] = set()   # 本次调用中已因无权限/试用期被拒的密钥
        last = ""
        for attempt in range(12):
            lane = self._acquire(api, tried_perm)
            if lane is None:
                if any(m in last for m in QUOTA_MARKERS):
                    raise QuotaError(last)
                raise PermanentError(last or f"没有可用于 {api} 的密钥")
            try:
                df = lane.key["_pro"].query(api, **params)
                if lane.interval > lane.min_interval:
                    with self._lock:
                        lane.on_success()
                return df if df is not None else pd.DataFrame()
            except Exception as e:  # tushare 把服务端错误也作为 Exception 抛出
                msg = last = str(e)
                name = lane.key["name"]
                if any(m in msg for m in PERMANENT_MARKERS):
                    raise PermanentError(msg) from None
                if TRIAL_MARKER in msg:
                    tried_perm.add(name)        # 其他（正式）密钥也许能取
                    continue
                if any(m in msg for m in QUOTA_MARKERS):
                    with self._lock:
                        lane.dead = "额度用完"
                    log.warning("密钥 %s 的 %s 当日额度用完：%s", name, api, msg[:80])
                    continue
                if any(m in msg for m in RATE_MARKERS):
                    with self._lock:
                        cut = lane.on_rate_error(per_minute(msg))
                    if cut:
                        log.warning("密钥 %s 调 %s 超频，降到 %.0f 次/分钟", name, api, 60 / lane.interval)
                    continue
                if DENIED_RE.search(msg):
                    with self._lock:
                        lane.dead = "无权限"
                    log.warning("密钥 %s 无权访问 %s，本次运行不再用它调这个接口", name, api)
                    continue
                wait = min(2 ** attempt, 60)
                log.warning("%s %s 失败（%s），%ss 后重试", api, params, msg[:150], wait)
                time.sleep(wait)
        raise RuntimeError(f"{api} {params} 多次重试仍失败：{last[:150]}")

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

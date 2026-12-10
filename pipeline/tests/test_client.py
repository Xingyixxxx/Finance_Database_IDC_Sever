"""多密钥路由：用假的 Tushare 对象验证分工、无权限转移、超频降速、试用期转交。

运行：cd pipeline && UV_PROJECT_ENVIRONMENT=~/.venvs/tushare-db-pipeline uv run --with pytest pytest -q tests
"""
from collections import Counter

import pandas as pd
import pytest

from tsdb import client as cl


class FakePro:
    def __init__(self, name, behaviour):
        self.name, self.behaviour, self.calls = name, behaviour, Counter()

    def query(self, api, **params):
        self.calls[api] += 1
        b = self.behaviour.get(api, "ok")
        if callable(b):
            b = b(self.calls[api], params)
        if b == "ok":
            return pd.DataFrame({"key": [self.name], "api": [api]})
        raise Exception(b)


def make(monkeypatch, behaviours: dict, caps=None, rate=6000):
    fakes = {n: FakePro(n, b) for n, b in behaviours.items()}
    monkeypatch.setattr(cl.ts, "pro_api", lambda token: fakes[token])
    monkeypatch.setattr(cl.config, "setup_direct", lambda: None)
    keys = [{"name": n, "token": n, "rate": rate, "caps": (caps or {}).get(n, {})} for n in behaviours]
    return cl.Client(keys=keys, rate_per_min=rate), fakes


def test_spreads_over_keys_and_respects_caps(monkeypatch):
    c, f = make(monkeypatch, {"a": {}, "b": {}}, caps={"b": {"stk_mins": "denied"}})
    for _ in range(20):
        c.call("daily")
        c.call("stk_mins")
    assert f["a"].calls["daily"] > 0 and f["b"].calls["daily"] > 0   # 简单接口两边分摊
    assert f["b"].calls["stk_mins"] == 0                               # 无权限的不派
    assert c.usage() == {"a": f["a"].calls.total(), "b": f["b"].calls.total()}


def test_denied_at_runtime_moves_to_other_key(monkeypatch):
    msg = "抱歉，您没有接口(cyq_perf)访问权限，权限的具体详情访问：https://tushare.pro/document/1?doc_id=108"
    c, f = make(monkeypatch, {"a": {"cyq_perf": msg}, "b": {}})
    for _ in range(5):
        assert c.call("cyq_perf")["key"][0] == "b"
    assert f["a"].calls["cyq_perf"] == 1                               # 第一次被拒后关闭通道


def test_slow_lane_only_as_fallback(monkeypatch):
    c, f = make(monkeypatch, {"a": {}, "b": {}}, caps={"b": {"stk_mins": "slow"}})
    for _ in range(10):
        c.call("stk_mins")
    assert f["b"].calls["stk_mins"] == 0
    c2, f2 = make(monkeypatch, {"b": {}}, caps={"b": {"stk_mins": "slow"}})
    c2.call("stk_mins")
    assert f2["b"].calls["stk_mins"] == 1


def test_rate_limit_slows_lane_and_reroutes(monkeypatch):
    rl = "抱歉，您访问接口(daily)频率超限(300次/分钟)，具体频次详情：https://tushare.pro/document/1?doc_id=108。"
    c, f = make(monkeypatch, {"a": {"daily": lambda n, p: rl if n == 1 else "ok"}, "b": {}})
    out = c.call("daily")
    assert out["key"][0] == "b"                                        # 超频后立刻改走另一个密钥
    lane = c._lanes[("a", "daily")]
    assert 60 / lane.interval <= 300 * 0.95


def test_burst_of_rate_errors_cuts_once_then_recovers(monkeypatch):
    rl = "抱歉，您访问接口(stk_mins)频率超限(500次/分钟)"
    c, _ = make(monkeypatch, {"a": {}}, rate=480)
    lane = c._lane(c.keys[0], "stk_mins")
    for _ in range(30):                       # 同一时刻 30 个在途请求一起报超限
        lane.on_rate_error(cl.per_minute(rl))
    assert 60 / lane.interval == pytest.approx(480 / 1.25, rel=0.01)   # 只降一次
    lane.last_cut -= 31
    lane.on_success()
    assert 60 / lane.interval == pytest.approx(480 / 1.25 * 1.1, rel=0.01)
    for _ in range(10):
        lane.last_cut -= 31
        lane.last_raise -= 31
        lane.on_success()
    assert 60 / lane.interval == pytest.approx(500 * 0.95, rel=0.01)    # 回到上限（报错里 N 的 95%）为止


def test_trial_floor_falls_through_then_permanent(monkeypatch):
    trial = "参数trade_date=2015-06-01 00:00:00超出试用期允许范围（>=2020-11-01 00:00:00）"
    c, f = make(monkeypatch, {"a": {"hk_daily": trial}, "b": {}})
    assert c.call("hk_daily")["key"][0] == "b"                         # 正式密钥能取早期数据
    c2, _ = make(monkeypatch, {"a": {"hk_daily": trial}})
    with pytest.raises(cl.PermanentError):
        c2.call("hk_daily")


def test_quota_exhausted_everywhere_raises(monkeypatch):
    q = "抱歉，您每天最多访问该接口5000次"
    c, _ = make(monkeypatch, {"a": {"daily": q}, "b": {"daily": q}})
    with pytest.raises(cl.QuotaError):
        c.call("daily")

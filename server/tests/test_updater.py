"""数据更新：计划触发、执行（用假 pipeline 输出）、日志解析、取消、管理页面与密钥。"""
import json
import sys
import threading
import time
from datetime import datetime

import pytest

from dataserver import db, updater
from test_flow import login

FAKE_LOG = r"""
import time
print("2026-12-10 18:30:01,000 INFO 快照 cn_stock/stock_basic：5928 行", flush=True)
print("2026-12-10 18:30:02,000 INFO cn_stock/daily：共 7 个任务，已完成 0，待拉 7", flush=True)
print("2026-12-10 18:30:03,000 INFO cn_stock/min1：共 100 个任务，已完成 0，待拉 100", flush=True)
print("2026-12-10 18:30:04,000 WARNING 密钥 低积分 调 daily 超频，降到 270 次/分钟", flush=True)
print("2026-12-10 18:31:03,000 INFO cn_stock/min1 进度 40/100，96000 行，40 任务/分钟，预计还需 2 分钟", flush=True)
print("2026-12-10 18:31:04,000 INFO == cn_stock/daily 完成，本次 38000 行，累计调用 9 次", flush=True)
time.sleep({sleep})
print("2026-12-10 18:33:00,000 ERROR == cn_stock/min1 失败", flush=True)
print("2026-12-10 18:33:01,000 INFO == 全部结束，调用 120 次；按密钥：公司 100，低积分 20", flush=True)
"""


@pytest.fixture
def con(app_env):
    c = db.connect()
    c.execute("DELETE FROM update_runs")
    yield c
    c.close()


def fake(monkeypatch, sleep=0):
    monkeypatch.setattr(updater, "command", lambda run: [sys.executable, "-c", FAKE_LOG.replace("{sleep}", str(sleep))])
    monkeypatch.setattr(updater.CATALOG, "refresh", lambda: {"datasets": {}})


def test_due_slot(con):
    s = {**updater.DEFAULT_SETTINGS, "enabled": True, "times": ["18:30"], "trading_days_only": False}
    assert updater.due_slot(con, s, datetime(2026, 12, 10, 18, 0)) is None
    slot = updater.due_slot(con, s, datetime(2026, 12, 10, 18, 31))
    assert slot == "2026-12-10 18:30"
    updater.enqueue(con, "update", "schedule", {"days": 10}, slot=slot)
    assert updater.due_slot(con, s, datetime(2026, 12, 10, 18, 40)) is None      # 同一时间点只排一次
    assert updater.due_slot(con, s, datetime(2026, 12, 10, 22, 0)) is None       # 超过 3 小时宽限
    assert updater.due_slot(con, {**s, "enabled": False}, datetime(2026, 12, 11, 18, 31)) is None


def test_execute_and_parse(con, monkeypatch):
    fake(monkeypatch)
    con.execute("INSERT OR IGNORE INTO tushare_keys(name, token, created_at) VALUES ('公司', 'x'||hex(randomblob(12)), 0)")
    rid = updater.enqueue(con, "update", "manual", {"groups": [], "days": 10})
    updater.execute(con, updater.claim(con))
    r = dict(con.execute("SELECT * FROM update_runs WHERE id=?", (rid,)).fetchone())
    sm = json.loads(r["summary"])
    assert r["status"] == "partial" and "cn_stock/min1" in r["error"]
    assert sm["datasets"]["cn_stock/daily"]["rows"] == 38000
    assert sm["datasets"]["cn_stock/stock_basic"]["status"] == "done"
    assert sm["calls"] == 120 and sm["by_key"] == {"公司": "100", "低积分": "20"}
    assert sm["slowdowns"] == {"低积分 · daily": 270}
    keys = json.loads(updater.KEYS_FILE.read_text())
    assert keys and keys[0]["name"] == "公司"
    assert (updater.KEYS_FILE.stat().st_mode & 0o777) == 0o600


def test_cancel_running(con, monkeypatch):
    fake(monkeypatch, sleep=60)
    rid = updater.enqueue(con, "update", "manual", {"days": 3})
    run = updater.claim(con)
    t = threading.Thread(target=updater.execute, args=(db.connect(), run))
    t.start()
    time.sleep(4)
    con.execute("UPDATE update_runs SET cancel=1 WHERE id=?", (rid,))
    t.join(30)
    assert not t.is_alive()
    assert con.execute("SELECT status FROM update_runs WHERE id=?", (rid,)).fetchone()[0] == "cancelled"


def test_admin_pages_and_keys(app_env, con, monkeypatch):
    from dataserver.web import updates
    from dataserver.web.app import app

    class FakeKeys:
        @staticmethod
        def probe(token):
            return {"caps": {"daily": "ok", "stk_mins": "slow", "factor_value": "denied"},
                    "_rate": {"stk_mins": 1}, "_floor": {}, "detail": {}, "ms": 50}

        summarize = None

    import tsdb.keys as real
    FakeKeys.summarize = staticmethod(real.summarize)
    monkeypatch.setattr(updates, "_tsdb_keys", lambda: FakeKeys)
    c = login(app, "boss")
    assert "Tushare 密钥" in c.get("/admin/update").text
    r = c.post("/admin/update/keys", data={"name": "低积分", "token": "abcdef0123456789abcdef0123", "rate": "300"})
    assert r.status_code == 200 and "检验完成" in r.text and "abcdef0123456789abcdef0123" not in r.text
    assert "…0123" in r.text
    r = c.post("/admin/update/settings", data={"enabled": "on", "times": "18:30，8:05", "days": "7", "parallel": "8"})
    assert "计划已保存" in r.text
    s = updater.settings(con)
    assert s["enabled"] and s["times"] == ["08:05", "18:30"] and s["days"] == 7
    r = c.post("/admin/update/run", data={"days": "5"}, follow_redirects=False)
    assert r.status_code == 303
    assert "排队" in c.get("/admin/update/status").text
    alice = login(app, "alice")
    assert alice.get("/admin/update").status_code == 403

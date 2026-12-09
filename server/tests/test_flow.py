import json
import re
import time

import duckdb
import pytest
from fastapi.testclient import TestClient

from dataserver import auth, config, db, query, worker
from dataserver.catalog import CATALOG


@pytest.fixture(scope="module")
def setup(app_env):
    from dataserver.web.app import app
    con = db.connect()
    ids = {}
    for name, admin, tier in (("boss", 1, "advanced"), ("alice", 0, "standard")):
        con.execute("INSERT OR IGNORE INTO users(username, password_hash, is_admin, tier, created_at) "
                    "VALUES (?,?,?,?,?)", (name, auth.hash_password("password123"), admin, tier, time.time()))
        ids[name] = con.execute("SELECT id FROM users WHERE username=?", (name,)).fetchone()[0]
    tok, prefix, h = auth.new_token()
    con.execute("INSERT INTO api_tokens(user_id, name, prefix, token_hash, created_at) VALUES (?,?,?,?,?)",
                (ids["alice"], "t", prefix, h, time.time()))
    return {"app": app, "con": con, "ids": ids, "token": tok}


def login(app, username):
    c = TestClient(app)
    html = c.get("/login").text
    csrf = re.search(r'name="csrf_token" value="([^"]+)"', html).group(1)
    r = c.post("/login", data={"username": username, "password": "password123", "next": "/",
                               "csrf_token": csrf}, follow_redirects=False)
    assert r.status_code == 303, r.text
    c.headers["X-CSRF-Token"] = csrf
    return c


def run_queue(con):
    while (job := worker.claim(con)) is not None:
        worker.process(con, job)


def test_catalog(app_env):
    ds = CATALOG.datasets
    assert set(ds) == {"cn_stock/stock_basic", "cn_stock/daily", "cn_stock/min1"}
    assert ds["cn_stock/min1"]["level"] == "premium"
    assert ds["cn_stock/daily"]["level"] == "basic"
    assert ds["cn_stock/daily"]["start"] == "2023-01-02" and ds["cn_stock/daily"]["end"] == "2024-12-31"
    assert ds["cn_stock/stock_basic"]["date_col"] is None
    assert ds["cn_stock/daily"]["columns"][-1]["unit"] == "千元"  # 来自 catalog/cn_stock.yaml


def test_normalize_and_periods(app_env):
    ds = CATALOG.get("cn_stock/daily")
    with pytest.raises(query.RequestError):
        query.normalize(ds, {"codes": "600000.SH' OR 1=1"})
    with pytest.raises(query.RequestError):
        query.normalize(ds, {"codes": "600000.SH", "fields": ["nope"]})
    with pytest.raises(query.RequestError):
        query.normalize(ds, {"codes": "600000.SH", "start": "2024-02-01", "end": "2024-01-01"})
    req = query.normalize(ds, {"codes": "600000.sh,000001.SZ 600000.SH", "start": "20240115",
                               "end": "2024-03-02", "split": "month"})
    assert req["codes"] == ["600000.SH", "000001.SZ"]
    assert [p[0] for p in query.periods(req)] == ["2024-01", "2024-02", "2024-03"]
    assert query.files_for(ds, "2024-01-15", "2024-03-02")[0].endswith("2024.parquet")
    assert len(query.files_for(ds, "2023-06-01", "2024-03-02")) == 2


def test_permissions(setup):
    alice = login(setup["app"], "alice")
    page = alice.get("/").text
    assert "cn_stock/daily" in page and "cn_stock/min1" not in page
    r = alice.get("/api/catalog", headers={"Authorization": f"Bearer {setup['token']}"})
    assert {d["name"] for d in r.json()} == {"cn_stock/stock_basic", "cn_stock/daily"}
    assert alice.get("/admin/users").status_code == 403
    r = alice.post("/api/jobs", json={"dataset": "cn_stock/min1", "codes": ["600000.SH"]},
                   headers={"Authorization": f"Bearer {setup['token']}"})
    assert r.status_code == 400

    # 管理员单独给 alice 开通分钟线
    boss = login(setup["app"], "boss")
    uid = setup["ids"]["alice"]
    form = {"display_name": "Alice", "tier": "standard", "is_active": "on",
            "ds": ["cn_stock/stock_basic", "cn_stock/daily", "cn_stock/min1"]}
    r = boss.post(f"/admin/users/{uid}", data=form)
    assert r.status_code == 200 and "已保存" in r.text
    r = alice.get("/api/catalog", headers={"Authorization": f"Bearer {setup['token']}"})
    assert "cn_stock/min1" in {d["name"] for d in r.json()}


def test_csrf_required(setup):
    alice = login(setup["app"], "alice")
    del alice.headers["X-CSRF-Token"]
    r = alice.post("/export", data={"dataset": "cn_stock/daily", "all_codes": "on"})
    assert r.status_code == 403


def test_export_and_download(setup):
    h = {"Authorization": f"Bearer {setup['token']}"}
    c = TestClient(setup["app"])
    body = {"dataset": "cn_stock/daily", "codes": ["600000.SH", "000001.SZ"],
            "start": "2024-01-01", "end": "2024-01-31", "fields": ["ts_code", "trade_date", "close"]}
    est = c.post("/api/estimate", json=body, headers=h).json()
    assert est["rows"] == 2 * 23 and est["allowed"]
    job = c.post("/api/jobs", json=body, headers=h).json()
    assert job["status"] == "queued"
    run_queue(setup["con"])
    job = c.get(f"/api/jobs/{job['id']}", headers=h).json()
    assert job["status"] == "done", job
    assert job["rows"] == 46 and len(job["files"]) == 1
    r = c.get(job["urls"][0], headers=h)
    assert r.status_code == 200
    path = config.EXPORT_DIR / job["id"] / job["files"][0]["name"]
    df = duckdb.sql(f"SELECT DISTINCT ts_code FROM '{path}' ORDER BY 1").fetchall()
    assert df == [("000001.SZ",), ("600000.SH",)]
    assert duckdb.sql(f"DESCRIBE SELECT * FROM '{path}'").fetchall()[2][0] == "close"
    # 断点续传
    r = c.get(job["urls"][0], headers={**h, "Range": "bytes=10-"})
    assert r.status_code == 206 and len(r.content) == job["files"][0]["bytes"] - 10
    # 别人不能下载
    assert TestClient(setup["app"]).get(job["urls"][0]).status_code == 404


def test_split_month_zip(setup):
    h = {"Authorization": f"Bearer {setup['token']}"}
    c = TestClient(setup["app"])
    body = {"dataset": "cn_stock/min1", "codes": "*", "start": "2024-01-01", "end": "2024-02-29", "split": "month"}
    job = c.post("/api/jobs", json=body, headers=h).json()
    run_queue(setup["con"])
    job = c.get(f"/api/jobs/{job['id']}", headers=h).json()
    assert job["status"] == "done", job
    assert job["files"][0]["name"].endswith(".zip") and job["rows"] == 3 * 10 * 5 * 2


def test_row_limit_and_cancel(setup):
    con = setup["con"]
    con.execute("UPDATE tiers SET quota = ? WHERE name = 'standard'",
                (json.dumps({"max_rows_per_job": 10, "max_queued": 5}),))
    h = {"Authorization": f"Bearer {setup['token']}"}
    c = TestClient(setup["app"])
    body = {"dataset": "cn_stock/daily", "codes": "*", "start": "2024-01-01", "end": "2024-12-31"}
    assert c.post("/api/estimate", json=body, headers=h).json()["allowed"] is False
    job = c.post("/api/jobs", json=body, headers=h).json()
    run_queue(con)
    job = c.get(f"/api/jobs/{job['id']}", headers=h).json()
    assert job["status"] == "failed" and "上限" in job["error"]

    job = c.post("/api/jobs", json=body, headers=h).json()
    assert c.delete(f"/api/jobs/{job['id']}", headers=h).status_code == 200
    assert c.get(f"/api/jobs/{job['id']}", headers=h).json()["status"] == "cancelled"
    con.execute("UPDATE tiers SET quota = ? WHERE name = 'standard'", (json.dumps(db.DEFAULT_TIERS[0][3]),))


def test_expiry(setup):
    con = setup["con"]
    r = con.execute("SELECT id FROM jobs WHERE status='done' LIMIT 1").fetchone()
    con.execute("UPDATE jobs SET expires_at = ? WHERE id = ?", (time.time() - 1, r["id"]))
    worker.cleanup(con)
    assert con.execute("SELECT status FROM jobs WHERE id=?", (r["id"],)).fetchone()[0] == "expired"
    assert not (config.EXPORT_DIR / r["id"]).exists()


def test_pages_render(setup):
    boss = login(setup["app"], "boss")
    for url in ("/", "/d/cn_stock/daily", "/d/cn_stock/daily/sample", "/export?dataset=cn_stock/min1",
                "/export?dataset=cn_stock/stock_basic", "/jobs", "/jobs?all=1", "/jobs/table", "/account",
                "/admin/users", f"/admin/users/{setup['ids']['alice']}", "/admin/tiers", "/admin/catalog",
                "/admin/audit"):
        r = boss.get(url)
        assert r.status_code == 200, (url, r.text[:500])
    r = boss.post("/export/estimate", data={"dataset": "cn_stock/daily", "codes": "600000.SH",
                                            "start": "2024-01-01", "end": "2024-01-31", "fields": ["close"]})
    assert "预计" in r.text
    r = boss.post("/admin/users", data={"username": "bob", "tier": "standard"})
    assert "已创建用户" in r.text

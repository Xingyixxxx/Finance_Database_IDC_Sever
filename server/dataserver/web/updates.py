"""管理后台 · 数据更新：密钥管理与检验、计划设置、立即运行 / 补拉 / 停止、运行记录。"""
import json
import os
import sys
import time
from datetime import datetime, timedelta

from fastapi import APIRouter, Depends, Request
from fastapi.responses import RedirectResponse

from .. import config, db, updater
from ..catalog import CATALOG
from .deps import client_ip, get_db, render, require_admin

router = APIRouter(prefix="/admin/update")

STATUS = {"queued": "排队中", "running": "运行中", "done": "完成", "partial": "部分完成",
          "failed": "失败", "cancelled": "已取消"}
CAP_TITLE = {"ok": "可用", "slow": "很慢", "denied": "无权限", "error": "出错"}


def _tsdb_keys():
    """在网页进程里使用 pipeline 的探测代码（与 updater 同一套）。"""
    for k, v in updater.pipeline_env().items():
        if k.startswith("TSDB_"):
            os.environ.setdefault(k, v)
    pipe = str(config.PIPELINE_DATASETS.parent.parent)
    if pipe not in sys.path:
        sys.path.insert(0, pipe)
    from tsdb import keys  # noqa: PLC0415
    return keys


def _key_view(k: dict) -> dict:
    p = k.get("probe") or {}
    caps = p.get("caps", {})
    out = {**k, "masked": "…" + k["token"][-4:], "token": None,
           "groups": {}, "summary": None}
    if caps:
        out["summary"] = _tsdb_keys().summarize(p)
        for c in ("slow", "denied", "error"):
            apis = sorted(a for a, v in caps.items() if v == c)
            if apis:
                out["groups"][c] = [(a, p.get("_rate", {}).get(a), p.get("detail", {}).get(a, "")) for a in apis]
    return out


def _runs(con, limit=30, rid=None):
    out = []
    where, params = ("WHERE r.id = ?", (rid, limit)) if rid else ("", (limit,))
    for r in con.execute("SELECT r.*, u.username FROM update_runs r LEFT JOIN users u ON u.id = r.user_id "
                         f"{where} ORDER BY r.id DESC LIMIT ?", params):
        d = dict(r)
        d["args"] = json.loads(d["args"])
        d["summary"] = json.loads(d["summary"]) if d["summary"] else None
        end = d["finished_at"] or (time.time() if d["status"] == "running" else None)
        d["minutes"] = round((end - d["started_at"]) / 60, 1) if end and d["started_at"] else None
        out.append(d)
    return out


def _next_slot(s: dict) -> str | None:
    if not s["enabled"] or not s["times"]:
        return None
    now = datetime.now(config.TZ).replace(tzinfo=None)
    days = updater.trade_days()
    for add in range(0, 15):
        d = (now + timedelta(days=add)).date()
        for t in sorted(s["times"]):
            hh, mm = (int(x) for x in t.split(":"))
            at = datetime.combine(d, datetime.min.time()).replace(hour=hh, minute=mm)
            ref = at.date() if hh >= 12 else at.date() - timedelta(days=1)
            if at > now and (not s["trading_days_only"] or not days or ref in days):
                return at.strftime("%m-%d %H:%M")
    return None


def _page(request, con, msg=None, err=None, status=200, probe_result=None):
    s = updater.settings(con)
    return render(request, "admin/update.html", status, msg=msg, err=err,
                  s=s, next_slot=_next_slot(s), groups=updater.groups(),
                  keys=[_key_view(k) for k in updater.keys(con, enabled_only=False)],
                  runs=_runs(con), STATUS=STATUS, CAP_TITLE=CAP_TITLE, busy=updater.busy(con),
                  datasets=sorted(CATALOG.current()["datasets"]), probe_result=probe_result)


@router.get("")
def page(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    return _page(request, con, msg=request.query_params.get("msg"))


@router.get("/status")
def status_partial(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    runs = [r for r in _runs(con, 10) if r["status"] in ("queued", "running")]
    cur = next((r for r in runs if r["status"] == "running"), None)
    if cur:
        cur["summary"] = updater.parse_log(cur["log_path"])
    s = updater.settings(con)
    return render(request, "admin/_update_status.html", cur=cur,
                  queued=[r for r in runs if r["status"] == "queued"], STATUS=STATUS,
                  next_slot=_next_slot(s), s=s)


# ---------------------------------------------------------------- 运行
@router.post("/run")
async def run_now(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    known = {g for g, _ in updater.groups()}
    gs = [g for g in f.getlist("group") if g in known]
    days = max(1, min(int(f.get("days") or 10), 400))
    rid = updater.enqueue(con, "update", "manual", {"groups": gs, "days": days}, admin.id)
    db.audit(con, admin.id, "update.run", str(rid), {"groups": gs, "days": days}, client_ip(request))
    return RedirectResponse("/admin/update?msg=已排队%20%23" + str(rid), status_code=303)


@router.post("/fetch")
async def fetch(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    names = [n for n in f.getlist("name") if n in CATALOG.current()["datasets"]]
    start = (f.get("start") or "").replace("-", "").strip()
    if not names:
        return _page(request, con, err="请至少选一个数据集", status=400)
    if start and not (len(start) == 8 and start.isdigit()):
        return _page(request, con, err="起始日期格式应为 2020-11-01", status=400)
    rid = updater.enqueue(con, "fetch", "manual", {"names": names, "start": start or None}, admin.id)
    db.audit(con, admin.id, "update.fetch", str(rid), {"names": names, "start": start}, client_ip(request))
    return RedirectResponse("/admin/update?msg=已排队%20%23" + str(rid), status_code=303)


@router.post("/runs/{rid}/cancel")
def cancel(rid: int, request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    con.execute("UPDATE update_runs SET cancel=1 WHERE id=? AND status IN ('queued','running')", (rid,))
    db.audit(con, admin.id, "update.cancel", str(rid), None, client_ip(request))
    if request.headers.get("hx-request"):
        return status_partial(request, admin, con)
    return RedirectResponse("/admin/update", status_code=303)


@router.get("/runs/{rid}")
def run_detail(rid: int, request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    found = _runs(con, 1, rid)
    if not found:
        return RedirectResponse("/admin/update", status_code=303)
    run = found[0]
    if run["status"] == "running":
        run["summary"] = updater.parse_log(run["log_path"])
    return render(request, "admin/update_run.html", run=run, STATUS=STATUS,
                  tail=updater.log_tail(run["log_path"], 300))


# ---------------------------------------------------------------- 计划
@router.post("/settings")
async def save_settings(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    times = []
    for t in (f.get("times") or "").replace("，", ",").split(","):
        t = t.strip()
        try:
            hh, mm = (int(x) for x in t.split(":"))
            assert 0 <= hh < 24 and 0 <= mm < 60
            times.append(f"{hh:02d}:{mm:02d}")
        except (ValueError, AssertionError):
            if t:
                return _page(request, con, err=f"时间格式不对：{t}（应为 18:30）", status=400)
    known = {g for g, _ in updater.groups()}
    s = {"enabled": f.get("enabled") == "on", "times": sorted(set(times)),
         "days": max(1, min(int(f.get("days") or 10), 60)),
         "groups": [g for g in f.getlist("group") if g in known],
         "trading_days_only": f.get("trading_days_only") == "on",
         "parallel": max(1, min(int(f.get("parallel") or 8), 16))}
    if len(s["groups"]) == len(known):
        s["groups"] = []
    updater.save_settings(con, s)
    db.audit(con, admin.id, "update.settings", None, s, client_ip(request))
    return _page(request, con, msg="计划已保存")


# ---------------------------------------------------------------- 密钥
@router.post("/keys")
async def add_key(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    name, token = (f.get("name") or "").strip(), (f.get("token") or "").strip()
    rate = int(f.get("rate") or 480)
    if not name or not token:
        return _page(request, con, err="名称和密钥都要填", status=400)
    if not token.isalnum() or len(token) < 20:
        return _page(request, con, err="密钥格式不对（应为一串字母数字）", status=400)
    if con.execute("SELECT 1 FROM tushare_keys WHERE name = ? OR token = ?", (name, token)).fetchone():
        return _page(request, con, err="同名或相同的密钥已存在", status=400)
    kid = con.execute("INSERT INTO tushare_keys(name, token, rate, note, created_at) VALUES (?,?,?,?,?)",
                      (name, token, rate, (f.get("note") or "").strip(), time.time())).lastrowid
    db.audit(con, admin.id, "key.add", name, {"rate": rate}, client_ip(request))
    return _probe(request, con, admin, kid, prefix=f"已添加「{name}」。")


def _probe(request, con, admin, kid, prefix=""):
    r = con.execute("SELECT * FROM tushare_keys WHERE id=?", (kid,)).fetchone()
    if not r:
        return _page(request, con, err="密钥不存在", status=404)
    t0 = time.time()
    try:
        res = _tsdb_keys().probe(r["token"])
    except Exception as e:  # noqa: BLE001
        return _page(request, con, err=f"{prefix}检验失败：{str(e)[:200]}", status=502)
    con.execute("UPDATE tushare_keys SET probe=?, checked_at=? WHERE id=?",
                (json.dumps(res, ensure_ascii=False), time.time(), kid))
    sm = _tsdb_keys().summarize(res)
    db.audit(con, admin.id, "key.probe", r["name"], sm, client_ip(request))
    return _page(request, con, msg=f"{prefix}「{r['name']}」检验完成（{time.time() - t0:.0f} 秒）："
                                   f"{sm['ok']}/{sm['total']} 个接口可用，分钟线{sm['minute']}，因子{sm['factor']}")


@router.post("/keys/{kid}/probe")
def probe_key(kid: int, request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    return _probe(request, con, admin, kid)


@router.post("/keys/{kid}")
async def edit_key(kid: int, request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    r = con.execute("SELECT name FROM tushare_keys WHERE id=?", (kid,)).fetchone()
    if not r:
        return _page(request, con, err="密钥不存在", status=404)
    if f.get("action") == "delete":
        con.execute("DELETE FROM tushare_keys WHERE id=?", (kid,))
        db.audit(con, admin.id, "key.delete", r["name"], None, client_ip(request))
        return _page(request, con, msg=f"已删除「{r['name']}」")
    enabled = 1 if f.get("enabled") == "on" else 0
    rate = max(1, min(int(f.get("rate") or 480), 2000))
    con.execute("UPDATE tushare_keys SET enabled=?, rate=?, note=? WHERE id=?",
                (enabled, rate, (f.get("note") or "").strip(), kid))
    db.audit(con, admin.id, "key.update", r["name"], {"enabled": enabled, "rate": rate}, client_ip(request))
    return _page(request, con, msg=f"已保存「{r['name']}」")

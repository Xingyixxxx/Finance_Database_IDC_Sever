"""导出任务的提交、查询、取消（网页与 API 共用）。"""
import json
import secrets
import time
from datetime import datetime

from . import auth, config, db, query
from .catalog import CATALOG


class JobRejected(Exception):
    pass


def new_id() -> str:
    return datetime.now(config.TZ).strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(4)


def prepare(user: auth.User, raw: dict) -> tuple[dict, dict]:
    ds = CATALOG.get(raw.get("dataset") or "")
    if ds is None or not user.can_access(ds):
        raise JobRejected("数据集不存在或没有权限")
    try:
        req = query.normalize(ds, raw)
    except query.RequestError as e:
        raise JobRejected(str(e)) from None
    return ds, req


def submit(con, user: auth.User, raw: dict, ip: str = "") -> dict:
    ds, req = prepare(user, raw)
    err = auth.check_submit_quota(con, user, query.span_days(req), config.TZ)
    if err:
        raise JobRejected(err)
    jid = new_id()
    with db.tx(con):
        con.execute("INSERT INTO jobs(id, user_id, dataset, request, status, created_at) VALUES (?,?,?,?,?,?)",
                    (jid, user.id, ds["name"], json.dumps(req, ensure_ascii=False), "queued", time.time()))
        db.audit(con, user.id, "job.submit", ds["name"], req, ip)
    return get(con, user, jid)


def view(r) -> dict:
    d = dict(r)
    d["request"] = json.loads(d["request"])
    d["files"] = json.loads(d["files"]) if d["files"] else []
    d["urls"] = [f"/files/{d['id']}/{f['name']}" for f in d["files"]] if d["status"] == "done" else []
    if d["status"] == "queued":
        d["queue_pos"] = None
    return d


def get(con, user: auth.User, jid: str) -> dict | None:
    r = con.execute("SELECT j.*, u.username FROM jobs j JOIN users u ON u.id = j.user_id WHERE j.id = ?",
                    (jid,)).fetchone()
    if not r or (r["user_id"] != user.id and not user.is_admin):
        return None
    d = view(r)
    if d["status"] == "queued":
        d["queue_pos"] = con.execute("SELECT count(*) FROM jobs WHERE status IN ('queued','running') "
                                     "AND created_at < ?", (r["created_at"],)).fetchone()[0] + 1
    return d


def list_for(con, user: auth.User, all_users: bool = False, limit: int = 100) -> list[dict]:
    sql = "SELECT j.*, u.username FROM jobs j JOIN users u ON u.id = j.user_id"
    args: tuple = ()
    if not (all_users and user.is_admin):
        sql += " WHERE j.user_id = ?"
        args = (user.id,)
    sql += " ORDER BY j.created_at DESC LIMIT ?"
    return [view(r) for r in con.execute(sql, args + (limit,))]


def cancel(con, user: auth.User, jid: str, ip: str = "") -> bool:
    j = get(con, user, jid)
    if not j or j["status"] not in ("queued", "running"):
        return False
    with db.tx(con):
        con.execute("UPDATE jobs SET cancel = 1 WHERE id = ?", (jid,))
        con.execute("UPDATE jobs SET status = 'cancelled', finished_at = ? WHERE id = ? AND status = 'queued'",
                    (time.time(), jid))
        db.audit(con, user.id, "job.cancel", jid, None, ip)
    return True


def download_path(con, user: auth.User | None, jid: str, name: str):
    """校验下载权限，返回文件路径或 None。"""
    if user is None:
        return None
    j = get(con, user, jid)
    if not j or j["status"] != "done" or (j["expires_at"] or 0) < time.time():
        return None
    if name not in {f["name"] for f in j["files"]}:
        return None
    p = config.EXPORT_DIR / jid / name
    return p if p.is_file() else None

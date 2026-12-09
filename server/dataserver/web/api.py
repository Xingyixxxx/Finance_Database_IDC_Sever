"""JSON API（Python 客户端与 agent 使用，认证用 Authorization: Bearer <token>）。"""
from fastapi import APIRouter, Body, Depends, HTTPException, Request

from .. import auth, jobs, query
from ..catalog import CATALOG
from .deps import client_ip, get_db, require_user

router = APIRouter(prefix="/api")


def _brief(ds: dict) -> dict:
    keys = ("name", "title", "market", "market_title", "kind", "freq", "partition", "level",
            "date_col", "code_col", "rows", "bytes", "start", "end", "updated")
    return {k: ds[k] for k in keys}


@router.get("/me")
def me(user=Depends(require_user)):
    return {"username": user.username, "display_name": user.display_name, "is_admin": user.is_admin,
            "tier": user.tier, "tier_title": user.tier_title, "quota": user.quota}


@router.get("/catalog")
def catalog(user=Depends(require_user)):
    return [_brief(ds) for ds in sorted(user.visible(CATALOG.datasets).values(), key=lambda d: d["name"])]


@router.get("/catalog/{name:path}")
def dataset(name: str, user=Depends(require_user)):
    ds = CATALOG.get(name)
    if not ds or not user.can_access(ds):
        raise HTTPException(404, "数据集不存在或没有权限")
    out = _brief(ds)
    out.update(columns=ds["columns"], notes=ds["notes"], doc=ds["doc"], sort=ds["sort"],
               files=[{k: f[k] for k in ("part", "rows", "bytes")} for f in ds["files"]])
    return out


@router.post("/estimate")
def estimate(body: dict = Body(...), user=Depends(require_user)):
    try:
        ds, req = jobs.prepare(user, body)
    except jobs.JobRejected as e:
        raise HTTPException(400, str(e)) from None
    est = query.estimate(ds, req)
    limit = auth.row_limit(user)
    return {"request": req, **est, "row_limit": limit,
            "allowed": not (limit and est["rows"] is not None and est["rows"] > limit)}


@router.post("/jobs", status_code=201)
def submit(request: Request, body: dict = Body(...), user=Depends(require_user), con=Depends(get_db)):
    try:
        return jobs.submit(con, user, body, client_ip(request))
    except jobs.JobRejected as e:
        raise HTTPException(400, str(e)) from None


@router.get("/jobs")
def list_jobs(all: int = 0, user=Depends(require_user), con=Depends(get_db)):
    return jobs.list_for(con, user, bool(all))


@router.get("/jobs/{jid}")
def get_job(jid: str, user=Depends(require_user), con=Depends(get_db)):
    j = jobs.get(con, user, jid)
    if not j:
        raise HTTPException(404, "任务不存在")
    return j


@router.delete("/jobs/{jid}")
def cancel_job(request: Request, jid: str, user=Depends(require_user), con=Depends(get_db)):
    if not jobs.cancel(con, user, jid, client_ip(request)):
        raise HTTPException(409, "任务不存在或已结束")
    return {"ok": True}

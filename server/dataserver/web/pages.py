"""网页：登录、数据目录、导出、任务、账户、下载。"""
import time
from urllib.parse import quote

import duckdb
from fastapi import APIRouter, Depends, Form, Request
from fastapi.responses import FileResponse, PlainTextResponse, RedirectResponse, Response

from .. import auth, config, db, jobs, query
from ..catalog import CATALOG, sort_key, q_str
from .deps import check_csrf, client_ip, current_user, get_db, render, require_user

router = APIRouter()


def _safe_next(n: str | None) -> str:
    return n if n and n.startswith("/") and not n.startswith("//") else "/"


def _redirect(request: Request, url: str):
    if request.headers.get("hx-request"):
        return Response(status_code=204, headers={"HX-Redirect": url})
    return RedirectResponse(url, status_code=303)


# ---------------------------------------------------------------- 登录
@router.get("/login")
def login_page(request: Request, next: str = "/"):
    return render(request, "login.html", next=_safe_next(next), error=None)


@router.post("/login")
async def login(request: Request, username: str = Form(""), password: str = Form(""),
                next: str = Form("/"), con=Depends(get_db)):
    await check_csrf(request)
    ip = client_ip(request)
    key = f"{ip}|{username.lower()}"
    if auth.THROTTLE.blocked(key):
        return render(request, "login.html", 429, next=next, error="失败次数过多，请 5 分钟后再试")
    r = con.execute("SELECT id, password_hash, is_active, sess_ver FROM users WHERE username = ?",
                    (username.strip(),)).fetchone()
    if not r or not r["is_active"] or not auth.verify_password(r["password_hash"], password):
        auth.THROTTLE.fail(key)
        db.audit(con, r["id"] if r else None, "login.fail", username[:64], None, ip)
        return render(request, "login.html", 401, next=next, error="用户名或密码错误")
    auth.THROTTLE.ok(key)
    csrf = request.session.get("csrf")
    request.session.clear()
    request.session.update(uid=r["id"], ver=r["sess_ver"], csrf=csrf)
    con.execute("UPDATE users SET last_login = ? WHERE id = ?", (time.time(), r["id"]))
    db.audit(con, r["id"], "login", None, None, ip)
    return RedirectResponse(_safe_next(next), status_code=303)


@router.post("/logout")
async def logout(request: Request):
    await check_csrf(request)
    request.session.clear()
    return RedirectResponse("/login", status_code=303)


# ---------------------------------------------------------------- 数据目录
@router.get("/")
def catalog_page(request: Request, user=Depends(require_user)):
    visible = user.visible(CATALOG.datasets)
    groups: dict[str, list] = {}
    for ds in sorted(visible.values(), key=sort_key):
        groups.setdefault(ds["market_title"], []).append(ds)
    return render(request, "catalog.html", groups=groups, built_at=CATALOG.current()["built_at"])


def _dataset_or_404(user, name):
    ds = CATALOG.get(name)
    return ds if ds and user.can_access(ds) else None


@router.get("/d/{name:path}/sample")
def dataset_sample(request: Request, name: str, user=Depends(require_user)):
    ds = _dataset_or_404(user, name)
    if not ds:
        return PlainTextResponse("没有权限", 404)
    f = config.WAREHOUSE / ds["files"][-1]["path"]
    con = duckdb.connect()
    try:
        cur = con.execute(f"SELECT * FROM read_parquet({q_str(str(f))}) LIMIT 20")
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    finally:
        con.close()
    return render(request, "_sample.html", cols=cols, rows=rows, src=ds["files"][-1]["path"])


@router.get("/d/{name:path}")
def dataset_page(request: Request, name: str, user=Depends(require_user)):
    ds = _dataset_or_404(user, name)
    if not ds:
        return render(request, "error.html", 404, message="数据集不存在或没有权限")
    return render(request, "dataset.html", ds=ds)


# ---------------------------------------------------------------- 导出
def _form_to_raw(form) -> dict:
    return {
        "dataset": form.get("dataset"),
        "codes": form.get("codes", ""),
        "all_codes": form.get("all_codes") == "on",
        "start": form.get("start") or None,
        "end": form.get("end") or None,
        "fields": form.getlist("fields"),
        "split": form.get("split") or "none",
    }


@router.get("/export")
def export_page(request: Request, dataset: str | None = None, user=Depends(require_user)):
    visible = user.visible(CATALOG.datasets)
    options = sorted(visible.values(), key=sort_key)
    ds = visible.get(dataset) if dataset else None
    if ds is None and options:
        ds = next((d for d in options if d["date_col"] and d["code_col"]), options[0])
    return render(request, "export.html", options=options, ds=ds, quota=user.quota)


@router.post("/export/estimate")
async def export_estimate(request: Request, user=Depends(require_user)):
    raw = _form_to_raw(await request.form())
    try:
        ds, req = jobs.prepare(user, raw)
    except jobs.JobRejected as e:
        return render(request, "_estimate.html", error=str(e))
    est = query.estimate(ds, req)
    limit = auth.row_limit(user)
    over = bool(limit and est["rows"] is not None and est["rows"] > limit)
    return render(request, "_estimate.html", error=None, est=est, limit=limit, over=over, req=req)


@router.post("/export")
async def export_submit(request: Request, user=Depends(require_user), con=Depends(get_db)):
    raw = _form_to_raw(await request.form())
    try:
        j = jobs.submit(con, user, raw, client_ip(request))
    except jobs.JobRejected as e:
        return render(request, "_estimate.html", error=str(e))
    return _redirect(request, f"/jobs?new={j['id']}")


# ---------------------------------------------------------------- 任务
@router.get("/jobs")
def jobs_page(request: Request, all: int = 0, new: str | None = None, user=Depends(require_user),
              con=Depends(get_db)):
    rows = jobs.list_for(con, user, bool(all))
    return render(request, "jobs.html", jobs=rows, show_all=bool(all) and user.is_admin, new=new, now=time.time())


@router.get("/jobs/table")
def jobs_table(request: Request, all: int = 0, user=Depends(require_user), con=Depends(get_db)):
    rows = jobs.list_for(con, user, bool(all))
    return render(request, "_jobs_table.html", jobs=rows, show_all=bool(all) and user.is_admin, now=time.time())


@router.post("/jobs/{jid}/cancel")
def job_cancel(request: Request, jid: str, all: int = 0, user=Depends(require_user), con=Depends(get_db)):
    jobs.cancel(con, user, jid, client_ip(request))
    return jobs_table(request, all, user, con)


# ---------------------------------------------------------------- 下载
def _log_download(request, con, user, jid, name):
    rng = request.headers.get("range", "")
    if not rng or rng.startswith("bytes=0-"):
        db.audit(con, user.id, "download", f"{jid}/{name}", None, client_ip(request))


@router.get("/files/{jid}/{name}")
def download(request: Request, jid: str, name: str, con=Depends(get_db)):
    user = current_user(request, con)
    p = jobs.download_path(con, user, jid, name)
    if p is None:
        return PlainTextResponse("文件不存在、已过期或没有权限", 404)
    _log_download(request, con, user, jid, name)
    return FileResponse(p, filename=name, media_type="application/octet-stream")


@router.get("/internal/authz")
def authz(request: Request, con=Depends(get_db)):
    """Caddy forward_auth：校验 /files/<job>/<name> 的访问权限，通过后由 Caddy 直接发文件。"""
    uri = request.headers.get("x-forwarded-uri", "")
    parts = uri.split("?")[0].split("/")
    if len(parts) != 4 or parts[1] != "files":
        return PlainTextResponse("bad request", 400)
    user = current_user(request, con)
    from urllib.parse import unquote
    jid, name = unquote(parts[2]), unquote(parts[3])
    if jobs.download_path(con, user, jid, name) is None:
        return PlainTextResponse("文件不存在、已过期或没有权限", 404)
    _log_download(request, con, user, jid, name)
    return Response(status_code=200, headers={
        "X-Download-Name": quote(name)})


# ---------------------------------------------------------------- 账户
def _tokens(con, user):
    return con.execute("SELECT * FROM api_tokens WHERE user_id = ? AND revoked = 0 ORDER BY created_at DESC",
                       (user.id,)).fetchall()


@router.get("/account")
def account(request: Request, user=Depends(require_user), con=Depends(get_db)):
    return render(request, "account.html", tokens=_tokens(con, user), new_token=None, msg=None, now=time.time())


@router.post("/account/password")
async def change_password(request: Request, old: str = Form(""), new: str = Form(""), new2: str = Form(""),
                          user=Depends(require_user), con=Depends(get_db)):
    r = con.execute("SELECT password_hash FROM users WHERE id = ?", (user.id,)).fetchone()
    msg = None
    if not auth.verify_password(r["password_hash"], old):
        msg = "原密码不正确"
    elif new != new2:
        msg = "两次输入的新密码不一致"
    else:
        msg = auth.check_password_strength(new)
    if msg is None:
        with db.tx(con):
            con.execute("UPDATE users SET password_hash = ?, sess_ver = sess_ver + 1 WHERE id = ?",
                        (auth.hash_password(new), user.id))
            db.audit(con, user.id, "password.change", None, None, client_ip(request))
        request.session["ver"] = user.sess_ver + 1
        msg = "密码已修改"
    return render(request, "account.html", tokens=_tokens(con, user), new_token=None, msg=msg, now=time.time())


@router.post("/account/tokens")
async def create_token(request: Request, name: str = Form("default"), days: int = Form(180),
                       user=Depends(require_user), con=Depends(get_db)):
    tok, prefix, h = auth.new_token()
    exp = time.time() + days * 86400 if days > 0 else None
    with db.tx(con):
        con.execute("INSERT INTO api_tokens(user_id, name, prefix, token_hash, created_at, expires_at) "
                    "VALUES (?,?,?,?,?,?)", (user.id, name.strip()[:64] or "default", prefix, h, time.time(), exp))
        db.audit(con, user.id, "token.create", prefix, None, client_ip(request))
    return render(request, "account.html", tokens=_tokens(con, user), new_token=tok, msg=None, now=time.time())


@router.post("/account/tokens/{tid}/revoke")
def revoke_token(request: Request, tid: int, user=Depends(require_user), con=Depends(get_db)):
    con.execute("UPDATE api_tokens SET revoked = 1 WHERE id = ? AND user_id = ?", (tid, user.id))
    db.audit(con, user.id, "token.revoke", str(tid), None, client_ip(request))
    return RedirectResponse("/account", status_code=303)


# ---------------------------------------------------------------- 杂项
@router.get("/ca.crt")
def ca_cert():
    if not config.CA_CERT.is_file():
        return PlainTextResponse("未配置", 404)
    return FileResponse(config.CA_CERT, filename="dataserver-ca.crt", media_type="application/x-x509-ca-cert")


@router.get("/healthz")
def healthz():
    return {"ok": True}

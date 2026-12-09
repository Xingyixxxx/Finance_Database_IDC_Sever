"""Web 层公共部分：模板、过滤器、数据库连接、当前用户、CSRF。"""
import secrets
from datetime import datetime
from pathlib import Path

from fastapi import Depends, HTTPException, Request
from fastapi.templating import Jinja2Templates

from .. import auth, config, db
from ..query import SPLITS

PKG = Path(__file__).resolve().parents[1]
templates = Jinja2Templates(directory=str(PKG / "templates"))


def _dt(ts, fmt="%Y-%m-%d %H:%M"):
    if not ts:
        return ""
    return datetime.fromtimestamp(ts, config.TZ).strftime(fmt)


def _size(n):
    if n is None:
        return ""
    n = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


def _num(n):
    return "" if n is None else f"{n:,}"


templates.env.filters.update(dt=_dt, size=_size, num=_num)
templates.env.globals.update(site_name=config.SITE_NAME, levels=db.LEVELS, splits=SPLITS,
                             quota_fields=db.QUOTA_FIELDS, ttl_min=config.EXPORT_TTL_MIN)

STATUS = {"queued": "排队中", "running": "生成中", "done": "可下载", "failed": "失败",
          "cancelled": "已取消", "expired": "已过期"}
templates.env.globals["status_title"] = STATUS


class LoginRequired(Exception):
    pass


class Forbidden(Exception):
    pass


def get_db():
    con = db.connect()
    try:
        yield con
    finally:
        con.close()


def client_ip(request: Request) -> str:
    return request.client.host if request.client else ""


def csrf_token(request: Request) -> str:
    tok = request.session.get("csrf")
    if not tok:
        tok = secrets.token_urlsafe(24)
        request.session["csrf"] = tok
    return tok


def current_user(request: Request, con) -> auth.User | None:
    h = request.headers.get("authorization", "")
    if h.lower().startswith("bearer "):
        request.state.via_token = True
        return auth.user_from_token(con, h[7:].strip())
    uid = request.session.get("uid")
    if uid:
        u = auth.load_user(con, uid)
        if u and u.sess_ver == request.session.get("ver"):
            return u
        request.session.clear()
    return None


async def check_csrf(request: Request):
    if request.method in ("GET", "HEAD", "OPTIONS") or getattr(request.state, "via_token", False):
        return
    sent = request.headers.get("x-csrf-token")
    if not sent and "form" in request.headers.get("content-type", ""):
        sent = (await request.form()).get("csrf_token")
    if not sent or not secrets.compare_digest(str(sent), request.session.get("csrf", "")):
        raise HTTPException(403, "CSRF 校验失败，请刷新页面后重试")


async def require_user(request: Request, con=Depends(get_db)) -> auth.User:
    u = current_user(request, con)
    if u is None:
        raise LoginRequired()
    await check_csrf(request)
    request.state.user = u
    return u


async def require_admin(user: auth.User = Depends(require_user)) -> auth.User:
    if not user.is_admin:
        raise Forbidden()
    return user


def render(request: Request, name: str, status_code: int = 200, **ctx):
    ctx.setdefault("user", getattr(request.state, "user", None))
    ctx["csrf"] = csrf_token(request)
    ctx["public_url"] = config.PUBLIC_URL or str(request.base_url).rstrip("/")
    return templates.TemplateResponse(request, name, ctx, status_code=status_code)

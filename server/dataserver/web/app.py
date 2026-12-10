"""FastAPI 应用入口：uvicorn dataserver.web.app:app"""
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.sessions import SessionMiddleware

from .. import __version__, config, db
from ..catalog import CATALOG
from . import admin, api, pages, updates
from .deps import PKG, Forbidden, LoginRequired, render


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init()
    config.ensure_dirs()
    CATALOG.current()
    yield


app = FastAPI(title=config.SITE_NAME, version=__version__, lifespan=lifespan,
              docs_url="/api/docs", redoc_url=None, openapi_url="/api/openapi.json")
app.add_middleware(SessionMiddleware, secret_key=config.secret_key(), session_cookie="ds_session",
                   max_age=config.SESSION_DAYS * 86400, same_site="lax", https_only=config.COOKIE_SECURE)
app.mount("/static", StaticFiles(directory=str(PKG / "static")), name="static")
app.include_router(pages.router)
app.include_router(admin.router)
app.include_router(updates.router)
app.include_router(api.router)


def _is_api(request: Request) -> bool:
    return request.url.path.startswith("/api/") or request.headers.get("authorization", "").lower().startswith("bearer")


@app.exception_handler(LoginRequired)
async def _login_required(request: Request, exc):
    if _is_api(request):
        return JSONResponse({"detail": "未登录或 token 无效"}, status_code=401)
    if request.headers.get("hx-request"):
        return JSONResponse({}, status_code=401, headers={"HX-Redirect": "/login"})
    nxt = request.url.path + (f"?{request.url.query}" if request.url.query else "")
    return RedirectResponse(f"/login?next={nxt}", status_code=303)


@app.exception_handler(Forbidden)
async def _forbidden(request: Request, exc):
    if _is_api(request):
        return JSONResponse({"detail": "需要管理员权限"}, status_code=403)
    return render(request, "error.html", 403, message="需要管理员权限")


@app.exception_handler(HTTPException)
async def _http_error(request: Request, exc: HTTPException):
    if _is_api(request) or request.headers.get("hx-request"):
        return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
    return render(request, "error.html", exc.status_code, message=exc.detail)

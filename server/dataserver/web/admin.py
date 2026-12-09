"""管理后台：用户、等级与额度、数据集权限、目录刷新、审计。"""
import json
import time

from fastapi import APIRouter, Depends, Request
from fastapi.responses import RedirectResponse

from .. import auth, db
from ..catalog import CATALOG, sort_key
from .deps import client_ip, get_db, render, require_admin

router = APIRouter(prefix="/admin")
GB = 1024 ** 3


def _quota_from_form(form, allow_blank: bool) -> dict:
    """表单 → 额度 dict。字节类字段在表单里用 GB。allow_blank 时空值表示沿用等级默认。"""
    out = {}
    for key, _, _ in db.QUOTA_FIELDS:
        v = (form.get(f"q_{key}") or "").strip()
        if v == "":
            if not allow_blank:
                out[key] = 0
            continue
        n = float(v)
        out[key] = int(n * GB) if key == "max_bytes_per_day" else int(n)
    return out


def _tiers(con):
    return {r["name"]: {**dict(r), "levels": r["levels"].split(","), "quota": json.loads(r["quota"])}
            for r in con.execute("SELECT * FROM tiers ORDER BY name DESC")}


@router.get("")
def admin_home():
    return RedirectResponse("/admin/users", status_code=303)


# ---------------------------------------------------------------- 用户
def _users(con):
    return con.execute(
        "SELECT u.*, t.title AS tier_title, "
        "(SELECT count(*) FROM jobs j WHERE j.user_id = u.id) AS n_jobs "
        "FROM users u JOIN tiers t ON t.name = u.tier ORDER BY u.is_active DESC, u.username").fetchall()


@router.get("/users")
def users_page(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    return render(request, "admin/users.html", users=_users(con), tiers=_tiers(con), created=None, error=None)


@router.post("/users")
async def create_user(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    username = (f.get("username") or "").strip()
    pw = (f.get("password") or "").strip() or auth.random_password()
    tiers = _tiers(con)
    error = None
    if not username or len(username) > 32 or not username.replace("_", "").replace(".", "").replace("-", "").isalnum():
        error = "用户名只能包含字母、数字、下划线、点、横线，最长 32 位"
    elif f.get("tier") not in tiers:
        error = "等级不存在"
    elif con.execute("SELECT 1 FROM users WHERE username = ?", (username,)).fetchone():
        error = "用户名已存在"
    else:
        error = auth.check_password_strength(pw)
    if error:
        return render(request, "admin/users.html", 400, users=_users(con), tiers=tiers, created=None, error=error)
    with db.tx(con):
        con.execute("INSERT INTO users(username, password_hash, display_name, is_admin, tier, created_at) "
                    "VALUES (?,?,?,?,?,?)",
                    (username, auth.hash_password(pw), (f.get("display_name") or "").strip(),
                     1 if f.get("is_admin") == "on" else 0, f.get("tier"), time.time()))
        db.audit(con, admin.id, "user.create", username, {"tier": f.get("tier")}, client_ip(request))
    return render(request, "admin/users.html", users=_users(con), tiers=tiers,
                  created={"username": username, "password": pw}, error=None)


def _user_page(request, con, uid, msg=None, new_password=None, status=200):
    u = con.execute("SELECT * FROM users WHERE id = ?", (uid,)).fetchone()
    if not u:
        return render(request, "error.html", 404, message="用户不存在")
    tiers = _tiers(con)
    tier = tiers[u["tier"]]
    overrides = {r["dataset"]: bool(r["allow"]) for r in
                 con.execute("SELECT dataset, allow FROM user_datasets WHERE user_id = ?", (uid,))}
    groups: dict[str, list] = {}
    for ds in sorted(CATALOG.datasets.values(), key=sort_key):
        default = ds["level"] in tier["levels"]
        groups.setdefault(ds["market_title"], []).append({
            "name": ds["name"], "title": ds["title"], "level": ds["level"], "default": default,
            "checked": overrides.get(ds["name"], default), "override": ds["name"] in overrides})
    return render(request, "admin/user.html", status, u=u, tiers=tiers, tier=tier,
                  quota=json.loads(u["quota"] or "{}"), groups=groups, msg=msg, new_password=new_password)


@router.get("/users/{uid}")
def user_page(request: Request, uid: int, admin=Depends(require_admin), con=Depends(get_db)):
    return _user_page(request, con, uid)


@router.post("/users/{uid}")
async def save_user(request: Request, uid: int, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    tiers = _tiers(con)
    tier = f.get("tier")
    if tier not in tiers:
        return _user_page(request, con, uid, msg="等级不存在", status=400)
    is_admin = f.get("is_admin") == "on"
    is_active = f.get("is_active") == "on"
    if uid == admin.id and (not is_admin or not is_active):
        return _user_page(request, con, uid, msg="不能取消自己的管理员身份或停用自己", status=400)
    quota = _quota_from_form(f, allow_blank=True)
    checked = set(f.getlist("ds"))
    levels = tiers[tier]["levels"]
    with db.tx(con):
        old = con.execute("SELECT is_active FROM users WHERE id = ?", (uid,)).fetchone()
        con.execute("UPDATE users SET display_name = ?, tier = ?, is_admin = ?, is_active = ?, quota = ?, "
                    "sess_ver = sess_ver + ? WHERE id = ?",
                    ((f.get("display_name") or "").strip(), tier, int(is_admin), int(is_active),
                     json.dumps(quota), 1 if (old and old["is_active"] and not is_active) else 0, uid))
        con.execute("DELETE FROM user_datasets WHERE user_id = ?", (uid,))
        for ds in CATALOG.datasets.values():
            want, default = ds["name"] in checked, ds["level"] in levels
            if want != default:
                con.execute("INSERT INTO user_datasets(user_id, dataset, allow) VALUES (?,?,?)",
                            (uid, ds["name"], int(want)))
        db.audit(con, admin.id, "user.update", str(uid),
                 {"tier": tier, "is_admin": is_admin, "is_active": is_active, "quota": quota,
                  "datasets": sorted(checked)}, client_ip(request))
    return _user_page(request, con, uid, msg="已保存")


@router.post("/users/{uid}/password")
async def reset_password(request: Request, uid: int, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    pw = (f.get("password") or "").strip() or auth.random_password()
    err = auth.check_password_strength(pw)
    if err:
        return _user_page(request, con, uid, msg=err, status=400)
    with db.tx(con):
        con.execute("UPDATE users SET password_hash = ?, sess_ver = sess_ver + 1 WHERE id = ?",
                    (auth.hash_password(pw), uid))
        con.execute("UPDATE api_tokens SET revoked = 1 WHERE user_id = ?", (uid,))
        db.audit(con, admin.id, "user.reset_password", str(uid), None, client_ip(request))
    return _user_page(request, con, uid, msg="密码已重置，该用户的会话和 API token 已全部失效", new_password=pw)


# ---------------------------------------------------------------- 等级
@router.get("/tiers")
def tiers_page(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    return render(request, "admin/tiers.html", tiers=_tiers(con), msg=None)


@router.post("/tiers/{name}")
async def save_tier(request: Request, name: str, admin=Depends(require_admin), con=Depends(get_db)):
    f = await request.form()
    levels = [lv for lv in db.LEVELS if f.get(f"lv_{lv}") == "on"]
    quota = _quota_from_form(f, allow_blank=False)
    with db.tx(con):
        con.execute("UPDATE tiers SET title = ?, levels = ?, quota = ? WHERE name = ?",
                    ((f.get("title") or name).strip(), ",".join(levels), json.dumps(quota), name))
        db.audit(con, admin.id, "tier.update", name, {"levels": levels, "quota": quota}, client_ip(request))
    return render(request, "admin/tiers.html", tiers=_tiers(con), msg=f"已保存「{f.get('title') or name}」")


# ---------------------------------------------------------------- 目录与审计
@router.get("/catalog")
def catalog_admin(request: Request, admin=Depends(require_admin)):
    cat = CATALOG.current()
    return render(request, "admin/catalog.html", cat=cat,
                  datasets=sorted(cat["datasets"].values(), key=sort_key), msg=None)


@router.post("/catalog/refresh")
def catalog_refresh(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    t0 = time.time()
    cat = CATALOG.refresh()
    db.audit(con, admin.id, "catalog.refresh", None, {"datasets": len(cat["datasets"])}, client_ip(request))
    return render(request, "admin/catalog.html", cat=cat,
                  datasets=sorted(cat["datasets"].values(), key=sort_key),
                  msg=f"已刷新：{len(cat['datasets'])} 个数据集，用时 {time.time() - t0:.1f} 秒")


@router.get("/audit")
def audit_page(request: Request, admin=Depends(require_admin), con=Depends(get_db)):
    rows = con.execute("SELECT a.*, u.username FROM audit a LEFT JOIN users u ON u.id = a.user_id "
                       "ORDER BY a.id DESC LIMIT 500").fetchall()
    return render(request, "admin/audit.html", rows=rows)

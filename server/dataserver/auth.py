"""密码、API token、用户加载、数据集权限、额度。"""
import hashlib
import json
import secrets
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError

_ph = PasswordHasher()

TOKEN_PREFIX = "tsdb_"


def hash_password(pw: str) -> str:
    return _ph.hash(pw)


def verify_password(hashed: str, pw: str) -> bool:
    try:
        return _ph.verify(hashed, pw)
    except (VerificationError, InvalidHashError):
        return False


def check_password_strength(pw: str) -> str | None:
    if len(pw) < 8:
        return "密码至少 8 位"
    return None


def random_password() -> str:
    return secrets.token_urlsafe(12)


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def new_token() -> tuple[str, str, str]:
    """返回 (明文 token, 显示用前缀, 哈希)。明文只在创建时显示一次。"""
    t = TOKEN_PREFIX + secrets.token_urlsafe(32)
    return t, t[:12], token_hash(t)


@dataclass
class User:
    id: int
    username: str
    display_name: str
    is_admin: bool
    tier: str
    tier_title: str
    levels: set[str]
    quota: dict
    sess_ver: int
    overrides: dict[str, bool] = field(default_factory=dict)

    @property
    def label(self) -> str:
        return self.display_name or self.username

    def can_access(self, ds: dict) -> bool:
        if self.is_admin:
            return True
        if ds["name"] in self.overrides:
            return self.overrides[ds["name"]]
        return ds["level"] in self.levels

    def visible(self, datasets: dict) -> dict:
        return {k: v for k, v in datasets.items() if self.can_access(v)}


def load_user(con, user_id: int) -> User | None:
    r = con.execute(
        "SELECT u.*, t.title AS tier_title, t.levels, t.quota AS tier_quota "
        "FROM users u JOIN tiers t ON t.name = u.tier WHERE u.id = ? AND u.is_active = 1",
        (user_id,),
    ).fetchone()
    if not r:
        return None
    quota = json.loads(r["tier_quota"])
    quota.update({k: v for k, v in json.loads(r["quota"] or "{}").items() if v is not None})
    ov = {d: bool(a) for d, a in con.execute(
        "SELECT dataset, allow FROM user_datasets WHERE user_id = ?", (user_id,))}
    return User(id=r["id"], username=r["username"], display_name=r["display_name"],
                is_admin=bool(r["is_admin"]), tier=r["tier"], tier_title=r["tier_title"],
                levels=set(filter(None, r["levels"].split(","))), quota=quota,
                sess_ver=r["sess_ver"], overrides=ov)


def user_from_token(con, token: str) -> User | None:
    r = con.execute(
        "SELECT id, user_id, expires_at FROM api_tokens WHERE token_hash = ? AND revoked = 0",
        (token_hash(token),),
    ).fetchone()
    if not r or (r["expires_at"] and r["expires_at"] < time.time()):
        return None
    con.execute("UPDATE api_tokens SET last_used = ? WHERE id = ?", (time.time(), r["id"]))
    return load_user(con, r["user_id"])


class LoginThrottle:
    """同一 IP+用户名 5 分钟内失败 5 次即暂时锁定。"""

    def __init__(self, limit: int = 5, window: float = 300):
        self.limit, self.window = limit, window
        self.fails: dict[str, deque] = defaultdict(deque)

    def _prune(self, key):
        q = self.fails[key]
        while q and q[0] < time.time() - self.window:
            q.popleft()
        return q

    def blocked(self, key: str) -> bool:
        return len(self._prune(key)) >= self.limit

    def fail(self, key: str):
        self._prune(key).append(time.time())

    def ok(self, key: str):
        self.fails.pop(key, None)


THROTTLE = LoginThrottle()


def today_start(tz) -> float:
    from datetime import datetime
    now = datetime.now(tz)
    return now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


def check_submit_quota(con, user: User, req_span_days: int, tz) -> str | None:
    """提交前检查（行数在估算/执行时检查）。返回错误信息或 None。"""
    if user.is_admin:
        return None
    q = user.quota
    if q.get("max_span_days") and req_span_days > q["max_span_days"]:
        return f"时间跨度 {req_span_days} 天，超过上限 {q['max_span_days']} 天"
    t0 = today_start(tz)
    n_today, bytes_today = con.execute(
        "SELECT count(*), coalesce(sum(bytes), 0) FROM jobs WHERE user_id = ? AND created_at >= ?",
        (user.id, t0)).fetchone()
    if q.get("max_jobs_per_day") and n_today >= q["max_jobs_per_day"]:
        return f"今日任务数已达上限 {q['max_jobs_per_day']} 个"
    if q.get("max_bytes_per_day") and bytes_today >= q["max_bytes_per_day"]:
        return "今日导出量已达上限"
    active = con.execute(
        "SELECT count(*) FROM jobs WHERE user_id = ? AND status IN ('queued', 'running')",
        (user.id,)).fetchone()[0]
    if q.get("max_queued") and active >= q["max_queued"]:
        return f"同时排队/运行的任务最多 {q['max_queued']} 个，请等前面的完成"
    return None


def row_limit(user: User) -> int:
    return 0 if user.is_admin else int(user.quota.get("max_rows_per_job") or 0)

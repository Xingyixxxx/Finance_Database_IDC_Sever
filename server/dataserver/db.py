"""SQLite 元数据库：用户、等级、权限、API token、导出任务、审计日志、数据更新（密钥/运行记录/设置）。"""
import json
import sqlite3
import time
from contextlib import contextmanager

from . import config

GB = 1024 ** 3

# 额度字段：(键, 中文名, 说明)。0 表示不限。
QUOTA_FIELDS = [
    ("max_rows_per_job", "单任务最大行数", "行"),
    ("max_span_days", "单任务最大时间跨度", "天"),
    ("max_jobs_per_day", "每日任务数", "个"),
    ("max_bytes_per_day", "每日导出量", "字节"),
    ("max_queued", "同时排队/运行任务数", "个"),
]

LEVELS = {"basic": "基础数据", "premium": "高频数据"}

DEFAULT_TIERS = [
    ("standard", "标准用户", "basic", {
        "max_rows_per_job": 1_000_000, "max_span_days": 0, "max_jobs_per_day": 50,
        "max_bytes_per_day": 5 * GB, "max_queued": 3}),
    ("advanced", "高级用户", "basic,premium", {
        "max_rows_per_job": 50_000_000, "max_span_days": 0, "max_jobs_per_day": 500,
        "max_bytes_per_day": 50 * GB, "max_queued": 10}),
]

SCHEMA = """
CREATE TABLE IF NOT EXISTS tiers(
    name TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    levels TEXT NOT NULL,            -- 逗号分隔：basic,premium
    quota TEXT NOT NULL              -- JSON
);
CREATE TABLE IF NOT EXISTS users(
    id INTEGER PRIMARY KEY,
    username TEXT UNIQUE NOT NULL COLLATE NOCASE,
    password_hash TEXT NOT NULL,
    display_name TEXT NOT NULL DEFAULT '',
    is_admin INTEGER NOT NULL DEFAULT 0,
    tier TEXT NOT NULL DEFAULT 'standard' REFERENCES tiers(name),
    is_active INTEGER NOT NULL DEFAULT 1,
    quota TEXT NOT NULL DEFAULT '{}', -- 个人额度覆盖（JSON，缺省沿用等级）
    sess_ver INTEGER NOT NULL DEFAULT 1, -- 改密码/停用时 +1，使旧会话失效
    created_at REAL NOT NULL,
    last_login REAL
);
CREATE TABLE IF NOT EXISTS user_datasets(  -- 相对等级默认值的个人增减
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    dataset TEXT NOT NULL,
    allow INTEGER NOT NULL,
    PRIMARY KEY(user_id, dataset)
);
CREATE TABLE IF NOT EXISTS api_tokens(
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    prefix TEXT NOT NULL,
    token_hash TEXT UNIQUE NOT NULL,
    created_at REAL NOT NULL,
    expires_at REAL,
    last_used REAL,
    revoked INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS jobs(
    id TEXT PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id),
    dataset TEXT NOT NULL,
    request TEXT NOT NULL,           -- JSON（规范化后的请求）
    status TEXT NOT NULL,            -- queued/running/done/failed/cancelled/expired
    cancel INTEGER NOT NULL DEFAULT 0,
    rows INTEGER,
    bytes INTEGER,
    files TEXT,                      -- JSON: [{name, bytes, sha256, rows}]
    error TEXT,
    created_at REAL NOT NULL,
    started_at REAL,
    finished_at REAL,
    expires_at REAL
);
CREATE INDEX IF NOT EXISTS jobs_status ON jobs(status, created_at);
CREATE INDEX IF NOT EXISTS jobs_user ON jobs(user_id, created_at);
CREATE TABLE IF NOT EXISTS audit(
    id INTEGER PRIMARY KEY,
    ts REAL NOT NULL,
    user_id INTEGER,
    action TEXT NOT NULL,
    target TEXT,
    detail TEXT,
    ip TEXT
);
CREATE INDEX IF NOT EXISTS audit_ts ON audit(ts);
CREATE TABLE IF NOT EXISTS tushare_keys(     -- 数据更新用的 Tushare 密钥（仅管理员可见末 4 位）
    id INTEGER PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    token TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    rate INTEGER NOT NULL DEFAULT 480,       -- 每个接口每分钟上限（探测/运行中会按实际情况自动下调）
    note TEXT NOT NULL DEFAULT '',
    probe TEXT,                              -- JSON：探测结果（caps/_rate/_floor/detail/ms）
    checked_at REAL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS update_runs(
    id INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,                      -- update（增量）/ fetch（指定数据集补拉）
    trigger TEXT NOT NULL,                   -- schedule / manual
    slot TEXT,                               -- 定时任务的时间点，如 2026-12-10 18:30（防重复）
    args TEXT NOT NULL,                      -- JSON
    status TEXT NOT NULL,                    -- queued/running/done/partial/failed/cancelled
    cancel INTEGER NOT NULL DEFAULT 0,
    user_id INTEGER,
    created_at REAL NOT NULL,
    started_at REAL,
    finished_at REAL,
    rc INTEGER,
    summary TEXT,                            -- JSON：各数据集行数/状态、调用次数
    error TEXT,
    log_path TEXT
);
CREATE INDEX IF NOT EXISTS update_runs_status ON update_runs(status, id);
CREATE UNIQUE INDEX IF NOT EXISTS update_runs_slot ON update_runs(slot) WHERE slot IS NOT NULL;
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


def connect() -> sqlite3.Connection:
    config.ensure_dirs()
    con = sqlite3.connect(config.DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA foreign_keys=ON")
    con.execute("PRAGMA busy_timeout=30000")
    return con


@contextmanager
def tx(con: sqlite3.Connection):
    con.execute("BEGIN IMMEDIATE")
    try:
        yield con
    except BaseException:
        con.execute("ROLLBACK")
        raise
    con.execute("COMMIT")


def init() -> None:
    con = connect()
    try:
        con.executescript(SCHEMA)
        for name, title, levels, quota in DEFAULT_TIERS:
            con.execute("INSERT OR IGNORE INTO tiers(name, title, levels, quota) VALUES (?,?,?,?)",
                        (name, title, levels, json.dumps(quota)))
    finally:
        con.close()


def audit(con, user_id, action: str, target: str | None = None, detail=None, ip: str | None = None):
    con.execute("INSERT INTO audit(ts, user_id, action, target, detail, ip) VALUES (?,?,?,?,?,?)",
                (time.time(), user_id, action, target,
                 json.dumps(detail, ensure_ascii=False) if detail is not None else None, ip))


def get_setting(con, key: str, default=None):
    r = con.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
    return json.loads(r["value"]) if r else default


def set_setting(con, key: str, value) -> None:
    con.execute("INSERT INTO settings(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, json.dumps(value, ensure_ascii=False)))

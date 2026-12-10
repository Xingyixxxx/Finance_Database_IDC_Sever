"""数据更新服务：按计划或手动触发，运行 pipeline（python -m tsdb …）更新 warehouse，记录到 update_runs。

运行：python -m dataserver.updater     （compose 里的 updater 服务；只有它以读写方式挂载 warehouse）

- 密钥存在 meta.db 的 tushare_keys 表；每次运行前写成 keys.json（权限 600）交给 pipeline，pipeline 按权限和限频分工。
- 计划（settings.update）：每天若干时间点；只在交易日（下午的时间点看当天，上午的看前一天）。
- 同一时间只运行一个任务；运行中可取消（先 SIGINT 让 pipeline 把已拉数据落盘，超时再 SIGTERM）。
- 结束后自动重新扫描数据目录，网页即可看到新数据。
"""
import json
import logging
import os
import re
import signal
import subprocess
import sys
import time
from datetime import date, datetime, timedelta

import duckdb

from . import config, db
from .catalog import CATALOG, load_specs

log = logging.getLogger("dataserver.updater")

UPD_DIR = config.DATA_DIR / "updater"
KEYS_FILE = UPD_DIR / "keys.json"
LOG_DIR = UPD_DIR / "logs"
PIPELINE_LOGS = UPD_DIR / "pipeline_logs"
POLL_S = 10
LOG_KEEP_DAYS = 90

DEFAULT_SETTINGS = {
    "enabled": False,          # 切换到服务器之前保持关闭；管理页面里打开
    "times": ["18:30", "08:30"],
    "days": 10,                # 每次回看的自然日数（重叠部分合并时去重）
    "groups": [],              # 空 = 全部数据组
    "trading_days_only": True,
    "parallel": 8,             # 同时拉几个数据集（不同接口各自限速）
}


# ---------------------------------------------------------------- 设置与清单
def settings(con) -> dict:
    return {**DEFAULT_SETTINGS, **(db.get_setting(con, "update", {}) or {})}


def save_settings(con, s: dict) -> None:
    db.set_setting(con, "update", {k: s[k] for k in DEFAULT_SETTINGS if k in s})


def groups() -> list[tuple[str, list[str]]]:
    """[(组名, [数据集…])]，按清单顺序。"""
    out: dict[str, list[str]] = {}
    for s in load_specs():
        out.setdefault(s.group, []).append(s.name)
    return list(out.items())


def keys(con, enabled_only=True) -> list[dict]:
    q = "SELECT * FROM tushare_keys" + (" WHERE enabled = 1" if enabled_only else "") + " ORDER BY id"
    out = []
    for r in con.execute(q):
        k = dict(r)
        k["probe"] = json.loads(k["probe"]) if k["probe"] else None
        out.append(k)
    return out


def write_keys_file(con) -> int:
    """把启用的密钥写成 pipeline 用的 keys.json（600）。返回密钥个数。"""
    UPD_DIR.mkdir(parents=True, exist_ok=True)
    data = []
    for k in keys(con):
        p = k["probe"] or {}
        data.append({"name": k["name"], "token": k["token"], "rate": k["rate"],
                     "caps": p.get("caps", {}), "_rate": p.get("_rate", {}), "_floor": p.get("_floor", {})})
    tmp = KEYS_FILE.with_suffix(".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, KEYS_FILE)
    return len(data)


def pipeline_env(con=None) -> dict:
    env = dict(os.environ)
    env.update({"TSDB_WH": str(config.WAREHOUSE), "TSDB_LOGS": str(PIPELINE_LOGS),
                "TSDB_TMP": str(UPD_DIR / "tmp"), "TSDB_KEYS_FILE": str(KEYS_FILE),
                "PYTHONUNBUFFERED": "1"})
    pipe = str(config.PIPELINE_DATASETS.parent.parent)   # …/pipeline
    env["PYTHONPATH"] = pipe + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    if con is not None:
        env["TSDB_PARALLEL"] = str(settings(con)["parallel"])
    return env


# ---------------------------------------------------------------- 交易日与计划
_cal: dict = {}


def trade_days() -> set[date]:
    f = config.WAREHOUSE / "meta" / "trade_cal.parquet"
    mt = f.stat().st_mtime if f.exists() else 0
    if _cal.get("mtime") != mt:
        rows = duckdb.sql(f"SELECT cal_date FROM read_parquet('{f}') WHERE exchange = 'SSE' AND is_open = 1"
                          ).fetchall() if mt else []
        _cal.update(mtime=mt, days={r[0] for r in rows})
    return _cal["days"]


def due_slot(con, s: dict, now: datetime) -> str | None:
    """到点且本时间点还没排过的计划任务 → 时间点字符串；宽限 3 小时（停机后补跑）。"""
    if not s["enabled"]:
        return None
    for t in s["times"]:
        try:
            hh, mm = (int(x) for x in t.split(":"))
        except ValueError:
            continue
        at = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if not (at <= now < at + timedelta(hours=3)):
            continue
        ref = at.date() if hh >= 12 else at.date() - timedelta(days=1)
        days = trade_days()
        if s["trading_days_only"] and days and ref not in days:
            continue
        slot = at.strftime("%Y-%m-%d %H:%M")
        if not con.execute("SELECT 1 FROM update_runs WHERE slot = ?", (slot,)).fetchone():
            return slot
    return None


def enqueue(con, kind: str, trigger: str, args: dict, user_id=None, slot=None) -> int:
    return con.execute("INSERT INTO update_runs(kind, trigger, slot, args, status, user_id, created_at) "
                       "VALUES (?,?,?,?, 'queued', ?, ?)",
                       (kind, trigger, slot, json.dumps(args, ensure_ascii=False), user_id, time.time())).lastrowid


def busy(con) -> bool:
    return con.execute("SELECT 1 FROM update_runs WHERE status IN ('queued','running')").fetchone() is not None


# ---------------------------------------------------------------- 日志解析
RE_START = re.compile(r"INFO (\S+)：共 (\d+) 个任务，已完成 (\d+)，待拉 (\d+)")
RE_PROG = re.compile(r"INFO (\S+) 进度 (\d+)/(\d+)，(\d+) 行，(\d+) 任务/分钟，预计还需 (\d+) 分钟")
RE_DONE = re.compile(r"== (\S+) 完成，本次 (\S+) 行")
RE_FAIL = re.compile(r"== (\S+) 失败")
RE_QUOTA = re.compile(r"== (\S+) 当日额度用完：(.*)")
RE_SNAP = re.compile(r"INFO 快照 (\S+)：(\d+) 行")
RE_ALL = re.compile(r"== 全部结束，调用 (\d+) 次；按密钥：(.*)")
RE_SLOW = re.compile(r"密钥 (\S+) 调 (\S+) 超频，降到 (\d+) 次/分钟")


def parse_log(path) -> dict:
    ds: dict[str, dict] = {}
    out = {"datasets": ds, "calls": None, "by_key": {}, "warnings": 0, "errors": 0, "slowdowns": {}}
    if not path or not os.path.exists(path):
        return out
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if " WARNING " in line:
                out["warnings"] += 1
                if m := RE_SLOW.search(line):
                    out["slowdowns"][f"{m[1]} · {m[2]}"] = int(m[3])
            if " ERROR " in line:
                out["errors"] += 1
            if m := RE_START.search(line):
                ds[m[1]] = {"status": "running", "todo": int(m[4]), "done": 0, "rows": 0, "eta": None}
            elif m := RE_PROG.search(line):
                d = ds.setdefault(m[1], {"status": "running"})
                d.update(done=int(m[2]), todo=int(m[3]), rows=int(m[4]), speed=int(m[5]), eta=int(m[6]))
            elif m := RE_SNAP.search(line):
                ds[m[1]] = {"status": "done", "rows": int(m[2])}
            elif m := RE_DONE.search(line):
                d = ds.setdefault(m[1], {})
                d.update(status="done", rows=int(m[2]) if m[2].isdigit() else d.get("rows", 0), eta=None)
                d["done"] = d.get("todo", d.get("done"))
            elif m := RE_FAIL.search(line):
                ds.setdefault(m[1], {})["status"] = "failed"
            elif m := RE_QUOTA.search(line):
                ds.setdefault(m[1], {}).update(status="quota", error=m[2][:200])
            elif m := RE_ALL.search(line):
                out["calls"] = int(m[1])
                out["by_key"] = dict(x.rsplit(" ", 1) for x in m[2].split("，") if " " in x)
    out["rows"] = sum(d.get("rows") or 0 for d in ds.values())
    return out


def log_tail(path, n=200) -> str:
    if not path or not os.path.exists(path):
        return ""
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        f.seek(max(0, size - 200_000))
        lines = f.read().decode("utf-8", errors="replace").splitlines()
    return "\n".join(lines[-n:])


# ---------------------------------------------------------------- 执行
def command(run: dict) -> list[str]:
    args = json.loads(run["args"])
    if run["kind"] == "update":
        return [sys.executable, "-m", "tsdb", "update", *args.get("groups", []), "--days", str(args.get("days", 10))]
    if run["kind"] == "fetch":
        cmd = [sys.executable, "-m", "tsdb", "fetch", *args["names"]]
        if args.get("start"):
            cmd += ["--start", args["start"]]
        return cmd
    raise ValueError(run["kind"])


def execute(con, run: dict) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    rid = run["id"]
    path = LOG_DIR / f"run_{rid}_{datetime.now():%Y%m%d_%H%M}.log"
    n_keys = write_keys_file(con)
    con.execute("UPDATE update_runs SET status='running', started_at=?, log_path=? WHERE id=?",
                (time.time(), str(path), rid))
    if not n_keys:
        _finish(con, rid, "failed", None, path, "没有启用的密钥，请先在「数据更新」页面添加")
        return
    cmd = command(run)
    log.info("运行 #%d：%s", rid, " ".join(cmd[1:]))
    with open(path, "ab") as out:
        out.write(f"# {' '.join(cmd[1:])}\n# 密钥 {n_keys} 个\n".encode())
        out.flush()
        proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, env=pipeline_env(con),
                                start_new_session=True)
        sent_int = sent_term = None
        last_sum = 0.0
        while proc.poll() is None:
            time.sleep(3)
            cancel = con.execute("SELECT cancel FROM update_runs WHERE id=?", (rid,)).fetchone()[0]
            if cancel and sent_int is None:
                log.info("运行 #%d：收到取消，通知 pipeline 落盘后退出", rid)
                os.killpg(proc.pid, signal.SIGINT)
                sent_int = time.time()
            elif sent_int and not sent_term and time.time() - sent_int > 90:
                os.killpg(proc.pid, signal.SIGTERM)
                sent_term = time.time()
            elif sent_term and time.time() - sent_term > 30:
                os.killpg(proc.pid, signal.SIGKILL)
            if time.time() - last_sum > 15:
                con.execute("UPDATE update_runs SET summary=? WHERE id=?",
                            (json.dumps(parse_log(path), ensure_ascii=False), rid))
                last_sum = time.time()
    rc = proc.returncode
    summary = parse_log(path)
    bad = [n for n, d in summary["datasets"].items() if d.get("status") in ("failed", "quota")]
    if sent_int:
        status = "cancelled"
    elif rc != 0:
        status = "failed"
    else:
        status = "partial" if bad else "done"
    err = (f"{len(bad)} 个数据集未完成：" + "、".join(bad[:8])) if bad else (None if rc == 0 else f"退出码 {rc}")
    _finish(con, rid, status, rc, path, err, summary)


def _finish(con, rid, status, rc, path, error=None, summary=None):
    con.execute("UPDATE update_runs SET status=?, rc=?, finished_at=?, error=?, summary=? WHERE id=?",
                (status, rc, time.time(), error,
                 json.dumps(summary or parse_log(path), ensure_ascii=False), rid))
    log.info("运行 #%d 结束：%s %s", rid, status, error or "")
    if status in ("done", "partial", "cancelled"):
        try:
            t0 = time.time()
            cat = CATALOG.refresh()
            log.info("已重新扫描目录：%d 个数据集，%.1f 秒", len(cat["datasets"]), time.time() - t0)
        except Exception:  # noqa: BLE001
            log.exception("重新扫描目录失败")


def prune_logs() -> None:
    cut = time.time() - LOG_KEEP_DAYS * 86400
    for d in (LOG_DIR, PIPELINE_LOGS):
        for f in d.glob("*.log") if d.exists() else []:
            if f.stat().st_mtime < cut:
                f.unlink(missing_ok=True)


def claim(con):
    with db.tx(con):
        r = con.execute("SELECT * FROM update_runs WHERE status='queued' ORDER BY id LIMIT 1").fetchone()
        if r is None:
            return None
        if r["cancel"]:
            con.execute("UPDATE update_runs SET status='cancelled', finished_at=? WHERE id=?", (time.time(), r["id"]))
            return None
        return dict(r)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    db.init()
    config.ensure_dirs()
    for d in (UPD_DIR, LOG_DIR, PIPELINE_LOGS, UPD_DIR / "tmp"):
        d.mkdir(parents=True, exist_ok=True)
    con = db.connect()
    n = con.execute("UPDATE update_runs SET status='failed', error='服务重启，运行中断', finished_at=? "
                    "WHERE status='running'", (time.time(),)).rowcount
    if n:
        log.warning("重启前有 %d 个运行中的更新，已标记失败", n)
    running = {"on": True}
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: running.update(on=False))
    log.info("updater 启动：数据 %s", config.WAREHOUSE)
    last_prune = 0.0
    while running["on"]:
        if time.time() - last_prune > 86400:
            prune_logs()
            last_prune = time.time()
        s = settings(con)
        if (slot := due_slot(con, s, datetime.now(config.TZ).replace(tzinfo=None))) and not busy(con):
            rid = enqueue(con, "update", "schedule", {"groups": s["groups"], "days": s["days"]}, slot=slot)
            log.info("定时任务 %s 已排队（#%d）", slot, rid)
        run = claim(con)
        if run is None:
            time.sleep(POLL_S)
            continue
        try:
            execute(con, run)
        except Exception as e:  # noqa: BLE001
            log.exception("运行 #%d 出错", run["id"])
            _finish(con, run["id"], "failed", None, None, str(e)[:300])


if __name__ == "__main__":
    main()

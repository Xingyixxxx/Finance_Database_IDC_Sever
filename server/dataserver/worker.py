"""导出 worker：单进程串行执行任务，并清理过期文件。

运行：python -m dataserver.worker
"""
import hashlib
import json
import logging
import shutil
import signal
import threading
import time
import zipfile
from pathlib import Path

import duckdb

from . import auth, config, db, query
from .catalog import CATALOG, q_str

log = logging.getLogger("dataserver.worker")
POLL_S = 2
CLEAN_EVERY_S = 30


class Cancelled(Exception):
    pass


class JobError(Exception):
    pass


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(4 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def claim(con):
    return con.execute(
        "UPDATE jobs SET status = 'running', started_at = ? "
        "WHERE id = (SELECT id FROM jobs WHERE status = 'queued' AND cancel = 0 ORDER BY created_at LIMIT 1) "
        "RETURNING *", (time.time(),)).fetchone()


def _watch_cancel(job_id: str, duck: duckdb.DuckDBPyConnection, stop: threading.Event, flag: dict):
    con = db.connect()
    try:
        while not stop.wait(1):
            r = con.execute("SELECT cancel FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if r and r["cancel"]:
                flag["cancelled"] = True
                duck.interrupt()
                return
    finally:
        con.close()


def run_job(con, job) -> dict:
    req = json.loads(job["request"])
    ds = CATALOG.get(job["dataset"])
    if ds is None:
        raise JobError("数据集已不存在")
    user = auth.load_user(con, job["user_id"])
    if user is None or not user.can_access(ds):
        raise JobError("没有该数据集的权限")

    outdir = config.EXPORT_DIR / job["id"]
    outdir.mkdir(parents=True, exist_ok=True)
    duck = query.duck()
    stop, flag = threading.Event(), {"cancelled": False}
    watcher = threading.Thread(target=_watch_cancel, args=(job["id"], duck, stop, flag), daemon=True)
    watcher.start()
    try:
        sql = query.count_sql(ds, req)
        total = duck.execute(sql).fetchone()[0] if sql else 0
        limit = auth.row_limit(user)
        if limit and total > limit:
            raise JobError(f"结果 {total:,} 行，超过单任务上限 {limit:,} 行，请缩小代码或时间范围")
        sort = total <= config.SORT_MAX_ROWS
        slug = ds["name"].replace("/", "_")
        parts = []
        for label, s, e in query.periods(req):
            sel = query.select_sql(ds, req, s, e, sort)
            if sel is None:
                continue
            name = f"{slug}_{label}.parquet"
            tmp = outdir / f".{name}.part"
            n = duck.execute(
                f"COPY ({sel}) TO {q_str(str(tmp))} "
                f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)").fetchone()[0]
            if n == 0 and req["split"] != "none":
                tmp.unlink(missing_ok=True)
                continue
            tmp.rename(outdir / name)
            parts.append({"name": name, "rows": int(n)})
    except duckdb.InterruptException:
        if flag["cancelled"]:
            raise Cancelled() from None
        raise
    finally:
        stop.set()
        duck.close()

    for p in parts:
        f = outdir / p["name"]
        p["bytes"] = f.stat().st_size
        p["sha256"] = sha256(f)
    manifest = {
        "job_id": job["id"], "dataset": ds["name"], "title": ds["title"], "request": req,
        "rows": sum(p["rows"] for p in parts), "sorted": sort, "files": parts,
        "data_updated": ds["updated"], "generated_at": time.time(),
        "columns": [c for c in ds["columns"] if c["name"] in req["fields"]],
    }
    if len(parts) > 1:
        # 多个文件：打成一个 zip（Parquet 已压缩，zip 内不再压缩）
        zname = f"{slug}_{req['start'].replace('-', '')}_{req['end'].replace('-', '')}_{req['split']}.zip"
        zpath = outdir / zname
        with zipfile.ZipFile(zpath, "w", compression=zipfile.ZIP_STORED, allowZip64=True) as z:
            for p in parts:
                z.write(outdir / p["name"], p["name"])
            z.writestr("manifest.json", json.dumps(manifest, ensure_ascii=False, indent=2))
        for p in parts:
            (outdir / p["name"]).unlink()
        files = [{"name": zname, "rows": manifest["rows"], "bytes": zpath.stat().st_size, "sha256": sha256(zpath)}]
    else:
        files = parts
    (outdir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2))
    return {"rows": manifest["rows"], "bytes": sum(f["bytes"] for f in files), "files": files}


def process(con, job):
    jid = job["id"]
    log.info("开始 %s %s", jid, job["dataset"])
    t0 = time.time()
    try:
        res = run_job(con, job)
    except Cancelled:
        con.execute("UPDATE jobs SET status='cancelled', finished_at=? WHERE id=?", (time.time(), jid))
        shutil.rmtree(config.EXPORT_DIR / jid, ignore_errors=True)
        log.info("已取消 %s", jid)
        return
    except Exception as e:  # noqa: BLE001 — 任何错误都要落库，worker 不能退出
        msg = str(e) if isinstance(e, JobError) else f"{type(e).__name__}: {e}"
        con.execute("UPDATE jobs SET status='failed', error=?, finished_at=? WHERE id=?",
                    (msg[:2000], time.time(), jid))
        shutil.rmtree(config.EXPORT_DIR / jid, ignore_errors=True)
        log.warning("失败 %s：%s", jid, msg)
        return
    now = time.time()
    con.execute(
        "UPDATE jobs SET status='done', rows=?, bytes=?, files=?, finished_at=?, expires_at=? WHERE id=?",
        (res["rows"], res["bytes"], json.dumps(res["files"], ensure_ascii=False), now,
         now + config.EXPORT_TTL_MIN * 60, jid))
    log.info("完成 %s：%s 行，%.1f MB，%.1f 秒", jid, res["rows"], res["bytes"] / 1e6, now - t0)


def cleanup(con):
    now = time.time()
    for r in con.execute("SELECT id FROM jobs WHERE status='done' AND expires_at < ?", (now,)).fetchall():
        shutil.rmtree(config.EXPORT_DIR / r["id"], ignore_errors=True)
        con.execute("UPDATE jobs SET status='expired' WHERE id=?", (r["id"],))
    # 目录里没有对应「done/running」任务的残留，一并删除
    live = {r["id"] for r in con.execute("SELECT id FROM jobs WHERE status IN ('done','running')")}
    for d in config.EXPORT_DIR.iterdir():
        if d.is_dir() and d.name not in live:
            shutil.rmtree(d, ignore_errors=True)
    # 总量超限时，从最早完成的开始提前过期
    limit = config.EXPORT_DIR_MAX_GB * 1024 ** 3
    used = sum(f.stat().st_size for f in config.EXPORT_DIR.rglob("*") if f.is_file())
    if used > limit:
        for r in con.execute("SELECT id, bytes FROM jobs WHERE status='done' ORDER BY finished_at").fetchall():
            shutil.rmtree(config.EXPORT_DIR / r["id"], ignore_errors=True)
            con.execute("UPDATE jobs SET status='expired' WHERE id=?", (r["id"],))
            used -= r["bytes"] or 0
            if used <= limit:
                break


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    db.init()
    config.ensure_dirs()
    con = db.connect()
    n = con.execute("UPDATE jobs SET status='failed', error='服务重启，任务中断，请重新提交', finished_at=? "
                    "WHERE status='running'", (time.time(),)).rowcount
    if n:
        log.warning("重启前有 %d 个运行中的任务，已标记失败", n)
    running = {"on": True}
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: running.update(on=False))
    CATALOG.current()
    log.info("worker 启动：数据 %s，导出保留 %d 分钟", config.WAREHOUSE, config.EXPORT_TTL_MIN)
    last_clean = 0.0
    while running["on"]:
        if time.time() - last_clean > CLEAN_EVERY_S:
            cleanup(con)
            last_clean = time.time()
        con.execute("UPDATE jobs SET status='cancelled', finished_at=? WHERE status='queued' AND cancel=1",
                    (time.time(),))
        job = claim(con)
        if job is None:
            time.sleep(POLL_S)
            continue
        CATALOG.current()  # 目录有更新时自动重载
        process(con, job)


if __name__ == "__main__":
    main()

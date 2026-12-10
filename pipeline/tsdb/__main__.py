"""命令行入口。

  ./run.sh fetch cn_meta meta            按组或数据集名拉取（可多个，按顺序执行）
  ./run.sh fetch cn_stock/daily --start 20260901 --end 20261208
  ./run.sh compact cn_stock/min1         只做合并
  ./run.sh update                        每日增量：全部数据组只拉最近 10 天（重叠部分合并时去重）
  ./run.sh probe [token 文件…]           探测密钥能用哪些接口（缺省：全部已配置密钥）
  ./run.sh status                        任务统计
  ./run.sh list                          列出全部数据集
"""
import argparse
import logging
import sys
from datetime import date, datetime, timedelta

from . import config, store
from .client import Client, QuotaError
from .datasets import SPECS, select


def setup_logging():
    fn = config.LOGS / f"tsdb_{datetime.now():%Y%m%d}.log"
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        handlers=[logging.FileHandler(fn, encoding="utf-8"), logging.StreamHandler(sys.stdout)])
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def main():
    ap = argparse.ArgumentParser(prog="tsdb")
    sub = ap.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("fetch")
    f.add_argument("names", nargs="+")
    f.add_argument("--start")
    f.add_argument("--end")
    u = sub.add_parser("update")
    u.add_argument("names", nargs="*", help="默认全部数据组")
    u.add_argument("--days", type=int, default=10, help="回看自然日数")
    c = sub.add_parser("compact")
    c.add_argument("names", nargs="+")
    pr = sub.add_parser("probe")
    pr.add_argument("token_files", nargs="*")
    sub.add_parser("status")
    sub.add_parser("list")
    a = ap.parse_args()
    setup_logging()
    log = logging.getLogger("tsdb")

    if a.cmd == "list":
        for s in SPECS:
            print(f"{s.group:12s} {s.name:28s} {s.api:18s} {s.kind:12s} start={s.start}")
    elif a.cmd == "probe":
        import json
        from pathlib import Path
        from .keys import load_keys, mask, probe, summarize
        keys = ([{"name": Path(f).name, "token": Path(f).read_text().strip()} for f in a.token_files]
                or load_keys())
        for k in keys:
            r = probe(k["token"])
            print(json.dumps({"name": k["name"], "token": mask(k["token"]), "summary": summarize(r), **r},
                             ensure_ascii=False))
    elif a.cmd == "status":
        for row in store.State().summary():
            print(*row, sep="\t")
    elif a.cmd == "compact":
        for s in select(a.names):
            store.compact(s.name, list(s.unit), list(s.sort), s.mode)
    elif a.cmd == "update":
        a.start, a.end = (date.today() - timedelta(days=a.days)).strftime("%Y%m%d"), None
        a.names = a.names or list(dict.fromkeys(s.group for s in SPECS))
        a.cmd = "fetch"
    if a.cmd == "fetch":
        from concurrent.futures import ThreadPoolExecutor
        from .runner import run_spec
        client, state = Client(), store.State()
        specs = select(a.names)

        def one(s):
            try:
                n = run_spec(s, client, state, a.start, a.end)
                log.info("== %s 完成，本次 %s 行，累计调用 %d 次", s.name, n, client.calls)
            except QuotaError as e:
                log.error("== %s 当日额度用完：%s", s.name, e)
            except Exception:
                log.exception("== %s 失败", s.name)

        # 快照（基础信息）先顺序拉完，其他数据集依赖它们；其余并行，不同接口各自限速
        for s in [s for s in specs if s.kind == "snapshot"]:
            one(s)
        rest = [s for s in specs if s.kind != "snapshot"]
        with ThreadPoolExecutor(min(config.PARALLEL, max(len(rest), 1))) as ex:
            list(ex.map(one, rest))
        log.info("== 全部结束，调用 %d 次；按密钥：%s", client.calls,
                 "，".join(f"{k} {n}" for k, n in client.usage().items()) or "无")


if __name__ == "__main__":
    main()

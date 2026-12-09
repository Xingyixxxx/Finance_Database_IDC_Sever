"""路径、token、网络设置。数据根目录可用环境变量 TSDB_ROOT 覆盖（部署到服务器时用）。"""
import os
from pathlib import Path

ROOT = Path(os.environ.get("TSDB_ROOT", "/Volumes/XY/tushare_db"))
WH = ROOT / "warehouse"          # 正式数据
STAGING = WH / "_staging"        # 拉取中的暂存批次，合并后删除
STATE_DB = WH / "_state" / "state.db"
TMP = ROOT / "_tmp"              # DuckDB 溢写目录
LOGS = ROOT / "logs"
TOKEN_FILE = Path(os.environ.get("TSDB_TOKEN_FILE", Path.home() / ".config/tushare-db/token"))
RATE_PER_MIN = int(os.environ.get("TSDB_RATE", "480"))   # 每个接口每分钟
THREADS = int(os.environ.get("TSDB_THREADS", "8"))        # 每个数据集的并发线程
PARALLEL = int(os.environ.get("TSDB_PARALLEL", "4"))      # 同时拉几个数据集

DIRECT_HOSTS = ["api.waditu.com", ".waditu.com", ".tushare.pro", "tushare.pro"]


def setup_direct():
    """Tushare 请求不走本机 HTTP 代理（Clash 规则里也已设为 DIRECT）。"""
    for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy"):
        os.environ.pop(k, None)
    no = [x for x in os.environ.get("NO_PROXY", "").split(",") if x]
    os.environ["NO_PROXY"] = os.environ["no_proxy"] = ",".join(dict.fromkeys(no + DIRECT_HOSTS))


def token() -> str:
    return TOKEN_FILE.read_text().strip()


for p in (WH, STAGING, STATE_DB.parent, TMP, LOGS):
    p.mkdir(parents=True, exist_ok=True)

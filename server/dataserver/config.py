"""运行配置：全部来自环境变量，便于 Docker 部署。本地开发时默认指向仓库内的 warehouse。"""
import os
import secrets
from pathlib import Path
from zoneinfo import ZoneInfo

REPO = Path(__file__).resolve().parents[2]


def _path(name: str, default) -> Path:
    return Path(os.environ.get(name, str(default))).expanduser()


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _flag(name: str, default: bool = False) -> bool:
    v = os.environ.get(name)
    return default if v is None else v.strip().lower() in ("1", "true", "yes", "on")


# 数据：只读 Parquet 数据湖（布局见 pipeline/README.md）
WAREHOUSE = _path("DS_WAREHOUSE", REPO / "warehouse")
# 数据集定义：直接复用 pipeline 的 Spec 清单
PIPELINE_DATASETS = _path("DS_PIPELINE_DATASETS", REPO / "pipeline/tsdb/datasets.py")
# 数据集中文说明
CATALOG_DIR = _path("DS_CATALOG_DIR", REPO / "catalog")

# 服务自身的可写目录：SQLite、导出文件、DuckDB 临时文件
DATA_DIR = _path("DS_DATA_DIR", Path.home() / ".local/share/dataserver")
DB_PATH = DATA_DIR / "meta.db"
EXPORT_DIR = DATA_DIR / "exports"
TMP_DIR = DATA_DIR / "tmp"
CATALOG_CACHE = DATA_DIR / "catalog.json"
SECRET_FILE = DATA_DIR / "secret_key"
CA_CERT = _path("DS_CA_CERT", DATA_DIR / "certs/ca.crt")

SITE_NAME = os.environ.get("DS_SITE_NAME", "金融数据服务")
# 供页面里生成示例命令用，如 https://10.166.0.106:8090
PUBLIC_URL = os.environ.get("DS_PUBLIC_URL", "").rstrip("/")

EXPORT_TTL_MIN = _int("DS_EXPORT_TTL_MIN", 15)          # 导出文件保留分钟数
EXPORT_DIR_MAX_GB = _int("DS_EXPORT_DIR_MAX_GB", 200)    # 导出目录总量上限
SORT_MAX_ROWS = _int("DS_SORT_MAX_ROWS", 20_000_000)     # 超过此行数不做全局排序（省内存）
ESTIMATE_TIMEOUT_S = _int("DS_ESTIMATE_TIMEOUT_S", 20)
MAX_CODES = _int("DS_MAX_CODES", 5000)

DUCKDB_THREADS = _int("DS_DUCKDB_THREADS", 2)
DUCKDB_MEMORY = os.environ.get("DS_DUCKDB_MEMORY", "3GB")

# 部署在 Caddy 后面时，下载由 Caddy 直接发文件（forward_auth 鉴权）
FILES_VIA_PROXY = _flag("DS_FILES_VIA_PROXY")
COOKIE_SECURE = _flag("DS_COOKIE_SECURE")
SESSION_DAYS = _int("DS_SESSION_DAYS", 7)

TZ = ZoneInfo(os.environ.get("DS_TZ", "Asia/Shanghai"))


def ensure_dirs() -> None:
    for d in (DATA_DIR, EXPORT_DIR, TMP_DIR):
        d.mkdir(parents=True, exist_ok=True)


def secret_key() -> str:
    env = os.environ.get("DS_SECRET_KEY")
    if env:
        return env
    ensure_dirs()
    if not SECRET_FILE.exists():
        SECRET_FILE.write_text(secrets.token_urlsafe(48))
        SECRET_FILE.chmod(0o600)
    return SECRET_FILE.read_text().strip()

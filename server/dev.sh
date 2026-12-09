#!/bin/zsh
# 本地开发：读本机 warehouse，元数据放在 ~/.local/share/dataserver-dev
#   ./dev.sh web      启动网页（http://127.0.0.1:8090）
#   ./dev.sh worker   启动导出 worker
#   ./dev.sh cli ...  命令行（create-user 等）
#   ./dev.sh test     跑测试
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/dataserver"   # XY 是 exFAT，venv 放内置盘
export DS_WAREHOUSE="${DS_WAREHOUSE:-/Volumes/XY/tushare_db/warehouse}"
export DS_DATA_DIR="${DS_DATA_DIR:-$HOME/.local/share/dataserver-dev}"
cd "$(dirname "$0")"
case "$1" in
  web)    exec uv run uvicorn dataserver.web.app:app --host 127.0.0.1 --port "${PORT:-8090}" --reload ;;
  worker) exec uv run python -m dataserver.worker ;;
  cli)    shift; exec uv run python -m dataserver.cli "$@" ;;
  test)   shift; exec uv run pytest -q "$@" ;;
  *)      echo "用法: ./dev.sh web|worker|cli|test"; exit 1 ;;
esac

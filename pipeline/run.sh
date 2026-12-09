#!/bin/zsh
# 用法: ./run.sh fetch cn_daily     （所有命令见 python -m tsdb --help）
# 虚拟环境放在内置盘：XY 是 exFAT，不适合放 .venv
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/tushare-db-pipeline"
cd "$(dirname "$0")"
exec uv run python -m tsdb "$@"

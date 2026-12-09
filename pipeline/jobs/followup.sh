#!/bin/zsh
# 补拉：stk_nineturn（日期格式修复后）；期货分钟线首窗口（试用期下限修复后）
cd "$(dirname "$0")/.."
./run.sh fetch cn_stock/stk_nineturn
while pgrep -f "initial_load.sh" >/dev/null; do sleep 60; done
sqlite3 ../warehouse/_state/state.db "delete from tasks where ds like 'futures/min%' and status='fail'"
./run.sh fetch fut_min
./run.sh status

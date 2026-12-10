#!/bin/zsh
# 1) 等 stk_factor_pro 全量结束；2) 跑一次每日增量并计时；3) factor_value 全量（约 16 小时）
cd "$(dirname "$0")/.."
while pgrep -f "tsdb fetch cn_stock/stk_factor_pro" >/dev/null; do sleep 30; done
t0=$(date +%s); echo "update 开始 $(date '+%F %T')"
./run.sh update
echo "update 结束 $(date '+%F %T')，用时 $(( ($(date +%s)-t0)/60 )) 分钟"
t1=$(date +%s); echo "factor_value 开始 $(date '+%F %T')"
./run.sh fetch cn_stock/factor_value
echo "factor_value 结束 $(date '+%F %T')，用时 $(( ($(date +%s)-t1)/60 )) 分钟"

#!/bin/zsh
# 首次全量拉取队列。可重复执行：已完成的任务会自动跳过（断点续传）。
cd "$(dirname "$0")/.."
export TSDB_RATE=${TSDB_RATE:-480} TSDB_THREADS=${TSDB_THREADS:-8} TSDB_PARALLEL=${TSDB_PARALLEL:-6}

# 1) 日频数据（不依赖历史迁移）
./run.sh fetch meta cn_meta cn_daily index_meta index_daily fut_meta fut_daily cn_factor etf hk us opt fx bond

# 2) 分钟线：等历史分钟线迁移完成后再补接口数据（避免同时写同一分区）
while pgrep -f "tsdb.legacy" >/dev/null; do sleep 60; done
./run.sh fetch cn_min --start 20260918        # A 股：迁移数据截至 09-18，之后从接口补
./run.sh fetch index_min --start 20260601     # 指数：本地 2026-07 下旬起有误，06-01 起整段用接口覆盖
./run.sh fetch fut_min etf_min hk_min         # 期货/ETF/港股分钟（试用账号只能从 2020-11 起）
./run.sh status

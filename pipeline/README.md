# tushare-db 拉取流水线

把 Tushare 数据拉到本地 Parquet 数据仓库，供以后部署成公司数据服务器。

## 目录

```
/Volumes/XY/tushare_db/
├── pipeline/            代码（uv 项目）
│   ├── run.sh           入口：./run.sh fetch|compact|status|list
│   ├── jobs/            批量任务脚本（initial_load.sh = 首次全量）
│   └── tsdb/
│       ├── datasets.py  ★ 数据集清单：新增数据只需加一条 Spec
│       ├── runner.py    三类拉取器（snapshot / by_date / by_code / by_code_hist）
│       ├── store.py     规范化、暂存、DuckDB 合并、任务状态
│       ├── client.py    限速 + 重试 + 自动翻页
│       └── legacy.py    一次性迁移旧的「A股数据」分钟线
├── warehouse/           数据（按市场/数据集分目录）
│   ├── meta/            交易日历
│   ├── cn_stock/  cn_index/  cn_etf/  futures/  options/  hk/  us/  fx/  spot/  bond/
│   ├── _staging/        拉取中的暂存批次（合并后自动删除）
│   └── _state/state.db  任务完成记录（断点续传）
└── logs/
```

## 存储约定

- **字段名、单位与 Tushare 接口文档完全一致**，不做换算（例如 A 股日线 vol=手、amount=千元；分钟线 vol=股、amount=元）。
- 日期列（`trade_date`、`ann_date`…）为 `DATE`；分钟线 `trade_time` 为 `TIMESTAMP`（交易所当地时间，北京时间，无时区）。
- 分钟线都带 `trade_date`（所属交易日）；期货夜盘归入下一交易日。
- 分区：
  - 基础信息：单文件，如 `cn_stock/stock_basic.parquet`（每次整表覆盖）
  - 日频：按年，如 `cn_stock/daily/2026.parquet`
  - 分钟：按月，如 `cn_stock/min1/2026/2026-12.parquet`
- 文件内按 `ts_code, 时间` 排序，zstd 压缩，行组 50 万行；查单个标的时只读相关行组。

读取示例：

```python
import duckdb
duckdb.sql("""
  SELECT * FROM read_parquet('/Volumes/XY/tushare_db/warehouse/cn_stock/min1/*/*.parquet')
  WHERE ts_code = '600000.SH' AND trade_time BETWEEN '2024-01-01' AND '2024-03-31'
""").df()
```

## 常用命令

```bash
./run.sh list                                   # 全部数据集与分组
./run.sh fetch cn_daily                         # 按组拉取（已完成的自动跳过）
./run.sh fetch cn_stock/daily --start 20261201  # 指定数据集和区间
./run.sh status                                 # 各数据集任务统计
```

日常增量：`./run.sh fetch meta cn_meta cn_daily index_daily fut_daily cn_min index_min ...`，
最近 4 天的任务记为 `recent`，下次运行会自动重拉，保证当天数据补全。

## 注意

- token 在 `~/.config/tushare-db/token`，不要写进代码。
- 虚拟环境放在 `~/.venvs/tushare-db-pipeline`（exFAT 不支持 .venv），由 `run.sh` 设置 `UV_PROJECT_ENVIRONMENT`。
- 试用账号：分钟线、港美股日线只能取 2020-11-01 之后。
- exFAT 上 macOS 会生成 `._*` 伴随文件，程序每次写完会清理；读数据时也请排除它们。
- Tushare 请求不走代理（代码里去掉了代理变量，Clash 规则里 waditu.com / tushare.pro 设为 DIRECT）。

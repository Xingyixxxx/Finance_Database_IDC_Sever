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
- 数值列一律 `DOUBLE`（日历的 `is_open` 除外），整列为空的文本列为 `VARCHAR`，保证跨文件类型一致。
- 合并时同一交易日以最新一批为准，并去掉完全相同的重复行。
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

日常增量：`./run.sh update`（全部数据组只拉最近 10 天，重叠部分合并时去重；`--days N` 调整）。
最近 4 天的任务记为 `recent`，下次运行会自动重拉，保证当天数据补全。
**正式环境的更新在服务器上由 updater 服务执行**（网页「管理 → 数据更新」），本机只做备份拉取。

### 多个密钥

`TSDB_KEYS_FILE` 指向一个 JSON（权限 600），列出多个密钥及其探测结果；没有时用 `~/.config/tushare-db/token`。

```bash
./run.sh probe ~/.config/tushare-db/token ~/.config/tushare-db/token_2000   # 探测每个密钥能用哪些接口
```

每次调用只派给对该接口有权限的密钥，在其中挑最早空闲的；遇到「频率超限(N次/分钟|小时)」按 N 自动降速并改走其他密钥；
无权限 / 当日额度用完的密钥在本次运行中不再用于该接口；「试用期」报错会转给其他（正式）密钥。
测试：`UV_PROJECT_ENVIRONMENT=~/.venvs/tushare-db-pipeline uv run --with pytest pytest -q tests`

## 注意

- token 在 `~/.config/tushare-db/token`，不要写进代码。
- 虚拟环境放在 `~/.venvs/tushare-db-pipeline`（exFAT 不支持 .venv），由 `run.sh` 设置 `UV_PROJECT_ENVIRONMENT`。
- 试用账号：分钟线、港美股日线只能取 2020-11-01 之后。
- exFAT 上 macOS 会生成 `._*` 伴随文件，程序每次写完会清理；读数据时也请排除它们。
- Tushare 请求不走代理（代码里去掉了代理变量，Clash 规则里 waditu.com / tushare.pro 设为 DIRECT）。

## 数据来源与已知问题

- **旧数据迁移**（`/Volumes/XY/A股数据`，已核对确为 Tushare 数据）：
  - A 股分钟线 2010-01 ~ 2026-09-18 来自旧文件，之后由接口拉取；
  - 指数分钟线 2009-01 ~ 2026-05 来自旧文件（旧文件 2026-06 之后有误，弃用），之后由接口拉取；
  - 其余全部由接口重新拉取。
- **合成数据**：2010-09-02 的 A 股 5 分钟线（全部股票）和指数 5 分钟线（164 个指数，即当日 1 分钟线覆盖到的）原始缺失，
  用同日 1 分钟线合成（09:30 单独一根，其余按结束时刻每 5 分钟聚合）。用相邻日验证：成交量基本一致，
  约 20% 的 bar 开盘价与 Tushare 原值有差异，中位差 0.1%。
- **港股分钟线**：2023-05-31、2023-09-29、2023-12-29、2024-01-31、2024-09-30、2024-10-31、2025-01-28、2025-04-30
  这 8 个交易日 Tushare 无数据（直接请求接口也为空）。
- **期货分钟线**：最早只到 2020-11-02 的日盘，2020-10-30 晚的夜盘不在试用期范围内。
  夜盘归入下一交易日，因此最新的 `trade_date` 会是“今天”，只含前一晚夜盘，下次运行补全。
- **美股**：上游存在同一代码、同一天多条不同数据的情况（疑为代码被不同公司复用），原样保留：
  `us_daily` 约 1,500 行、`us_adjfactor` 约 9 万行（同一交易所下 ts_code+trade_date 不唯一，如 ABTS）。
  使用时建议结合 `us_basic` 的上市日期区分。
- 停复牌 `suspend_d` 同一天可能同时有 S 和 R 两条，属正常；`us_adjfactor` 同一天按交易所各有一条。
- 核对脚本：`uv run python -m tsdb.audit [数据集前缀…]`，输出行数、日期范围、代码数和重复行数。

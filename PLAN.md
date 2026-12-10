# 数据服务器（dataserver）方案

> 状态：M0–M4 已实现（2026-12-09）。与草案不同的决定见下方「已定决策」。
> 目标：公司内部 CSMAR 式数据服务——网页面板浏览数据集、按「标的 × 时间段 × 字段」提交导出任务，服务器本地生成 Parquet 文件后供下载；带登录与分级权限。先在 CUFE-ubuntu 试运行，之后迁到大阪服务器 / NAS。

## 已定决策（2026-12-09）

- 导出文件保留 **15 分钟**（`DS_EXPORT_TTL_MIN`），因此不做相同请求的结果缓存
- 用户分两个等级：**标准用户**（默认只能访问基础数据）、**高级用户**（基础 + 高频数据）；管理员可在面板里逐个数据集勾选、逐项调整额度，等级额度也可在面板修改
- 校内地址 `10.166.0.106` 是内网 IP，公共 CA 无法签发证书，使用自签名根证书（`deploy/gen_cert.sh`），登录页提供 `/ca.crt` 下载
- Caddy 放在 compose 内，对外端口 8090（路由器把 `10.166.0.106:<端口>` 转发到 `192.168.5.100:8090`）
- 暂不做数据同步/更新代码；数据手工 rsync 后在后台「重新扫描」

---

## 0. 范围

**MVP 要做**

- 数据集目录：列表、字段说明（中文 + 单位）、覆盖区间、行数/大小、样例行
- 导出任务：选数据集 → 输入代码列表（或「全部」）→ 时间段 → 字段 → 提交 → 排队生成 → 下载 Parquet
- 登录、角色、按数据集授权、额度限制、审计日志
- API token + Python 客户端（脚本/agent 可直接调用）
- Docker Compose 部署，样本数据（约 1 GB）上线试用

**MVP 不做（后续再说）**

- 复权价计算、CSV/Excel 导出、指数成分股等「股票池」快捷选择
- 在线图表/看板、SQL 查询窗口
- 预计算的行组索引（用于秒级估算导出体积）
- MCP 服务（让 agent 直接查目录、下单）
- 多机部署、对象存储

---

## 1. 总体架构

```
 Mac（拉取端）                               服务器（CUFE-ubuntu → 以后大阪/NAS）
┌───────────────────────┐   rsync over       ┌──────────────────────────────────────────────┐
│ pipeline/  (Tushare)  │   Tailscale/LAN    │ /srv/data/warehouse   只读 Parquet 数据湖     │
│   └─ warehouse/ ──────┼───────────────────▶│                                              │
└───────────────────────┘                    │ docker compose                               │
                                             │ ┌────────┐  ┌────────────┐  ┌─────────────┐  │
  浏览器 ──HTTPS──▶ :8090 ─────────────────────▶│ caddy  │─▶│ web        │  │ worker      │  │
  Python 客户端 / agent                       │ │        │  │ FastAPI    │  │ DuckDB 导出 │  │
                                             │ │ 文件下载 │  │ Jinja+HTMX │  │ 单线程串行  │  │
                                             │ └───┬────┘  └─────┬──────┘  └──────┬──────┘  │
                                             │     │  forward_auth │   SQLite(meta.db) │       │
                                             │     └──────────────┴─────────┬────────┘       │
                                             │ /srv/data/dataserver/{meta.db, exports/}      │
                                             └──────────────────────────────────────────────┘
```

**核心判断：不单独上数据库服务器。** 现有仓库就是按分区、按 `ts_code, 时间` 排序、50 万行一个行组的 zstd Parquet；DuckDB 直接查询即可，查单个标的只读相关行组。用户、任务、审计这些元数据用 SQLite。以后有交互式聚合需求再考虑 ClickHouse，届时从同一份 Parquet 导入即可。

| 组件 | 选型 | 理由 |
|---|---|---|
| 数据 | Parquet 数据湖（现有 warehouse 原样） | 零转换；pipeline 继续是唯一写入方 |
| 查询/导出 | DuckDB | 嵌入式、无需运维；`COPY ... TO parquet` 直接写文件 |
| 元数据 | SQLite（WAL 模式） | 单文件、备份简单；规模上来再换 Postgres |
| 后端 | Python 3.12 + FastAPI + Uvicorn | 和 pipeline 同语言，可复用 `datasets.py` |
| 前端 | Jinja2 模板 + HTMX + Pico.css | 服务器渲染，页面少；agent 维护简单。静态资源随仓库分发，不依赖 CDN |
| 任务队列 | SQLite 的 `jobs` 表 + 独立 worker 进程 | 机器只有 2 核，串行执行即可，不引入 Redis |
| 反向代理/下载 | Caddy（放在 compose 内） | 自动 HTTPS（内网用自签名）；`forward_auth` 鉴权后直接发文件，支持断点续传 |
| 部署 | Docker Compose | 同一套配置搬到大阪/NAS |

---

## 2. 仓库结构（monorepo）

在 `/Volumes/XY/tushare_db` 建 git 仓库，推到 GitHub 私有仓库。

```
tushare_db/
├── PLAN.md
├── catalog/                     ★ 数据集说明（人写 / agent 补）
│   ├── cn_stock.yaml
│   ├── cn_index.yaml
│   └── ...
├── pipeline/                    现有拉取代码（不动）
├── server/
│   ├── pyproject.toml
│   ├── dataserver/
│   │   ├── config.py            环境变量：WAREHOUSE、DATA_DIR、SECRET_KEY…
│   │   ├── catalog.py           读 catalog/*.yaml + 扫描 Parquet → 目录
│   │   ├── query.py             导出请求 → 文件列表 + 参数化 SQL
│   │   ├── worker.py            取任务、执行 DuckDB、写文件、清理过期
│   │   ├── db.py                SQLite 表结构与访问
│   │   ├── auth.py              密码、会话、API token、权限判定
│   │   ├── web/                 FastAPI 路由（页面 + /api）
│   │   ├── templates/           Jinja2 模板
│   │   ├── static/              htmx.min.js、pico.min.css（随仓库分发）
│   │   └── cli.py               建用户、改角色、刷新目录
│   ├── client/                  Python 客户端包（tsdb-client）
│   └── tests/
├── deploy/
│   ├── docker-compose.yml
│   ├── Dockerfile
│   ├── Caddyfile
│   ├── .env.example
│   └── sync_data.sh             Mac → 服务器 rsync
├── .gitignore                   warehouse/ logs/ _tmp/ ._* .DS_Store .env
└── .gitattributes               *.sh 保持 LF；exFAT 不记执行位，Dockerfile 里补 chmod
```

> exFAT 注意：macOS 会生成 `._xxx` 伴随文件（目前 warehouse 里有 7000+ 个，`._*.parquet` 会被 `*.parquet` 通配符匹配到并导致读取报错）。`.gitignore`、rsync、catalog 扫描三处都必须排除 `._*`。

---

## 3. 数据层

- **目录布局**沿用 pipeline 约定（见 `pipeline/README.md`）：
  - 基础信息单文件 `cn_stock/stock_basic.parquet`
  - 日频按年 `cn_stock/daily/2026.parquet`
  - 分钟按月 `cn_stock/min1/2026/2026-01.parquet`
- **服务器只读挂载**，容器内路径 `/warehouse`。
- **同步**：`deploy/sync_data.sh`，pipeline 跑完后执行：
  ```bash
  rsync -a --partial --exclude='._*' --exclude='_staging/' --exclude='_state/' \
        warehouse/ CUFE-ubuntu:/srv/data/warehouse/
  ```
  rsync 先写临时文件再改名，服务端不会读到半个文件。同步后调用 `POST /api/admin/catalog/refresh`（或 worker 每 10 分钟检查一次 mtime）刷新目录。
- **以后**可把 pipeline 搬到服务器上用 cron 跑，免去同步；前提是先测服务器访问 Tushare 是否稳定。

---

## 4. 数据集目录（catalog）

目录由两部分合成：

1. **pipeline 的 `Spec`**（`pipeline/tsdb/datasets.py`）：数据集名、接口名、分区方式、日期列、排序键。服务端直接 import 复用，不重复维护。
2. **`catalog/*.yaml`**：人类可读的补充说明与访问级别。agent 新增数据集 = 在 `datasets.py` 加一条 Spec + 在这里加一段说明。

```yaml
# catalog/cn_stock.yaml
cn_stock/daily:
  title: A股日线行情（未复权）
  source: tushare daily
  doc: https://tushare.pro/document/2?doc_id=27
  level: basic                 # 访问级别：basic / standard / premium
  code_col: ts_code
  time_col: trade_date
  fields:
    ts_code:   {desc: 股票代码}
    trade_date:{desc: 交易日期}
    open:      {desc: 开盘价, unit: 元}
    vol:       {desc: 成交量, unit: 手}
    amount:    {desc: 成交额, unit: 千元}
    # ...
  notes: 停牌日无记录。

cn_stock/min1:
  title: A股1分钟线
  level: premium
  code_col: ts_code
  time_col: trade_time
  fields:
    vol:    {desc: 成交量, unit: 股}
    amount: {desc: 成交额, unit: 元}
  notes: trade_time 为北京时间（无时区）；试用账号数据从 2020-11-01 起。
```

**自动扫描生成**（存入 SQLite 的 `datasets` 表，刷新时重算）：
- 实际字段与类型（读 Parquet schema，与 yaml 对照，缺说明的字段在后台标黄提示补全）
- 分区文件列表、每个文件的行数/大小/时间范围（读 Parquet footer，不扫数据）
- 覆盖区间、总行数、总大小、最后更新时间

`GET /api/catalog` 输出完整 JSON，供客户端和 agent 读取。

---

## 5. 导出任务

### 5.1 请求

```json
{
  "dataset": "cn_stock/min1",
  "codes": ["600000.SH", "000001.SZ"],   // 或 "*" 表示全部
  "start": "2024-01-01",
  "end":   "2024-06-30",
  "fields": ["ts_code", "trade_time", "close", "vol"],  // 省略 = 全部字段
  "split": "none"                         // none | year | month（大任务自动按月拆分）
}
```

### 5.2 校验与构造查询（安全要点）

- `dataset` 必须在目录中，且当前用户有权限
- `fields` 必须是该数据集的真实列名（白名单），列名在 SQL 中加引号拼接
- `codes`、`start`、`end` 一律作为**参数**传给 DuckDB，绝不拼进 SQL 字符串
- **按分区规则把日期区间换算成文件列表**，只把相关文件传给 `read_parquet([...])`，不用通配符扫全部目录（机械盘上打开几百个文件的 footer 也很慢）
- 预估行数：MVP 先用 `COUNT(*)`（加超时）；超过角色上限直接拒绝并提示缩小范围

```sql
COPY (
  SELECT "ts_code", "trade_time", "close", "vol"
  FROM read_parquet($files)
  WHERE ts_code IN (SELECT unnest($codes)) AND trade_time BETWEEN $start AND $end
  ORDER BY ts_code, trade_time
) TO '/data/exports/<job_id>/cn_stock_min1_20240101_20240630.parquet'
  (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000);
```

### 5.3 执行

- worker 单进程串行，DuckDB 设置 `threads=2`、`memory_limit='3GB'`、`temp_directory` 放在机械盘
- 任务状态：`queued → running → done | failed | cancelled`；`done` 的文件 15 分钟后转为 `expired` 并删除
- 输出：单个 Parquet，或拆分后的多个文件打成 zip；同目录附 `manifest.json`（请求参数、行数、sha256、数据快照时间、生成时间）
- 导出目录总量设上限（如 200 GB），超出时先删最早过期的

### 5.4 下载

- 链接形如 `/files/<job_id>/<filename>`
- Caddy 收到请求先 `forward_auth` 到 `web:/internal/authz`，校验会话或 token 是否拥有该任务，通过后由 Caddy 直接发文件（支持 Range，可 `curl -C -` 续传）
- 本地开发没有 Caddy 时，由 FastAPI `FileResponse` 兜底

---

## 6. 用户与权限

### 6.1 模型

- **角色**：`admin`、`researcher`、`guest`（可在后台增删）
- **数据集授权**：按角色授予访问级别（`basic` / `standard` / `premium`）；也可按数据集单独放开/禁止
- **额度**（按角色，可对个人覆盖）：单任务最大行数、单任务最大时间跨度、每日任务数、每日导出字节数、同时排队任务数
- **认证**：网页用会话 Cookie（`HttpOnly`、`SameSite=Lax`、表单带 CSRF token）；脚本用 API token（只存哈希，可设过期、可吊销）
- 密码用 argon2 哈希；登录失败限速
- 首个管理员用 CLI 创建：`docker compose run --rm web dataserver create-user --admin`

### 6.2 SQLite 表

| 表 | 主要字段 |
|---|---|
| `users` | id, username, password_hash, role, display_name, is_active, created_at, last_login |
| `roles` | name, max_level, quota_json |
| `dataset_overrides` | role 或 user_id, dataset, allow/deny |
| `api_tokens` | id, user_id, token_hash, name, expires_at, last_used |
| `datasets` | name, title, level, schema_json, files_json, rows, bytes, min_time, max_time, refreshed_at |
| `jobs` | id, user_id, request_json, request_hash, status, rows, bytes, files_json, error, created/started/finished/expires_at |
| `audit_log` | ts, user_id, action, target, detail_json, ip |

---

## 7. 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/login` / `/api/logout` | 网页登录 |
| GET | `/api/catalog` | 当前用户可见的数据集（含字段、覆盖区间） |
| GET | `/api/catalog/{dataset}` | 单个数据集详情 + 前 20 行样例 |
| POST | `/api/estimate` | 估算行数/体积，返回是否超额 |
| POST | `/api/jobs` | 提交导出任务 |
| GET | `/api/jobs` / `/api/jobs/{id}` | 我的任务 / 任务详情（含下载链接） |
| DELETE | `/api/jobs/{id}` | 取消排队中的任务 |
| GET | `/files/{job_id}/{name}` | 下载（Caddy 鉴权后直接发） |
| GET/POST | `/api/tokens` | 管理自己的 API token |
| * | `/api/admin/...` | 用户、角色、额度、目录刷新、审计查询 |

## 8. 页面

1. 登录
2. 数据集目录：按市场分组的列表 + 搜索；每项显示覆盖区间、大小、访问级别
3. 数据集详情：字段表（名称、类型、中文说明、单位）、样例行、备注
4. 提交导出：代码列表（文本框粘贴，支持换行/逗号；也可上传 txt）、起止日期、字段勾选、拆分方式 → 「估算」→「提交」
5. 我的任务：状态自动刷新（HTMX 轮询）、下载、复制 `curl` 命令、重新提交
6. 我的 API token
7. 管理后台：用户、角色与额度、数据集刷新与缺失说明提示、审计日志

## 9. Python 客户端

```python
from tsdb_client import Client
c = Client("https://10.166.0.106:8090", token="...")
c.catalog()                                   # 数据集列表
path = c.export("cn_stock/min1", codes=["600000.SH"],
                start="2024-01-01", end="2024-06-30",
                fields=["ts_code", "trade_time", "close", "vol"],
                dest="./data")                # 提交 → 轮询 → 断点续传下载 → 校验 sha256
```

---

## 10. 部署（CUFE-ubuntu 试运行）

### 10.1 服务器现状

- 2 核 / 7.2 GB 内存；系统盘 60 GB SSD；`/srv/data` 为 1 TB 机械盘（几乎空）
- 已有：宿主机 Caddy（:8000 → Outline）、tdx-stock-web（:8080）、Outline（:3000）。用户 `ethan` 可直接用 docker
- 网卡：`192.168.5.100`（路由器后面）、Tailscale `100.106.91.13`；本机**没有** `10.166.0.106`

### 10.2 目录

```
/srv/data/warehouse/            数据（rsync 同步，只读挂载）
/srv/data/dataserver/meta.db    SQLite
/srv/data/dataserver/exports/   导出文件
/srv/data/dataserver/tmp/       DuckDB 临时文件
/srv/data/dataserver/caddy/     Caddy 证书与状态
~/dataserver/                   git clone 的代码
```

### 10.3 Compose 服务

| 服务 | 镜像 | 端口 | 挂载 |
|---|---|---|---|
| `caddy` | caddy:2 | 宿主机 `8090 → 443` | exports（只读）、caddy 数据 |
| `web` | 本仓库构建 | 仅内部 | warehouse（只读）、dataserver |
| `worker` | 同上，命令不同 | 无 | warehouse（只读）、dataserver |

Caddy 放进 compose，自带配置，不用 sudo 改宿主机的 Caddyfile，迁到大阪也不用改。

### 10.4 网络与代理

- **服务器拉代码/镜像**：部署时从 Mac 开反向隧道 `ssh -R 7898:127.0.0.1:7898 CUFE-ubuntu`，
  - `git -c http.proxy=http://127.0.0.1:7898 pull`
  - `docker build --network host --build-arg HTTPS_PROXY=http://127.0.0.1:7898 ...`
  - pip 也可改用清华镜像，不走代理
  - 拉基础镜像（`python:3.12-slim`、`caddy:2`）走的是 dockerd 的网络，不吃 build-arg。如果拉不到，需要你用 sudo 给 dockerd 配代理或镜像源
- **服务运行时不需要外网。**
- **校内访问**：需要确认 `10.166.0.106` 是什么。若是路由器在校园网一侧的地址，需在路由器上做端口转发 `10.166.0.106:8090 → 192.168.5.100:8090`。试运行期间先用 Tailscale 地址访问。
- **HTTPS**：Caddy 使用 `tls internal`（自签名证书）；客户端首次需信任根证书，或在客户端里关闭证书校验（仅内网）。

### 10.5 样本数据（约 1 GB）

| 数据 | 文件 | 大小 |
|---|---|---|
| 交易日历 | `meta/trade_cal.parquet` | < 1 MB |
| 股票列表 | `cn_stock/stock_basic.parquet` | < 1 MB |
| A股日线 | `cn_stock/daily/2021–2026` | 约 0.4 GB（含下两项） |
| 每日指标 | `cn_stock/daily_basic/2021–2026` |  |
| 复权因子 | `cn_stock/adj_factor/2021–2026` |  |
| 指数日线 | `cn_index/index_daily/2021–2026` | 约 0.3 GB |
| A股1分钟（测机械盘性能） | `cn_stock/min1/2026/2026-01.parquet` | 297 MB |

验收：单票一个月分钟线、单票五年日线、全市场一个月分钟线三种导出各跑一次，记录耗时。

---

## 11. 里程碑

| | 内容 | 验收 |
|---|---|---|
| M0 | 建 git 仓库、`.gitignore`、server 项目骨架、推 GitHub | 你在 GitHub 上看到私有仓库 |
| M1 | catalog：读 Spec + yaml + 扫描 Parquet；目录页、详情页（暂不登录） | 本地浏览器能看到数据集和字段说明 |
| M2 | 用户、登录、角色、权限、API token、审计 | 不同角色看到的数据集不同 |
| M3 | 导出：估算、任务队列、worker、下载、缓存、过期清理；Python 客户端 | 本地完成一次分钟线导出并下载 |
| M4 | Dockerfile、compose、Caddy；样本数据同步到服务器；上线 | 通过 Tailscale 访问并下载 |
| M5 | 校内访问（端口转发）、性能实测、按反馈调整 | 校内其他机器能登录下载 |
| 之后 | 全量数据、迁大阪、复权价、CSV、股票池、MCP、行组索引 | |

M0–M3 在 Mac 本地开发，用 `uv run` 直接跑、读本地 warehouse，不需要本地 Docker。M4 开始在服务器上用 Docker。

---

## 12. 待你确定

1. GitHub 仓库名，以及用哪个账号/组织（建议私有，名称如 `tushare-db`）
2. `10.166.0.106` 是什么？能否进路由器配端口转发？
3. 端口 8090 是否可以？
4. 角色划分与访问级别：哪些数据给 guest，分钟线是否只给 researcher 以上？
5. 默认额度：建议 guest 单任务 100 万行、每日 5 GB；researcher 单任务 5000 万行、每日 50 GB
6. 导出文件保留几天（建议 7 天）

---

## 13. 每日更新与密钥管理（2026-12-10 已实现）

> 已定：更新在服务器上跑，服务器 warehouse 为主副本；Mac 用 `deploy/pull_backup.sh` 定期单向拉取对齐。
> 多密钥按「接口权限 × 限频」自动分工（实现见 `pipeline/tsdb/client.py`、`keys.py`；页面 `/admin/update`）。
>
> 实测密钥能力（2026-12-10）：
> - 公司试用账号：55/55 个接口可用；分钟线、因子、港美股日线只能取 2020-11 之后。`stk_mins` 实际每分钟 500 次。
> - 2000 积分账号：33 个日频接口可用（`daily` 每分钟 300 次、`moneyflow` 200 次）；分钟线、港美股日线每小时只能调 1 次，
>   因子、ETF、申万/中信指数、筹码等 19 个接口无权限。→ 自动只分担日频接口。

### 13.1 结论先行

- **更新放在服务器上跑**，服务器上的 warehouse 成为主副本；Mac 上的副本改为从服务器单向拉取（`rsync` 一条命令，也可设成定时）。
  理由：只有在服务器上跑才能用网页管理；两边各自更新会分叉。
- 服务器性能够用：重写一个整月的 A 股 1 分钟线（2846 万行）实测 29 秒；更新瓶颈在 Tushare 限频，不在机器。
- **两个密钥并行**：Tushare 按「密钥 × 接口」限频，两个密钥把同一接口的任务对半分，耗时约减半。

### 13.2 每日更新耗时（估算，实测后回填）

| 环节 | 调用量 | 单密钥 | 双密钥 |
|---|---|---|---|
| A 股分钟线（`stk_mins`，5 个周期 × 约 5,500 只） | 约 2.8 万次 | 约 58 分钟 | 约 29 分钟 |
| ETF 分钟线（5 × 约 2,470 只） | 约 1.2 万次 | 约 26 分钟 | 约 13 分钟 |
| 期货 / 港股 / 指数分钟线 | 各约 0.3–0.6 万次 | ≤ 12 分钟 | ≤ 6 分钟 |
| `factor_value`（301 个因子） | 301 次 | 不到 1 分钟 | — |
| 日频数据（约 40 个数据集，每个 1–4 次） | 约 150 次 | 1–2 分钟 | — |
| 合并写入（服务器） | — | 约 5 分钟 | — |
| **合计**（不同接口并行，取最慢的一条） | | **约 1 小时** | **约 35 分钟** |

### 13.3 运行方式

- compose 新增 `updater` 服务：与 web 同一镜像，额外装 `tushare/pandas/pyarrow` 和 `pipeline/`；
  **只有它以读写方式挂载 warehouse**（web/worker 仍只读）。常驻进程，每分钟检查一次是否到点。
- 首次切换：把 Mac 上的 `_state/state.db` 拷到服务器（断点续传记录，没有它会重拉全部历史），之后 Mac 不再跑拉取。
- 每次运行：按勾选的数据组拉取 → 合并 → 自动「重新扫描」目录 → 记录结果。失败的数据集不影响其他。
- 同一时间只允许一个运行；可手动「立即运行」「停止」。

### 13.4 管理页面（仅管理员）

**密钥**
- 添加 / 停用 / 删除；页面只显示名称和末 4 位，不回显完整密钥；存在 `meta.db`（文件仅服务器本地可读）。
- 「检验」按钮：用几次试探调用判断能力（Tushare 无查询账户信息的接口），显示结果：
  基础接口可用 · 日线可用 · 分钟线最早可取日期（判断是否试用账号）· 因子接口可用 · 响应耗时。
- 两个密钥都启用时自动分摊；也可指定某个密钥只用于某些数据组。

**计划**
- 每日运行时间（默认 **18:30**，收盘后数据基本发布）＋ 可选的次日补跑时间（默认 08:00，补晚发布的数据）。
- 只在交易日运行（读交易日历）。
- 勾选要更新的数据组（默认全选）。

**运行记录**
- 每次运行：触发方式、开始/结束时间、总耗时、调用次数、新增行数、状态；
  展开看每个数据集的耗时、行数、错误；实时进度（HTMX 轮询）和日志末尾。
- 失败或额度用完时在首页给管理员显示提示。

### 13.5 需要确定

1. 更新改在服务器上跑、Mac 只做备份拉取——是否同意？
2. 每日运行时间（建议 18:30，次日 08:00 补跑）。
3. 两个密钥是否都是正式账号？若都是试用账号，分钟线仍只能从 2020-11 起。

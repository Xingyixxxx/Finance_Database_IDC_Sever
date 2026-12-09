# Finance Database IDC Server

公司内部金融数据仓库与数据服务。

| 目录 | 内容 |
|---|---|
| `pipeline/` | 从 Tushare 拉取数据到本地 Parquet 数据仓库（见 `pipeline/README.md`） |
| `server/` | 数据服务：网页面板、登录与权限、按需导出 Parquet、API 与 Python 客户端 |
| `catalog/` | 数据集中文说明、字段单位、访问级别（服务端读取） |
| `deploy/` | Docker Compose + Caddy 部署（见 `deploy/README.md`） |
| `PLAN.md` | 方案说明 |

数据本身（`warehouse/`）不进仓库。

## 新增一个数据集

1. 在 `pipeline/tsdb/datasets.py` 加一条 `Spec`，拉取数据
2. 在 `catalog/*.yaml` 写标题、字段说明与单位（可选 `level: basic|premium`）
3. 同步数据到服务器后，在「管理 → 数据目录」点「重新扫描」

## 本地开发

```bash
cd server
./dev.sh test      # 测试
./dev.sh web       # http://127.0.0.1:8090
./dev.sh worker    # 另开一个终端
./dev.sh cli create-user admin --admin --generate
```

## Python 客户端

```bash
pip install "git+https://github.com/Xingyixxxx/Finance_Database_IDC_Sever.git#subdirectory=server/client"
```

```python
from tsdb_client import Client
c = Client("https://10.166.0.106:8090", token="tsdb_...", verify=False)
path = c.export("cn_stock/min1", codes=["600000.SH"], start="2024-01-01", end="2024-06-30", dest="./data")
```

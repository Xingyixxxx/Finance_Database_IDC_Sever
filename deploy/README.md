# 部署

三个容器：`caddy`（HTTPS、下载）→ `web`（FastAPI 页面与 API）+ `worker`（DuckDB 导出）。
数据目录只读挂载；SQLite、导出文件、证书放在 `DATA_DIR`。

## 首次部署（以 CUFE-ubuntu 为例）

```bash
# 1. 目录（机械盘）
sudo mkdir -p /srv/data/warehouse /srv/data/dataserver/{exports,tmp,certs}
sudo chown -R $USER:$USER /srv/data/warehouse /srv/data/dataserver   # 容器以 uid 1000 写入

# 2. 代码
git clone git@github.com:Xingyixxxx/Finance_Database_IDC_Sever.git ~/dataserver
cd ~/dataserver
cp deploy/.env.example deploy/.env      # 按需修改端口、地址

# 3. 内网证书（一次；以后加 IP：./deploy/gen_cert.sh "" 新IP）
./deploy/gen_cert.sh

# 4. 启动
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d --build

# 5. 建管理员（自动生成密码并打印一次）
docker compose -f deploy/docker-compose.yml --env-file deploy/.env exec web \
    python -m dataserver.cli create-user admin --admin --generate
```

访问 `https://<服务器地址>:8090`。首次访问浏览器会提示证书不受信任：
可以继续访问，或从登录页下载 `/ca.crt` 安装为受信任的根证书（macOS：钥匙串里设为「始终信任」；Windows：安装到「受信任的根证书颁发机构」）。

> 服务器 CPU 不支持 AVX 时（如 Celeron 3215U），DuckDB 必须用 1.x（`server/pyproject.toml` 已限制 `<2`）。
> Docker Hub 被墙时先 `docker pull python:3.12-slim caddy:2`（走 dockerd 的代理），再 build。

## 更新代码

```bash
cd ~/dataserver && git pull
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up -d --build
```

## 数据更新（updater 服务）

服务器上的 warehouse 是主副本，由 `updater` 服务按计划拉 Tushare 增量（网页「管理 → 数据更新」）：
添加/检验密钥、设置每天的运行时间、立即更新、补拉历史、停止、看运行记录和日志。每次运行结束会自动重新扫描数据目录。

命令行等价操作（在 `~/dataserver`）：

```bash
dc="docker compose -f deploy/docker-compose.yml --env-file deploy/.env"
$dc exec updater python -m dataserver.cli key-add 公司 --token-file /data/updater/tok.txt   # 加完删掉 tok.txt
$dc exec updater python -m dataserver.cli key-probe        # 检验全部密钥
$dc exec updater python -m dataserver.cli update           # 排队一次增量（全部数据组，最近 10 天）
$dc exec updater python -m dataserver.cli fetch cn_stock/factor_value   # 补拉某个数据集的全部历史
$dc exec updater python -m dataserver.cli update-enable on # 打开定时更新
$dc logs -f updater
```

本机（Mac）备份：`./deploy/pull_backup.sh`（单向拉取，本机多出的旧文件会删掉；`--dry-run` 先看）。
手工往 warehouse 放了数据后，在「数据目录 → 重新扫描」或 `$dc exec web python -m dataserver.cli refresh-catalog`。

## 常用

```bash
docker compose -f deploy/docker-compose.yml --env-file deploy/.env logs -f worker   # 看导出日志
docker compose -f deploy/docker-compose.yml --env-file deploy/.env exec web python -m dataserver.cli set-password admin --generate
```

备份只需要 `DATA_DIR/meta.db`（用户、权限、任务记录、Tushare 密钥）和 `DATA_DIR/certs/`。meta.db 里有密钥明文，注意别外传。

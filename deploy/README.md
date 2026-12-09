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

## 数据更新后

在网页「管理 → 数据目录 → 重新扫描」，或：

```bash
docker compose -f deploy/docker-compose.yml --env-file deploy/.env exec web python -m dataserver.cli refresh-catalog
```

## 常用

```bash
docker compose -f deploy/docker-compose.yml --env-file deploy/.env logs -f worker   # 看导出日志
docker compose -f deploy/docker-compose.yml --env-file deploy/.env exec web python -m dataserver.cli set-password admin --generate
```

备份只需要 `DATA_DIR/meta.db`（用户、权限、任务记录）和 `DATA_DIR/certs/`。

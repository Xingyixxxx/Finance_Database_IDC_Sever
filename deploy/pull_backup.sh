#!/bin/zsh
# 把服务器上的 warehouse（主副本）单向同步到本机硬盘（备份）。服务器负责每日更新，本机只拉不写。
#
#   ./deploy/pull_backup.sh            同步（删掉本机多出来的旧文件，保持和服务器一致）
#   ./deploy/pull_backup.sh --dry-run  只看会改动什么
#
# 默认走局域网（192.168.5.100）；不在同一局域网时自动改走 Tailscale（100.106.91.13）。
set -euo pipefail
DEST="${DEST:-/Volumes/XY/tushare_db/warehouse}"
SRC_DIR="/srv/data/warehouse/"
HOST_ALIAS="CUFE-ubuntu"

if [[ ! -d "$DEST" ]]; then
  echo "本机目录不存在（硬盘没接上？）：$DEST" >&2
  exit 1
fi
if nc -z -G 2 192.168.5.100 22 2>/dev/null; then
  SSH=(ssh -o HostName=192.168.5.100 -o HostKeyAlias=100.106.91.13 -c aes128-gcm@openssh.com)
  echo "走局域网"
else
  SSH=(ssh)
  echo "走 Tailscale"
fi

start=$(date +%s)
rsync -a --delete --partial --stats \
  --exclude='._*' --exclude='_staging/' --exclude='*.tmp' \
  -e "${SSH[*]}" "$@" "$HOST_ALIAS:$SRC_DIR" "$DEST/"
echo "完成，用时 $(( $(date +%s) - start )) 秒 · $(date '+%F %T')"

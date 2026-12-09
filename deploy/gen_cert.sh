#!/bin/bash
# 生成内网自签名证书：一个根证书（10 年）+ 一个服务器证书（825 天，包含下列 IP/域名）。
# 校内地址是内网 IP（10.x），公共 CA 无法签发，只能自签名。用户安装 ca.crt 后浏览器不再报警。
#
#   ./deploy/gen_cert.sh [证书目录] [额外的 IP 或域名 ...]
# 证书目录默认 $DATA_DIR/certs（读 deploy/.env）。重复运行只会重签服务器证书，根证书保持不变。
set -euo pipefail
cd "$(dirname "$0")"
[ -f .env ] && set -a && . ./.env && set +a
DIR="${1:-${DATA_DIR:?请先设置 DATA_DIR 或传入证书目录}/certs}"
shift || true
NAMES=(10.166.0.106 192.168.5.100 100.106.91.13 127.0.0.1 localhost "$@")

mkdir -p "$DIR"
cd "$DIR"
if [ ! -f ca.key ]; then
  openssl req -x509 -newkey rsa:3072 -nodes -days 3650 -keyout ca.key -out ca.crt \
    -subj "/CN=Dataserver Internal CA" \
    -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"
fi

SAN=""
for n in "${NAMES[@]}"; do
  if [[ "$n" =~ ^[0-9.]+$ ]]; then SAN+="IP:$n,"; else SAN+="DNS:$n,"; fi
done
SAN="${SAN%,}"

openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj "/CN=${NAMES[0]}"
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 825 -out server.crt \
  -extfile <(printf "subjectAltName=%s\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n" "$SAN")
rm -f server.csr
chmod 600 ca.key server.key
chmod 644 ca.crt server.crt
# Caddy 容器以 root 读取；web 容器只挂载 ca.crt
echo "证书已生成：$DIR（$SAN）"

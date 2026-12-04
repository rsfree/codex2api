#!/usr/bin/env bash
# 为 codex2api.1task.cn 签发证书并启用 443。
# 前置条件：DNS A 记录已指向本机。脚本会先校验，不满足就退出，不做无用的
# ACME 尝试（Let's Encrypt 对同一域名的失败校验有小时级限额）。
set -euo pipefail

DOMAIN="${1:-codex2api.1task.cn}"
EXPECT_IP="${2:-210.121.44.245}"
WEBROOT=/www/wwwroot/acme
VHOST_DIR=/www/server/panel/vhost/nginx
CERT_DIR="/www/server/panel/vhost/cert/${DOMAIN}"
NGINX=/www/server/nginx/sbin/nginx
ACME=/root/.acme.sh/acme.sh

log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
die() { log "ERROR: $*"; exit 1; }

log "1/5 校验 DNS：${DOMAIN} 应解析到 ${EXPECT_IP}"
resolved="$(getent ahostsv4 "$DOMAIN" | awk '{print $1}' | sort -u | tr '\n' ' ' || true)"
[ -n "${resolved// /}" ] || die "${DOMAIN} 还没有 A 记录，先在阿里云 DNS 添加指向 ${EXPECT_IP} 的 A 记录"
case " ${resolved} " in
    *" ${EXPECT_IP} "*) log "   DNS ok: ${resolved}" ;;
    *) die "解析到 ${resolved}，不是本机 ${EXPECT_IP}；先改正 A 记录" ;;
esac

log "2/5 签发证书（acme.sh, HTTP-01, ec-256）"
if [ -d "${CERT_DIR}" ] && [ -s "${CERT_DIR}/fullchain.pem" ]; then
    log "   已有证书，跳过签发"
else
    "${ACME}" --issue -d "$DOMAIN" -w "$WEBROOT" --keylength ec-256
fi

log "3/5 安装证书到宝塔目录"
mkdir -p "$CERT_DIR"
"${ACME}" --install-cert -d "$DOMAIN" --ecc \
    --fullchain-file "${CERT_DIR}/fullchain.pem" \
    --key-file       "${CERT_DIR}/privkey.pem" \
    --reloadcmd      "${NGINX} -s reload"

log "4/5 启用 443 站点配置"
install -m 644 /opt/codex2api/nginx/codex2api.1task.cn-ssl.conf "${VHOST_DIR}/codex2api.1task.cn-ssl.conf"
"${NGINX}" -t
"${NGINX}" -s reload

log "5/5 验证"
sleep 1
curl -sS --max-time 8 --resolve "${DOMAIN}:443:127.0.0.1" "https://${DOMAIN}/healthz" || die "健康检查失败"
echo
log "完成：https://${DOMAIN}/admin?token=<admin_token>"

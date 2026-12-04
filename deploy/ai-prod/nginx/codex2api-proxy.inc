# codex2api 反代（回环 127.0.0.1:39500；鉴权全部在服务侧 Bearer）
#
# 与其他 *2api 站点的关键差异：本服务用 **WebSocket** 承载
# `GET /v1/responses`（Codex CLI 的默认传输）。若只做 SSE 那套配置，
# 升级请求会被丢掉 Upgrade 头，客户端会退化成半死连接。
# $connection_upgrade 由 /www/server/panel/vhost/nginx/0.websocket.conf 的 map 定义，
# 该文件已被主配置 `include .../vhost/nginx/*.conf` 收进 http 块，故可直接使用。
proxy_pass http://127.0.0.1:39500;
proxy_http_version 1.1;
proxy_set_header Host              $host;
proxy_set_header X-Real-IP         $remote_addr;
proxy_set_header X-Forwarded-For   $proxy_add_x_forwarded_for;
proxy_set_header X-Forwarded-Proto $scheme;
proxy_set_header Upgrade           $http_upgrade;
proxy_set_header Connection        $connection_upgrade;

# SSE 逐行透传：缓冲一次就会把流式变成「憋一大坨」。
proxy_buffering off;
proxy_request_buffering off;
proxy_cache off;

# 超时按最慢链路设：服务端 OPENAI_VIA_CODEX_TIMEOUT=300s，
# 号池换号最多再叠 2 次尝试，留出余量到 1000s。
proxy_connect_timeout 10s;
proxy_read_timeout 1000s;
proxy_send_timeout 1000s;

# 多模态请求可能夹 base64 图；服务端 body 上限与之对齐。
client_max_body_size 64m;
client_body_timeout 300s;

# 部署指南（Docker）

面向自建服务器的生产部署。本地开发直接 `go run ./cmd/openai-api-server-via-codex` 即可，不需要本文。

---

## 1. 出口网络要求（先确认这一条，否则后面全是白忙）

服务运行时要访问两类地址，**必须在同一出口下都通**：

| 目标 | 用途 | 失败表现 |
| --- | --- | --- |
| `https://chatgpt.com/backend-api/codex/*` | 生成、模型列表、探活 | 请求 502，日志 `dial tcp ... timeout` |
| `https://chatgpt.com/backend-api/wham/usage` | 配额刷新 | 面板配额列一直「未拉取」，事件流出现 `quota` 错误 |
| `https://auth.openai.com/oauth/token` | access_token 过期时刷新 | `token_refresh_failed`，账号转 `auth_dead` |

自查：

```bash
curl -sS -o /dev/null -w "%{http_code}\n" --max-time 15 https://chatgpt.com/backend-api/wham/usage
```

预期 `401`（未带凭据）——**能返回 401 就说明链路通了**，返回 `000` 或超时说明出口不通。

代理注意：

- 需要支持 `HTTPS CONNECT`。只支持 HTTP 转发的代理会让 TLS 握手失败。
- 容器内要显式传代理，`HTTPS_PROXY` / `HTTP_PROXY` 都要给，并且把本机地址加进 `NO_PROXY`：

```bash
HTTPS_PROXY=http://10.0.0.2:3128
HTTP_PROXY=http://10.0.0.2:3128
NO_PROXY=127.0.0.1,localhost
```

- 如果 `HTTPS_PROXY` 指向本机某个客户端端口（如 Clash/V2Ray 的混合端口），容器里 `127.0.0.1` 指的是容器自己。这种情况必须用 `network_mode: host`，或者把代理地址换成宿主机在 docker 网桥上的地址（通常是 `172.17.0.1`）。

---

## 2. 环境要求

| 项 | 要求 |
| --- | --- |
| Docker | 24+（需要 `--platform`、`HEALTHCHECK`） |
| Docker Compose | v2（`docker compose`，不是 `docker-compose`） |
| 内存 | 单实例 100MB 量级；池规模不影响内存（每号只存凭据与快照） |
| 磁盘 | 状态目录 < 10MB（168 个小时桶 + 账号凭据） |
| 架构 | `linux/amd64`、`linux/arm64` 均可 |

---

## 3. 获取镜像

### 方式 A：从 GHCR 拉（推荐）

```bash
echo "$GHCR_TOKEN" | docker login ghcr.io -u rsfree --password-stdin
docker pull ghcr.io/rsfree/codex2api:latest
```

私有包需要先有 `read:packages` 权限的 token。分支推送产出 `<branch>` 与 `sha-<7位>` 标签，默认分支额外打 `latest`；打 `vX.Y.Z` 标签时由 release 流程产出多架构语义化版本。生产建议锁 `sha-` 标签，回滚时精确可控。

### 方式 B：本地构建

```bash
git clone git@github.com:rsfree/codex2api.git && cd codex2api
docker build -t codex-pool:local \
  --build-arg VERSION="$(git describe --tags --always)" \
  --build-arg REVISION="$(git rev-parse --short HEAD)" .
```

构建阶段会跑 `go build`，Go 模块代理在国内建议加：

```bash
docker build --build-arg GOPROXY=https://goproxy.cn,direct -t codex-pool:local .
```

（`Dockerfile` 已透传该参数；不加则用默认 `proxy.golang.org`，国内可能超时。）

### 方式 C：离线导入

CI 每次构建都会产出 `image.tar.gz` artifact（保留 7 天）。拿到后：

```bash
gunzip -c codex-pool-image.tar.gz | docker load
docker images | grep openai-api-server-via-codex
```

---

## 4. 配置 `.env`

```bash
# ---- 对外服务 ----
OPENAI_VIA_CODEX_API_KEY=sk-local-change-me      # 客户端鉴权，必填
OPENAI_VIA_CODEX_PORT=18080
OPENAI_VIA_CODEX_BIND_HOST=127.0.0.1             # 由反代接管时保持 loopback

# ---- 号池 ----
OPENAI_VIA_CODEX_POOL_ENABLED=true
OPENAI_VIA_CODEX_POOL_ADMIN_TOKEN=change-me-to-a-long-random-string
OPENAI_VIA_CODEX_POOL_ACCOUNTS_FILE=/data/pool/accounts.json
OPENAI_VIA_CODEX_POOL_USAGE_FILE=/data/pool/usage.json

# ---- 状态目录（容器内路径，需与 volume 对应） ----
OPENAI_VIA_CODEX_STATE_DIR=/data

# ---- 出口代理（按需） ----
# HTTPS_PROXY=http://172.17.0.1:7890
# HTTP_PROXY=http://172.17.0.1:7890
# NO_PROXY=127.0.0.1,localhost
```

`.env` 只放在服务器上，权限 `chmod 600 .env`，**不要提交到仓库**。

`OPENAI_VIA_CODEX_API_KEY` 不设等于对外裸奔（虽然默认只绑 loopback，但反代一旦把 `/v1` 暴露出去就不可控）。

---

## 5. 启动

`docker-compose.yml` 已包含 `codex-pool` 服务（池模式）与 `openai-api-server-via-codex`（单账号模式），二选一：

```bash
# 池模式
docker compose --profile pool up -d codex-pool

# 单账号模式（沿用 ~/.codex/auth.json）
docker compose up -d openai-api-server-via-codex
```

首次启动时池是空的，服务会把 `codex.auth_json` 指向的账号自动导入，所以从单账号迁到池模式可以零手工操作。

之后加号走面板或 API，不再需要往容器里拷贝文件。

### 持久化目录

```yaml
volumes:
  - ./data:/data
```

`/data/pool/accounts.json` 里是明文 refresh_token。宿主机目录权限建议 `700`，并且**不要**放进任何同步盘或备份到公开位置。

请求数据分成两类，保留策略不同：

| 路径 | 内容 | 保留 | 说明 |
|---|---|---|---|
| `/data/pool/accounts.json` | 账号凭据、配额快照 | 永久 | 明文 refresh_token，权限 0600 |
| `/data/pool/usage.json` | 每账号累计用量 + 168 小时桶 | 永久（桶滚动） | 重启不丢 |
| `/data/pool/requests/YYYY-MM-DD.jsonl` | 逐条请求明细 | **7 天** | 每行一条 JSON，过期文件自动删除 |
| `/data/aggregates-YYYY.json` | 按天 / 模型 / 账号聚合 | **永久** | 面板历史趋势、模型实测数据源 |

聚合每 30 秒落盘一次（原子写 + rename），进程收到 SIGTERM 时会先排空再退出。明细异步写入，队列积压时丢弃并计数（`/admin/api/stats` 的 `dropped_detail` 可见），**聚合不受影响**——丢轨迹不丢账。

单日明细文件上限 256MB，超过后只停止写明细。若磁盘吃紧，可以直接删除 `/data/pool/requests/` 下的旧文件，聚合与面板不受影响。

Token 口径统一为「输入 / 缓存命中 / 输出」三段：`cached` 是输入中命中提示词缓存的部分，按折扣计价，因此单独给出而不是并入输入。明细字段为 `tokens_in` / `tokens_cached` / `tokens_out`，聚合为 `tokens.input` / `tokens.cached` / `tokens.output`。

备份建议：`pool/`（凭据与用量）+ `aggregates-*.json`（历史统计）必须备；`requests/` 可不备。

---

## 6. 验证清单

按顺序跑，任一失败先解决再往下：

```bash
# 1. 容器在跑且健康
docker compose ps
docker inspect --format '{{.State.Health.Status}}' codex-pool     # 期望 healthy

# 2. 健康检查（不需要鉴权）
curl -sS http://127.0.0.1:18080/healthz                            # {"status":"ok"}

# 3. 鉴权生效（不带头必须 401）
curl -sS -o /dev/null -w "%{http_code}\n" http://127.0.0.1:18080/v1/models   # 401

# 4. 带正确 key 能列模型（说明上游链路通）
curl -sS -H "Authorization: Bearer $OPENAI_VIA_CODEX_API_KEY" \
  http://127.0.0.1:18080/v1/models | head -c 200

# 5. 管理面可用
curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://127.0.0.1:18080/admin/api/overview

# 6. 配额真的拉到了（关键：窗口应为 5h / 7d）
curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://127.0.0.1:18080/admin/api/accounts \
  | jq '.accounts[] | {label, state, plan_type, windows: [.quota.windows[]?.kind]}'
# 期望类似：{"label":"team-a","state":"healthy","plan_type":"plus","windows":["5h","7d"]}

# 7. 一次最小生成请求
curl -sS -X POST http://127.0.0.1:18080/v1/chat/completions \
  -H "Authorization: Bearer $OPENAI_VIA_CODEX_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"gpt-5.6-luna","messages":[{"role":"user","content":"say pong"}],"max_tokens":16}'

# 8. 用量已计数
curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
  "http://127.0.0.1:18080/admin/api/usage?window=1h"
```

第 6 步窗口为 `[]` 说明配额拉取失败：先查出口（第 1 节），再看 `docker compose logs | grep quota`。

---

## 7. 反向代理

### Nginx

```nginx
server {
    listen 443 ssl http2;
    server_name api.example.com;

    ssl_certificate     /etc/letsencrypt/live/api.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/api.example.com/privkey.pem;

    client_max_body_size 20m;

    location /v1/ {
        proxy_pass http://127.0.0.1:18080;
        proxy_http_version 1.1;

        # 流式响应必须关缓冲，否则客户端会等到生成结束才收到内容
        proxy_buffering off;
        proxy_cache off;
        proxy_set_header Connection "";

        # 长响应：不要用默认 60s
        proxy_read_timeout 600s;
        proxy_send_timeout 600s;

        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
    }

    # 管理面：不要暴露到公网
    location /admin {
        allow 10.0.0.0/8;
        allow 127.0.0.1;
        deny all;

        proxy_pass http://127.0.0.1:18080;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }

    location = /healthz {
        proxy_pass http://127.0.0.1:18080;
    }
}
```

三个必须项：`proxy_buffering off`、`proxy_read_timeout` 放大、`Connection ""`。漏掉任一个的典型症状是「非流式正常，流式卡住」。

### 管理面暴露风险

管理面没有 `admin_token` 时只认 loopback。经过反代后请求来源会变成反代自身地址，**OpenResty/Nginx 在宿主机上时 `X-Real-IP` 是真实客户端，但 `RemoteAddr` 是 127.0.0.1** —— 也就是说未配 `admin_token` 的管理面在反代后可能被判定为 loopback 而放行。

**公网可达的部署必须配 `admin_token`，并且在反代层再做一次 IP 白名单。** 两层都做，不要只做一层。

---

## 8. 升级与回滚

```bash
# 升级（锁 sha 标签）
docker compose pull codex-pool
docker compose up -d codex-pool
docker compose logs -f --tail=50 codex-pool

# 回滚
docker compose down codex-pool
docker tag ghcr.io/rsfree/codex2api:sha-<旧的7位> codex-pool:rollback
# 或直接改 .env 里的镜像标签后 up -d
```

升级不会破坏 `accounts.json`：账号结构带向后兼容字段，新增字段会以零值补齐。**但降级到不认识新字段的旧版本前，请先备份 `/data/pool/`。** 备份：

```bash
tar czf pool-backup-$(date +%F).tar.gz -C ./data pool
chmod 600 pool-backup-*.tar.gz
```

---

## 9. 排障

| 现象 | 最可能的原因 | 处理 |
| --- | --- | --- |
| 容器反复重启，日志 `account pool is empty` | 池空且 `auth.json` 不存在/不可读 | 设置 `pool.enabled=false` 先起服务，或挂载有效 `auth.json` 后重启 |
| `/v1/*` 全 401 | 客户端没带 key，或 `OPENAI_VIA_CODEX_API_KEY` 与客户端不一致 | 对齐两侧 key；`/healthz` 不需 key，可用来区分是网络问题还是鉴权问题 |
| `/v1/*` 全 503 | 池内无可用账号（全冷却/全配额耗尽/auth_dead） | `GET /admin/api/overview` 看 `states`；`/admin/api/accounts` 看 `last_error_code` |
| 面板配额列一直「未拉取」 | 出口到 `wham/usage` 不通，或 token 失效 | `curl` 自查（第 1 节）；事件流看 `quota` 错误 |
| 5h 有余额但请求仍 503 | 7d 窗口被 `limit_reached` 摘除 | 这是正确行为；面板上 7d 列会显示 100% |
| 单号一直 `cooling` | 该号在上游持续 429/5xx | 看事件流 `code=`；`retry-after` 过长时会被压到 600s |
| 单号 `auth_dead` 不恢复 | refresh_token 已失效（被轮换或撤销） | 重新 `codex login`，用新 `auth.json` 覆盖该号 |
| 流式响应卡在最后一帧 | 反代开了 buffering | 加 `proxy_buffering off` |
| 日志 `token_refresh_failed` 且 HTTP 400 | refresh_token 被另一个实例用了 | 同一账号只能挂一个实例 |
| 多实例用量对不上 | 共享了同一个 `usage.json` | 每实例独立 `usage_file` |

日志检索：

```bash
docker compose logs codex-pool | grep 'pool.account.state'   # 状态迁移
docker compose logs codex-pool | grep 'pool.auth'            # 鉴权失败
docker compose logs codex-pool | grep 'codex.auth.unauthorized'
```

---

## 10. 安全清单

上线前逐条确认：

- [ ] `OPENAI_VIA_CODEX_API_KEY` 已设置，且不是示例值
- [ ] `pool.admin_token` 已设置（长度 ≥ 32 随机字符）
- [ ] 管理面在反代层有 IP 白名单，或不对外暴露
- [ ] `/data` 宿主机目录权限 `700`，属主为运行容器的 UID
- [ ] `accounts.json` / `usage.json` 权限 `600`（进程会创建为 600，检查挂载目录没有放宽）
- [ ] `.env` 权限 `600` 且不在版本控制中
- [ ] 备份脚本覆盖 `/data/pool/`，备份文件本身权限 `600`
- [ ] 镜像使用固定 `sha-` 标签，不使用浮动 `latest`
- [ ] 出站只放行 `chatgpt.com`、`auth.openai.com`（以及代理），其余默认拒绝
- [ ] 容器以非 root 运行（镜像默认 `app` 用户，不要用 `--privileged`）

---

## 11. 关于镜像内的 UID

镜像固定使用 `uid 1000 / gid 1000`（`app` 用户），这是为了兼容上游单账号模式的挂载契约：`~/.codex` 通常是宿主机用户 `1000` 的目录，容器需要写回刷新后的 token。

池模式下不需要写 `~/.codex`，凭据在 `/data/pool/`。如果宿主机目录属主不是 `1000`，两种做法：

```yaml
# 方式一：把宿主机目录给 1000
sudo chown -R 1000:1000 ./data
```

```yaml
# 方式二：容器跟宿主机用户对齐（不改镜像）
services:
  codex-pool:
    user: "1001:1001"
```

单账号模式不要改 `user:`，否则刷新 token 时写回 `~/.codex` 会失败。

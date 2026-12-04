# 账号池（Account Pool）

把单个 `~/.codex/auth.json` 扩展成多账号池：统一调度、按上游真实配额门禁、故障换号、熔断冷却、会话粘性、用量聚合、Web 面板。原有的单账号模式完全保留，`pool.enabled=false` 时行为与改造前逐字节一致。

![管理面板](assets/admin-panel.png)

---

## 1. 它解决什么问题

| 单账号的问题 | 池化后的行为 |
| --- | --- |
| 5h / 7d 窗口打满就整站不可用 | 按窗口余量调度，只把请求发给还有额度的号 |
| 某个号 401 后所有请求陪葬 | 401 刷新失败 → 标记 `auth_dead` → 同请求换下一个号 |
| 限流只能靠客户端重试 | 服务端先换号，客户端无感 |
| 不知道哪个号快耗尽 | 面板显示每个窗口的已用百分比与重置倒计时 |
| 无法判断额度何时恢复 | 直接读上游 `reset_at`，到点自动解除，不做本地推算 |

---

## 2. 快速启用

`config.toml`：

```toml
[pool]
enabled = true
admin_token = "change-me-to-a-long-random-string"
```

或纯环境变量：

```bash
export OPENAI_VIA_CODEX_POOL_ENABLED=true
export OPENAI_VIA_CODEX_POOL_ADMIN_TOKEN=change-me
```

启动后：

- 面板：`http://127.0.0.1:18080/admin`
- 管理 API：`http://127.0.0.1:18080/admin/api/...`
- 数据文件：`<state_dir>/pool/accounts.json`、`<state_dir>/pool/usage.json`

首次以池模式启动时，如果池是空的，会自动把 `codex.auth_json` 指向的账号导入为池中第一个号，因此从单账号升级不需要手工搬运凭据。

---

## 3. 配额：5 小时窗口与 7 天窗口

### 3.1 数据来源

```
GET {backend_base_url 去掉 /codex}/wham/usage
Authorization: Bearer <access_token>
ChatGPT-Account-ID: <account_id>
```

实测响应（`plan_type=plus`，200 OK）：

```json
{
  "plan_type": "plus",
  "rate_limit": {
    "allowed": true,
    "limit_reached": false,
    "primary_window":   { "used_percent": 0, "limit_window_seconds": 18000,  "reset_at": 1796369608 },
    "secondary_window": { "used_percent": 0, "limit_window_seconds": 604800, "reset_at": 1796890361 }
  },
  "credits": { "has_credits": false, "unlimited": false, "balance": "0" }
}
```

`18000s = 5 小时`，`604800s = 7 天`。

### 3.2 三条必须遵守的解析规则

1. **窗口按 `limit_window_seconds` 归类，不能按槽位名。**
   `primary_window` 这次恰好是 5h，但不同 plan 或上游调整后完全可能颠倒。写死 `primary == 5h` 会导致「周额度已尽仍在调度」或「5h 还有余额却被摘除」。
   → 实现：`quota.go` 里 `classifyWindow(seconds)`，18000 归 `5h`，604800 归 `7d`，其余按 `window_<seconds>s` 保留。

2. **门禁看布尔，不看百分比。**
   `used_percent` 是整数，99.5% 可能渲染成 99 也可能成 100。`allowed=false` 或 `limit_reached=true` 是上游自己的判定，直接采信。

3. **不把 token 数换算成额度百分比。**
   订阅额度按任务复杂度计，OpenAI 明确说明订阅额度与 API 计价不可互推。面板只展示 token 计数，不用它推断「还能跑多少请求」。

### 3.3 刷新策略

| 触发 | 行为 |
| --- | --- |
| 加号后 | 立即异步拉一次，回填 `plan_type` 与窗口 |
| 定时 | 每 `quota_interval`（默认 120s）扫一遍到期的号 |
| 收到配额类 429 | 立即强制刷新，用上游 `reset_at` 校准恢复时间 |
| 面板「刷额度」 | 单号强制刷新 |
| 缓存未过期 | 复用快照，保证每个请求不会都去打上游 |

快照超过 `quota_stale_ttl`（默认 10 分钟）视为陈旧：**陈旧快照不会拦截请求**，只在面板标注。这是刻意的降级选择——配额接口故障不应该演变成整站 503。

---

## 4. 调度

### 4.1 候选过滤（四级，顺序不可换）

1. `enabled = true`
2. 健康状态允许接流量：`healthy` / `half_open` / `unknown`
3. 不在冷却期（`openUntil` 已过）
4. 未因配额门禁被摘除（`allowed=true` 且 5h/7d 均未 `limit_reached`）
5. 未达单号并发上限 `max_account_concurrency`

若过滤后为空，返回 503，并在 `Retry-After` 里给出最近的恢复时间（来自 `reset_at` 或冷却结束时间）。

### 4.2 选择算法：power of two choices

从候选里随机取两个，选 `(quotaPressure, inFlight, lastUsed)` 更小的那个。

- 不需要维护成功率滑窗，也不需要冷启动预热
- 天然避免「全池请求打到同一个号」
- 实现代价约 20 行，没有隐藏状态

### 4.3 会话粘性

同一会话（按请求体里的会话特征计算 sticky key）在 `sticky_ttl`（默认 30 分钟）内固定使用同一个号，避免多轮对话因换号导致上下文缓存命中率下降。

粘性绑定失效时**立即解绑并重绑**，不会让失效绑定把请求持续打到一个死号上。绑定表按 `sticky_max_entries` 做容量上限，超限按最久未用淘汰。

---

## 5. 状态机与换号规则

### 5.1 状态

| 状态 | 含义 | 如何离开 |
| --- | --- | --- |
| `healthy` | 可用 | — |
| `unknown` | 刚加载/未验证 | 首次成功请求或探活成功 |
| `half_open` | 冷却结束，放一个请求试探 | 成功 → `healthy`；失败 → `cooling` |
| `cooling` | 限流或连续失败，退避中 | 到 `openUntil` 转 `half_open` |
| `quota_exhausted` | 配额门禁判定不可用 | 到 `reset_at` 自动解除，或刷新后发现额度恢复 |
| `auth_dead` | 401 且刷新失败 | 只有重新加号/换 refresh_token 才能恢复 |
| `disabled` | 人工禁用 | 人工启用 |

退避：`min(cooldown_base × 2^(failures - threshold), cooldown_max)`，默认 `30s` 起、`10min` 封顶。

### 5.2 换号白名单（封闭集合）

**只有下列失败允许换号：**

| 失败 | 状态码 | 对账号的影响 |
| --- | --- | --- |
| 401 且 refresh 失败 | 401 | `auth_dead` |
| 429 限流（`rate_limit_exceeded` / 带 `Retry-After`） | 429 | `cooling` |
| 429 配额耗尽（`insufficient_quota` 等） | 429 | `quota_exhausted` |
| 连接失败 / 超时 | 502 | `cooling`（达阈值才触发） |

**下列失败绝不换号，也绝不改账号状态：**

| 失败 | 状态码 | 理由 |
| --- | --- | --- |
| `invalid_prompt` / `invalid_request` | 400 | 请求本身有问题，换号只会把每个号都打成 400 |
| `context_length_exceeded` | 400 | 同上 |
| `content_filter` / 审核拒绝 | 400 | 内容问题，与账号无关 |
| 上游 5xx / `overload` | 502/503 | 上游整体故障，换号只会放大故障面 |

这条红线是整套实现里唯一不能商量的正确性约束：单个坏请求沿着号池扫一圈，可以在一秒内把全池打成 `cooling`，恢复需要按退避曲线走完。

不换号不等于不重试。`server_is_overloaded` / `policy_capacity_unavailable` / `slow_down` 会在同一账号上做两次本地退避重试（约 1.2s、3s），并忽略上游给的 `retry-after`——实测该值稳定在 330~360 秒，是保守上限而非真实恢复点；同一账号在同一秒内既有 503 又有 200，说明这是逐请求的准入拒绝。上限两次是有意的：每次上游尝试要 6~9 秒才下发拒绝，再多就把最坏耗时推到 40 秒以上。

### 5.3 已输出帧不重放

一旦流式响应已经有任何事件写给客户端，`committed` 闸门关闭，此请求不再换号。否则客户端会收到两个账号拼接的内容。

---

## 6. 管理面

### 6.1 鉴权

| 配置 | 行为 |
| --- | --- |
| 未配 `admin_token` | 只接受 loopback 来源；非 loopback 返回 **404**（不是 403，避免暴露管理面存在） |
| 配了 `admin_token` | 所有管理请求需 `Authorization: Bearer <token>` |

写操作要求 `Content-Type: application/json`（表单型 CSRF 会被拦）。响应统一 `Cache-Control: no-store`。

### 6.2 REST 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/admin` | 面板页面 |
| GET | `/admin/api/overview` | 池级概览：总数、各状态计数、请求/成功率/token、最近恢复时间 |
| GET | `/admin/api/accounts` | 账号列表（token 一律掩码为 `前6...后4`） |
| POST | `/admin/api/accounts` | 加单个号，体：`{"auth_json":"<粘贴的 auth.json>"}` |
| POST | `/admin/api/accounts/batch` | 批量加号，体：`{"auth_json_texts":["...","..."]}` |
| PATCH | `/admin/api/accounts/{id}` | 改 `enabled` / `label` |
| DELETE | `/admin/api/accounts/{id}` | 删除账号 |
| POST | `/admin/api/accounts/{id}/probe` | 单号探活 |
| POST | `/admin/api/accounts/{id}/quota` | 单号强制刷新配额 |
| POST | `/admin/api/accounts/probe-all` | 全池探活 |
| POST | `/admin/api/quota/refresh` | 全池刷新配额（异步） |
| GET | `/admin/api/usage?window=1h\|24h\|7d` | 小时桶用量 + 窗口合计 |
| GET | `/admin/api/events?limit=200` | 状态变更事件流 |

批量加号返回逐条结果，`status` 为 `added` / `skipped` / `failed`：

```console
$ curl -sS -X POST http://127.0.0.1:18080/admin/api/accounts/batch \
    -H "Authorization: Bearer $ADMIN_TOKEN" \
    -H "Content-Type: application/json" \
    --data-binary @batch.json
{"added":2,"failed":1,"skipped":1,"results":[
  {"index":0,"status":"added","id":"eac07edc-..."},
  {"index":1,"status":"skipped","id":"eac07edc-...","reason":"duplicate_account_id"},
  {"index":2,"status":"failed","reason":"invalid_auth_json","message":"invalid Codex auth JSON; add the account again"}
]}
```

去重键是 `account_id`（来自 `tokens.account_id` 或 JWT 里的 `chatgpt_account_id`）。坏条目不影响同批其他条目。

### 6.3 事件流

只记录状态变更，不记录请求明细：`account_add`、`account_update`、`account_delete`、`cooling`、`quota_exhausted`、`auth_dead`、`probe_failed`、`switch_account`、`persist_error`。

事件正文经 `redactSensitive` 处理，不含 token、email、完整 account_id。

---

## 7. 持久化

| 文件 | 内容 | 权限 |
| --- | --- | --- |
| `<state_dir>/pool/accounts.json` | 账号凭据（access/refresh token）、备注、配额快照 | `0600` |
| `<state_dir>/pool/usage.json` | 每账号累计计数 + 168 个小时桶 | `0600` |

写入采用 `临时文件 + rename` 原子替换，与现有 `auth.json` 刷新逻辑一致。启动时若文件权限宽于 `0600`，进程会打印告警（不阻断启动，避免容器挂载场景直接起不来）。

账号的运行时状态（冷却、探测位、并发）**不落盘**：重启后统一回到 `unknown`，由首次请求或探活重新建立。这是有意的——重启前的冷却时间对重启后的进程没有约束意义，恢复旧值只会让号被错误地继续摘除。

---

## 8. 配置项

| TOML | 环境变量 | 默认 | 说明 |
| --- | --- | --- | --- |
| `pool.enabled` | `OPENAI_VIA_CODEX_POOL_ENABLED` | `false` | 总开关 |
| `pool.accounts_file` | `OPENAI_VIA_CODEX_POOL_ACCOUNTS_FILE` | `<state_dir>/pool/accounts.json` | 账号文件 |
| `pool.usage_file` | `OPENAI_VIA_CODEX_POOL_USAGE_FILE` | `<state_dir>/pool/usage.json` | 用量文件 |
| `pool.admin_token` | `OPENAI_VIA_CODEX_POOL_ADMIN_TOKEN` | 空 | 管理面令牌 |
| `pool.sticky_ttl` | `OPENAI_VIA_CODEX_POOL_STICKY_TTL` | `1800` | 粘性绑定有效期（秒） |
| `pool.sticky_max_entries` | `OPENAI_VIA_CODEX_POOL_STICKY_MAX_ENTRIES` | `10000` | 绑定表容量 |
| `pool.max_account_attempts` | `OPENAI_VIA_CODEX_POOL_MAX_ACCOUNT_ATTEMPTS` | `3` | 单请求最多尝试几个号 |
| `pool.max_account_concurrency` | `OPENAI_VIA_CODEX_POOL_MAX_ACCOUNT_CONCURRENCY` | `4` | 单号并发上限 |
| `pool.failure_threshold` | `OPENAI_VIA_CODEX_POOL_FAILURE_THRESHOLD` | `3` | 连续失败多少次进冷却 |
| `pool.cooldown_base` | `OPENAI_VIA_CODEX_POOL_COOLDOWN_BASE` | `30` | 退避基数（秒） |
| `pool.cooldown_max` | `OPENAI_VIA_CODEX_POOL_COOLDOWN_MAX` | `600` | 退避封顶（秒） |
| `pool.quota_cooldown` | `OPENAI_VIA_CODEX_POOL_QUOTA_COOLDOWN` | `3600` | 拿不到 `reset_at` 时的兜底冷却 |
| `pool.quota_enabled` | `OPENAI_VIA_CODEX_POOL_QUOTA_ENABLED` | `true` | 配额门禁开关 |
| `pool.quota_ttl` | `OPENAI_VIA_CODEX_POOL_QUOTA_TTL` | `60` | 快照新鲜期（秒） |
| `pool.quota_stale_ttl` | `OPENAI_VIA_CODEX_POOL_QUOTA_STALE_TTL` | `600` | 快照陈旧期（秒） |
| `pool.quota_interval` | `OPENAI_VIA_CODEX_POOL_QUOTA_INTERVAL` | `120` | 周期刷新间隔（秒） |
| `pool.probe_enabled` | `OPENAI_VIA_CODEX_POOL_PROBE_ENABLED` | `true` | 探活开关 |
| `pool.probe_interval` | `OPENAI_VIA_CODEX_POOL_PROBE_INTERVAL` | `300` | 探活间隔（秒） |

---

## 9. 探活

探活只打 `GET /backend-api/codex/models`，**不打 `/responses`**。

原因：`/responses` 是真实生成，每次探活都会消耗额度。池越大、探活越密，烧额度越快，而且探活流量会和业务请求抢配额。`/models` 同样需要有效凭据（能验证 401），但零生成成本。

探活结论只用于「恢复 `unknown` / `half_open`」和「确认 `auth_dead`」，不因为一次探活成功就覆盖掉配额耗尽状态。

---

## 10. 运维动作

**日常巡检**

```console
$ curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
    http://127.0.0.1:18080/admin/api/overview
$ curl -sS -H "Authorization: Bearer $ADMIN_TOKEN" \
    "http://127.0.0.1:18080/admin/api/accounts" | jq '.accounts[] | {label,state,plan_type}'
```

**换掉一个失效号**：面板上「删除」→ 重新粘贴该账号的新 `auth.json`。也可以直接 PATCH `enabled=false` 保留凭据备查。

**扩容**：把多个 `auth.json` 拼成数组一次提交，重复的 `account_id` 会被跳过，可以无脑重放同一批文件。

**降级回单账号**：`pool.enabled=false` 并重启。池文件保留不删，随时可以切回来。

---

## 11. 已知限制

- 刷新 token 时如果上游把 `refresh_token` 轮换了，旧值即失效；同一个号被两个进程同时使用时后刷新者会失败。**同一账号不要同时挂到多个实例上**。
- 用量是进程内聚合后落盘：多个实例共享同一个 `usage.json` 会互相覆盖。多实例请给每个实例独立的 `usage_file`。
- `auth_dead` 不会被自动重试修复，必须人工介入（这是 401 的语义，自动重试只会无限打上游）。
- 面板每 3 秒轮询，`use` 趋势每 15 秒刷新一次；不适合作为秒级监控，秒级请看 `/admin/api/overview`。

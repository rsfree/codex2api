# 账号池改造规范（Account Pool Spec）

> 状态：待评审 v2（v1 遗漏了配额窗口，本版修正）
> 基线：`main` @ `1d87f33`
> 范围：把单 `~/.codex/auth.json` 的后端升级为多账号池，配额感知调度 + 管理面板 + 探活 + 用量 + 会话粘性 + 熔断。

## 1. 目标与非目标

### 1.1 目标

| # | 能力 | 验收口径 |
|---|---|---|
| G1 | **配额感知调度** | 按 5h / 7d 窗口的实时用量选号，任一窗口耗尽立即摘除，`reset_at` 到期自愈 |
| G2 | 多账号调度 | 池内 N 个号按剩余配额与负载分配，单号故障不放大为全局故障 |
| G3 | 会话粘性 | 同一会话 key 在 TTL 内稳定落同一号，避免 `prompt_cache_key` 跨号导致缓存失效 |
| G4 | 熔断 | 按错误类型分类处置，认证死亡号自动摘除，限流号按上游 `reset_at` 精确唤醒 |
| G5 | 探活 | 主动用廉价端点定期验证 + 被动用真实请求结果驱动 |
| G6 | 用量 | 按号统计请求数、失败分布、token、平均耗时；**配额窗口可视化** |
| G7 | 面板 | 单页内嵌 HTML，支持单个/批量加号、启停、删除、探活、状态与配额查看 |
| G8 | 零新增依赖 | 不改 `go.mod`，不引入前端构建链，仍是单二进制 |

### 1.2 非目标

- 不做额度**预测/估算**（如"还能跑多少条消息"）。OpenAI 官方明确说明 API token 价格与订阅额度不可互推，任何换算都是错的。
- 不做服务端 OAuth 设备码登录（用户已排除），加号只接受已有 `auth.json`。
- 不做多租户 / 客户端 API key 分级配额。
- 不改前门协议：`/v1/chat/completions`、`/v1/responses` 行为与错误四键保持不变。

## 2. 架构与接线点

现有调用链（`backend.go`）：

```
server.streamResponse / createResponse
  └─ backend.stream / collect
       └─ streamWithRetries          ← committed 闸门（已输出则不再重放）
            └─ streamOnce
                 └─ doAuthenticatedWith   ← 借 cred、401 reload 重试一次
                      └─ authProvider.borrow()   ← 单账号来源
```

改造后替换两处、新增一个旁路：

```
                 └─ doAuthenticatedWith
                      └─ pool.Acquire(stickyKey) → (credentials, *lease)
                            ↑ 选号：配额 + 粘性 + 健康 + 负载
                 └─ streamWithRetries 外层
                      ↑ 池级换号循环（受 committed 约束）
   quotaWatcher（旁路 goroutine）
        └─ GET /backend-api/wham/usage  → 写入各号配额快照
```

**不改** `prepareCodexPayload`、`normalizeBackendEvent`、`responseFailureStatus`、`chatStreamState`。号池只回答两个问题：**这次用谁**、**这次失败该不该换人**。

### 2.1 接口

```go
// internal/app/pool.go
type lease struct {
    account *account
    pool    *accountPool
    closed  bool
}

func (p *accountPool) Acquire(ctx context.Context, sticky string) (*lease, error)
func (l *lease) Report(err error)   // 成功传 nil
func (l *lease) Release()           // 幂等
```

`Acquire` 返回 `errPoolEmpty` 时由 server 层翻译为 `503` + 四键 error，不向客户端暴露任何账号信息。

## 3. 配额窗口模型（核心）

### 3.1 数据来源（已实测）

```
GET https://chatgpt.com/backend-api/wham/usage
```

由 `cfg.BackendURL` 推导，复用 `backend.transcribe` 已有的写法（`backend.go:785`）：

```go
base := strings.TrimSuffix(b.cfg.BackendURL, "/codex")  // https://chatgpt.com/backend-api
target := base + "/wham/usage"
```

请求头（缺一不可）：

| Header | 值 |
|---|---|
| `Authorization` | `Bearer <access_token>` |
| `ChatGPT-Account-ID` | 账号 id |
| `originator` | `openai-api-server-via-codex` |
| `Accept` | `application/json` |
| `Cache-Control` | `no-cache` |

### 3.2 响应结构（`plus` 号实测，已脱敏）

```json
{
  "plan_type": "plus",
  "rate_limit": {
    "allowed": true,
    "limit_reached": false,
    "primary_window":   { "used_percent": 0, "limit_window_seconds": 18000,  "reset_after_seconds": 18000,  "reset_at": 1796369608 },
    "secondary_window": { "used_percent": 0, "limit_window_seconds": 604800, "reset_after_seconds": 538753, "reset_at": 1796890361 }
  },
  "code_review_rate_limit": null,
  "additional_rate_limits": null,
  "model_usage": { "gpt-6-astra": { "available": true, "available_at": null, "credits_would_enable": false } },
  "credits": { "has_credits": false, "unlimited": false, "overage_limit_reached": false, "balance": "0" },
  "spend_control": { "reached": false, "individual_limit": null },
  "rate_limit_reached_type": null,
  "rate_limit_reset_credits": { "available_count": 0, "applicable_available_count": 0 }
}
```

### 3.3 三条硬性解析规则

**规则 1：槽位名不可信，一律按 `limit_window_seconds` 归类。**

本次实测 `primary=18000(5h)`、`secondary=604800(7d)`，但这是**该账号该时刻**的排布。若代码写死 `primary == 5h`，换一个 plan 或上游调整排布就会把 7 天窗口当成 5 小时窗口判断，导致「周额度耗尽却仍被调度」或「5h 还有余额却被摘除」。归类函数：

```go
func windowKind(seconds int64) string {
    switch {
    case seconds >= 17000 && seconds <= 19000: return "5h"    // 18000
    case seconds >= 590000 && seconds <= 620000: return "7d"  // 604800
    default: return fmt.Sprintf("window_%ds", seconds)        // 未知窗口原样保留
    }
}
```

未知窗口不清除、不忽略，一律按「独立门禁」参与判断（见规则 3）。

**规则 2：门禁以布尔值为准，`used_percent` 只用做打平比较。**

`rate_limit.allowed == false` 或 `rate_limit.limit_reached == true` 时，该号**立即不可用**，不看百分比。理由是 `used_percent` 是整数百分比，`99.5%` 可能渲染成 `99`，也可能因舍入显示 `100` 但实际未耗尽；布尔值才是上游自己的判定结果。

**规则 3：任一窗口耗尽即整体不可用，不是取最小或平均。**

5h 有余额但 7d 用尽 → 该号不可调用；反之亦然。Codex 的语义是「两个限制同时生效」，不是「任一满足即可」。

### 3.4 运行时快照

```go
type quotaSnapshot struct {
    FetchedAt    time.Time
    PlanType     string
    Allowed      bool
    LimitReached bool
    ReachedType  string        // rate_limit_reached_type
    Windows      []quotaWindow // 含 primary/secondary/additional，按 WindowSeconds 升序
    Credits      quotaCredits  // has_credits / unlimited / balance
    ResetCredits int           // rate_limit_reset_credits.available_count
    Err          string        // 拉取失败原因（已脱敏），用于面板显示
}

type quotaWindow struct {
    Kind          string   // 5h / 7d / window_<n>s
    WindowSeconds int64
    UsedPercent   float64
    ResetAt       int64    // unix 秒
    Source        string   // primary / secondary / additional:<name>
}

// 有效门禁：任一窗口 ResetAt 未过且 UsedPercent>=100，或 Allowed==false
func (s *quotaSnapshot) Blocked(now time.Time) bool
// 最早自愈时间：所有已耗尽窗口中 min(ResetAt)（即"再等等就能用"的那个时刻）
func (s *quotaSnapshot) RecoverAt(now time.Time) time.Time
```

`RecoverAt` 取**已耗尽窗口**的 `min(ResetAt)`，不是 `max`：5h 窗口 1 小时后恢复、7d 窗口 5 天后恢复，那这个号 1 小时后就能继续跑 5h 内的额度，不必等 5 天。

### 3.5 快照的生命周期

`quotaSnapshot` 落盘到 `accounts.json` 的 `quota` 字段（含 `FetchedAt`），目的是重启后立即有数据，避免冷启动全盲。

**但 `unknown` 绝不等于 `exhausted`**：

| `FetchedAt` 距今 | 调度行为 |
|---|---|
| ≤ `quota_ttl`（默认 60s） | 正常作为门禁依据 |
| > `quota_ttl` 但 `limit_reached==true` 且 `RecoverAt` 未到 | **仍然拦截**（宁可少用一个号，也不要把请求打到一个必然 429 的号上） |
| > `quota_stale_ttl`（默认 600s） | 门禁降级为「不拦截」，仅靠被动 429 信号；同时触发刷新 |

## 4. 数据模型

### 4.1 账号

```go
type account struct {
    ID           string         `json:"id"`        // account_id，缺失时 sha256(email)[:16]
    Label        string         `json:"label"`
    AccountID    string         `json:"account_id"`
    Email        string         `json:"email"`     // 面板展示用，不进普通请求日志
    PlanType     string         `json:"plan_type"` // 由 quota 快照回填
    AccessToken  string         `json:"access_token"`
    RefreshToken string         `json:"refresh_token"`
    IDToken      string         `json:"id_token"`
    ExpiresAt    int64          `json:"expires_at"`
    Enabled      bool           `json:"enabled"`   // 管理员意图
    CreatedAt    int64          `json:"created_at"`
    UpdatedAt    int64          `json:"updated_at"`
    Quota        *quotaSnapshot `json:"quota"`     // 持久化快照，含 FetchedAt
}
```

运行时状态不落盘（重启后由 `Enabled` + 首次刷新重建）：

```go
type runtimeState struct {
    mu            sync.Mutex
    health        healthState  // unknown/healthy/cooling/half_open/quota_exhausted/auth_dead
    failures      int
    backoff       time.Duration
    openUntil     time.Time     // 熔断冷却截止
    probing       bool          // half_open 探测位
    inFlight      int32
    lastUsed      time.Time
    lastErrorCode string
    lastErrorAt   time.Time
    refreshing    bool          // 防止并发重复拉 usage
}
```

### 4.2 持久化文件

| 文件 | 内容 | 写入时机 | 权限 |
|---|---|---|---|
| `accounts.json` | 账号凭据 + 管理字段 + 配额快照 | 加号/删号/启停/改备注/**token 刷新后**/配额快照更新（节流 30s） | `0600` |
| `usage.json` | 用量计数器 | 30s flush、进程退出、面板刷新 | `0600` |

> 配额快照的写盘必须节流。池子 50 个号 × 60s TTL × 每次都写 = 每分钟 50 次小文件 rename，无意义且伤盘。改为：内存立即更新，落盘合并到 30s 一次的 usage flush 周期。

⚠️ `accounts.json` 含 `refresh_token`，等价账号所有权。启动时校验权限位，非 `0600` **拒绝启动**并打印修复命令。不做自动 chmod —— 静默修权限会掩盖部署错误。

### 4.3 加号校验

```json
{ "auth_json": { "auth_mode": "chatgpt", "tokens": {...} }, "label": "team-a" }
{ "auth_json_text": "<原样粘贴的 JSON>", "label": "team-a" }
```

校验顺序（任一失败返回该条错误，不写盘）：

1. JSON 可解析
2. `auth_mode == "chatgpt"`
3. `tokens.access_token` 非空
4. JWT 可解析出 `exp`
5. `exp` 已过期且 `refresh_token` 为空 → 拒收
6. 去重：`account_id` 优先，其次 `email`；均缺失则拒收
7. **加入后立即异步拉一次 `wham/usage`**，回填 `plan_type` 与窗口。失败不阻断加号，但响应里标 `quota_pending: true`

批量接口逐条处理，整体 200：

```json
{ "added": 2, "skipped": 1, "failed": 0,
  "results": [ {"index":0,"status":"added","id":"..."},
               {"index":1,"status":"skipped","reason":"duplicate_account_id"},
               {"index":2,"status":"failed","reason":"missing_access_token"} ] }
```

## 5. 调度

### 5.1 候选过滤（顺序即优先级，前一级失败才进入下一级）

```
1. Enabled == true
2. 不被 quota 快照封锁          (snapshot.Blocked() == false)
3. 熔断放行                     (health != cooling/quota_exhausted/auth_dead，或 half_open 且探测位空闲)
4. 号级并发未满                 (inFlight < max_account_concurrency)
```

四级过滤后集合为空 → `errPoolEmpty`。**错误信息按「最近一次过滤原因」分层**，面板与日志要能回答「为什么没号可用」：

| 原因 | 面板提示 |
|---|---|
| 全部禁用 | `all_disabled` |
| 全部配额耗尽 | `all_quota_exhausted` + 最早恢复时间 |
| 全部熔断 | `all_circuit_open` + 最早恢复时间 |
| 并发占满 | `all_busy` |

### 5.2 粘性 key

按优先级取第一个非空值（`server.go` 收请求处计算，**不进入上游 payload**）：

| 优先级 | 来源 |
|---|---|
| 1 | Header `X-Sticky-Session` |
| 2 | 请求体 `prompt_cache_key` |
| 3 | Header `session_id` / `x-client-request-id` |
| 4 | `sha256(第一条 system/user 消息内容)[:16]` |
| 5 | `sha256(客户端 Authorization 值)[:16]`；未配 API key 时用 IP 前两段 |

取不到 → 纯负载均衡，不建绑定。

绑定表：`map[string]binding{accountID, expiresAt}`，TTL 默认 1800s，容量 10000（先清过期，再 LRU）。绑定号被**任何一级过滤**剔除时立即解绑，本次改走均衡并重绑。

### 5.3 配平算法

无粘性或绑定失效时，候选集合按三元组排序：

```
(quotaPressure, inFlight, lastUsed)
```

`quotaPressure` = 该号所有窗口中**最高的 `used_percent`**（最紧张的窗口代表真实压力）。用 `power of two choices` 降低碰撞：随机抽 2 个，比较三元组取优，`ID` 字典序兜底以保证测试可断言。

选这个而不是加权分数：无需维护成功率滑窗、无冷启动预热期、天然避免并发打爆同一个空闲号。

### 5.4 并发控制

- 池级：沿用 `server.slots`（`max_concurrent_requests`），不在本次范围
- 号级：`max_account_concurrency`（默认 4），`Acquire` 非阻塞占用，满则跳过

号级并发必须有，否则粘性会把单号打成串行瓶颈。

## 6. 熔断状态机

### 6.1 状态

```
                ┌──────────┐
   加号/探活成功  │          │ 连续失败 >= threshold
   ┌───────────►│ healthy  ├────────────┐
   │            └────┬─────┘             ▼
   │  half_open      │            ┌───────────┐
   │  探测成功        │            │  cooling  │◄──┐
   └─────────────────┴───────────►└─────┬─────┘   │ half_open 失败
                     ▲                   │         │ 退避翻倍
                     │ openUntil 到期     ▼         │
                ┌────┴─────┐      ┌────────────────┴──┐
                │half_open │      │ quota_exhausted   │
                └──────────┘      └───────────────────┘
```

| 状态 | 参与调度 | 解除条件 |
|---|---|---|
| `healthy` | 是 | — |
| `cooling` | 否 | `openUntil` 到期 → `half_open` |
| `half_open` | 单并发探测位 | 成功 → `healthy`；失败 → `cooling` 且退避翻倍 |
| `quota_exhausted` | 否 | **`snapshot.RecoverAt` 到期** → `half_open`（不是固定冷却） |
| `auth_dead` | 否 | 只能重新加号 / 人工启用 |

`quota_exhausted` 用 `reset_at` 精确唤醒是本设计的关键：上游已经告诉我们什么时候恢复，再猜一个固定冷却值毫无理由。

### 6.2 错误分类表（核心，封闭集合）

**换号白名单是封闭集合**，未列出的一律不换号。

| 上游信号 | 记号故障 | 状态动作 | 换号 | 对外 |
|---|---|---|---|---|
| `401` 首次 | 否 | 刷新 token，同号重试 | 否 | — |
| `401` 且刷新失败（`invalid_grant`/无 refresh_token） | 是 | `auth_dead` | **是** | 池内有余则继续 |
| `401` 刷新成功但仍 `401` | 是 | `auth_dead` | **是** | 同上 |
| `429` + `usage_limit_reached` 等额度类 `¹` | 是 | `quota_exhausted`，`openUntil = quota.RecoverAt`（无快照才回退 `quota_cooldown`） | **是** | 同上 |
| `429` + `rate_limit_exceeded` | 是 | `cooling` = `Retry-After` 或退避 | **是** | 同上 |
| `429` 无 code 无 advice | 是 | `cooling` 60s | **是** | 同上 |
| `503` `server_is_overloaded` / `policy_capacity_unavailable` | 否 `²` | 不改状态 | 否 | 透传 503 |
| `5xx` 其他（含 502） | 否 `²` | 不改状态 | 否 | 透传 |
| `400` `invalid_prompt`/`invalid_request`/`context_length_exceeded` | **否** | **不改状态** | **否** | 透传 4xx |
| `400` `content_filter`/`cyber_policy`/`bio_policy` | **否** | 不改状态 | **否** | 透传 4xx |
| 连接失败 / TLS / 未输出即超时 | 是 | 计数，连续 3 次 → `cooling` 30s | 是 | 池内有余则继续 |
| **已输出任何事件后失败** | 是 `³` | 计数 | **否（硬约束）** | error 帧 + `[DONE]` |

`¹` `usage_limit_reached`、`usage_not_included`、`insufficient_quota`、`credit_balance_exhausted`、`organization_spend_limit_exceeded`、`project_spend_limit_exceeded`、`organization_usage_limit_exceeded`

`²` 上游整体故障时换号无收益（同机房同服务），切号只会加速耗尽并发并放大故障面。刻意选择。

`³` 仍计号失败，但**绝不换号重放**：客户端已收到部分内容，换号拼接必然产生错误上下文。沿用现有 `committed` 语义。

**额度类错误与 `quota_exhausted` 的联动**：收到 `usage_limit_reached` 时**强制异步刷新该号快照**，用真实 `reset_at` 校准 `openUntil`。若刷新失败，回退 `quota_cooldown`（默认 3600s）。

### 6.3 退避

```
backoff = min(cooldown_base * 2^(failures-threshold), cooldown_max)
```

默认 30s / 600s / threshold=3。命中 `Retry-After` 时优先用上游值（上限 30s，与现有 `maxRetryAdvice` 对齐），但下限 `cooldown_base`。

## 7. 换号重试预算

```go
const defaultMaxAccountAttempts = 3
```

- 单请求最多尝试 `min(max_account_attempts, 当前可用号数)` 个号
- 每次换号 sleep `50ms + rand(150ms)` 抖动
- 换号次数**不消耗** `max_retries`（后者是同号瞬时错误重试），两者独立
- 耗尽 → 返回最后一个错误；属池内耗尽语义则统一 `503` + 四键

### 7.1 流式 committed 闸门

现有 `committed` 是 `streamWithRetries` 的局部变量，需外提：

```go
type attemptState struct{ committed atomic.Bool }
```

`fn` 第一次被调用（非 held 事件）时置位。外层：

```go
for attempt := 0; attempt < maxAttempts; attempt++ {
    lease, err := pool.Acquire(ctx, sticky)
    if err == errPoolEmpty { return err }
    st := &attemptState{}
    err = b.streamWithRetries(ctx, payload, hold, fn, st)
    lease.Report(err); lease.Release()
    if st.committed.Load() || !switchable(err) { return err }
}
```

`switchable(err)` 只对 §6.2 标「是」的错误返回 true。

## 8. 探活与配额刷新

两者是不同频率、不同端点，**不要合并**：

| 任务 | 端点 | 频率 | 用途 |
|---|---|---|---|
| 配额刷新 | `GET /backend-api/wham/usage` | `quota_interval`（默认 120s，仅对可用号） | 更新窗口百分比与 `reset_at` |
| 探活 | `GET {backend}/models` | `probe_interval`（默认 300s，仅对 `unknown`/到期 `cooling`） | 验证凭据与连通性 |

### 8.1 配额刷新策略（必须防请求放大）

每个真实请求前都查一次 usage 会让上游调用量**翻倍**，且 wham 端点自身也可能限流。策略：

1. **缓存优先**：`FetchedAt` 在 `quota_ttl`（60s）内的快照直接复用
2. **异步刷新**：快照过期时，若该号 `inFlight == 0` 且 `refreshing == false`，起 goroutine 刷新，**不阻塞当前请求**
3. **周期兜底**：`quotaWatcher` 每 `quota_interval`（120s）串行刷新全部可用号，并发上限 2
4. **事件驱动**：收到 `usage_limit_reached` 或 `429` 时强制刷新该号
5. **加号后立即刷一次**

有效上游调用量 ≈ `池大小 × 每 120s 一次`，与真实请求量解耦。

### 8.2 探活约束

- **只用 `GET /models`**，禁用 `/responses`（会真实消耗额度）
- `healthy` 号不周期探活（被动结果足够）
- 全局探活并发 ≤ 2，同号串行
- 面板 `POST /accounts/{id}/probe`、`/probe-all` 手动触发，同样受限
- 探活成功不会把 `quota_exhausted` 直接改回 `healthy`，必须走 `RecoverAt` 判定 —— 凭据有效 ≠ 额度可用

## 9. 用量统计

### 9.1 按号字段

| 字段 | 来源 |
|---|---|
| `requests` / `success` / `failed` | 服务端计数 |
| `errors{code: count}` | `responseFailureError.Code` |
| `tokens{input, output, total, cached}` | 流：`response.completed` 的 `response.usage`；非流：`collect` 结果 |
| `latency_ms.sum/count`、`ttft_ms.sum/count` | 请求起止 / 首个 SSE 事件 |
| `switch_away` | 该号被换走次数 |
| `quota_blocked` | 该号因配额被跳过次数 |
| `last_used` | unix 秒 |

### 9.2 聚合

- 全局总计（永久）+ 小时桶（168 个，7 天）
- 桶 key：`YYYY-MM-DDTHH`（本地时区）
- 只存聚合，不存单条流水

### 9.3 明确不做

**不把 token 数换算成额度百分比。** 订阅额度按消息/任务复杂度计，不是按 token；OpenAI 官方明确说不可用 API 价格推算。面板上 token 与 used_percent 并列展示，但**不做任何相关性推断或预测**。

## 10. HTTP API

### 10.1 鉴权

- `pool.admin_token` 或 `OPENAI_VIA_CODEX_ADMIN_TOKEN`
- **未配置时只允许 `127.0.0.1` / `::1`，其他来源返回 404**（不是 403 —— 不暴露管理面存在）
- 已配置时校验 `Authorization: Bearer <token>`，复用 `validBearer` 常量时间比较
- 与 `/v1` 的 `server.api_key` 完全分离

### 10.2 端点

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/admin` | 内嵌单页 |
| GET | `/admin/api/overview` | 各状态计数、总请求/token、最早恢复时间 |
| GET | `/admin/api/accounts` | 列表（凭据脱敏 + 配额快照） |
| POST | `/admin/api/accounts` | 单个加号 |
| POST | `/admin/api/accounts/batch` | 批量加号 |
| PATCH | `/admin/api/accounts/{id}` | `{enabled?, label?}` |
| DELETE | `/admin/api/accounts/{id}` | 删除 |
| POST | `/admin/api/accounts/{id}/probe` | 单号探活 |
| POST | `/admin/api/accounts/{id}/quota` | 强制刷新配额 |
| POST | `/admin/api/accounts/probe-all` | 全量探活 |
| POST | `/admin/api/quota/refresh` | 全量刷新配额 |
| GET | `/admin/api/usage?window=1h\|24h\|7d` | 用量聚合 |
| GET | `/admin/api/events?limit=200` | 事件环形缓冲（换号/熔断/配额耗尽/刷新失败） |

### 10.3 脱敏

```json
{ "access_token_masked": "eyJhbG...9xQz", "has_refresh_token": true,
  "expires_at": 1790000000, "expires_in": 3600,
  "quota": { "plan_type": "plus", "fetched_at": 1796342400,
             "allowed": true, "limit_reached": false,
             "windows": [ {"kind":"5h","used_percent":0,"reset_at":1796369608},
                          {"kind":"7d","used_percent":0,"reset_at":1796890361} ] } }
```

- 任何端点不返回完整 token
- `wham/usage` 返回的 `user_id` / `email` 只用于面板展示与去重，**不写入请求日志、不进事件流正文**

## 11. 面板

### 11.1 布局

```
┌ 概览条 ─────────────────────────────────────────────────────────┐
│ 可用 3 · 配额耗尽 1 · 冷却 0 · 失效 1 · 禁用 0                   │
│ 请求 12,480  token 8.2M  成功率 99.2%   最近恢复 23m 后          │
│                                    [刷新] [全量探活] [刷新配额]  │
├ 加号区 ─────────────────────────────────────────────────────────┤
│ [单个粘贴]  [批量粘贴 / 拖拽 .json]  [提交]                      │
├ 账号表 ─────────────────────────────────────────────────────────┤
│ ● 备注 email plan │ 5h ▓▓▓░░ 41% │ 7d ▓▓░░░ 22% │ 并发 │ ... │
└─────────────────────────────────────────────────────────────────┘
```

### 11.2 配额列

每个窗口一个单元格，三行信息：

1. 迷你进度条（`used_percent`），颜色：<70% 绿 / 70–89% 黄 / ≥90% 红
2. 百分比数字
3. 重置倒计时（`reset_at - now`），格式 `23m` / `6d`

窗口按 `limit_window_seconds` 升序排列，未知窗口另起一列并显示 `Nd` 或 `Nds`。**不硬编码「只有两列」**。

### 11.3 状态灯

| 颜色 | 状态 |
|---|---|
| 绿 | `healthy` |
| 黄 | `cooling`（悬停显示剩余） |
| 橙 | `half_open` / `quota_exhausted`（显示恢复倒计时） |
| 红 | `auth_dead` |
| 灰 | `Enabled=false` |
| 空心 | `unknown` |

### 11.4 交互

- 3s 轮询 `overview` + `accounts`（不用 SSE，避免长连接占槽）
- 批量粘贴：每行一个 JSON 或一个 JSON 数组，前端先 `JSON.parse` 逐行校验
- 删除二次确认，显示 email + account_id 尾号
- 失败条目列出 `index` + `reason`，不弹全局 alert

## 12. 配置

```toml
[pool]
enabled = true
accounts_file = "~/.config/openai-api-server-via-codex/accounts.json"
usage_file = "~/.config/openai-api-server-via-codex/usage.json"
sticky_ttl = 1800.0
sticky_max_entries = 10000
max_account_attempts = 3
max_account_concurrency = 4
failure_threshold = 3
cooldown_base = 30.0
cooldown_max = 600.0
quota_cooldown = 3600.0      # 拿不到 reset_at 时的额度冷却回退

# 配额
quota_enabled = true
quota_ttl = 60.0             # 快照视为新鲜的时长
quota_stale_ttl = 600.0      # 超过后门禁降级
quota_interval = 120.0       # 周期刷新间隔

probe_enabled = true
probe_interval = 300.0
admin_token = ""
```

环境变量前缀 `OPENAI_VIA_CODEX_POOL_*`。

**向后兼容**：`pool.enabled=false` → 完全走现有 `authProvider`，行为零变化。`enabled=true` 且 `accounts.json` 不存在、但 `auth_json` 存在时，**自动导入为池中第一个号并落盘**，保证老部署升级即可用。

## 13. 与 chat-adapter 规范的对应

| 规范条款 | 落点 |
|---|---|
| 前门固定 `POST /v1/chat/completions` | 已满足（`server.go:231`） |
| 错误体固定四键，不回显上游 message/账号/URL | 已满足（`writeError`）；号池新增错误必须走同一函数 |
| 流开始后不改 HTTP 状态，error 帧 + `[DONE]` | 已满足（`streamResponse:397`）；换号不越过 `committed` |
| `invalid_prompt` 必须 4xx 且不可重试 | 已满足（`responseFailureStatus`）；**本次新增：不可换号、不改号状态**（§6.2） |
| `[DONE]` 不是成功终态 | 已满足（`streamOnce:566`），不改 |
| Key 只按已验证 hostname 推断 | 号池凭据全部来自显式加号，无推断 |

**本次新增红线**：`invalid_request` 类错误进入号池后，必须同时「不换号 + 不改号状态」，否则一个坏请求能把全池打成 `cooling`。回归测试必测。

## 14. 实施与验收

### 14.1 文件划分

| 文件 | 职责 | 预估 |
|---|---|---|
| `internal/app/pool.go` | 池、账号、调度、粘性、状态机、Report | ~750 行 |
| `internal/app/quota.go` | wham/usage 拉取、窗口解析、快照缓存、watcher | ~300 行 |
| `internal/app/pool_store.go` | 两文件原子读写、权限校验、节流 flush | ~250 行 |
| `internal/app/pool_admin.go` | `/admin` 路由、鉴权、脱敏、事件缓冲 | ~400 行 |
| `internal/app/admin/index.html` | 内嵌单页（`go:embed`） | ~650 行 |
| `internal/app/backend.go` | `doAuthenticatedWith` + 换号循环 | 改 ~80 行 |
| `internal/app/server.go` | sticky key、`/admin` 分支、`errPoolEmpty` 翻译 | 改 ~20 行 |
| `internal/app/config.go` | `[pool]` 段 | 改 ~70 行 |
| 测试 | 见 14.4 | ~1000 行 |

### 14.2 里程碑

| M | 内容 | 出口条件 |
|---|---|---|
| M1 | 池核心 + 配额解析 + 调度 + 粘性 + 熔断 | 14.4 的 1–10 全绿，`go vet` 干净 |
| M2 | 持久化 + 加号 API + 脱敏 | 重启后账号/用量/配额快照恢复，权限校验生效 |
| M3 | 面板 UI（含配额列与倒计时） | 加号/启停/删除/探活/刷新配额/状态/用量全部可用 |
| M4 | quotaWatcher + usage 小时桶 | 刷新不放大真实请求量，7 天桶滚动正确 |

### 14.3 兼容性

`pool.enabled=false` 时 `go test ./...` 100% 通过，且不修改任何现有测试断言。

### 14.4 必测清单

1. 401 → 刷新成功 → 同号重试成功（不回归）
2. 401 → 刷新失败 → 换号 → 成功，原号 `auth_dead`
3. `429 rate_limit_exceeded` → 冷却该号 → 换号成功
4. **`400 invalid_prompt` → 不换号，其他号调用次数为 0，全池状态不变**
5. 流已输出首事件后 502 → 不换号、不重放，error 帧 + `[DONE]`
6. 全池不可用 → `503`，响应体仅四键，无 email/account_id/token 片段
7. 粘性：同 key 连发 10 次，`switch_away=0`，全落同一 `account_id`
8. 熔断：3 次失败 → `cooling` → 到期 `half_open` → 1 次成功 → `healthy`
9. 批量加号：重复 `account_id` 记 `skipped`，坏 JSON 记 `failed`，合法条目仍入库
10. 脱敏：`GET /admin/api/accounts` 全文不含完整 token 子串
11. **`primary_window` 为 7d、`secondary_window` 为 5h（槽位颠倒）时，归类和门禁仍正确**
12. **5h 耗尽（100%）而 7d 有余额 → 该号不可用；`reset_at` 到期后自动恢复，无需人工**
13. **7d 耗尽而 5h 有余额 → 该号不可用**
14. **`allowed=false` 但 `used_percent` 显示两位数 → 以布尔为准，摘除**
15. **`429 usage_limit_reached` → `openUntil` 等于快照 `RecoverAt`，而非固定 1h**
16. **配额快照缺失（新加号 / 拉取失败）→ 不拦截，仅靠被动 429**
17. **`wham/usage` 返回 401 → 触发 token 刷新；刷新失败 → `auth_dead`；网络失败 → 仅标记 `quota.err`，不影响调度**
18. **并发 3 个请求打到同一过期快照 → 只发出 1 次 usage 请求（`refreshing` 互斥）**
19. `pool.enabled=false` 时全量旧测试通过

## 15. 风险

| 风险 | 影响 | 缓解 |
|---|---|---|
| `accounts.json` 泄露 | 全部账号失守 | 0600 强校验、拒绝启动、文档强调不进镜像层 |
| 槽位名假设错误 | 窗口判错，耗尽号仍被调度 | §3.3 规则 1，按秒数归类 + 测试 11 |
| wham/usage 被上游变更或限流 | 配额信息失真 | 结构缺失降级 `unknown`（不拦），`quota_enabled=false` 可完全关闭 |
| 号池掩盖单号故障 | 排障变难 | 事件流记录每次换号原因；面板显示 `switch_away` / `last_error_code` |
| 上游按账号封禁 | 池子整体衰减 | `auth_dead` 不自动重试、不自动删除，保留证据 |
| 粘性表内存膨胀 | 长跑进程内存增长 | TTL + 容量双限 + 定期淘汰 |
| 探活误判 | 正常号被摘除 | 只用 `/models`；`cooling` 到期先进 `half_open` 单请求验证 |

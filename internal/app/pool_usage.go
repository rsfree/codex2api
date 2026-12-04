package app

import (
	"sort"
	"sync"
	"time"
)

// usageBucketHours 是小时桶的保留数量：7 天 = 168 小时。只存聚合，
// 不存单条流水——面板要的是趋势，不是可被 GDPR 审视的请求明细。
const usageBucketHours = 168

type usageTokens struct {
	Input  int64 `json:"input"`
	Output int64 `json:"output"`
	Total  int64 `json:"total"`
	Cached int64 `json:"cached"`
}

func (t *usageTokens) add(other usageTokens) {
	t.Input += other.Input
	t.Output += other.Output
	t.Total += other.Total
	t.Cached += other.Cached
}

// sumCount 用「和 + 次数」存均值，避免引入浮点累加误差，
// 也让 JSON 落盘保持精确。
type sumCount struct {
	Sum   int64 `json:"sum"`
	Count int64 `json:"count"`
}

func (s *sumCount) add(value int64) {
	s.Sum += value
	s.Count++
}

func (s sumCount) average() float64 {
	if s.Count == 0 {
		return 0
	}
	return float64(s.Sum) / float64(s.Count)
}

type accountUsage struct {
	Requests   int64            `json:"requests"`
	Success    int64            `json:"success"`
	Failed     int64            `json:"failed"`
	Errors     map[string]int64 `json:"errors,omitempty"`
	Tokens     usageTokens      `json:"tokens"`
	LatencyMs  sumCount         `json:"latency_ms"`
	TTFTMs     sumCount         `json:"ttft_ms"`
	SwitchAway int64            `json:"switch_away"`
	QuotaBlock int64            `json:"quota_blocked"`
	LastUsed   int64            `json:"last_used"`
}

type usageBucket struct {
	Hour     string      `json:"hour"`
	Requests int64       `json:"requests"`
	Success  int64       `json:"success"`
	Failed   int64       `json:"failed"`
	Tokens   usageTokens `json:"tokens"`
}

type usageState struct {
	Since    int64                    `json:"since"`
	Accounts map[string]*accountUsage `json:"accounts"`
	Buckets  []usageBucket            `json:"buckets"`
}

func newUsageState() *usageState {
	return &usageState{
		Since:    time.Now().Unix(),
		Accounts: map[string]*accountUsage{},
	}
}

// normalize 修补反序列化后的零值容器，并裁剪超额桶。
// 旧版本文件里 accounts 可能是 null，这里统一成可用形态。
func (s *usageState) normalize() {
	if s.Accounts == nil {
		s.Accounts = map[string]*accountUsage{}
	}
	if s.Since == 0 {
		s.Since = time.Now().Unix()
	}
	sort.Slice(s.Buckets, func(i, j int) bool { return s.Buckets[i].Hour < s.Buckets[j].Hour })
	if len(s.Buckets) > usageBucketHours {
		s.Buckets = s.Buckets[len(s.Buckets)-usageBucketHours:]
	}
}

func (s *usageState) account(id string) *accountUsage {
	entry := s.Accounts[id]
	if entry == nil {
		entry = &accountUsage{}
		s.Accounts[id] = entry
	}
	return entry
}

// bucketFor 返回当前小时的桶，必要时创建并裁剪历史。
func (s *usageState) bucketFor(now time.Time) *usageBucket {
	// 用 logTZ 而不是容器本地时区：镜像默认 UTC，按 UTC 切小时会让
	// 面板的小时图整体偏 8 小时。
	hour := hourKeyOf(now)
	for i := range s.Buckets {
		if s.Buckets[i].Hour == hour {
			return &s.Buckets[i]
		}
	}
	s.Buckets = append(s.Buckets, usageBucket{Hour: hour})
	sort.Slice(s.Buckets, func(i, j int) bool { return s.Buckets[i].Hour < s.Buckets[j].Hour })
	if len(s.Buckets) > usageBucketHours {
		s.Buckets = s.Buckets[len(s.Buckets)-usageBucketHours:]
	}
	// 裁剪后切片可能已重排，重新定位当前小时。
	for i := range s.Buckets {
		if s.Buckets[i].Hour == hour {
			return &s.Buckets[i]
		}
	}
	return nil
}

// usageOutcome 是一次上游尝试的结果。它只描述事实，不做判断：
// 是否算成功、错误码是什么，都由调用方在拿到 fn 的返回值后决定。
type usageOutcome struct {
	Success   bool
	ErrorCode string
	Tokens    usageTokens
	Latency   time.Duration
	TTFT      time.Duration
}

// usageTracker 是加锁的用量容器。它独立于 pool.mu：
// 记录用量发生在每个请求的完成路径上，不能与调度锁产生耦合。
type usageTracker struct {
	mu    sync.Mutex
	state *usageState
}

func newUsageTracker() *usageTracker {
	return &usageTracker{state: newUsageState()}
}

func (t *usageTracker) replace(state *usageState) {
	if state == nil {
		return
	}
	state.normalize()
	t.mu.Lock()
	t.state = state
	t.mu.Unlock()
}

// snapshot 返回深拷贝，供落盘与 HTTP 响应使用。
// 直接返回内部指针会让 json.Marshal 与并发写入竞争。
func (t *usageTracker) snapshot() *usageState {
	t.mu.Lock()
	defer t.mu.Unlock()
	copied := &usageState{Since: t.state.Since, Accounts: make(map[string]*accountUsage, len(t.state.Accounts))}
	for id, entry := range t.state.Accounts {
		clone := *entry
		if entry.Errors != nil {
			clone.Errors = make(map[string]int64, len(entry.Errors))
			for code, count := range entry.Errors {
				clone.Errors[code] = count
			}
		}
		copied.Accounts[id] = &clone
	}
	copied.Buckets = append([]usageBucket(nil), t.state.Buckets...)
	return copied
}

func (t *usageTracker) record(id string, outcome usageOutcome, now time.Time) {
	if id == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	entry := t.state.account(id)
	entry.Requests++
	entry.LastUsed = now.Unix()
	if outcome.Success {
		entry.Success++
	} else if outcome.ErrorCode != "" {
		entry.Failed++
		if entry.Errors == nil {
			entry.Errors = map[string]int64{}
		}
		entry.Errors[outcome.ErrorCode]++
	} else {
		entry.Failed++
	}
	entry.Tokens.add(outcome.Tokens)
	entry.LatencyMs.add(outcome.Latency.Milliseconds())
	if outcome.TTFT > 0 {
		entry.TTFTMs.add(outcome.TTFT.Milliseconds())
	}
	if bucket := t.state.bucketFor(now); bucket != nil {
		bucket.Requests++
		if outcome.Success {
			bucket.Success++
		} else {
			bucket.Failed++
		}
		bucket.Tokens.add(outcome.Tokens)
	}
}

func (t *usageTracker) markQuotaBlocked(id string) {
	if id == "" {
		return
	}
	t.mu.Lock()
	t.state.account(id).QuotaBlock++
	t.mu.Unlock()
}

func (t *usageTracker) markSwitchAway(id string) {
	if id == "" {
		return
	}
	t.mu.Lock()
	t.state.account(id).SwitchAway++
	t.mu.Unlock()
}

func (t *usageTracker) prune(keep map[string]bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id := range t.state.Accounts {
		if !keep[id] {
			delete(t.state.Accounts, id)
		}
	}
}

// window 返回最近 span 时长对应的小时桶。按「桶数量」而不是时间字符串裁剪：
// 24h 应当恰好是 24 个点，若按 cutoff 比较会带出第 25 个部分小时，
// 图上就会多出一根半截的柱子。
func (t *usageTracker) window(now time.Time, span time.Duration) []usageBucket {
	t.mu.Lock()
	defer t.mu.Unlock()
	total := len(t.state.Buckets)
	if total == 0 {
		// 返回空切片而不是 nil：JSON 里是 [] 而不是 null，前端不必写额外判空。
		return []usageBucket{}
	}
	count := int(span / time.Hour)
	if count < 1 {
		count = 1
	}
	if count > total {
		count = total
	}
	// 只保留截止到 now 所在小时的桶：now 早于最新桶时（例如回放历史数据）
	// 不能把未来的桶算进来。
	current := hourKeyOf(now)
	end := 0
	for i := range t.state.Buckets {
		if t.state.Buckets[i].Hour <= current {
			end = i + 1
		}
	}
	if end == 0 {
		return []usageBucket{}
	}
	start := end - count
	if start < 0 {
		start = 0
	}
	return append([]usageBucket(nil), t.state.Buckets[start:end]...)
}

// totals 汇总全局计数，供概览条使用。
func (t *usageTracker) totals() (requests, success, failed int64, tokens usageTokens) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, entry := range t.state.Accounts {
		requests += entry.Requests
		success += entry.Success
		failed += entry.Failed
		tokens.add(entry.Tokens)
	}
	return requests, success, failed, tokens
}

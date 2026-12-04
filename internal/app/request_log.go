package app

import (
	"context"
	"math"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// requestLogCapacity 是内存环形缓冲的容量。它只承担两件事：面板的
// 实时视图，以及重启后从最近一天明细回填的首屏。长期历史在
// requestArchive 里，环形缓冲本身不承担账本职责。
const requestLogCapacity = 500

// requestLogEntry 是一条已完成的请求。字段刻意保持扁平：
// 面板按列渲染，不需要嵌套。
type requestLogEntry struct {
	Seq        uint64  `json:"seq"`
	At         int64   `json:"at"` // unix 毫秒
	Method     string  `json:"method"`
	Path       string  `json:"path"`
	Model      string  `json:"model,omitempty"`
	Account    string  `json:"account,omitempty"`
	Status     int     `json:"status"`
	DurationMs float64 `json:"duration_ms"`
	TTFTMs     float64 `json:"ttft_ms,omitempty"`
	TokensIn   int64   `json:"tokens_in"`
	TokensOut  int64   `json:"tokens_out"`
	// TokensCached 是输入里命中缓存的部分。它与输入不是并列关系：
	// 云端按 cached 折扣计价，缺了它就算不出真实成本。
	TokensCached int64 `json:"tokens_cached,omitempty"`
	Stream     bool    `json:"stream"`
	Attempts   int     `json:"attempts"`
	ErrorCode  string  `json:"error_code,omitempty"`
	ClientIP   string  `json:"client_ip,omitempty"`
}

type requestLogRing struct {
	mu   sync.Mutex
	seq  uint64
	buf  []requestLogEntry
	next int
	full bool
}

func newRequestLogRing(size int) *requestLogRing {
	if size <= 0 {
		size = requestLogCapacity
	}
	return &requestLogRing{buf: make([]requestLogEntry, size)}
}

// add 返回写入后的条目（含分配的 Seq）。调用方拿它去落盘，
// 明细里的 Seq 才能与内存视图对得上。
func (r *requestLogRing) add(entry requestLogEntry) requestLogEntry {
	if r == nil {
		return entry
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	entry.Seq = r.seq
	r.buf[r.next] = entry
	r.next = (r.next + 1) % len(r.buf)
	if r.next == 0 {
		r.full = true
	}
	return entry
}

// entries 返回缓冲区内容，按时间倒序。
func (r *requestLogRing) entries() []requestLogEntry {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	total := r.next
	if r.full {
		total = len(r.buf)
	}
	out := make([]requestLogEntry, 0, total)
	for i := 0; i < total; i++ {
		idx := (r.next - 1 - i + 2*len(r.buf)) % len(r.buf)
		out = append(out, r.buf[idx])
	}
	return out
}

// recent 支持按模型与「仅失败」过滤。limit<=0 返回全部。
func (r *requestLogRing) recent(limit int, model string, onlyFailed bool) []requestLogEntry {
	all := r.entries()
	out := make([]requestLogEntry, 0, len(all))
	for _, e := range all {
		if model != "" && e.Model != model {
			continue
		}
		if onlyFailed && e.Status < 400 && e.ErrorCode == "" {
			continue
		}
		out = append(out, e)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

type modelStat struct {
	Model       string  `json:"model"`
	Requests    int     `json:"requests"`
	Failed      int     `json:"failed"`
	SuccessRate float64 `json:"success_rate"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
	AvgTTFTMs   float64 `json:"avg_ttft_ms"`
	TokensIn     int64   `json:"tokens_in"`
	TokensOut    int64   `json:"tokens_out"`
	TokensCached int64   `json:"tokens_cached"`
	LastError    string  `json:"last_error,omitempty"`
	LastAt      int64   `json:"last_at"`
}

// modelStats 从缓冲区现算每模型的实测表现。样本是最近 N 条请求，
// 不是全量账本——面板上要标注这一点，避免被当成长期统计。
func (r *requestLogRing) modelStats() []modelStat {
	all := r.entries()
	grouped := map[string][]requestLogEntry{}
	for _, e := range all {
		if e.Model == "" {
			continue
		}
		grouped[e.Model] = append(grouped[e.Model], e)
	}
	stats := make([]modelStat, 0, len(grouped))
	for model, entries := range grouped {
		stat := modelStat{Model: model, Requests: len(entries)}
		durations := make([]float64, 0, len(entries))
		var ttftSum float64
		var ttftCount int
		for _, e := range entries {
			if e.Status >= 400 || e.ErrorCode != "" {
				stat.Failed++
				if stat.LastError == "" {
					stat.LastError = e.ErrorCode
					if stat.LastError == "" {
						stat.LastError = "http_" + strconv.Itoa(e.Status)
					}
				}
			}
			if e.DurationMs > 0 {
				durations = append(durations, e.DurationMs)
			}
			if e.TTFTMs > 0 {
				ttftSum += e.TTFTMs
				ttftCount++
			}
			if e.At > stat.LastAt {
				stat.LastAt = e.At
			}
			stat.TokensIn += e.TokensIn
			stat.TokensOut += e.TokensOut
			stat.TokensCached += e.TokensCached
		}
		if stat.Requests > 0 {
			stat.SuccessRate = float64(stat.Requests-stat.Failed) / float64(stat.Requests)
		}
		if ttftCount > 0 {
			stat.AvgTTFTMs = ttftSum / float64(ttftCount)
		}
		sort.Float64s(durations)
		stat.P50Ms = percentile(durations, 0.50)
		stat.P95Ms = percentile(durations, 0.95)
		stats = append(stats, stat)
	}
	sort.Slice(stats, func(i, j int) bool {
		if stats[i].Requests != stats[j].Requests {
			return stats[i].Requests > stats[j].Requests
		}
		return stats[i].Model < stats[j].Model
	})
	return stats
}

// percentile 用 nearest-rank：小样本下比线性插值更不容易给出
// 「看起来精确、实际没人观测到」的数字。
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// requestTrace 由 HTTP 层创建，经 context 传给号池层填充，
// 请求结束时统一落进环形缓冲。所有字段都有锁：号池的重试在
// 同一个 ctx 上串行执行，但 WebSocket 路径可能并发写。
type requestTrace struct {
	mu        sync.Mutex
	model     string
	stream    bool
	account   string
	attempts  int
	tokensIn     int64
	tokensOut    int64
	tokensCached int64
	ttft      time.Duration
	errorCode string
}

type requestTraceSnapshot struct {
	Model     string
	Stream    bool
	Account   string
	Attempts  int
	TokensIn     int64
	TokensOut    int64
	TokensCached int64
	TTFT      time.Duration
	ErrorCode string
}

func (t *requestTrace) setModel(model string) {
	if t == nil || model == "" {
		return
	}
	t.mu.Lock()
	t.model = model
	t.mu.Unlock()
}

func (t *requestTrace) setStream(stream bool) {
	if t == nil || !stream {
		return
	}
	t.mu.Lock()
	t.stream = true
	t.mu.Unlock()
}

// noteAttempt 在一次上游尝试结束后记录账号与用量。换号时后一次覆盖前一次：
// 日志回答的是「这次请求最终由谁服务」，历史尝试留在事件流里。
func (t *requestTrace) noteAttempt(account string, tokens usageTokens, ttft time.Duration, err error) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.attempts++
	if account != "" {
		t.account = account
	}
	if tokens.Total > 0 || tokens.Input > 0 || tokens.Output > 0 {
		t.tokensIn = tokens.Input
		t.tokensOut = tokens.Output
		t.tokensCached = tokens.Cached
	}
	// 首字只对成功请求有意义：失败时上游可能只发了一个 error 事件，
	// 把它当 TTFT 会让人误以为模型已经开始吐字。
	if err == nil && ttft > 0 {
		t.ttft = ttft
	}
	if err != nil {
		t.errorCode = failureCode(err)
		if t.errorCode == "" {
			t.errorCode = "upstream_error"
		}
	} else {
		t.errorCode = ""
	}
}

func (t *requestTrace) snapshot() requestTraceSnapshot {
	if t == nil {
		return requestTraceSnapshot{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return requestTraceSnapshot{
		Model:     t.model,
		Stream:    t.stream,
		Account:   t.account,
		Attempts:  t.attempts,
		TokensIn:  t.tokensIn,
		TokensOut:    t.tokensOut,
		TokensCached: t.tokensCached,
		TTFT:      t.ttft,
		ErrorCode: t.errorCode,
	}
}

type traceContextKey struct{}

func withTrace(ctx context.Context, trace *requestTrace) context.Context {
	return context.WithValue(ctx, traceContextKey{}, trace)
}

func traceFrom(ctx context.Context) *requestTrace {
	value, _ := ctx.Value(traceContextKey{}).(*requestTrace)
	return value
}

// accountTag 是日志里显示账号的最短可辨认标识：优先备注，其次邮箱，
// 最后用 account_id 后 6 位。不展示完整 ID —— 日志会在浏览器里长留。
func accountTag(acc *account) string {
	if acc == nil {
		return ""
	}
	if acc.Label != "" {
		return acc.Label
	}
	if acc.Email != "" {
		return acc.Email
	}
	if len(acc.AccountID) > 6 {
		return acc.AccountID[len(acc.AccountID)-6:]
	}
	return acc.ID
}

// clientIP 取真实客户端地址。服务本身只监听回环，真实 IP 一定在反向代理头里。
func clientIP(r *http.Request) string {
	if forwarded := r.Header.Get("X-Forwarded-For"); forwarded != "" {
		if first, _, found := strings.Cut(forwarded, ","); found {
			return strings.TrimSpace(first)
		}
		return strings.TrimSpace(forwarded)
	}
	if real := r.Header.Get("X-Real-IP"); real != "" {
		return strings.TrimSpace(real)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

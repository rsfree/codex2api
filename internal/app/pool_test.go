package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func testPoolAccount(id string, pressure float64) *account {
	acc := &account{ID: id, AccountID: id, AccessToken: "token-" + id, Enabled: true}
	if pressure > 0 {
		// 只用于 betterAccount 的平局比较：pressure 低的号更容易被选中。
		acc.Quota = &quotaSnapshot{
			FetchedAt: time.Now(),
			Allowed:   true,
			Windows:   []quotaWindow{{Kind: "5h", WindowSeconds: 18000, UsedPercent: pressure, ResetAt: time.Now().Unix() + 3600}},
		}
	}
	return acc
}

func newPoolTestBackend(t *testing.T, backendURL string, accounts ...*account) *backend {
	t.Helper()
	cfg := defaultConfig()
	cfg.BackendURL = backendURL
	cfg.Pool.Enabled = true
	// 测试必须隔离持久层：默认路径在用户 home 下，读写它会污染真实部署。
	dir := t.TempDir()
	cfg.Pool.AccountsFile = filepath.Join(dir, "accounts.json")
	cfg.Pool.UsageFile = filepath.Join(dir, "usage.json")
	// 测试不关心额度端点，关掉以免每次换号都去打 /wham/usage。
	cfg.Pool.QuotaEnabled = false
	cfg.Pool.CooldownBase = 10 * time.Millisecond
	cfg.Pool.CooldownMax = 50 * time.Millisecond
	b := newBackend(cfg)
	for _, acc := range accounts {
		if err := b.pool.add(acc); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

func newQuotaTestPool(t *testing.T, accounts ...*account) *accountPool {
	t.Helper()
	cfg := defaultPoolConfig()
	cfg.QuotaEnabled = true
	cfg.QuotaTTL = time.Minute
	cfg.QuotaStaleTTL = 10 * time.Minute
	p := newAccountPool(cfg, nil, nil)
	for _, acc := range accounts {
		if err := p.add(acc); err != nil {
			t.Fatal(err)
		}
	}
	return p
}

func writeCompletedStream(w http.ResponseWriter, id string) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\""+id+"\",\"status\":\"completed\",\"output\":[]}}\n\ndata: [DONE]\n\n")
}

func writeJSONError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, `{"error":{"code":"`+code+`","type":"rate_limit_error","message":"upstream says no"}}`)
}

// 1. 额度耗尽必须换号，并把该号标成 quota_exhausted。
func TestPoolSwitchesAccountOnQuotaExhausted(t *testing.T) {
	var first, second atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Authorization") {
		case "Bearer token-a":
			first.Add(1)
			writeJSONError(w, http.StatusTooManyRequests, "usage_limit_reached")
		case "Bearer token-b":
			second.Add(1)
			writeCompletedStream(w, "resp_ok")
		default:
			t.Errorf("unexpected authorization %q", r.Header.Get("Authorization"))
		}
	}))
	defer upstream.Close()

	b := newPoolTestBackend(t, upstream.URL, testPoolAccount("a", 0), testPoolAccount("b", 50))
	var events []map[string]any
	err := b.stream(t.Context(), map[string]any{"model": "m", "input": "hi"}, func(event map[string]any) error {
		events = append(events, event)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if first.Load() != 1 || second.Load() != 1 {
		t.Fatalf("calls = a:%d b:%d, want 1 and 1", first.Load(), second.Load())
	}
	b.pool.mu.RLock()
	health := b.pool.index["a"].health
	b.pool.mu.RUnlock()
	if health != healthQuotaExhausted {
		t.Fatalf("account a health = %s, want quota_exhausted", health)
	}
	if len(events) == 0 {
		t.Fatal("no events reached the client")
	}
}

// 2. invalid_prompt 是请求本身的问题：绝不换号，也绝不改账号状态。
func TestPoolDoesNotSwitchOnInvalidPrompt(t *testing.T) {
	var first, second atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Authorization") {
		case "Bearer token-a":
			first.Add(1)
			writeJSONError(w, http.StatusBadRequest, "invalid_prompt")
		case "Bearer token-b":
			second.Add(1)
			writeCompletedStream(w, "resp_ok")
		}
	}))
	defer upstream.Close()

	b := newPoolTestBackend(t, upstream.URL, testPoolAccount("a", 0), testPoolAccount("b", 50))
	err := b.stream(t.Context(), map[string]any{"model": "m", "input": "hi"}, func(map[string]any) error { return nil })
	if err == nil {
		t.Fatal("expected the 400 to surface")
	}
	if second.Load() != 0 {
		t.Fatalf("second account was called %d times; a bad request must never rotate the pool", second.Load())
	}
	if first.Load() != 1 {
		t.Fatalf("first account calls = %d, want 1", first.Load())
	}
	b.pool.mu.RLock()
	health := b.pool.index["a"].health
	failures := b.pool.index["a"].failures
	b.pool.mu.RUnlock()
	if health != healthUnknown || failures != 0 {
		t.Fatalf("account a state changed on a client error: health=%s failures=%d", health, failures)
	}
}

// 3. 同一会话键必须稳定落同一个号。
func TestPoolStickySessionKeepsAccount(t *testing.T) {
	var first, second atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer token-a" {
			first.Add(1)
		} else {
			second.Add(1)
		}
		writeCompletedStream(w, "resp_ok")
	}))
	defer upstream.Close()

	b := newPoolTestBackend(t, upstream.URL, testPoolAccount("a", 0), testPoolAccount("b", 0))
	ctx := withStickyKey(t.Context(), "session-1")
	for i := 0; i < 3; i++ {
		if err := b.stream(ctx, map[string]any{"model": "m", "input": "hi"}, func(map[string]any) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if first.Load()+second.Load() != 3 {
		t.Fatalf("calls = a:%d b:%d", first.Load(), second.Load())
	}
	if first.Load() != 3 && second.Load() != 3 {
		t.Fatalf("sticky session spread across accounts: a=%d b=%d", first.Load(), second.Load())
	}
}

// 4. 连续传输失败触发熔断，冷却到期进入 half_open，成功后恢复。
func TestPoolCircuitBreakerHalfOpenRecovery(t *testing.T) {
	current := time.Now()
	acc := testPoolAccount("a", 0)
	p := newQuotaTestPool(t, acc)
	p.now = func() time.Time { return current }

	for i := 0; i < 3; i++ {
		p.report(acc, &backendError{502, "connection reset"})
	}
	p.mu.RLock()
	health, openUntil := acc.health, acc.openUntil
	p.mu.RUnlock()
	if health != healthCooling {
		t.Fatalf("health = %s, want cooling", health)
	}
	if _, err := p.Acquire(t.Context(), ""); err == nil {
		t.Fatal("cooling account must not be handed out")
	}

	current = openUntil.Add(time.Second)
	window, err := p.Acquire(t.Context(), "")
	if err != nil {
		t.Fatalf("acquire after cooldown: %v", err)
	}
	p.mu.RLock()
	health, probing := acc.health, acc.probing
	p.mu.RUnlock()
	if health != healthHalfOpen || !probing {
		t.Fatalf("health=%s probing=%v, want half_open with probe slot taken", health, probing)
	}
	// half_open 期间只允许一个探测请求。
	if _, err := p.Acquire(t.Context(), ""); err == nil {
		t.Fatal("half_open account allowed a second concurrent probe")
	}

	window.Report(nil)
	window.Release()
	p.mu.RLock()
	health = acc.health
	p.mu.RUnlock()
	if health != healthHealthy {
		t.Fatalf("health = %s after a successful probe, want healthy", health)
	}
}

// 5. 已向客户端输出事件后，上游中断不得换号重放。
func TestPoolDoesNotSwitchAfterOutputCommitted(t *testing.T) {
	var first, second atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer token-b" {
			second.Add(1)
			writeCompletedStream(w, "resp_ok")
			return
		}
		first.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"message\"}}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		// 直接返回：流没有终态就断开，模拟中游失败。
	}))
	defer upstream.Close()

	b := newPoolTestBackend(t, upstream.URL, testPoolAccount("a", 0), testPoolAccount("b", 50))
	err := b.stream(t.Context(), map[string]any{"model": "m", "input": "hi"}, func(map[string]any) error { return nil })
	if err == nil {
		t.Fatal("expected stream interruption")
	}
	if first.Load() != 1 {
		t.Fatalf("first account calls = %d, want 1", first.Load())
	}
	if second.Load() != 0 {
		t.Fatalf("second account was replayed after output: %d calls", second.Load())
	}
}

// 6. 池内无可用账号时返回结构化原因，且不泄露账号信息。
func TestPoolReportsWhyItIsEmpty(t *testing.T) {
	empty := newQuotaTestPool(t)
	var failure *poolEmptyError
	if _, err := empty.Acquire(t.Context(), ""); !errors.As(err, &failure) || failure.Reason != "no_accounts" {
		t.Fatalf("err = %v", err)
	}

	disabled := &account{ID: "a", AccessToken: "token-a", Enabled: false}
	pool := newQuotaTestPool(t, disabled)
	if _, err := pool.Acquire(t.Context(), ""); !errors.As(err, &failure) || failure.Reason != "all_disabled" {
		t.Fatalf("err = %v, want all_disabled", err)
	}
}

// 7. 配额耗尽的号不参与调度，并给出最早恢复时间。
func TestPoolSkipsQuotaExhaustedAccount(t *testing.T) {
	now := time.Now()
	exhausted := testPoolAccount("a", 0)
	exhausted.Quota = &quotaSnapshot{
		FetchedAt:    now,
		Allowed:      true,
		LimitReached: true,
		Windows: []quotaWindow{
			{Kind: "5h", WindowSeconds: 18000, UsedPercent: 100, ResetAt: now.Unix() + 300},
			{Kind: "7d", WindowSeconds: 604800, UsedPercent: 40, ResetAt: now.Unix() + 86400},
		},
	}
	pool := newQuotaTestPool(t, exhausted)
	_, err := pool.Acquire(t.Context(), "")
	var failure *poolEmptyError
	if !errors.As(err, &failure) || failure.Reason != "all_quota_exhausted" {
		t.Fatalf("err = %v, want all_quota_exhausted", err)
	}
	if failure.RecoverAt.Unix() != now.Unix()+300 {
		t.Fatalf("recover at = %s, want the 5h reset", failure.RecoverAt)
	}
}

// 8. 快照过期到 stale 阈值之后不再拦截：未知绝不能等于耗尽。
func TestPoolStaleQuotaDoesNotBlock(t *testing.T) {
	stale := testPoolAccount("a", 0)
	stale.Quota = &quotaSnapshot{
		FetchedAt: time.Now().Add(-20 * time.Minute),
		Allowed:   true,
		Windows:   []quotaWindow{{Kind: "5h", WindowSeconds: 18000, UsedPercent: 100, ResetAt: time.Now().Unix() + 300}},
	}
	pool := newQuotaTestPool(t, stale)
	window, err := pool.Acquire(t.Context(), "")
	if err != nil {
		t.Fatalf("stale quota must not block: %v", err)
	}
	window.Release()
}

// 9. 同一账号的额度刷新必须互斥，避免并发请求放大上游调用。
func TestRefreshQuotaSkipsWhenAlreadyFetching(t *testing.T) {
	var fetches atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		_, _ = io.WriteString(w, `{"plan_type":"plus","rate_limit":{"allowed":true,"limit_reached":false}}`)
	}))
	defer upstream.Close()

	acc := testPoolAccount("a", 0)
	pool := newQuotaTestPool(t, acc)
	pool.fetcher = &quotaFetcher{client: upstream.Client(), usageURL: upstream.URL}

	pool.mu.Lock()
	acc.quotaFetching = true
	pool.mu.Unlock()
	pool.refreshQuota(acc, true)
	if fetches.Load() != 0 {
		t.Fatalf("fetches = %d while another refresh held the slot", fetches.Load())
	}

	pool.mu.Lock()
	acc.quotaFetching = false
	pool.mu.Unlock()
	pool.refreshQuota(acc, true)
	if fetches.Load() != 1 {
		t.Fatalf("fetches = %d, want 1", fetches.Load())
	}
	pool.mu.RLock()
	snapshot := acc.Quota
	pool.mu.RUnlock()
	if snapshot == nil || snapshot.PlanType != "plus" || snapshot.Blocked(time.Now()) {
		t.Fatalf("snapshot = %#v", snapshot)
	}
}

// 10. 池空必须翻译成 503 + 四键错误，且不能带出任何账号线索。
func TestWriteBackendErrorTranslatesEmptyPool(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeBackendError(recorder, &poolEmptyError{Reason: "all_quota_exhausted", RecoverAt: time.Now().Add(time.Hour)})
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
	if recorder.Header().Get("Retry-After") != "5" {
		t.Fatalf("retry-after = %q", recorder.Header().Get("Retry-After"))
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	detail := mapAny(body["error"])
	for _, key := range []string{"message", "type", "param", "code"} {
		if _, ok := detail[key]; !ok {
			t.Fatalf("public error missing %q: %s", key, recorder.Body.String())
		}
	}
	text := recorder.Body.String()
	for _, leaked := range []string{"token-", "@", "all_quota_exhausted", "plus"} {
		if strings.Contains(text, leaked) {
			t.Fatalf("public error leaked %q: %s", leaked, text)
		}
	}
}

// 11. 凭据刷新失败也要换号，并把该号标成 auth_dead。
func TestPoolMarksAccountDeadWhenRefreshFails(t *testing.T) {
	var second atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer token-b" {
			second.Add(1)
			writeCompletedStream(w, "resp_ok")
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"code":"invalid_api_key"}}`)
	}))
	defer upstream.Close()

	// token-a 没有 refresh token：reload 必然失败，应当立即换号。
	b := newPoolTestBackend(t, upstream.URL, testPoolAccount("a", 0), testPoolAccount("b", 50))
	if err := b.stream(t.Context(), map[string]any{"model": "m", "input": "hi"}, func(map[string]any) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if second.Load() != 1 {
		t.Fatalf("second account calls = %d, want 1", second.Load())
	}
	b.pool.mu.RLock()
	health := b.pool.index["a"].health
	b.pool.mu.RUnlock()
	if health != healthAuthDead {
		t.Fatalf("account a health = %s, want auth_dead", health)
	}
}

// 12. 池关闭时 runWithAccount 必须直通，行为与改造前完全一致。
func TestRunWithAccountPassesThroughWhenPoolDisabled(t *testing.T) {
	cfg := defaultConfig()
	b := newBackend(cfg)
	if b.pool != nil {
		t.Fatal("pool must be nil when disabled")
	}
	called := false
	if err := b.runWithAccount(t.Context(), func(context.Context) error {
		called = true
		return nil
	}); err != nil || !called {
		t.Fatalf("called=%v err=%v", called, err)
	}
}

// 13. 池模式下 GET /v1/responses 必须在握手时就拿到账号。
// 长连接走的是 dialWebSocket，不经过 HTTP 的 runWithAccount；漏了这条
// 就会返回 401 "request has no account lease"——HTTP 全通、Codex CLI 全挂。
func TestPoolWebSocketAcquiresAccountLease(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		<-r.Context().Done()
	}))
	t.Cleanup(upstream.Close)

	acc := testPoolAccount("ws", 0)
	b := newPoolTestBackend(t, upstream.URL, acc)
	cfg := b.cfg
	s := &server{cfg: cfg, backend: b, responses: newResponseStore(cfg.MaxStored), chats: newChatStore(cfg.MaxStored)}
	s.slots = make(chan struct{}, cfg.Concurrency)
	downstream := httptest.NewServer(s)
	t.Cleanup(func() { s.closeWebSockets(); downstream.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, downstream.URL+"/v1/responses", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + cfg.APIKey}},
	})
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	if got := acc.inFlight.Load(); got != 1 {
		t.Fatalf("in-flight while connected = %d, want 1 (lease must cover the connection)", got)
	}
	// 故意用 CloseNow（不发关闭帧）：客户端掉线是最常见的真实情况，
	// 服务端的关闭握手会等对端回应直到库内 5s 超时，所以这里留 8s。
	_ = conn.CloseNow()

	deadline := time.Now().Add(8 * time.Second)
	for acc.inFlight.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("in-flight after close = %d, want lease released", acc.inFlight.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

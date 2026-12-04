package app

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// 探活只能打 /models。用 /responses 会真实烧额度，池子越大越致命。
func TestProbeUsesModelsEndpointOnly(t *testing.T) {
	var paths atomic.Value
	paths.Store([]string{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen, _ := paths.Load().([]string)
		paths.Store(append(seen, r.URL.Path))
		if r.URL.Path != "/models" {
			t.Errorf("probe hit %s, want /models", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer token-a" {
			t.Errorf("authorization = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-5.6-luna","supported_in_api":true,"visibility":"list"}]}`))
	}))
	defer upstream.Close()

	p := newAccountPool(defaultPoolConfig(), nil, nil)
	p.setBackend(upstream.URL, "ua")
	acc := &account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}
	if err := p.probe(acc); err != nil {
		t.Fatal(err)
	}
	p.mu.RLock()
	health := acc.health
	p.mu.RUnlock()
	if health != healthHealthy {
		t.Fatalf("health = %s, want healthy", health)
	}
	for _, path := range paths.Load().([]string) {
		if path != "/models" {
			t.Fatalf("unexpected probe path %q", path)
		}
	}
}

// 探活成功不得把 quota_exhausted 改回 healthy：凭据有效 ≠ 额度可用。
func TestProbeSuccessKeepsQuotaExhausted(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"models":[]}`))
	}))
	defer upstream.Close()

	p := newAccountPool(defaultPoolConfig(), nil, nil)
	p.setBackend(upstream.URL, "ua")
	acc := &account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}
	acc.health = healthQuotaExhausted
	acc.openUntil = time.Now().Add(time.Hour)
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}
	if err := p.probe(acc); err != nil {
		t.Fatal(err)
	}
	p.mu.RLock()
	health := acc.health
	p.mu.RUnlock()
	if health != healthQuotaExhausted {
		t.Fatalf("health = %s, want quota_exhausted", health)
	}
}

// 探活连续失败达到阈值后进入冷却，且冷却时间有上界。
func TestProbeFailuresCoolAccount(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer upstream.Close()

	cfg := defaultPoolConfig()
	cfg.FailureThreshold = 3
	cfg.CooldownBase = 20 * time.Millisecond
	p := newAccountPool(cfg, nil, nil)
	p.setBackend(upstream.URL, "ua")
	acc := &account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := p.probe(acc); err == nil {
			t.Fatal("expected probe failure")
		}
	}
	p.mu.RLock()
	health, openUntil := acc.health, acc.openUntil
	p.mu.RUnlock()
	if health != healthCooling {
		t.Fatalf("health = %s, want cooling", health)
	}
	if openUntil.IsZero() {
		t.Fatal("cooling account has no openUntil")
	}
}

const usageFixture = `{
  "plan_type": "plus",
  "rate_limit": {
    "allowed": true,
    "limit_reached": false,
    "primary_window":   {"used_percent": 41, "limit_window_seconds": 18000,  "reset_at": %d},
    "secondary_window": {"used_percent": 12, "limit_window_seconds": 604800, "reset_at": %d}
  }
}`

func newQuotaFetcherFor(t *testing.T, server *httptest.Server) *quotaFetcher {
	t.Helper()
	return &quotaFetcher{
		client:     server.Client(),
		usageURL:   server.URL + "/backend-api/wham/usage",
		originator: "openai-api-server-via-codex",
		userAgent:  "test",
	}
}

// 周期刷新把快照写进账号，且受节流保护：同一个号在 interval 内只打一次上游。
// 这就是「配额感知」与「请求量翻倍」之间的分界线。
func TestQuotaSweepUpdatesSnapshotWithoutAmplifying(t *testing.T) {
	var calls atomic.Int32
	reset := time.Now().Add(time.Hour).Unix()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if got := r.Header.Get("Authorization"); got != "Bearer token-a" {
			t.Errorf("authorization = %q", got)
		}
		if got := r.Header.Get("originator"); got != "openai-api-server-via-codex" {
			t.Errorf("originator = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(fmt.Sprintf(usageFixture, reset, reset)))
	}))
	defer upstream.Close()

	cfg := defaultPoolConfig()
	cfg.QuotaInterval = time.Hour
	p := newAccountPool(cfg, newQuotaFetcherFor(t, upstream), upstream.Client())
	acc := &account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}

	p.refreshQuotasSweep(false)
	p.mu.RLock()
	snapshot := acc.Quota
	p.mu.RUnlock()
	if snapshot == nil {
		t.Fatal("quota snapshot was not stored")
	}
	if len(snapshot.Windows) != 2 {
		t.Fatalf("windows = %d, want 2", len(snapshot.Windows))
	}
	if snapshot.Windows[0].Kind != "5h" || snapshot.Windows[1].Kind != "7d" {
		t.Fatalf("windows misclassified: %+v", snapshot.Windows)
	}
	if snapshot.PlanType != "plus" {
		t.Fatalf("plan_type = %q", snapshot.PlanType)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream calls = %d, want 1", got)
	}

	// 第二次 sweep 落在 interval 内，必须被节流。
	p.refreshQuotasSweep(false)
	if got := calls.Load(); got != 1 {
		t.Fatalf("upstream calls after throttled sweep = %d, want 1", got)
	}
}

// 额度端点返回 401 时必须触发 token 刷新；刷新失败则号判死，
// 而不是让它继续被调度、继续 401。
func TestQuotaUnauthorizedWithoutRefreshMarksAuthDead(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
	}))
	defer upstream.Close()

	p := newAccountPool(defaultPoolConfig(), newQuotaFetcherFor(t, upstream), upstream.Client())
	acc := &account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}
	p.refreshQuota(acc, true)
	p.mu.RLock()
	health := acc.health
	p.mu.RUnlock()
	if health != healthAuthDead {
		t.Fatalf("health = %s, want auth_dead", health)
	}
}

// 网络失败只标记 quota.err，绝不因此摘除账号。
func TestQuotaNetworkFailureDoesNotBlockAccount(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hijacker, _ := w.(http.Hijacker)
		conn, _, err := hijacker.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer upstream.Close()

	p := newAccountPool(defaultPoolConfig(), newQuotaFetcherFor(t, upstream), upstream.Client())
	acc := &account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}
	p.refreshQuota(acc, true)
	p.mu.RLock()
	snapshot := acc.Quota
	health := acc.health
	p.mu.RUnlock()
	if health == healthAuthDead {
		t.Fatal("network failure must not kill the account")
	}
	if snapshot == nil || snapshot.Err == "" {
		t.Fatalf("expected quota.err to be recorded, got %+v", snapshot)
	}
	if p.quotaBlocksLocked(acc, p.now()) {
		t.Fatal("an unknown snapshot must not block scheduling")
	}
}

// 后台循环停止时必须把账号与用量落盘，不能只留在内存里。
func TestBackgroundLoopFlushesOnStop(t *testing.T) {
	dir := t.TempDir()
	store := newPoolStore(filepath.Join(dir, "accounts.json"), filepath.Join(dir, "usage.json"))
	p := newAccountPool(defaultPoolConfig(), nil, nil)
	p.setStore(store)
	acc := &account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}
	p.usage.record("acct-a", usageOutcome{Success: true}, time.Now())

	p.startBackground()
	p.stopBackground()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(store.accountsPath); err == nil {
			if _, usageErr := os.Stat(store.usagePath); usageErr == nil {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("background loop did not flush on stop")
}

// 事件环形缓冲必须有界，且 newest-first。
func TestEventLogIsBounded(t *testing.T) {
	log := newEventLog(3)
	for i := 0; i < 5; i++ {
		log.add(poolEvent{At: int64(i), Kind: "k"})
	}
	events := log.recent(10)
	if len(events) != 3 {
		t.Fatalf("events = %d, want 3", len(events))
	}
	if events[0].At != 4 || events[2].At != 2 {
		t.Fatalf("unexpected order: %+v", events)
	}
}

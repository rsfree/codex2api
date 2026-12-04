package app

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/hotchpotch/openai-api-server-via-codex/internal/testutil/testauth"
)

// authJSONFor 构造一份合法 auth.json 文本，account id 与 token 可指定。
func authJSONFor(t *testing.T, accountID, token string) string {
	t.Helper()
	document := map[string]any{
		"auth_mode": "chatgpt",
		"tokens": map[string]any{
			"access_token": testauth.JWT(t, map[string]any{
				"exp": time.Now().Add(time.Hour).Unix(),
				"https://api.openai.com/auth": map[string]any{
					"chatgpt_account_id": accountID,
					"chatgpt_plan_type":  "plus",
				},
			}),
			"refresh_token": "refresh-" + accountID,
			"account_id":    accountID,
		},
	}
	data, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func newStoreTestPool(t *testing.T) (*accountPool, *poolStore) {
	t.Helper()
	dir := t.TempDir()
	store := newPoolStore(filepath.Join(dir, "accounts.json"), filepath.Join(dir, "usage.json"))
	p := newAccountPool(defaultPoolConfig(), nil, nil)
	p.setStore(store)
	return p, store
}

// 持久化必须能原样往返：凭据、管理字段、配额快照一个都不能丢。
func TestPoolStoreRoundTrip(t *testing.T) {
	p, store := newStoreTestPool(t)
	reset := time.Now().Add(-time.Minute).Truncate(time.Second)
	acc := &account{
		ID: "acct-a", Label: "team-a", AccountID: "acct-a", Email: "a@example.com",
		PlanType: "plus", AccessToken: "access-a", RefreshToken: "refresh-a",
		ExpiresAt: 1790000000, Enabled: true, CreatedAt: 100, UpdatedAt: 200,
		Quota: &quotaSnapshot{
			FetchedAt: reset, PlanType: "plus", Allowed: true,
			Windows: []quotaWindow{{Kind: "5h", WindowSeconds: 18000, UsedPercent: 41, ResetAt: reset.Add(time.Hour).Unix()}},
		},
	}
	if err := p.add(acc); err != nil {
		t.Fatal(err)
	}
	p.persistAccounts()

	loaded, err := store.loadAccounts()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 1 {
		t.Fatalf("loaded %d accounts, want 1", len(loaded))
	}
	got := loaded[0]
	if got.ID != acc.ID || got.Label != acc.Label || got.Email != acc.Email || got.RefreshToken != acc.RefreshToken {
		t.Fatalf("identity fields mismatch: %+v", got)
	}
	if got.Quota == nil || len(got.Quota.Windows) != 1 || got.Quota.Windows[0].UsedPercent != 41 {
		t.Fatalf("quota snapshot lost: %+v", got.Quota)
	}
	if !got.Quota.FetchedAt.Equal(reset) {
		t.Fatalf("fetched_at = %s, want %s", got.Quota.FetchedAt, reset)
	}
	info, err := os.Stat(store.accountsPath)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if mode := info.Mode().Perm(); mode != 0o600 {
			t.Fatalf("accounts.json mode = %04o, want 0600", mode)
		}
	}
}

// 权限位强校验：非 0600 必须拒绝启动，而不是静默 chmod。
func TestPoolStoreRejectsWorldReadableAccounts(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("windows does not expose POSIX permission bits")
	}
	p, store := newStoreTestPool(t)
	if err := p.add(&account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	p.persistAccounts()
	if err := os.Chmod(store.accountsPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.loadAccounts(); err == nil {
		t.Fatal("expected an error for a world-readable accounts file")
	} else if !strings.Contains(err.Error(), "chmod 600") {
		t.Fatalf("error should tell the operator how to fix it, got %v", err)
	}
}

// 批量加号：合法入库、重复跳过、坏 JSON 失败，三者互不影响。
func TestAddAccountsBatchIsolatesFailures(t *testing.T) {
	p, _ := newStoreTestPool(t)
	inputs := []addAccountInput{
		{AuthJSONText: authJSONFor(t, "acct-a", "token-a"), Label: "a"},
		{AuthJSONText: authJSONFor(t, "acct-a", "token-a")}, // 重复
		{AuthJSONText: "{not json"},
		{AuthJSONText: `{"auth_mode":"apikey","tokens":{"access_token":"x"}}`},
		{AuthJSONText: authJSONFor(t, "acct-b", "token-b")},
	}
	results := p.addAccounts(inputs)
	if len(results) != len(inputs) {
		t.Fatalf("got %d results, want %d", len(results), len(inputs))
	}
	want := []accountAddStatus{accountAddOK, accountAddSkipped, accountAddFailed, accountAddFailed, accountAddOK}
	for i, expected := range want {
		if results[i].Status != expected {
			t.Fatalf("result[%d] = %s (%s), want %s", i, results[i].Status, results[i].Reason, expected)
		}
	}
	if p.size() != 2 {
		t.Fatalf("pool size = %d, want 2", p.size())
	}
}

// 加号即落盘：进程重启后不依赖任何内存状态。
func TestAddAccountsPersistsImmediately(t *testing.T) {
	p, store := newStoreTestPool(t)
	p.addAccounts([]addAccountInput{{AuthJSONText: authJSONFor(t, "acct-a", "token-a")}})
	if _, err := os.Stat(store.accountsPath); err != nil {
		t.Fatalf("accounts file was not written: %v", err)
	}
	restored := newAccountPool(defaultPoolConfig(), nil, nil)
	if err := restored.loadFromStore(store); err != nil {
		t.Fatal(err)
	}
	if restored.size() != 1 {
		t.Fatalf("restored size = %d, want 1", restored.size())
	}
	if got := restored.index["acct-a"]; got == nil || got.AccessToken != p.index["acct-a"].AccessToken {
		t.Fatal("restored account does not match the persisted one")
	}
}

// 用量的小时桶必须按窗口裁剪，并能在落盘后恢复。
func TestUsageBucketsAndPersistence(t *testing.T) {
	tracker := newUsageTracker()
	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.Local)
	for hour := 0; hour < 30; hour++ {
		now := base.Add(time.Duration(hour) * time.Hour)
		tracker.record("acct-a", usageOutcome{
			Success: true,
			Tokens:  usageTokens{Input: 10, Output: 5, Total: 15},
			Latency: 120 * time.Millisecond,
			TTFT:    40 * time.Millisecond,
		}, now)
	}
	state := tracker.snapshot()
	if len(state.Buckets) != 30 {
		t.Fatalf("buckets = %d, want 30", len(state.Buckets))
	}
	entry := state.Accounts["acct-a"]
	if entry == nil || entry.Requests != 30 || entry.Tokens.Total != 450 {
		t.Fatalf("unexpected per-account usage: %+v", entry)
	}
	if entry.LatencyMs.average() != 120 || entry.TTFTMs.average() != 40 {
		t.Fatalf("latency averages wrong: %+v %+v", entry.LatencyMs, entry.TTFTMs)
	}
	window := tracker.window(base.Add(29*time.Hour), 24*time.Hour)
	if len(window) != 24 {
		t.Fatalf("24h window returned %d buckets, want 24", len(window))
	}

	dir := t.TempDir()
	store := newPoolStore(filepath.Join(dir, "accounts.json"), filepath.Join(dir, "usage.json"))
	if err := store.saveUsage(state); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.loadUsage()
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Accounts["acct-a"].Requests != 30 {
		t.Fatalf("usage not restored: %+v", loaded.Accounts["acct-a"])
	}
}

// 桶上限是 168 个：超过一周的聚合必须滚动丢弃，不能无限增长。
func TestUsageBucketsAreCappedAt168(t *testing.T) {
	tracker := newUsageTracker()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.Local)
	for hour := 0; hour < 200; hour++ {
		tracker.record("acct-a", usageOutcome{Success: true}, base.Add(time.Duration(hour)*time.Hour))
	}
	state := tracker.snapshot()
	if len(state.Buckets) != usageBucketHours {
		t.Fatalf("buckets = %d, want %d", len(state.Buckets), usageBucketHours)
	}
	if state.Buckets[len(state.Buckets)-1].Hour != base.Add(199*time.Hour).Format("2006-01-02T15") {
		t.Fatal("newest bucket is not the most recent hour")
	}
}

// 删除账号必须同时清掉它的粘性绑定与用量，否则会留下悬空引用和垃圾数据。
func TestDeleteAccountClearsBindingsAndUsage(t *testing.T) {
	p, _ := newStoreTestPool(t)
	if err := p.add(&account{ID: "acct-a", AccountID: "acct-a", AccessToken: "token-a", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.sticky["session:1"] = &stickyBinding{accountID: "acct-a", expiresAt: time.Now().Add(time.Hour)}
	p.mu.Unlock()
	p.usage.record("acct-a", usageOutcome{Success: true}, time.Now())

	if err := p.deleteAccount("acct-a"); err != nil {
		t.Fatal(err)
	}
	if p.size() != 0 {
		t.Fatal("account was not removed")
	}
	p.mu.RLock()
	bindings := len(p.sticky)
	p.mu.RUnlock()
	if bindings != 0 {
		t.Fatalf("sticky bindings = %d, want 0", bindings)
	}
	if _, ok := p.usage.snapshot().Accounts["acct-a"]; ok {
		t.Fatal("usage for a deleted account should be pruned")
	}
}

// 加载失败不能静默吞掉：文件损坏必须让服务起不来，而不是带着空池上线。
func TestLoadFromStoreRejectsCorruptFile(t *testing.T) {
	p, store := newStoreTestPool(t)
	if err := os.MkdirAll(filepath.Dir(store.accountsPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.accountsPath, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.loadFromStore(store); err == nil {
		t.Fatal("expected a parse error")
	}
}

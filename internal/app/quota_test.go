package app

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// 真实的 wham/usage 响应形状（已被实测确认）。注意这里刻意把 primary 放成
// 7 天窗口、secondary 放成 5 小时窗口：槽位名不可信，判定必须按秒数。
const quotaFixtureSwappedSlots = `{
  "plan_type": "plus",
  "rate_limit": {
    "allowed": true,
    "limit_reached": false,
    "primary_window": {"used_percent": 12, "limit_window_seconds": 604800, "reset_at": 1700100000},
    "secondary_window": {"used_percent": 88, "limit_window_seconds": 18000, "reset_at": 1700005000}
  },
  "credits": {"has_credits": false, "unlimited": false, "overage_limit_reached": false, "balance": "0"},
  "rate_limit_reset_credits": {"available_count": 1, "applicable_available_count": 1}
}`

func TestParseQuotaSnapshotClassifiesByWindowSecondsNotSlotName(t *testing.T) {
	now := time.Unix(1700000000, 0)
	snapshot, err := parseQuotaSnapshot([]byte(quotaFixtureSwappedSlots), now)
	if err != nil {
		t.Fatal(err)
	}
	fiveHour, ok := snapshot.WindowByKind("5h")
	if !ok {
		t.Fatalf("5h window missing: %#v", snapshot.Windows)
	}
	if fiveHour.UsedPercent != 88 {
		t.Fatalf("5h used_percent = %v, want 88 (来自 secondary_window)", fiveHour.UsedPercent)
	}
	sevenDay, ok := snapshot.WindowByKind("7d")
	if !ok {
		t.Fatalf("7d window missing: %#v", snapshot.Windows)
	}
	if sevenDay.UsedPercent != 12 {
		t.Fatalf("7d used_percent = %v, want 12 (来自 primary_window)", sevenDay.UsedPercent)
	}
	if snapshot.PlanType != "plus" || snapshot.ResetCredits != 1 {
		t.Fatalf("snapshot = %#v", snapshot)
	}
	// 排序保证面板与测试看到稳定的窗口顺序：短窗口在前。
	if len(snapshot.Windows) != 2 || snapshot.Windows[0].Kind != "5h" {
		t.Fatalf("windows order = %#v", snapshot.Windows)
	}
}

func TestQuotaBlockedUsesBooleanNotPercent(t *testing.T) {
	now := time.Unix(1700000000, 0)
	// allowed=false 但百分比看起来还很宽裕：必须按布尔值摘除。
	snapshot := &quotaSnapshot{
		FetchedAt: now,
		Allowed:   false,
		Windows:   []quotaWindow{{Kind: "5h", WindowSeconds: 18000, UsedPercent: 3, ResetAt: now.Unix() + 3600}},
	}
	if !snapshot.Blocked(now) {
		t.Fatal("allowed=false should block regardless of used_percent")
	}
	snapshot.Allowed = true
	snapshot.LimitReached = true
	if !snapshot.Blocked(now) {
		t.Fatal("limit_reached=true should block")
	}
	snapshot.LimitReached = false
	if snapshot.Blocked(now) {
		t.Fatal("healthy snapshot should not block")
	}
}

func TestQuotaBlockedByEitherWindow(t *testing.T) {
	now := time.Unix(1700000000, 0)
	base := func(fiveHourPercent, sevenDayPercent float64) *quotaSnapshot {
		return &quotaSnapshot{
			FetchedAt: now,
			Allowed:   true,
			Windows: []quotaWindow{
				{Kind: "5h", WindowSeconds: 18000, UsedPercent: fiveHourPercent, ResetAt: now.Unix() + 3600},
				{Kind: "7d", WindowSeconds: 604800, UsedPercent: sevenDayPercent, ResetAt: now.Unix() + 86400},
			},
		}
	}
	// 5h 耗尽而 7d 有余额：整体不可用。
	if !base(100, 20).Blocked(now) {
		t.Fatal("5h exhausted should block even when 7d has room")
	}
	// 7d 耗尽而 5h 有余额：同样不可用。
	if !base(20, 100).Blocked(now) {
		t.Fatal("7d exhausted should block even when 5h has room")
	}
	if base(20, 20).Blocked(now) {
		t.Fatal("two healthy windows should not block")
	}
}

func TestQuotaRecoverAtPicksEarliestExhaustedWindow(t *testing.T) {
	now := time.Unix(1700000000, 0)
	snapshot := &quotaSnapshot{
		FetchedAt: now,
		Allowed:   true,
		Windows: []quotaWindow{
			{Kind: "5h", WindowSeconds: 18000, UsedPercent: 100, ResetAt: now.Unix() + 600},
			{Kind: "7d", WindowSeconds: 604800, UsedPercent: 100, ResetAt: now.Unix() + 5*86400},
		},
	}
	recoverAt := snapshot.RecoverAt(now)
	if recoverAt.Unix() != now.Unix()+600 {
		t.Fatalf("recover at = %s, want 5 小时窗口的 reset_at", recoverAt)
	}
	// 窗口已重置后不应再被当作耗尽。
	expired := &quotaSnapshot{
		FetchedAt: now,
		Allowed:   true,
		Windows:   []quotaWindow{{Kind: "5h", WindowSeconds: 18000, UsedPercent: 100, ResetAt: now.Unix() - 1}},
	}
	if expired.Blocked(now) {
		t.Fatal("a window whose reset_at has passed must not block")
	}
	if !expired.RecoverAt(now).IsZero() {
		t.Fatal("recover at should be zero when no window is pending reset")
	}
}

func TestParseQuotaSnapshotToleratesMissingStructure(t *testing.T) {
	now := time.Unix(1700000000, 0)
	snapshot, err := parseQuotaSnapshot([]byte(`{"plan_type":"free"}`), now)
	if err != nil {
		t.Fatal(err)
	}
	// 没有 rate_limit 时必须是「未知但可用」，绝不能当成耗尽。
	if !snapshot.Allowed || snapshot.Blocked(now) {
		t.Fatalf("missing rate_limit must not block: %#v", snapshot)
	}
	if len(snapshot.Windows) != 0 {
		t.Fatalf("windows = %#v", snapshot.Windows)
	}
}

func TestParseQuotaSnapshotKeepsUnknownWindow(t *testing.T) {
	now := time.Unix(1700000000, 0)
	raw := `{"rate_limit":{"allowed":true,"limit_reached":false,
		"primary_window":{"used_percent":100,"limit_window_seconds":9000,"reset_at":1700003600}}}`
	snapshot, err := parseQuotaSnapshot([]byte(raw), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Windows) != 1 || snapshot.Windows[0].Kind != "window_9000s" {
		t.Fatalf("unknown window must be preserved: %#v", snapshot.Windows)
	}
	// 未知窗口同样参与门禁。
	if !snapshot.Blocked(now) {
		t.Fatal("unknown window at 100% must block")
	}
}

func TestUsageURLForStripsCodexSuffix(t *testing.T) {
	cases := map[string]string{
		"https://chatgpt.com/backend-api/codex":  "https://chatgpt.com/backend-api/wham/usage",
		"https://chatgpt.com/backend-api/codex/": "https://chatgpt.com/backend-api/wham/usage",
		"https://example.test/backend-api":       "https://example.test/backend-api/wham/usage",
	}
	for input, want := range cases {
		if got := usageURLFor(input); got != want {
			t.Fatalf("usageURLFor(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestQuotaFetcherReportsUnauthorizedStatus(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/wham/usage") {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("ChatGPT-Account-ID") != "acct-1" {
			t.Errorf("account header = %q", r.Header.Get("ChatGPT-Account-ID"))
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"expired"}`))
	}))
	defer upstream.Close()

	fetcher := &quotaFetcher{client: upstream.Client(), usageURL: upstream.URL + "/wham/usage"}
	snapshot, status, err := fetcher.fetch(t.Context(), credentials{AccessToken: "token", AccountID: "acct-1"})
	if err == nil || status != http.StatusUnauthorized || snapshot != nil {
		t.Fatalf("snapshot=%#v status=%d err=%v", snapshot, status, err)
	}
}

func TestQuotaFetcherPropagatesTransportFailure(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	url := upstream.URL + "/wham/usage"
	upstream.Close() // 端口已关闭，传输层必然失败

	fetcher := &quotaFetcher{client: &http.Client{Timeout: 2 * time.Second}, usageURL: url}
	_, status, err := fetcher.fetch(t.Context(), credentials{AccessToken: "token"})
	if err == nil {
		t.Fatal("expected transport error")
	}
	if status != 0 {
		t.Fatalf("status = %d, want 0 for transport failure", status)
	}
}

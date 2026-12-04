package app

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRequestLogRingKeepsNewestFirst(t *testing.T) {
	ring := newRequestLogRing(3)
	for i := 1; i <= 5; i++ {
		ring.add(requestLogEntry{At: int64(i), Path: "/v1/chat/completions"})
	}
	got := ring.recent(0, "", false)
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3 (capacity)", len(got))
	}
	if got[0].At != 5 || got[2].At != 3 {
		t.Fatalf("order = %d..%d, want 5..3", got[0].At, got[2].At)
	}
	if got[0].Seq != 5 {
		t.Fatalf("seq = %d, want 5", got[0].Seq)
	}
}

func TestRequestLogRingFiltersByModelAndFailure(t *testing.T) {
	ring := newRequestLogRing(10)
	ring.add(requestLogEntry{Model: "m-a", Status: 200})
	ring.add(requestLogEntry{Model: "m-b", Status: 503, ErrorCode: "server_is_overloaded"})
	ring.add(requestLogEntry{Model: "m-a", Status: 401})

	if got := ring.recent(0, "m-a", false); len(got) != 2 {
		t.Fatalf("model filter len = %d, want 2", len(got))
	}
	if got := ring.recent(0, "", true); len(got) != 2 {
		t.Fatalf("failed filter len = %d, want 2", len(got))
	}
	if got := ring.recent(1, "", false); len(got) != 1 {
		t.Fatalf("limit len = %d, want 1", len(got))
	}
}

func TestModelStatsAggregates(t *testing.T) {
	ring := newRequestLogRing(20)
	ring.add(requestLogEntry{Model: "m-a", Status: 200, DurationMs: 100, TTFTMs: 20, TokensIn: 10, TokensOut: 5})
	ring.add(requestLogEntry{Model: "m-a", Status: 200, DurationMs: 300, TTFTMs: 40, TokensIn: 10, TokensOut: 5})
	ring.add(requestLogEntry{Model: "m-a", Status: 503, ErrorCode: "overloaded", DurationMs: 200})
	ring.add(requestLogEntry{Model: "m-b", Status: 200, DurationMs: 50})
	ring.add(requestLogEntry{Status: 200})

	stats := ring.modelStats()
	if len(stats) != 2 {
		t.Fatalf("len = %d, want 2 (empty model excluded)", len(stats))
	}
	// 请求数最多的排在最前。
	if stats[0].Model != "m-a" {
		t.Fatalf("first model = %q, want m-a", stats[0].Model)
	}
	a := stats[0]
	if a.Requests != 3 || a.Failed != 1 {
		t.Fatalf("requests/failed = %d/%d, want 3/1", a.Requests, a.Failed)
	}
	if a.SuccessRate < 0.66 || a.SuccessRate > 0.67 {
		t.Fatalf("success rate = %f, want ~0.667", a.SuccessRate)
	}
	if a.TokensIn != 20 || a.TokensOut != 10 {
		t.Fatalf("tokens = %d/%d, want 20/10", a.TokensIn, a.TokensOut)
	}
	if a.P50Ms != 200 || a.P95Ms != 300 {
		t.Fatalf("p50/p95 = %v/%v, want 200/300", a.P50Ms, a.P95Ms)
	}
	if a.LastError != "overloaded" {
		t.Fatalf("last error = %q, want overloaded", a.LastError)
	}
}

func TestRequestTraceRecordsLastAttempt(t *testing.T) {
	trace := &requestTrace{}
	trace.setModel("m-a")
	trace.setStream(true)
	trace.noteAttempt("acc-1", usageTokens{Input: 3, Output: 4, Total: 7}, 120*time.Millisecond, errors.New("overloaded"))
	trace.noteAttempt("acc-2", usageTokens{Input: 9, Output: 8, Total: 17}, 80*time.Millisecond, nil)

	state := trace.snapshot()
	if state.Model != "m-a" || !state.Stream {
		t.Fatalf("model/stream = %q/%v", state.Model, state.Stream)
	}
	if state.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", state.Attempts)
	}
	// 换号成功后错误码必须清掉：日志回答的是「最终这次请求成没成」。
	if state.Account != "acc-2" || state.ErrorCode != "" {
		t.Fatalf("account/error = %q/%q, want acc-2/empty", state.Account, state.ErrorCode)
	}
	if state.TokensIn != 9 || state.TokensOut != 8 {
		t.Fatalf("tokens = %d/%d, want 9/8", state.TokensIn, state.TokensOut)
	}
}

func TestAdminRequestsEndpoint(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	s.requests = newRequestLogRing(10)
	s.requests.add(requestLogEntry{Model: "m-a", Status: 200, Path: "/v1/chat/completions"})
	s.requests.add(requestLogEntry{Model: "m-b", Status: 503, ErrorCode: "overloaded", Path: "/v1/responses"})

	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/requests?model=m-b&status=failed", "", "s3cret")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	var body struct {
		Requests []requestLogEntry `json:"requests"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Requests) != 1 || body.Requests[0].Model != "m-b" {
		t.Fatalf("requests = %+v, want the single failed m-b entry", body.Requests)
	}
}

// 空缓冲必须返回 []，不能是 null：前端直接 .length 会炸。
func TestAdminRequestsEmptyIsArray(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	s.requests = newRequestLogRing(10)
	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/requests", "", "s3cret")
	if got := recorder.Body.String(); got != "{\"requests\":[]}\n" {
		t.Fatalf("body = %q, want an empty JSON array", got)
	}
}

// 后端不实现模型目录时降级返回，但仍要带上本地统计，不能整个端点失败。
func TestAdminModelsDegradesWithoutProvider(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	s.requests = newRequestLogRing(10)
	s.requests.add(requestLogEntry{Model: "m-a", Status: 200})

	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/models", "", "s3cret")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	var body struct {
		Models   []modelInfo `json:"models"`
		Stats    []modelStat `json:"stats"`
		Degraded bool        `json:"degraded"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !body.Degraded {
		t.Fatal("degraded = false, want true when the backend has no catalog")
	}
	if len(body.Stats) != 1 || body.Stats[0].Model != "m-a" {
		t.Fatalf("stats = %+v, want the local sample", body.Stats)
	}
	if body.Models == nil {
		t.Fatal("models must be an empty array, not null")
	}
}

// 上游模型元数据解析：只认有 slug 的条目，能力字段缺失就留空。
func TestParseModelCatalog(t *testing.T) {
	raw := []any{
		map[string]any{
			"slug": "gpt-x", "title": "GPT X", "max_tokens": float64(262144),
			"reasoning_type": "reasoning", "is_work_mode_model": true,
			"supported_in_api": true, "visibility": "list",
			"thinking_efforts": []any{map[string]any{"full_label": "Standard"}, map[string]any{"thinking_effort": "extended"}},
			"enabled_tools":    []any{"tools", "search"},
		},
		map[string]any{"title": "no slug"},
	}
	infos := parseModelCatalog(raw)
	if len(infos) != 1 {
		t.Fatalf("len = %d, want 1 (entries without slug dropped)", len(infos))
	}
	info := infos[0]
	if info.Slug != "gpt-x" || info.MaxTokens != 262144 || !info.WorkMode || !info.APIVisible {
		t.Fatalf("info = %+v", info)
	}
	if len(info.ThinkingEfforts) != 2 || info.ThinkingEfforts[1] != "extended" {
		t.Fatalf("thinking efforts = %v", info.ThinkingEfforts)
	}
	if len(info.Tools) != 2 {
		t.Fatalf("tools = %v", info.Tools)
	}
}

// 客户端 IP 必须取反代头，否则日志里全是 127.0.0.1。
func TestClientIPPrecedence(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.RemoteAddr = "127.0.0.1:5555"
	if got := clientIP(req); got != "127.0.0.1" {
		t.Fatalf("loopback = %q", got)
	}
	req.Header.Set("X-Real-IP", "203.0.113.7")
	if got := clientIP(req); got != "203.0.113.7" {
		t.Fatalf("x-real-ip = %q", got)
	}
	req.Header.Set("X-Forwarded-For", "198.51.100.9, 10.0.0.1")
	if got := clientIP(req); got != "198.51.100.9" {
		t.Fatalf("x-forwarded-for = %q", got)
	}
}

// 两个上游端点的模型命名不一致，合并必须能对上号。
func TestMergeModelCapabilities(t *testing.T) {
	listed := []modelInfo{
		{Slug: "gpt-6.2-sol", APIVisible: true},
		{Slug: "gpt-5.6-luna", APIVisible: true},
		{Slug: "unknown-model", APIVisible: true},
	}
	capabilities := map[string]modelInfo{
		normalizeModelSlug("gpt-6.2-sol-wm"): {
			Slug: "gpt-6.2-sol-wm", Title: "GPT 6.2 Sol", MaxTokens: 262144,
			ReasoningType: "reasoning", ThinkingEfforts: []string{"Standard"}, WorkMode: true,
		},
		normalizeModelSlug("gpt-5.6-luna-wm"): {
			Slug: "gpt-5.6-luna-wm", MaxTokens: 262144,
		},
	}
	merged := mergeModelCapabilities(listed, capabilities)
	if len(merged) != 3 {
		t.Fatalf("len = %d, want 3", len(merged))
	}
	bySlug := map[string]modelInfo{}
	for _, m := range merged {
		bySlug[m.Slug] = m
	}
	sol := bySlug["gpt-6.2-sol"]
	if sol.MaxTokens != 262144 || sol.Title != "GPT 6.2 Sol" || !sol.WorkMode {
		t.Fatalf("sol = %+v, want capabilities merged", sol)
	}
	if !sol.APIVisible {
		t.Fatal("api_visible must survive the merge")
	}
	if bySlug["gpt-5.6-luna"].MaxTokens != 262144 {
		t.Fatalf("luna = %+v", bySlug["gpt-5.6-luna"])
	}
	// 匹配不上就只保留清单，不能凭空造能力。
	if unknown := bySlug["unknown-model"]; unknown.MaxTokens != 0 || unknown.Title != "" {
		t.Fatalf("unknown = %+v, want no invented capabilities", unknown)
	}
	// 输出按 slug 排序，前端表格才稳定。
	if merged[0].Slug != "gpt-5.6-luna" {
		t.Fatalf("first = %q, want sorted output", merged[0].Slug)
	}
}

func TestNormalizeModelSlug(t *testing.T) {
	cases := map[string]string{
		"gpt-6.2-sol":     "gpt-6-2-sol",
		"gpt-6.2-sol-wm":  "gpt-6-2-sol",
		"GPT-5.6-LUNA":    "gpt-5-6-luna",
		"gpt-5.6-luna-wm": "gpt-5-6-luna",
	}
	for in, want := range cases {
		if got := normalizeModelSlug(in); got != want {
			t.Fatalf("normalize(%q) = %q, want %q", in, got, want)
		}
	}
}

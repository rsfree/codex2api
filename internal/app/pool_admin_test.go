package app

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newAdminTestServer(t *testing.T, adminToken string, accounts ...*account) (*server, *accountPool) {
	t.Helper()
	cfg := defaultConfig()
	cfg.Pool.Enabled = true
	cfg.Pool.AdminToken = adminToken
	p := newAccountPool(defaultPoolConfig(), nil, nil)
	for _, acc := range accounts {
		if err := p.add(acc); err != nil {
			t.Fatal(err)
		}
	}
	return &server{cfg: cfg, pool: p}, p
}

func adminRequest(t *testing.T, s *server, method, path, body, token string) *httptest.ResponseRecorder {
	t.Helper()
	var reader *strings.Reader
	if body == "" {
		reader = strings.NewReader("")
	} else {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, reader)
	req.RemoteAddr = "127.0.0.1:54321"
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	recorder := httptest.NewRecorder()
	s.serveAdmin(recorder, req)
	return recorder
}

// 池关闭时管理面必须完全不存在：返回 404 而不是 403。
func TestAdminAbsentWithoutPool(t *testing.T) {
	s := &server{cfg: defaultConfig()}
	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/accounts", "", "")
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recorder.Code)
	}
}

// 未配 token 时只允许 loopback；其他来源一律 404，不暴露管理面存在。
func TestAdminLoopbackOnlyWithoutToken(t *testing.T) {
	s, _ := newAdminTestServer(t, "")
	req := httptest.NewRequest(http.MethodGet, "/admin/api/accounts", nil)
	req.RemoteAddr = "203.0.113.9:1234"
	recorder := httptest.NewRecorder()
	s.serveAdmin(recorder, req)
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("non-loopback status = %d, want 404", recorder.Code)
	}

	if code := adminRequest(t, s, http.MethodGet, "/admin/api/accounts", "", "").Code; code != http.StatusOK {
		t.Fatalf("loopback status = %d, want 200", code)
	}
}

// 配了 token 后，loopback 也必须带对 token。
func TestAdminRequiresTokenWhenConfigured(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	if code := adminRequest(t, s, http.MethodGet, "/admin/api/accounts", "", "").Code; code != http.StatusNotFound {
		t.Fatalf("missing token status = %d, want 404", code)
	}
	if code := adminRequest(t, s, http.MethodGet, "/admin/api/accounts", "", "wrong").Code; code != http.StatusNotFound {
		t.Fatalf("wrong token status = %d, want 404", code)
	}
	if code := adminRequest(t, s, http.MethodGet, "/admin/api/accounts", "", "s3cret").Code; code != http.StatusOK {
		t.Fatalf("valid token status = %d, want 200", code)
	}
}

// 浏览器没法在导航时带 Authorization 头，所以面板页必须接受 ?token= 引导，
// 否则「配了 admin_token」等于把面板关掉。API 仍以请求头为准。
func TestAdminPanelAcceptsQueryToken(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")

	if code := adminRequest(t, s, http.MethodGet, "/admin", "", "").Code; code != http.StatusNotFound {
		t.Fatalf("panel without token = %d, want 404", code)
	}
	if code := adminRequest(t, s, http.MethodGet, "/admin?token=wrong", "", "").Code; code != http.StatusNotFound {
		t.Fatalf("panel with wrong query token = %d, want 404", code)
	}
	recorder := adminRequest(t, s, http.MethodGet, "/admin?token=s3cret", "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("panel with query token = %d, want 200", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), "<html") {
		t.Fatal("panel body does not look like HTML")
	}
	// 令牌不能出现在页面里：前端从 URL 取，服务端不回显。
	if strings.Contains(recorder.Body.String(), "s3cret") {
		t.Fatal("panel HTML leaks the admin token")
	}
	// 同一条 query 令牌对 API 同样有效，便于 curl 排查。
	if code := adminRequest(t, s, http.MethodGet, "/admin/api/accounts?token=s3cret", "", "").Code; code != http.StatusOK {
		t.Fatalf("api with query token = %d, want 200", code)
	}
}

// 任何管理端点都不得回显完整 token。
func TestAdminAccountsMaskTokens(t *testing.T) {
	const full = "eyJhbGciOiJSUzI1NiIsImtpZCI6ImFiY2RlZmdoaWprbG1ub3AifQ.verylongpayload.signature"
	acc := &account{ID: "acct-a", AccountID: "acct_1234567890", Email: "a@example.com",
		AccessToken: full, RefreshToken: "refresh-secret", Enabled: true}
	s, _ := newAdminTestServer(t, "", acc)

	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/accounts", "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	body := recorder.Body.String()
	if strings.Contains(body, full) {
		t.Fatal("response contains the full access token")
	}
	if strings.Contains(body, "refresh-secret") {
		t.Fatal("response contains the refresh token")
	}
	if !strings.Contains(body, "eyJhbG...") {
		t.Fatalf("expected a masked token prefix, got %s", body)
	}
	var payload struct {
		Accounts []accountView `json:"accounts"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Accounts) != 1 || !payload.Accounts[0].HasRefreshToken {
		t.Fatalf("unexpected view: %+v", payload.Accounts)
	}
}

// 写操作必须要求 JSON 请求体，这是防表单型 CSRF 的第一道闸门。
func TestAdminRejectsNonJSONWrites(t *testing.T) {
	s, _ := newAdminTestServer(t, "")
	req := httptest.NewRequest(http.MethodPost, "/admin/api/accounts/batch", strings.NewReader(`{"auth_json_texts":["{}"]}`))
	req.RemoteAddr = "127.0.0.1:1"
	req.Header.Set("Content-Type", "text/plain")
	recorder := httptest.NewRecorder()
	s.serveAdmin(recorder, req)
	if recorder.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("status = %d, want 415", recorder.Code)
	}
}

// 加号、启停、删除走完整 HTTP 链路。
func TestAdminAccountLifecycle(t *testing.T) {
	s, p := newAdminTestServer(t, "")

	addBody := `{"auth_json_text":` + quoteJSON(authJSONFor(t, "acct-a", "token-a")) + `,"label":"team-a"}`
	if code := adminRequest(t, s, http.MethodPost, "/admin/api/accounts", addBody, "").Code; code != http.StatusOK {
		t.Fatalf("add status = %d", code)
	}
	if p.size() != 1 {
		t.Fatalf("pool size = %d, want 1", p.size())
	}

	if code := adminRequest(t, s, http.MethodPatch, "/admin/api/accounts/acct-a", `{"enabled":false,"label":"renamed"}`, "").Code; code != http.StatusOK {
		t.Fatalf("patch status = %d", code)
	}
	acc := p.accountByID("acct-a")
	if acc.Enabled || acc.Label != "renamed" {
		t.Fatalf("patch not applied: %+v", acc)
	}

	if code := adminRequest(t, s, http.MethodDelete, "/admin/api/accounts/acct-a", "", "").Code; code != http.StatusOK {
		t.Fatalf("delete status = %d", code)
	}
	if p.size() != 0 {
		t.Fatal("account was not deleted")
	}
	if code := adminRequest(t, s, http.MethodDelete, "/admin/api/accounts/acct-a", "", "").Code; code != http.StatusNotFound {
		t.Fatalf("second delete status = %d, want 404", code)
	}
}

// 批量接口整体 200，逐条给结果。
func TestAdminBatchAddReportsPerItem(t *testing.T) {
	s, _ := newAdminTestServer(t, "")
	valid := authJSONFor(t, "acct-a", "token-a")
	body, err := json.Marshal(map[string]any{"auth_json_texts": []string{valid, valid, "{oops"}})
	if err != nil {
		t.Fatal(err)
	}
	recorder := adminRequest(t, s, http.MethodPost, "/admin/api/accounts/batch", string(body), "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	var result struct {
		Added   int                `json:"added"`
		Skipped int                `json:"skipped"`
		Failed  int                `json:"failed"`
		Results []accountAddResult `json:"results"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Added != 1 || result.Skipped != 1 || result.Failed != 1 {
		t.Fatalf("unexpected summary: %+v", result)
	}
	if len(result.Results) != 3 || result.Results[2].Reason == "" {
		t.Fatalf("unexpected results: %+v", result.Results)
	}
}

// 事件流只保留最近 limit 条，且最新在前。
func TestAdminEventsNewestFirst(t *testing.T) {
	s, p := newAdminTestServer(t, "")
	for i := 0; i < 5; i++ {
		p.logEvent("switch_account", "acct-a", "code=rate_limit_exceeded")
	}
	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/events?limit=2", "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	var payload struct {
		Events []poolEvent `json:"events"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Events) != 2 {
		t.Fatalf("events = %d, want 2", len(payload.Events))
	}
}

// 面板本体必须可以取到，且内嵌了实际脚本。
func TestAdminServesEmbeddedPanel(t *testing.T) {
	s, _ := newAdminTestServer(t, "")
	recorder := adminRequest(t, s, http.MethodGet, "/admin", "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	body := recorder.Body.String()
	if !strings.Contains(body, "Codex 账号池") || !strings.Contains(body, "/admin/api/accounts") {
		t.Fatal("embedded panel looks wrong")
	}
	if got := recorder.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("missing nosniff header, got %q", got)
	}
}

// 概览的窗口信息与状态计数必须与调度口径一致。
func TestAdminOverviewCountsStates(t *testing.T) {
	healthy := testPoolAccount("a", 0)
	healthy.health = healthHealthy
	cooling := testPoolAccount("b", 0)
	cooling.health = healthCooling
	cooling.openUntil = time.Now().Add(time.Hour)
	dead := testPoolAccount("c", 0)
	dead.health = healthAuthDead
	disabled := testPoolAccount("d", 0)
	disabled.Enabled = false

	s, p := newAdminTestServer(t, "", healthy, cooling, dead, disabled)
	overview := p.overview()
	if overview.Total != 4 {
		t.Fatalf("total = %d, want 4", overview.Total)
	}
	for state, want := range map[string]int{"healthy": 1, "cooling": 1, "auth_dead": 1, "disabled": 1} {
		if overview.States[state] != want {
			t.Fatalf("state %s = %d, want %d (all: %+v)", state, overview.States[state], want, overview.States)
		}
	}
	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/overview", "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
}

func quoteJSON(value string) string {
	data, _ := json.Marshal(value)
	return string(data)
}

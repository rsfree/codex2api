package app

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 直接访问域名必须给一个入口页。服务只认 /v1、/admin、/healthz 时，
// 浏览器访问根路径会拿到裸 404，用户无从知道管理面板在哪。
func TestRootServesLandingPage(t *testing.T) {
	s := &server{cfg: defaultConfig()}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "203.0.113.9:1234"
	recorder := httptest.NewRecorder()
	s.serveHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if ct := recorder.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("content-type = %q, want text/html", ct)
	}
	body := recorder.Body.String()
	if !strings.Contains(body, `action="/admin"`) {
		t.Fatal("landing page has no panel form")
	}
	if !strings.Contains(body, `name="token"`) {
		t.Fatal("landing page has no token field")
	}
}

// 入口页是静态的，且不依赖鉴权；任何情况下都不能回显管理员令牌。
func TestRootLandingPageNeverLeaksToken(t *testing.T) {
	cfg := defaultConfig()
	cfg.Pool.Enabled = true
	cfg.Pool.AdminToken = "s3cret-token"
	s := &server{cfg: cfg, pool: newAccountPool(defaultPoolConfig(), nil, nil)}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "203.0.113.9:1234"
	recorder := httptest.NewRecorder()
	s.serveHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", recorder.Code)
	}
	if strings.Contains(recorder.Body.String(), "s3cret-token") {
		t.Fatal("landing page leaks the admin token")
	}
}

// 浏览器无条件请求 /favicon.ico，回 204，不要让它变成 404 日志噪音。
func TestFaviconNoContent(t *testing.T) {
	s := &server{cfg: defaultConfig()}
	req := httptest.NewRequest(http.MethodGet, "/favicon.ico", nil)
	recorder := httptest.NewRecorder()
	s.serveHTTP(recorder, req)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204", recorder.Code)
	}
}

// 浏览器导航到面板但没带对令牌：给可操作的 401 提示页，页面上有重试入口。
func TestAdminDeniedPageForBrowserNavigation(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.RemoteAddr = "203.0.113.9:1234"
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	recorder := httptest.NewRecorder()
	s.serveAdmin(recorder, req)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", recorder.Code)
	}
	body := recorder.Body.String()
	if !strings.Contains(body, `action="/admin"`) {
		t.Fatal("denied page has no retry form")
	}
	if strings.Contains(body, "s3cret") {
		t.Fatal("denied page leaks the admin token")
	}
}

// 未授权的 API 调用即使 Accept 含 text/html 也保持裸 404：
// 只有面板页需要给真人解释，接口不该被探测出形状。
func TestAdminAPIUnauthorizedStaysHidden(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	req := httptest.NewRequest(http.MethodGet, "/admin/api/accounts", nil)
	req.RemoteAddr = "203.0.113.9:1234"
	req.Header.Set("Accept", "text/html")
	recorder := httptest.NewRecorder()
	s.serveAdmin(recorder, req)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recorder.Code)
	}
	if strings.Contains(recorder.Body.String(), "<html") {
		t.Fatal("unauthorized API call must not receive HTML")
	}
}

// 脚本（Accept 不含 text/html）访问面板仍是 404，维持既有隐藏语义。
func TestAdminPanelStaysHiddenForScripts(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.RemoteAddr = "203.0.113.9:1234"
	req.Header.Set("Accept", "*/*")
	recorder := httptest.NewRecorder()
	s.serveAdmin(recorder, req)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", recorder.Code)
	}
}

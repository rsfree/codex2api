package app

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

// overload 是 Codex 后端在容量不足时对单个请求的准入拒绝。实测中它表现为
// HTTP 200 之后的流内 error 事件，并带一个明显偏保守的 retry-after
// （稳定在 330~360 秒），而同一账号在同一秒内仍有成功请求。
//
// 这里锁住三件事：
//  1. 对客户端仍是 503；
//  2. 请求日志（面板与永久聚合的唯一来源）必须记下真实的错误码；
//  3. 上游的长 retry-after 不阻止网关做短退避重试。
func TestOverloadReports503AndRecordsErrorCode(t *testing.T) {
	created := map[string]any{"type": "response.created", "response": map[string]any{"id": "resp_overload", "status": "in_progress"}}
	overload := map[string]any{
		"type":    "error",
		"code":    "server_is_overloaded",
		"message": "busy",
		"headers": map[string]any{"retry-after": "353"},
	}
	chat := map[string]any{"model": "gpt-6.2-sol", "messages": []any{map[string]any{"role": "user", "content": "hi"}}}

	environment, count := newScriptedAttempts(t, []scriptedAttempt{{events: []map[string]any{created, overload}}}, func(cfg *config) {
		cfg.MaxRetries = 2
		cfg.retryBaseDelay = 0
	})
	s := environment.server.Config.Handler.(*server)
	s.requests = newRequestLogRing(10)

	response, body := environment.request(t, http.MethodPost, "/v1/chat/completions", chat)
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, body = %s", response.StatusCode, body)
	}
	if !strings.Contains(string(body), "server_is_overloaded") {
		t.Fatalf("body = %s", body)
	}
	entries := s.requests.recent(0, "", false)
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry.ErrorCode != "server_is_overloaded" {
		t.Fatalf("error_code = %q, want server_is_overloaded (entry=%+v)", entry.ErrorCode, entry)
	}
	if entry.Attempts < 1 {
		t.Fatalf("attempts = %d, want >= 1", entry.Attempts)
	}
	// 上游建议等 353 秒，但网关必须自己重试满 MaxRetries 次才放弃。
	if got := count.Load(); got != 2 {
		t.Fatalf("upstream attempts = %d, want 2", got)
	}
}

// 池模式下 overload 必须走同一套记录口径：账号、尝试次数、错误码都不能丢。
func TestOverloadWithPoolRecordsErrorCode(t *testing.T) {
	created := map[string]any{"type": "response.created", "response": map[string]any{"id": "resp_pool", "status": "in_progress"}}
	overload := map[string]any{
		"type":    "error",
		"code":    "server_is_overloaded",
		"message": "busy",
		"headers": map[string]any{"retry-after": "353"},
	}
	chat := map[string]any{"model": "gpt-6.2-sol", "messages": []any{map[string]any{"role": "user", "content": "hi"}}}
	dir := t.TempDir()

	environment, count := newScriptedAttempts(t, []scriptedAttempt{{events: []map[string]any{created, overload}}}, func(cfg *config) {
		cfg.MaxRetries = 2
		cfg.retryBaseDelay = 0
		cfg.Pool.Enabled = true
		cfg.Pool.AccountsFile = filepath.Join(dir, "accounts.json")
		cfg.Pool.UsageFile = filepath.Join(dir, "usage.json")
		cfg.Pool.QuotaEnabled = false
	})
	s := environment.server.Config.Handler.(*server)
	s.requests = newRequestLogRing(10)
	impl := s.backend.(*backend)
	s.pool = impl.pool
	if err := impl.pool.add(testPoolAccount("acc-overload", 0)); err != nil {
		t.Fatal(err)
	}

	response, body := environment.request(t, http.MethodPost, "/v1/chat/completions", chat)
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, body = %s", response.StatusCode, body)
	}
	entries := s.requests.recent(0, "", false)
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry.ErrorCode != "server_is_overloaded" {
		t.Fatalf("error_code = %q, want server_is_overloaded (entry=%+v)", entry.ErrorCode, entry)
	}
	if entry.Account == "" {
		t.Fatalf("account not recorded: %+v", entry)
	}
	if got := count.Load(); got != 2 {
		t.Fatalf("upstream attempts = %d, want 2", got)
	}
}

// 重试后成功的请求必须把错误码清掉，且只记一次尝试统计。
func TestOverloadRetryThenSuccessClearsErrorCode(t *testing.T) {
	created := map[string]any{"type": "response.created", "response": map[string]any{"id": "resp_retry", "status": "in_progress"}}
	text := map[string]any{"type": "response.output_text.delta", "output_index": 0, "delta": "ok"}
	completed := map[string]any{"type": "response.completed", "response": map[string]any{"id": "resp_retry", "status": "completed", "output": []any{
		map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "ok"}}},
	}}}
	overload := map[string]any{"type": "error", "code": "server_is_overloaded", "message": "busy"}
	chat := map[string]any{"model": "gpt-6.2-sol", "messages": []any{map[string]any{"role": "user", "content": "hi"}}}

	environment, count := newScriptedAttempts(t,
		[]scriptedAttempt{{events: []map[string]any{created, overload}}, {events: []map[string]any{created, text, completed}}},
		func(cfg *config) {
			cfg.MaxRetries = 2
			cfg.retryBaseDelay = 0
		})
	s := environment.server.Config.Handler.(*server)
	s.requests = newRequestLogRing(10)

	response, body := environment.request(t, http.MethodPost, "/v1/chat/completions", chat)
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.StatusCode, body)
	}
	if count.Load() != 2 {
		t.Fatalf("upstream attempts = %d, want 2", count.Load())
	}
	entries := s.requests.recent(0, "", false)
	if len(entries) != 1 {
		t.Fatalf("entries = %d, want 1", len(entries))
	}
	if entries[0].ErrorCode != "" {
		t.Fatalf("error_code = %q, want empty after success", entries[0].ErrorCode)
	}
	var document map[string]any
	if err := json.Unmarshal(body, &document); err != nil {
		t.Fatal(err)
	}
	if content := mapAny(mapAny(sliceAny(document["choices"])[0])["message"])["content"]; content != "ok" {
		t.Fatalf("content = %#v", content)
	}
}

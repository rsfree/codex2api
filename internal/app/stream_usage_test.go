package app

import (
	"net/http"
	"path/filepath"
	"testing"
)

// 流式请求一旦吐出第一个内容事件就会 commit，之后所有事件走直通路径。
// usage 只在终态事件里出现，所以采集必须发生在提交之前——否则流式请求的
// token 统计会恒为 0，而面板与永久聚合都靠这一条链路。
func TestStreamingRequestsRecordTokenUsage(t *testing.T) {
	created := map[string]any{"type": "response.created", "response": map[string]any{"id": "resp_usage", "status": "in_progress"}}
	delta := map[string]any{"type": "response.output_text.delta", "output_index": 0, "delta": "ok"}
	completed := map[string]any{"type": "response.completed", "response": map[string]any{
		"id":     "resp_usage",
		"status": "completed",
		"output": []any{map[string]any{"type": "message", "role": "assistant", "content": []any{
			map[string]any{"type": "output_text", "text": "ok"},
		}}},
		"usage": map[string]any{
			"input_tokens":         11,
			"output_tokens":        22,
			"total_tokens":         33,
			"input_tokens_details": map[string]any{"cached_tokens": 4},
		},
	}}
	chat := map[string]any{"model": "gpt-6.2-sol", "messages": []any{map[string]any{"role": "user", "content": "hi"}}, "stream": true}

	for _, mode := range []struct {
		name string
		pool bool
	}{
		{name: "single account", pool: false},
		{name: "pool", pool: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			dir := t.TempDir()
			environment, _ := newScriptedAttempts(t, []scriptedAttempt{{events: []map[string]any{created, delta, completed}}}, func(cfg *config) {
				if !mode.pool {
					return
				}
				cfg.Pool.Enabled = true
				cfg.Pool.AccountsFile = filepath.Join(dir, "accounts.json")
				cfg.Pool.UsageFile = filepath.Join(dir, "usage.json")
				cfg.Pool.QuotaEnabled = false
			})
			s := environment.server.Config.Handler.(*server)
			s.requests = newRequestLogRing(10)
			if mode.pool {
				impl := s.backend.(*backend)
				s.pool = impl.pool
				if err := impl.pool.add(testPoolAccount("acc-usage", 0)); err != nil {
					t.Fatal(err)
				}
			}

			response, body := environment.request(t, http.MethodPost, "/v1/chat/completions", chat)
			if response.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, body = %s", response.StatusCode, body)
			}
			entries := s.requests.recent(0, "", false)
			if len(entries) != 1 {
				t.Fatalf("entries = %d, want 1", len(entries))
			}
			entry := entries[0]
			if entry.TokensIn != 11 || entry.TokensOut != 22 {
				t.Fatalf("tokens = %d/%d, want 11/22 (entry=%+v)", entry.TokensIn, entry.TokensOut, entry)
			}
			if entry.TokensCached != 4 {
				t.Fatalf("cached = %d, want 4", entry.TokensCached)
			}
			if entry.TTFTMs <= 0 {
				t.Fatalf("ttft = %.2f, want > 0", entry.TTFTMs)
			}
		})
	}
}

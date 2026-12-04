package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
)

// Codex 订阅额度的两个标准窗口长度。取值来自 GET /backend-api/wham/usage
// 的实测响应：primary_window/secondary_window 只是槽位名，不保证与窗口长度
// 对应，因此归类一律按 limit_window_seconds，绝不按槽位名硬编码。
const (
	quotaWindowFiveHours int64 = 18000   // 5 小时
	quotaWindowSevenDays int64 = 604800  // 7 天
	quotaFetchLimit            = 1 << 20 // 响应体上限
)

// 已知窗口允许的秒数容差。上游若微调窗口长度（例如 18000 → 18300），
// 仍应归入同一类，否则面板会突然多出一列 "window_18300s"。
const quotaWindowTolerance = 0.06

type quotaWindow struct {
	Kind          string  `json:"kind"`           // 5h / 7d / window_<n>s
	WindowSeconds int64   `json:"window_seconds"` // limit_window_seconds 原值
	UsedPercent   float64 `json:"used_percent"`
	ResetAt       int64   `json:"reset_at"` // unix 秒
	Source        string  `json:"source"`   // primary / secondary / additional:<name>
}

type quotaCredits struct {
	HasCredits bool   `json:"has_credits"`
	Unlimited  bool   `json:"unlimited"`
	OverLimit  bool   `json:"overage_limit_reached"`
	Balance    string `json:"balance"`
}

// quotaSnapshot 是某一时刻某账号的额度快照。它同时落盘（accounts.json），
// 因此字段必须是可序列化的，且 FetchedAt 是判断新鲜度的唯一依据。
type quotaSnapshot struct {
	FetchedAt    time.Time     `json:"fetched_at"`
	PlanType     string        `json:"plan_type"`
	Allowed      bool          `json:"allowed"`
	LimitReached bool          `json:"limit_reached"`
	ReachedType  string        `json:"rate_limit_reached_type,omitempty"`
	Windows      []quotaWindow `json:"windows"`
	Credits      quotaCredits  `json:"credits"`
	ResetCredits int           `json:"reset_credits"`
	Err          string        `json:"err,omitempty"` // 最近一次拉取失败原因（已脱敏）
}

// classifyWindow 按窗口长度归类。未知长度必须原样保留成独立窗口，
// 不能丢弃也不能并入已知窗口——未知窗口同样参与门禁判断。
func classifyWindow(seconds int64) string {
	switch {
	case seconds <= 0:
		return "unknown"
	case withinTolerance(seconds, quotaWindowFiveHours):
		return "5h"
	case withinTolerance(seconds, quotaWindowSevenDays):
		return "7d"
	default:
		return fmt.Sprintf("window_%ds", seconds)
	}
}

func withinTolerance(value, target int64) bool {
	delta := value - target
	if delta < 0 {
		delta = -delta
	}
	return float64(delta) <= float64(target)*quotaWindowTolerance
}

// Blocked 判断该快照是否应当阻止调度。
// 规则：allowed=false 或 limit_reached=true 直接拦截（布尔是上游自己的判定，
// 比整数百分比可靠）；否则任一窗口 used_percent>=100 且尚未到 reset_at 时拦截。
func (s *quotaSnapshot) Blocked(now time.Time) bool {
	if s == nil {
		return false
	}
	if !s.Allowed || s.LimitReached {
		return true
	}
	for _, window := range s.Windows {
		if window.UsedPercent >= 100 && window.ResetAt > now.Unix() {
			return true
		}
	}
	return false
}

// RecoverAt 返回最早可恢复时刻：取「已耗尽且尚未重置」窗口中最早的 reset_at。
// 5h 窗口 1 小时后恢复、7d 窗口 5 天后恢复时，应返回 1 小时后——
// 该号届时即可继续使用 5h 内的额度，不必等满一周。
func (s *quotaSnapshot) RecoverAt(now time.Time) time.Time {
	if s == nil {
		return time.Time{}
	}
	var earliest time.Time
	for _, window := range s.Windows {
		if window.UsedPercent < 100 || window.ResetAt <= now.Unix() {
			continue
		}
		at := time.Unix(window.ResetAt, 0)
		if earliest.IsZero() || at.Before(earliest) {
			earliest = at
		}
	}
	return earliest
}

// Pressure 返回最紧张窗口的已用百分比，用于调度的平局比较。
func (s *quotaSnapshot) Pressure() float64 {
	if s == nil {
		return 0
	}
	max := 0.0
	for _, window := range s.Windows {
		if window.UsedPercent > max {
			max = window.UsedPercent
		}
	}
	return max
}

// WindowByKind 供面板与测试按键取窗口。
func (s *quotaSnapshot) WindowByKind(kind string) (quotaWindow, bool) {
	if s == nil {
		return quotaWindow{}, false
	}
	for _, window := range s.Windows {
		if window.Kind == kind {
			return window, true
		}
	}
	return quotaWindow{}, false
}

// usageURLFor 从后端基址推导额度端点。默认基址是
// https://chatgpt.com/backend-api/codex，去掉 /codex 后拼 /wham/usage；
// 与 backend.transcribe 推导 transcribe 端点的方式保持一致。
func usageURLFor(backendURL string) string {
	base := strings.TrimSuffix(strings.TrimRight(backendURL, "/"), "/codex")
	return base + "/wham/usage"
}

type quotaFetcher struct {
	client     *http.Client
	usageURL   string
	originator string
	userAgent  string
}

func newQuotaFetcher(cfg config) *quotaFetcher {
	return &quotaFetcher{
		client:     &http.Client{Timeout: 20 * time.Second},
		usageURL:   usageURLFor(cfg.BackendURL),
		originator: "openai-api-server-via-codex",
		userAgent:  fmt.Sprintf("openai-api-server-via-codex/%s", cfg.ClientVersion),
	}
}

// fetch 拉取一次额度快照。返回的 status 为 0 表示传输层失败（无 HTTP 响应），
// 以便调用方区分「凭据失效(401)」与「网络不通」两种降级路径。
func (f *quotaFetcher) fetch(ctx context.Context, cred credentials) (*quotaSnapshot, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.usageURL, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+cred.AccessToken)
	if cred.AccountID != "" {
		req.Header.Set("ChatGPT-Account-ID", cred.AccountID)
	}
	req.Header.Set("originator", f.originator)
	req.Header.Set("User-Agent", f.userAgent)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := f.client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, quotaFetchLimit))
	if resp.StatusCode/100 != 2 {
		return nil, resp.StatusCode, fmt.Errorf("usage endpoint returned HTTP %d", resp.StatusCode)
	}
	snapshot, err := parseQuotaSnapshot(body, time.Now())
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return snapshot, resp.StatusCode, nil
}

// parseQuotaSnapshot 解析 wham/usage 响应。
// 结构缺失一律降级为「未知但可用」，绝不因为解析不出窗口就误判为耗尽。
func parseQuotaSnapshot(raw []byte, now time.Time) (*quotaSnapshot, error) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	snapshot := &quotaSnapshot{
		FetchedAt: now,
		PlanType:  stringValue(doc["plan_type"]),
		Allowed:   true,
	}
	rateLimit := mapAny(doc["rate_limit"])
	if rateLimit == nil {
		return snapshot, nil
	}
	if value, ok := rateLimit["allowed"].(bool); ok {
		snapshot.Allowed = value
	}
	if value, ok := rateLimit["limit_reached"].(bool); ok {
		snapshot.LimitReached = value
	}
	snapshot.ReachedType = stringValue(doc["rate_limit_reached_type"])

	for _, slot := range []struct{ source, key string }{
		{"primary", "primary_window"},
		{"secondary", "secondary_window"},
	} {
		if window := parseQuotaWindow(slot.source, mapAny(rateLimit[slot.key]), now); window != nil {
			snapshot.Windows = append(snapshot.Windows, *window)
		}
	}
	// additional_rate_limits / code_review_rate_limit 的结构未在实测样本中出现，
	// 这里做尽力解析：只要里面还能找到 window 形状就纳入门禁，避免漏判。
	for _, key := range []string{"additional_rate_limits", "code_review_rate_limit"} {
		snapshot.Windows = append(snapshot.Windows, parseNestedLimits(key, doc[key], now)...)
	}

	sort.SliceStable(snapshot.Windows, func(i, j int) bool {
		if snapshot.Windows[i].WindowSeconds != snapshot.Windows[j].WindowSeconds {
			return snapshot.Windows[i].WindowSeconds < snapshot.Windows[j].WindowSeconds
		}
		return snapshot.Windows[i].Source < snapshot.Windows[j].Source
	})

	if credits := mapAny(doc["credits"]); credits != nil {
		snapshot.Credits = quotaCredits{
			HasCredits: boolValue(credits["has_credits"]),
			Unlimited:  boolValue(credits["unlimited"]),
			OverLimit:  boolValue(credits["overage_limit_reached"]),
			Balance:    stringValue(credits["balance"]),
		}
	}
	if resetCredits := mapAny(doc["rate_limit_reset_credits"]); resetCredits != nil {
		snapshot.ResetCredits = intValue(resetCredits["available_count"])
	}
	return snapshot, nil
}

// parseNestedLimits 处理 additional_rate_limits 这类「名字 → 限额对象」的容器，
// 以及 code_review_rate_limit 这类「rate_limit 里再嵌 window」的单对象。
func parseNestedLimits(label string, value any, now time.Time) []quotaWindow {
	var windows []quotaWindow
	if direct := mapAny(value); direct != nil && (direct["primary_window"] != nil || direct["secondary_window"] != nil) {
		for _, slot := range []struct{ source, key string }{
			{label + ".primary", "primary_window"},
			{label + ".secondary", "secondary_window"},
		} {
			if window := parseQuotaWindow(slot.source, mapAny(direct[slot.key]), now); window != nil {
				windows = append(windows, *window)
			}
		}
		return windows
	}
	for name, raw := range mapAny(value) {
		detail := mapAny(raw)
		if detail == nil {
			continue
		}
		inner := detail
		if nested := mapAny(detail["rate_limit"]); nested != nil {
			inner = nested
		}
		for _, slot := range []struct{ source, key string }{
			{label + ":" + name + ".primary", "primary_window"},
			{label + ":" + name + ".secondary", "secondary_window"},
		} {
			if window := parseQuotaWindow(slot.source, mapAny(inner[slot.key]), now); window != nil {
				windows = append(windows, *window)
			}
		}
	}
	return windows
}

func parseQuotaWindow(source string, raw map[string]any, now time.Time) *quotaWindow {
	if raw == nil {
		return nil
	}
	window := &quotaWindow{
		WindowSeconds: int64(intValue(raw["limit_window_seconds"])),
		UsedPercent:   floatValue(raw["used_percent"]),
		ResetAt:       int64(intValue(raw["reset_at"])),
		Source:        source,
	}
	if window.ResetAt == 0 {
		if after := intValue(raw["reset_after_seconds"]); after > 0 {
			window.ResetAt = now.Unix() + int64(after)
		}
	}
	if window.WindowSeconds == 0 && window.UsedPercent == 0 && window.ResetAt == 0 {
		return nil
	}
	window.Kind = classifyWindow(window.WindowSeconds)
	return window
}

func floatValue(value any) float64 {
	switch v := value.(type) {
	case float64:
		return v
	case float32:
		return float64(v)
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case json.Number:
		f, _ := v.Float64()
		return f
	}
	return 0
}

// errQuotaUnauthorized 表示额度端点拒绝了凭据，调用方应触发 token 刷新。
var errQuotaUnauthorized = errors.New("usage endpoint unauthorized")

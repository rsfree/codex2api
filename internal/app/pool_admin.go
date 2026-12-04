package app

import (
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

//go:embed admin/index.html
var adminIndexHTML []byte

const adminBodyLimit = 1 << 20

// serveAdmin 是管理面的唯一入口。
//
// 未配置 admin_token 时只接受 loopback 来源；其他来源返回 404 而不是 403，
// 因为 403 会告诉扫描器「这里有个受保护的接口」。例外是浏览器导航
// （Accept 含 text/html）访问面板页：给一个带令牌输入框的 401 提示页。
// 这不额外暴露信息，却能让真人知道该带什么，而不是卡在裸 404 上。
func (s *server) serveAdmin(w http.ResponseWriter, r *http.Request) {
	if s.pool == nil {
		http.NotFound(w, r)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/admin")
	if !s.adminAuthorized(r) {
		if !strings.HasPrefix(path, "/api/") && strings.Contains(r.Header.Get("Accept"), "text/html") {
			writeHTML(w, http.StatusUnauthorized, adminDeniedHTML)
			return
		}
		http.NotFound(w, r)
		return
	}
	// 只有携带请求体的写操作才强制 JSON：探活、删除这类无体调用在前端
	// 不会带 Content-Type，用「有体才校验」既拦住表单型 CSRF，又不误伤。
	if r.Method != http.MethodGet && r.ContentLength != 0 &&
		!strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "application/json") {
		adminError(w, http.StatusUnsupportedMediaType, "expected application/json")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	if path == "" || path == "/" {
		if r.Method != http.MethodGet {
			methodNotAllowed(w)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(adminIndexHTML)
		return
	}
	if !strings.HasPrefix(path, "/api/") {
		http.NotFound(w, r)
		return
	}
	route := strings.TrimPrefix(path, "/api/")

	switch {
	case route == "overview" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, s.pool.overview())
	case route == "accounts" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, map[string]any{"accounts": s.pool.accountViews()})
	case route == "accounts" && r.Method == http.MethodPost:
		s.adminAddAccount(w, r)
	case route == "accounts/batch" && r.Method == http.MethodPost:
		s.adminAddAccountsBatch(w, r)
	case route == "accounts/probe-all" && r.Method == http.MethodPost:
		count := s.pool.probeAll()
		writeJSON(w, http.StatusOK, map[string]any{"probed": count})
	case route == "quota/refresh" && r.Method == http.MethodPost:
		go s.pool.refreshQuotasSweep(true)
		writeJSON(w, http.StatusOK, map[string]any{"status": "scheduled"})
	case route == "usage" && r.Method == http.MethodGet:
		s.adminUsage(w, r)
	case route == "requests" && r.Method == http.MethodGet:
		s.adminRequests(w, r)
	case route == "stats" && r.Method == http.MethodGet:
		s.adminStats(w, r)
	case route == "models" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, s.adminModels(r))
	case route == "events" && r.Method == http.MethodGet:
		limit := positiveInt(r.URL.Query().Get("limit"))
		if limit == 0 {
			limit = 200
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": s.pool.events.recent(limit)})
	default:
		s.adminAccountRoute(w, r, route)
	}
}

// adminAccountRoute 处理 /accounts/{id} 及其子路径。
func (s *server) adminAccountRoute(w http.ResponseWriter, r *http.Request, route string) {
	parts := strings.Split(route, "/")
	if len(parts) < 2 || parts[0] != "accounts" || parts[1] == "" {
		http.NotFound(w, r)
		return
	}
	id := parts[1]
	if len(parts) == 2 {
		switch r.Method {
		case http.MethodPatch:
			s.adminUpdateAccount(w, r, id)
		case http.MethodDelete:
			if err := s.pool.deleteAccount(id); err != nil {
				adminError(w, http.StatusNotFound, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"status": "deleted", "id": id})
		default:
			methodNotAllowed(w)
		}
		return
	}
	if len(parts) != 3 {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		methodNotAllowed(w)
		return
	}
	switch parts[2] {
	case "probe":
		if err := s.pool.probeByID(id); err != nil {
			status := http.StatusBadGateway
			if errors.Is(err, errAccountNotFound) {
				status = http.StatusNotFound
			}
			adminError(w, status, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "id": id})
	case "quota":
		if err := s.pool.refreshQuotaByID(id); err != nil {
			status := http.StatusBadGateway
			if errors.Is(err, errAccountNotFound) {
				status = http.StatusNotFound
			}
			adminError(w, status, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "id": id})
	default:
		http.NotFound(w, r)
	}
}

func (s *server) adminAuthorized(r *http.Request) bool {
	token := s.cfg.Pool.AdminToken
	if token != "" {
		if validBearer(r.Header.Get("Authorization"), token) {
			return true
		}
		// 浏览器是无法在地址栏导航时带 Authorization 头的。若只认头，
		// 面板页面本身就打不开，配了 admin_token 反而等于关掉面板。
		// 因此页面允许 ?token= 引导一次，前端取到后立即从地址栏清除；
		// 该路径在反代侧已关闭访问日志，避免令牌落进 access.log。
		if query := r.URL.Query().Get("token"); query != "" {
			return subtle.ConstantTimeCompare([]byte(query), []byte(token)) == 1
		}
		return false
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if host == "::1" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (s *server) adminAddAccount(w http.ResponseWriter, r *http.Request) {
	var body struct {
		AuthJSON     map[string]any `json:"auth_json"`
		AuthJSONText string         `json:"auth_json_text"`
		Label        string         `json:"label"`
	}
	if err := decodeLimitedJSON(r, &body); err != nil {
		adminError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	results := s.pool.addAccounts([]addAccountInput{{AuthJSON: body.AuthJSON, AuthJSONText: body.AuthJSONText, Label: body.Label}})
	result := results[0]
	status := http.StatusOK
	switch result.Status {
	case accountAddFailed:
		status = http.StatusBadRequest
	case accountAddSkipped:
		status = http.StatusConflict
	}
	writeJSON(w, status, result)
}

func (s *server) adminAddAccountsBatch(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Accounts []struct {
			AuthJSON     map[string]any `json:"auth_json"`
			AuthJSONText string         `json:"auth_json_text"`
			Label        string         `json:"label"`
		} `json:"accounts"`
		AuthJSONTexts []string `json:"auth_json_texts"`
	}
	if err := decodeLimitedJSON(r, &body); err != nil {
		adminError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	inputs := make([]addAccountInput, 0, len(body.Accounts)+len(body.AuthJSONTexts))
	for _, item := range body.Accounts {
		inputs = append(inputs, addAccountInput{AuthJSON: item.AuthJSON, AuthJSONText: item.AuthJSONText, Label: item.Label})
	}
	for _, text := range body.AuthJSONTexts {
		inputs = append(inputs, addAccountInput{AuthJSONText: text})
	}
	if len(inputs) == 0 {
		adminError(w, http.StatusBadRequest, "no accounts in request")
		return
	}
	if len(inputs) > 200 {
		adminError(w, http.StatusBadRequest, "at most 200 accounts per batch")
		return
	}
	results := s.pool.addAccounts(inputs)
	summary := map[string]int{"added": 0, "skipped": 0, "failed": 0}
	for _, result := range results {
		summary[string(result.Status)]++
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"added": summary["added"], "skipped": summary["skipped"], "failed": summary["failed"],
		"results": results,
	})
}

func (s *server) adminUpdateAccount(w http.ResponseWriter, r *http.Request, id string) {
	var body struct {
		Enabled *bool   `json:"enabled"`
		Label   *string `json:"label"`
	}
	if err := decodeLimitedJSON(r, &body); err != nil {
		adminError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if body.Enabled == nil && body.Label == nil {
		adminError(w, http.StatusBadRequest, "nothing to update")
		return
	}
	if err := s.pool.updateAccount(id, body.Enabled, body.Label); err != nil {
		adminError(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "updated", "id": id})
}

// adminRequests 有两种数据源，界限必须清晰：
//   - 不带 day：内存环形缓冲，实时但只有最近 500 条；
//   - 带 day：磁盘明细，覆盖 7 天，offset 从最新一条往回翻页。
//
// 面板默认走内存，用户选日期才落到磁盘，避免每次轮询都扫文件。
func (s *server) adminRequests(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	limit := positiveInt(query.Get("limit"))
	if limit == 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	offset := positiveInt(query.Get("offset"))
	model := strings.TrimSpace(query.Get("model"))
	onlyFailed := query.Get("status") == "failed"
	day := strings.TrimSpace(query.Get("day"))

	detailDays := []string{}
	if s.archive != nil {
		detailDays = s.archive.detailDays()
	}

	if day != "" {
		if s.archive == nil {
			adminError(w, http.StatusServiceUnavailable, "request archive is disabled")
			return
		}
		entries, total, err := s.archive.detailPage(day, limit, offset, model, onlyFailed)
		if err != nil {
			adminError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"requests": entries,
			"total":    total,
			"day":      day,
			"offset":   offset,
			"limit":    limit,
			"days":     detailDays,
			"source":   "archive",
		})
		return
	}

	want := limit + offset
	if want > requestLogCapacity {
		want = requestLogCapacity
	}
	entries := s.requests.recent(want, model, onlyFailed)
	if entries == nil {
		entries = []requestLogEntry{}
	}
	total := len(entries)
	if offset > 0 {
		if offset < len(entries) {
			entries = entries[offset:]
		} else {
			entries = []requestLogEntry{}
		}
	}
	if len(entries) > limit {
		entries = entries[:limit]
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"requests":    entries,
		"total":       total,
		"offset":      offset,
		"limit":       limit,
		"days":        detailDays,
		"source":      "memory",
		"memory_size": requestLogCapacity,
	})
}

// adminStats 读永久聚合。它回答的是「历史趋势」，与「刚才发生了什么」
// 是两个问题，所以单独开一个端点，不和 /requests 混在一起。
func (s *server) adminStats(w http.ResponseWriter, r *http.Request) {
	windowDays := 0
	switch strings.TrimSpace(r.URL.Query().Get("days")) {
	case "", "0", "all":
		windowDays = 0
	case "7":
		windowDays = 7
	case "30":
		windowDays = 30
	case "1":
		windowDays = 1
	case "90":
		windowDays = 90
	default:
		adminError(w, http.StatusBadRequest, "days must be 1, 7, 30, 90 or all")
		return
	}
	if s.archive == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"enabled":               false,
			"window_days":           windowDays,
			"retention_detail_days": detailRetentionDays,
			"detail_days":           []string{},
			"summary":               aggregateSummary{Days: []aggregateDayRow{}, Models: []aggregateModelRow{}, Accounts: []aggregateAccountRow{}},
		})
		return
	}
	summary := s.archive.summarize(time.Now(), windowDays)
	writeJSON(w, http.StatusOK, map[string]any{
		"enabled":               true,
		"window_days":           windowDays,
		"retention_detail_days": detailRetentionDays,
		"detail_days":           s.archive.detailDays(),
		"dropped_detail":        s.archive.droppedCount(),
		"summary":               summary,
	})
}

func (s *server) adminUsage(w http.ResponseWriter, r *http.Request) {
	span := 24 * time.Hour
	switch strings.TrimSpace(r.URL.Query().Get("window")) {
	case "1h":
		span = time.Hour
	case "7d":
		span = 7 * 24 * time.Hour
	case "", "24h":
	default:
		adminError(w, http.StatusBadRequest, "window must be 1h, 24h or 7d")
		return
	}
	now := time.Now()
	buckets := s.pool.usage.window(now, span)
	// 面板需要「窗口内的合计」，不能拿全生命周期总数冒充。
	var requests, success, failed int64
	var tokens usageTokens
	for _, bucket := range buckets {
		requests += bucket.Requests
		success += bucket.Success
		failed += bucket.Failed
		tokens.add(bucket.Tokens)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"window":   r.URL.Query().Get("window"),
		"now":      now.Unix(),
		"buckets":  buckets,
		"requests": requests,
		"success":  success,
		"failed":   failed,
		"tokens":   tokens,
	})
}

func decodeLimitedJSON(r *http.Request, value any) error {
	return json.NewDecoder(io.LimitReader(r.Body, adminBodyLimit)).Decode(value)
}

func adminError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]any{"error": message})
}

// ---------- 视图与脱敏 ----------

type accountView struct {
	ID                string           `json:"id"`
	Label             string           `json:"label,omitempty"`
	AccountIDSuffix   string           `json:"account_id_suffix,omitempty"`
	Email             string           `json:"email,omitempty"`
	PlanType          string           `json:"plan_type,omitempty"`
	State             string           `json:"state"`
	Enabled           bool             `json:"enabled"`
	AccessTokenMasked string           `json:"access_token_masked"`
	HasRefreshToken   bool             `json:"has_refresh_token"`
	ExpiresAt         int64            `json:"expires_at"`
	ExpiresIn         int64            `json:"expires_in"`
	CreatedAt         int64            `json:"created_at"`
	UpdatedAt         int64            `json:"updated_at"`
	InFlight          int32            `json:"in_flight"`
	Failures          int              `json:"failures"`
	LastErrorCode     string           `json:"last_error_code,omitempty"`
	LastErrorAt       int64            `json:"last_error_at,omitempty"`
	LastUsed          int64            `json:"last_used,omitempty"`
	RecoverAt         int64            `json:"recover_at,omitempty"`
	Quota             *quotaSnapshot   `json:"quota,omitempty"`
	Usage             accountUsageView `json:"usage"`
}

type accountUsageView struct {
	Requests     int64            `json:"requests"`
	Success      int64            `json:"success"`
	Failed       int64            `json:"failed"`
	Errors       map[string]int64 `json:"errors,omitempty"`
	Tokens       usageTokens      `json:"tokens"`
	LatencyMs    float64          `json:"latency_ms"`
	TTFTMs       float64          `json:"ttft_ms"`
	SwitchAway   int64            `json:"switch_away"`
	QuotaBlocked int64            `json:"quota_blocked"`
}

func (p *accountPool) accountViews() []accountView {
	now := p.now()
	accounts := p.sortedAccounts()
	usage := p.usage.snapshot()
	views := make([]accountView, 0, len(accounts))
	for _, acc := range accounts {
		p.mu.RLock()
		view := accountView{
			ID:                acc.ID,
			Label:             acc.Label,
			AccountIDSuffix:   suffixOf(acc.AccountID, 6),
			Email:             acc.Email,
			PlanType:          acc.PlanType,
			Enabled:           acc.Enabled,
			AccessTokenMasked: maskToken(acc.AccessToken),
			HasRefreshToken:   strings.TrimSpace(acc.RefreshToken) != "",
			ExpiresAt:         acc.ExpiresAt,
			CreatedAt:         acc.CreatedAt,
			UpdatedAt:         acc.UpdatedAt,
			InFlight:          acc.inFlight.Load(),
			Failures:          acc.failures,
			LastErrorCode:     acc.lastErrorCode,
			Quota:             acc.Quota,
		}
		if !acc.lastErrorAt.IsZero() {
			view.LastErrorAt = acc.lastErrorAt.Unix()
		}
		if !acc.lastUsed.IsZero() {
			view.LastUsed = acc.lastUsed.Unix()
		}
		p.mu.RUnlock()
		view.State = p.effectiveState(acc, now)
		if recover := p.accountRecoverAt(acc, now); !recover.IsZero() {
			view.RecoverAt = recover.Unix()
		}
		if acc.ExpiresAt != 0 {
			view.ExpiresIn = acc.ExpiresAt - now.Unix()
		}
		if entry := usage.Accounts[acc.ID]; entry != nil {
			view.Usage = accountUsageView{
				Requests:     entry.Requests,
				Success:      entry.Success,
				Failed:       entry.Failed,
				Errors:       entry.Errors,
				Tokens:       entry.Tokens,
				LatencyMs:    entry.LatencyMs.average(),
				TTFTMs:       entry.TTFTMs.average(),
				SwitchAway:   entry.SwitchAway,
				QuotaBlocked: entry.QuotaBlock,
			}
		}
		views = append(views, view)
	}
	return views
}

// maskToken 只保留前 6 后 4。任何管理端点都不得返回完整 token：
// 面板是浏览器页面，一个 XSS 就足以带走整个池子的凭据。
func maskToken(token string) string {
	if token == "" {
		return ""
	}
	if len(token) <= 12 {
		return "***"
	}
	return token[:6] + "..." + token[len(token)-4:]
}

func suffixOf(value string, length int) string {
	if len(value) <= length {
		return value
	}
	return value[len(value)-length:]
}

// adminTokenConfigured 供启动日志说明管理面的暴露面。
func adminTokenConfigured(cfg config) bool {
	return strings.TrimSpace(cfg.Pool.AdminToken) != ""
}

// adminBindWarning 在未配 token 且监听非 loopback 时提示：管理面将不可用。
func adminBindWarning(cfg config) string {
	if adminTokenConfigured(cfg) {
		return ""
	}
	host := strings.TrimSpace(cfg.Host)
	if host == "" || host == "0.0.0.0" || host == "::" {
		return "admin API is limited to loopback because pool.admin_token is empty and the server binds all interfaces; set pool.admin_token to manage it remotely"
	}
	return ""
}

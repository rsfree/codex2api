package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// modelInfo 是给面板用的模型画像：能力来自上游元数据，不做本地臆测。
// 上游字段缺失就留空，前端显示「—」而不是编一个值。
type modelInfo struct {
	Slug            string   `json:"slug"`
	Title           string   `json:"title,omitempty"`
	Description     string   `json:"description,omitempty"`
	MaxTokens       int      `json:"max_tokens,omitempty"`
	ReasoningType   string   `json:"reasoning_type,omitempty"`
	ThinkingEfforts []string `json:"thinking_efforts,omitempty"`
	Tools           []string `json:"tools,omitempty"`
	WorkMode        bool     `json:"work_mode,omitempty"`
	APIVisible      bool     `json:"api_visible"`
	// Match 记录能力是怎么对上的：exact 同名、family 同家族（-wm 变体）。
	// 面板据此提示「这是家族值，不是逐模型精确值」。
	Match string `json:"match,omitempty"`
}

const modelCatalogTTL = 60 * time.Second

// modelCatalogProvider 是可选的诊断能力。只有真实后端实现它，
// 测试桩不必为面板功能补方法，接口保持最小。
type modelCatalogProvider interface {
	modelCatalog(ctx context.Context) ([]modelInfo, error)
}

// modelCatalog 返回「本服务暴露的模型」及其能力。
//
// 数据来自两个上游端点，职责不同：
//   - {BackendURL}/models        决定哪些模型真的能调（与 /v1/models 同源）
//   - {BackendURL 去掉 /codex}/models  能力元数据（max_tokens、thinking_efforts…）
//
// 后者是 ChatGPT 前端接口，字段更全但不受 Codex 协议约束，因此它失败
// 时只降级能力列，不拖垮整张表。
func (b *backend) modelCatalog(ctx context.Context) ([]modelInfo, error) {
	b.catalogMu.Lock()
	if len(b.catalog) > 0 && time.Since(b.catalogAt) < modelCatalogTTL {
		cached := append([]modelInfo(nil), b.catalog...)
		b.catalogMu.Unlock()
		return cached, nil
	}
	b.catalogMu.Unlock()

	var infos []modelInfo
	err := b.runWithAccount(ctx, func(ctx context.Context) error {
		listed, err := b.fetchAPIModelList(ctx)
		if err != nil {
			return err
		}
		capabilities := b.fetchModelCapabilities(ctx)
		infos = mergeModelCapabilities(listed, capabilities)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(infos) == 0 {
		return nil, &backendError{502, "Upstream returned an empty model catalog."}
	}
	b.catalogMu.Lock()
	b.catalogAt = time.Now()
	b.catalog = append([]modelInfo(nil), infos...)
	b.catalogMu.Unlock()
	return infos, nil
}

func (b *backend) fetchAPIModelList(ctx context.Context) ([]modelInfo, error) {
	var infos []modelInfo
	err := b.runWithAccount(ctx, func(ctx context.Context) error {
		resp, err := b.doAuthenticatedWith(ctx, b.client, func(cred credentials) (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.cfg.BackendURL+"/models?client_version="+url.QueryEscape(b.cfg.ClientVersion), nil)
			if err != nil {
				return nil, err
			}
			req.Header = b.headers(cred, false, "")
			return req, nil
		})
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return &backendError{resp.StatusCode, "Upstream model list is unavailable."}
		}
		var doc map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
			return err
		}
		for _, raw := range sliceAny(doc["models"]) {
			model := mapAny(raw)
			slug := stringValue(model["slug"])
			if slug == "" || !boolValue(model["supported_in_api"]) {
				continue
			}
			if visibility := stringValue(model["visibility"]); visibility != "" && visibility != "list" {
				continue
			}
			infos = append(infos, modelInfo{Slug: slug, APIVisible: true})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return infos, nil
}

// capabilityURL 指向 ChatGPT 的模型目录端点（去掉 Codex 后端前缀）。
// 自建后端没有 /codex 后缀时返回空，表示没有能力源可用。
func (b *backend) capabilityURL() string {
	base := strings.TrimSuffix(b.cfg.BackendURL, "/codex")
	if base == b.cfg.BackendURL {
		return ""
	}
	return base + "/models?client_version=" + url.QueryEscape(b.cfg.ClientVersion)
}

func (b *backend) fetchModelCapabilities(ctx context.Context) []modelInfo {
	endpoint := b.capabilityURL()
	if endpoint == "" {
		return nil
	}
	var out []modelInfo
	_ = b.runWithAccount(ctx, func(ctx context.Context) error {
		resp, err := b.doAuthenticatedWith(ctx, b.client, func(cred credentials) (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
			if err != nil {
				return nil, err
			}
			req.Header = b.headers(cred, false, "")
			return req, nil
		})
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return &backendError{resp.StatusCode, "capability catalog unavailable"}
		}
		var doc map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
			return err
		}
		out = parseModelCatalog(doc["models"])
		return nil
	})
	return out
}

// mergeModelCapabilities 用能力表补齐 API 清单。两个端点的命名不一致
// （连字符 vs 点号、-wm 后缀），所以按归一化键匹配，匹配不上只留清单本身。
func mergeModelCapabilities(listed []modelInfo, capabilities []modelInfo) []modelInfo {
	exact := make(map[string]modelInfo, len(capabilities))
	family := make(map[string]modelInfo, len(capabilities))
	for _, info := range capabilities {
		exact[strings.ToLower(info.Slug)] = info
		key := normalizeModelSlug(info.Slug)
		// 同名与归一化同键时优先保留非 -wm 的那条：它更贴近 API 模型本身。
		if existing, ok := family[key]; !ok || (strings.HasSuffix(existing.Slug, "-wm") && !strings.HasSuffix(info.Slug, "-wm")) {
			family[key] = info
		}
	}
	out := make([]modelInfo, 0, len(listed))
	for _, item := range listed {
		merged := item
		extra, match := exact[strings.ToLower(item.Slug)]
		if match {
			merged.Match = "exact"
		} else {
			extra, match = family[normalizeModelSlug(item.Slug)]
			if match {
				merged.Match = "family"
			}
		}
		if match {
			merged.Title = extra.Title
			merged.Description = extra.Description
			merged.MaxTokens = extra.MaxTokens
			merged.ReasoningType = extra.ReasoningType
			merged.ThinkingEfforts = extra.ThinkingEfforts
			merged.Tools = extra.Tools
			merged.WorkMode = extra.WorkMode
		}
		out = append(out, merged)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Slug < out[j].Slug })
	return out
}

func normalizeModelSlug(slug string) string {
	normalized := strings.ToLower(strings.TrimSpace(slug))
	normalized = strings.TrimSuffix(normalized, "-wm")
	normalized = strings.ReplaceAll(normalized, ".", "-")
	return normalized
}

// adminModels 把「模型能力」（上游元数据）与「实测表现」（请求日志样本）
// 合成一份给面板的数据。上游拿不到时降级返回统计数据并标记 degraded，
// 不假装能力矩阵存在。
func (s *server) adminModels(r *http.Request) map[string]any {
	stats := []modelStat{}
	// 优先用永久聚合：它覆盖全生命周期，不受内存 500 条限制。
	// 归档不可用时退回环形缓冲，并在 payload 里标明统计口径。
	scope := "memory"
	if s.archive != nil {
		scope = "all"
		for _, row := range s.archive.summarize(time.Now(), 0).Models {
			stats = append(stats, modelStat{
				Model:       row.Model,
				Requests:    int(row.Requests),
				Failed:      int(row.Failed),
				SuccessRate: row.SuccessRate,
				P50Ms:       row.P50Ms,
				P95Ms:       row.P95Ms,
				AvgTTFTMs:   row.AvgTTFTMs,
				TokensIn:    row.TokensIn,
				TokensOut:   row.TokensOut,
				LastError:   row.LastError,
				LastAt:      row.LastAt,
			})
		}
	} else if s.requests != nil {
		stats = s.requests.modelStats()
	}
	if stats == nil {
		stats = []modelStat{}
	}
	payload := map[string]any{
		"models":      []modelInfo{},
		"stats":       stats,
		"stats_scope": scope,
		"degraded":    true,
		"error":       "model catalog is not available",
	}
	provider, ok := s.backend.(modelCatalogProvider)
	if !ok {
		return payload
	}
	infos, err := provider.modelCatalog(r.Context())
	if err != nil {
		payload["error"] = "upstream model catalog is temporarily unavailable"
		return payload
	}
	payload["models"] = infos
	payload["degraded"] = false
	payload["error"] = ""
	return payload
}

func parseModelCatalog(raw any) []modelInfo {
	models := sliceAny(raw)
	out := make([]modelInfo, 0, len(models))
	for _, item := range models {
		model := mapAny(item)
		if model == nil {
			continue
		}
		slug := stringValue(model["slug"])
		if slug == "" {
			continue
		}
		info := modelInfo{
			Slug:          slug,
			Title:         stringValue(model["title"]),
			Description:   stringValue(model["description"]),
			MaxTokens:     intValue(model["max_tokens"]),
			ReasoningType: stringValue(model["reasoning_type"]),
			WorkMode:      strings.HasSuffix(slug, "-wm") || boolValue(model["is_work_mode_model"]),
			APIVisible:    boolValue(model["supported_in_api"]) && stringValue(model["visibility"]) == "list",
		}
		for _, effort := range sliceAny(model["thinking_efforts"]) {
			if label := stringValue(mapAny(effort)["full_label"]); label != "" {
				info.ThinkingEfforts = append(info.ThinkingEfforts, label)
			} else if name := stringValue(mapAny(effort)["thinking_effort"]); name != "" {
				info.ThinkingEfforts = append(info.ThinkingEfforts, name)
			}
		}
		for _, tool := range sliceAny(model["enabled_tools"]) {
			if name := stringValue(tool); name != "" {
				info.Tools = append(info.Tools, name)
			}
		}
		out = append(out, info)
	}
	return out
}

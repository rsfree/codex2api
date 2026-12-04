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

// modelInfo 是给面板用的模型画像：能力来自上游 /models 的元数据，
// 不做本地臆测。上游字段缺失就留空，前端显示「—」而不是编一个值。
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
}

const modelCatalogTTL = 60 * time.Second

// modelCatalogProvider 是可选的诊断能力。只有真实后端实现它，
// 测试桩不必为面板功能补方法，接口保持最小。
type modelCatalogProvider interface {
	modelCatalog(ctx context.Context) ([]modelInfo, error)
}

// modelCatalog 拉取上游模型清单并缓存。取不到时返回错误，由调用方
// 决定是降级展示还是提示，不在这一层编造数据。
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
			return &backendError{resp.StatusCode, "Upstream model catalog is unavailable."}
		}
		var doc map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
			return err
		}
		infos = parseModelCatalog(doc["models"])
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

// adminModels 把「模型能力」（上游元数据）与「实测表现」（请求日志样本）
// 合成一份给面板的数据。上游拿不到时降级返回统计数据并标记 degraded，
// 不假装能力矩阵存在。
func (s *server) adminModels(r *http.Request) map[string]any {
	stats := []modelStat{}
	if s.requests != nil {
		stats = s.requests.modelStats()
		if stats == nil {
			stats = []modelStat{}
		}
	}
	payload := map[string]any{
		"models":   []modelInfo{},
		"stats":    stats,
		"degraded": true,
		"error":    "model catalog is not available",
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
	sort.Slice(infos, func(i, j int) bool {
		if infos[i].APIVisible != infos[j].APIVisible {
			return infos[i].APIVisible
		}
		return infos[i].Slug < infos[j].Slug
	})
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

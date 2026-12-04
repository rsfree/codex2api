package app

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ---------- 事件环形缓冲 ----------

const defaultEventLogSize = 500

// poolEvent 是管理面可见的状态变更记录。它刻意不含 token、email、完整
// account_id：事件流会被面板展示，任何凭据片段都不能进入这条通道。
type poolEvent struct {
	At        int64  `json:"at"`
	Kind      string `json:"kind"`
	AccountID string `json:"account_id,omitempty"`
	Detail    string `json:"detail,omitempty"`
}

type eventLog struct {
	mu     sync.Mutex
	size   int
	next   int
	filled bool
	items  []poolEvent
}

func newEventLog(size int) *eventLog {
	if size <= 0 {
		size = defaultEventLogSize
	}
	return &eventLog{size: size, items: make([]poolEvent, size)}
}

func (l *eventLog) add(event poolEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.next >= l.size {
		l.next = 0
		l.filled = true
	}
	l.items[l.next] = event
	l.next++
}

// recent 返回最新在前的 limit 条记录。
func (l *eventLog) recent(limit int) []poolEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	if limit <= 0 || limit > l.size {
		limit = l.size
	}
	count := l.next
	if l.filled {
		count = l.size
	}
	if limit > count {
		limit = count
	}
	result := make([]poolEvent, 0, limit)
	for i := 1; i <= limit; i++ {
		index := l.next - i
		if index < 0 {
			index += l.size
		}
		result = append(result, l.items[index])
	}
	return result
}

func (p *accountPool) logEvent(kind, accountID, detail string) {
	if p.events == nil {
		return
	}
	p.events.add(poolEvent{At: p.now().Unix(), Kind: kind, AccountID: accountID, Detail: redactSensitive(detail)})
}

// ---------- 后台任务：配额刷新、探活、用量落盘 ----------

// setBackend 注入探活所需的端点信息。抽成独立方法是为了让测试可以指向
// httptest 服务，而不必构造完整的 config。
func (p *accountPool) setBackend(modelsURL, userAgent string) {
	p.mu.Lock()
	p.modelsURL = strings.TrimRight(modelsURL, "/")
	p.userAgent = userAgent
	p.mu.Unlock()
}

// startBackground 启动三个独立频率的守护任务：
//   - 配额刷新：quota_interval，仅对启用且非认证死亡的号
//   - 探活：probe_interval，仅对 unknown 与冷却到期的号
//   - 落盘：30s，合并配额快照与用量计数
//
// 三者刻意不合并：配额与探活的频率差一个数量级，合并会让配额刷新
// 被迫跟探活同频，放大上游调用量。
func (p *accountPool) startBackground() {
	go p.backgroundLoop()
}

func (p *accountPool) stopBackground() {
	p.stopOnce.Do(func() { close(p.stop) })
}

func (p *accountPool) backgroundLoop() {
	quotaInterval := p.cfg.QuotaInterval
	if quotaInterval <= 0 {
		quotaInterval = 2 * time.Minute
	}
	probeInterval := p.cfg.ProbeInterval
	if probeInterval <= 0 {
		probeInterval = 5 * time.Minute
	}
	quotaTick := time.NewTicker(quotaInterval)
	defer quotaTick.Stop()
	probeTick := time.NewTicker(probeInterval)
	defer probeTick.Stop()
	flushTick := time.NewTicker(30 * time.Second)
	defer flushTick.Stop()

	for {
		select {
		case <-p.stop:
			p.persistAccounts()
			p.persistUsage()
			return
		case <-quotaTick.C:
			if p.cfg.QuotaEnabled {
				p.refreshQuotasSweep(false)
			}
		case <-probeTick.C:
			if p.cfg.ProbeEnabled {
				p.probeDueAccounts()
			}
		case <-flushTick.C:
			p.persistAccounts()
			p.persistUsage()
		}
	}
}

// refreshQuotasSweep 串行刷新全部可用号，并发上限 2。
// force=false 时依赖 refreshQuota 内部的时间节流，避免与事件驱动刷新重复。
func (p *accountPool) refreshQuotasSweep(force bool) {
	p.mu.RLock()
	accounts := append([]*account(nil), p.accounts...)
	p.mu.RUnlock()
	sem := make(chan struct{}, 2)
	var wg sync.WaitGroup
	for _, acc := range accounts {
		p.mu.RLock()
		skip := !acc.Enabled || acc.health == healthAuthDead
		p.mu.RUnlock()
		if skip {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(acc *account) {
			defer wg.Done()
			defer func() { <-sem }()
			p.refreshQuota(acc, force)
		}(acc)
	}
	wg.Wait()
}

// probeDueAccounts 只探活「未知」与「冷却到期」的号。健康号由真实请求
// 被动驱动即可，主动探活只会增加噪音与上游负载。
func (p *accountPool) probeDueAccounts() {
	now := p.now()
	p.mu.RLock()
	var due []*account
	for _, acc := range p.accounts {
		if !acc.Enabled || acc.health == healthAuthDead {
			continue
		}
		switch acc.health {
		case healthUnknown:
			due = append(due, acc)
		case healthCooling, healthQuotaExhausted:
			if !now.Before(acc.openUntil) {
				due = append(due, acc)
			}
		}
	}
	p.mu.RUnlock()
	for _, acc := range due {
		p.probe(acc)
	}
}

// ---------- 探活 ----------

// probe 用 GET /models 验证凭据与连通性。绝不使用 /responses：
// 那会真实消耗订阅额度，池子越大越致命。
func (p *accountPool) probe(acc *account) error {
	p.mu.RLock()
	modelsURL := p.modelsURL
	userAgent := p.userAgent
	p.mu.RUnlock()
	if modelsURL == "" {
		return errors.New("probe endpoint is not configured")
	}
	endpoint := modelsURL + "/models?client_version=" + url.QueryEscape("1.0.0")
	status, err := p.probeOnce(endpoint, userAgent, acc)
	if status == http.StatusUnauthorized {
		if refreshErr := p.refreshAccountToken(acc); refreshErr != nil {
			p.markAuthDead(acc, "probe_unauthorized")
			return refreshErr
		}
		status, err = p.probeOnce(endpoint, userAgent, acc)
		if status == http.StatusUnauthorized {
			p.markAuthDead(acc, "probe_unauthorized")
			return errors.New("probe unauthorized after token refresh")
		}
	}
	if err != nil {
		p.reportProbeFailure(acc, "probe_transport_error")
		return err
	}
	if status/100 != 2 {
		p.reportProbeFailure(acc, "probe_http_"+strconv.Itoa(status))
		return errors.New("probe returned HTTP " + strconv.Itoa(status))
	}
	p.reportProbeSuccess(acc)
	return nil
}

func (p *accountPool) probeOnce(endpoint, userAgent string, acc *account) (int, error) {
	p.mu.RLock()
	cred := credentials{AccessToken: acc.AccessToken, AccountID: acc.AccountID}
	p.mu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+cred.AccessToken)
	if cred.AccountID != "" {
		req.Header.Set("ChatGPT-Account-ID", cred.AccountID)
	}
	req.Header.Set("originator", "openai-api-server-via-codex")
	req.Header.Set("User-Agent", userAgent)
	resp, err := p.probeClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return resp.StatusCode, nil
}

// reportProbeSuccess 不会把 quota_exhausted 直接改回 healthy：
// 凭据有效 ≠ 额度可用，必须等 RecoverAt 判定。
func (p *accountPool) reportProbeSuccess(acc *account) {
	p.mu.Lock()
	defer p.mu.Unlock()
	acc.probing = false
	if acc.health == healthQuotaExhausted {
		return
	}
	acc.failures = 0
	acc.backoff = 0
	acc.lastErrorCode = ""
	acc.health = healthHealthy
}

func (p *accountPool) reportProbeFailure(acc *account, code string) {
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	acc.probing = false
	acc.failures++
	acc.lastErrorCode = code
	acc.lastErrorAt = now
	if acc.health == healthHalfOpen || acc.failures >= p.cfg.FailureThreshold {
		acc.health = healthCooling
		acc.backoff = p.nextBackoff(acc.failures)
		acc.openUntil = now.Add(acc.backoff)
		p.logEvent("probe_failed", acc.ID, "code="+code+" delay="+acc.backoff.String())
		log.Printf("pool.account.state id=%s state=cooling code=%s delay=%s", acc.ID, code, acc.backoff)
	}
}

// ---------- 管理操作 ----------

func (p *accountPool) updateAccount(id string, enabled *bool, label *string) error {
	p.mu.Lock()
	acc := p.index[id]
	if acc == nil {
		p.mu.Unlock()
		return errAccountNotFound
	}
	if enabled != nil {
		acc.Enabled = *enabled
		// 重新启用等于人工介入，清掉历史失败计数，让它重新参与调度。
		if *enabled && acc.health == healthAuthDead {
			acc.health = healthUnknown
			acc.failures = 0
			acc.backoff = 0
			acc.openUntil = time.Time{}
		}
	}
	if label != nil {
		acc.Label = strings.TrimSpace(*label)
	}
	acc.UpdatedAt = p.now().Unix()
	p.mu.Unlock()

	p.persistAccounts()
	p.logEvent("account_update", id, "enabled="+boolText(acc.Enabled))
	return nil
}

func (p *accountPool) deleteAccount(id string) error {
	p.mu.Lock()
	acc := p.index[id]
	if acc == nil {
		p.mu.Unlock()
		return errAccountNotFound
	}
	delete(p.index, id)
	for i, candidate := range p.accounts {
		if candidate == acc {
			p.accounts = append(p.accounts[:i], p.accounts[i+1:]...)
			break
		}
	}
	// 指向该号的粘性绑定必须一并清除，否则会留下指向已删除账号的悬空引用。
	for key, binding := range p.sticky {
		if binding.accountID == id {
			delete(p.sticky, key)
		}
	}
	p.mu.Unlock()

	p.pruneOrphanUsage()
	p.persistAccounts()
	p.persistUsage()
	p.logEvent("account_delete", id, "")
	return nil
}

func (p *accountPool) accountByID(id string) *account {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.index[id]
}

func (p *accountPool) allAccounts() []*account {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]*account(nil), p.accounts...)
}

func (p *accountPool) probeByID(id string) error {
	acc := p.accountByID(id)
	if acc == nil {
		return errAccountNotFound
	}
	return p.probe(acc)
}

func (p *accountPool) refreshQuotaByID(id string) error {
	acc := p.accountByID(id)
	if acc == nil {
		return errAccountNotFound
	}
	if !p.cfg.QuotaEnabled {
		return errors.New("quota tracking is disabled")
	}
	p.refreshQuota(acc, true)
	return nil
}

// probeAll 是面板的手动全量探活入口，并发受限以免一次点出几十个请求。
func (p *accountPool) probeAll() int {
	accounts := p.allAccounts()
	sem := make(chan struct{}, 2)
	var wg sync.WaitGroup
	for _, acc := range accounts {
		if !acc.Enabled {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(acc *account) {
			defer wg.Done()
			defer func() { <-sem }()
			_ = p.probe(acc)
		}(acc)
	}
	wg.Wait()
	return len(accounts)
}

var errAccountNotFound = errors.New("account not found")

func boolText(value bool) string {
	if value {
		return "true"
	}
	return "false"
}

// ---------- 状态汇总 ----------

// effectiveState 把运行时字段折叠成面板上的一个状态词。
// 配额耗尽优先于冷却：它是更硬的约束，且带有精确的恢复时间。
func (p *accountPool) effectiveState(acc *account, now time.Time) string {
	if !acc.Enabled {
		return "disabled"
	}
	if acc.health == healthAuthDead {
		return "auth_dead"
	}
	if p.cfg.QuotaEnabled && p.quotaBlocksLocked(acc, now) {
		return "quota_exhausted"
	}
	if (acc.health == healthCooling || acc.health == healthQuotaExhausted) && now.Before(acc.openUntil) {
		return "cooling"
	}
	if acc.health == healthHalfOpen {
		return "half_open"
	}
	if acc.health == healthHealthy {
		return "healthy"
	}
	return "unknown"
}

// accountRecoverAt 返回该号最早可能重新可用的时刻，供面板倒计时。
func (p *accountPool) accountRecoverAt(acc *account, now time.Time) time.Time {
	var earliest time.Time
	if p.cfg.QuotaEnabled && p.quotaBlocksLocked(acc, now) {
		earliest = earlierTime(earliest, acc.quotaRecoverAt(now))
	}
	if acc.health == healthCooling || acc.health == healthQuotaExhausted {
		earliest = earlierTime(earliest, acc.openUntil)
	}
	return earliest
}

type poolOverview struct {
	Total           int            `json:"total"`
	States          map[string]int `json:"states"`
	Enabled         int            `json:"enabled"`
	Requests        int64          `json:"requests"`
	Success         int64          `json:"success"`
	Failed          int64          `json:"failed"`
	SuccessRate     float64        `json:"success_rate"`
	Tokens          usageTokens    `json:"tokens"`
	EarliestRecover int64          `json:"earliest_recover,omitempty"`
	QuotaEnabled    bool           `json:"quota_enabled"`
	ProbeEnabled    bool           `json:"probe_enabled"`
	UptimeSeconds   int64          `json:"uptime_seconds"`
}

func (p *accountPool) overview() poolOverview {
	now := p.now()
	accounts := p.allAccounts()
	view := poolOverview{
		Total:         len(accounts),
		States:        map[string]int{},
		QuotaEnabled:  p.cfg.QuotaEnabled,
		ProbeEnabled:  p.cfg.ProbeEnabled,
		UptimeSeconds: int64(now.Sub(p.startedAt).Seconds()),
	}
	var earliest time.Time
	for _, acc := range accounts {
		state := p.effectiveState(acc, now)
		view.States[state]++
		if acc.Enabled {
			view.Enabled++
		}
		earliest = earlierTime(earliest, p.accountRecoverAt(acc, now))
	}
	requests, success, failed, tokens := p.usage.totals()
	view.Requests, view.Success, view.Failed, view.Tokens = requests, success, failed, tokens
	if requests > 0 {
		view.SuccessRate = float64(success) / float64(requests)
	}
	if !earliest.IsZero() {
		view.EarliestRecover = earliest.Unix()
	}
	return view
}

// sortedAccounts 返回按「启用优先、状态优先、标签」排序的稳定列表，
// 让面板每次刷新不会因为 map 顺序而跳行。
func (p *accountPool) sortedAccounts() []*account {
	accounts := p.allAccounts()
	now := p.now()
	rank := map[string]int{
		"healthy": 0, "half_open": 1, "unknown": 2, "cooling": 3,
		"quota_exhausted": 4, "auth_dead": 5, "disabled": 6,
	}
	sort.SliceStable(accounts, func(i, j int) bool {
		left, right := rank[p.effectiveState(accounts[i], now)], rank[p.effectiveState(accounts[j], now)]
		if left != right {
			return left < right
		}
		if accounts[i].Label != accounts[j].Label {
			return accounts[i].Label < accounts[j].Label
		}
		return accounts[i].ID < accounts[j].ID
	})
	return accounts
}

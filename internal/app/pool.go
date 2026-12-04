package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// healthState 是账号的运行时健康状态。它不落盘：重启后由 Enabled + 首次探活/额度
// 拉取重建，避免把瞬时冷却状态写进持久层。
type healthState int

const (
	healthUnknown healthState = iota
	healthHealthy
	healthCooling
	healthHalfOpen
	healthQuotaExhausted
	healthAuthDead
)

func (h healthState) String() string {
	switch h {
	case healthHealthy:
		return "healthy"
	case healthCooling:
		return "cooling"
	case healthHalfOpen:
		return "half_open"
	case healthQuotaExhausted:
		return "quota_exhausted"
	case healthAuthDead:
		return "auth_dead"
	default:
		return "unknown"
	}
}

type account struct {
	ID           string
	Label        string
	AccountID    string
	Email        string
	PlanType     string
	AccessToken  string
	RefreshToken string
	IDToken      string
	ExpiresAt    int64
	Enabled      bool
	CreatedAt    int64
	UpdatedAt    int64
	Quota        *quotaSnapshot

	refreshMu sync.Mutex
	inFlight  atomic.Int32

	// 以下字段只在 accountPool.mu 持有期间读写。
	health        healthState
	failures      int
	backoff       time.Duration
	openUntil     time.Time
	probing       bool
	lastUsed      time.Time
	lastErrorCode string
	lastErrorAt   time.Time
	quotaFetching bool
	quotaAttempt  time.Time
}

// quotaRecoverAt 返回该号配额的最早可恢复时刻；无快照时返回零值。
func (a *account) quotaRecoverAt(now time.Time) time.Time {
	return a.Quota.RecoverAt(now)
}

type stickyBinding struct {
	accountID string
	expiresAt time.Time
	lastUsed  time.Time
}

type poolConfig struct {
	StickyTTL             time.Duration
	StickyMaxEntries      int
	MaxAttempts           int
	MaxAccountConcurrency int
	FailureThreshold      int
	CooldownBase          time.Duration
	CooldownMax           time.Duration
	QuotaCooldown         time.Duration
	QuotaEnabled          bool
	QuotaTTL              time.Duration
	QuotaStaleTTL         time.Duration
	QuotaInterval         time.Duration
	ProbeEnabled          bool
	ProbeInterval         time.Duration
}

func defaultPoolConfig() poolConfig {
	return poolConfig{
		StickyTTL:             30 * time.Minute,
		StickyMaxEntries:      10000,
		MaxAttempts:           3,
		MaxAccountConcurrency: 4,
		FailureThreshold:      3,
		CooldownBase:          30 * time.Second,
		CooldownMax:           10 * time.Minute,
		QuotaCooldown:         time.Hour,
		QuotaEnabled:          true,
		QuotaTTL:              60 * time.Second,
		QuotaStaleTTL:         10 * time.Minute,
		QuotaInterval:         2 * time.Minute,
		ProbeEnabled:          true,
		ProbeInterval:         5 * time.Minute,
	}
}

// poolEmptyError 说明「为什么没有可用账号」。它不是账号凭证问题，最终由
// server 层翻译成 503 + 标准四键错误，不得泄露任何账号信息。
type poolEmptyError struct {
	Reason    string
	RecoverAt time.Time
}

func (e *poolEmptyError) Error() string {
	if e.RecoverAt.IsZero() {
		return "no account available: " + e.Reason
	}
	return fmt.Sprintf("no account available: %s (earliest recovery %s)", e.Reason, e.RecoverAt.Format(time.RFC3339))
}

var errDuplicateAccount = errors.New("duplicate account")

type accountPool struct {
	mu       sync.RWMutex
	accounts []*account
	index    map[string]*account
	sticky   map[string]*stickyBinding

	cfg           poolConfig
	fetcher       *quotaFetcher
	refreshClient *http.Client
	probeClient   *http.Client
	store         *poolStore
	usage         *usageTracker
	events        *eventLog
	startedAt     time.Time
	modelsURL     string
	userAgent     string
	now           func() time.Time
	rng           *rand.Rand
	rngMu         sync.Mutex

	// stopOnce/stop 控制后台 goroutine 的生命周期。
	stopOnce sync.Once
	stop     chan struct{}
}

func newAccountPool(cfg poolConfig, fetcher *quotaFetcher, refreshClient *http.Client) *accountPool {
	if refreshClient == nil {
		refreshClient = &http.Client{Timeout: authRefreshTimeout}
	}
	return &accountPool{
		index:         map[string]*account{},
		sticky:        map[string]*stickyBinding{},
		cfg:           cfg,
		fetcher:       fetcher,
		refreshClient: refreshClient,
		probeClient:   &http.Client{Timeout: 20 * time.Second},
		usage:         newUsageTracker(),
		events:        newEventLog(defaultEventLogSize),
		startedAt:     time.Now(),
		userAgent:     "openai-api-server-via-codex/dev",
		now:           time.Now,
		rng:           rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0x9e3779b97f4a7c15)),
		stop:          make(chan struct{}),
	}
}

func (p *accountPool) size() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.accounts)
}

func (p *accountPool) add(acc *account) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if acc.ID == "" {
		acc.ID = acc.AccountID
	}
	if acc.ID == "" && acc.Email != "" {
		acc.ID = shortHash(acc.Email)
	}
	if acc.ID == "" && acc.AccessToken != "" {
		acc.ID = shortHash(acc.AccessToken)
	}
	if acc.ID == "" {
		return errors.New("account has no stable identifier")
	}
	if p.index[acc.ID] != nil {
		return errDuplicateAccount
	}
	now := p.now()
	if acc.CreatedAt == 0 {
		acc.CreatedAt = now.Unix()
	}
	acc.UpdatedAt = now.Unix()
	p.accounts = append(p.accounts, acc)
	p.index[acc.ID] = acc
	return nil
}

func shortHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:8])
}

// lease 代表一次「已占用某账号并发位」的借用。Report 必须在 Release 之前调用，
// 这样状态机才能看到本次请求的结果。
type lease struct {
	pool     *accountPool
	account  *account
	reported atomic.Bool
	released atomic.Bool
}

func (l *lease) credentials() credentials {
	return credentials{AccessToken: l.account.AccessToken, AccountID: l.account.AccountID}
}

func (l *lease) Report(err error) {
	if l == nil || l.reported.Swap(true) {
		return
	}
	l.pool.report(l.account, err)
}

func (l *lease) Release() {
	if l == nil || l.released.Swap(true) {
		return
	}
	l.account.inFlight.Add(-1)
	l.pool.clearProbe(l.account)
}

// Acquire 选号。sticky 为空表示走纯负载均衡。
func (p *accountPool) Acquire(ctx context.Context, sticky string) (*lease, error) {
	now := p.now()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sweepStickyLocked(now)

	if sticky != "" {
		if binding, ok := p.sticky[sticky]; ok {
			if acc := p.index[binding.accountID]; acc != nil && p.eligibleLocked(acc, now) {
				binding.expiresAt = now.Add(p.cfg.StickyTTL)
				binding.lastUsed = now
				p.sticky[sticky] = binding
				return p.leaseLocked(acc, now), nil
			}
			// 绑定的号已不可用：立即解绑，改走负载均衡并重绑。
			delete(p.sticky, sticky)
		}
	}

	candidates := make([]*account, 0, len(p.accounts))
	for _, acc := range p.accounts {
		if p.eligibleLocked(acc, now) {
			candidates = append(candidates, acc)
		}
	}
	if len(candidates) == 0 {
		return nil, p.emptyLocked(now)
	}
	chosen := p.pickLocked(candidates)
	if sticky != "" {
		p.bindStickyLocked(sticky, chosen.ID, now)
	}
	return p.leaseLocked(chosen, now), nil
}

// eligibleLocked 是四级候选过滤：启用 → 凭据存活 → 熔断放行 → 号级并发 → 配额。
func (p *accountPool) eligibleLocked(acc *account, now time.Time) bool {
	if !acc.Enabled {
		return false
	}
	if acc.health == healthAuthDead {
		return false
	}
	if (acc.health == healthCooling || acc.health == healthQuotaExhausted) && now.Before(acc.openUntil) {
		return false
	}
	if acc.health == healthHalfOpen && acc.probing {
		return false
	}
	if p.cfg.MaxAccountConcurrency > 0 && acc.inFlight.Load() >= int32(p.cfg.MaxAccountConcurrency) {
		return false
	}
	if p.cfg.QuotaEnabled && p.quotaBlocksLocked(acc, now) {
		return false
	}
	return true
}

// quotaBlocksLocked 实现快照的三段式门禁：
// 新鲜 → 完全按 Blocked；过期但未超 stale → 只保留最硬的布尔信号；超 stale → 不拦。
// 「未知」绝不等于「耗尽」，否则一次拉取失败就会把好号全部摘除。
func (p *accountPool) quotaBlocksLocked(acc *account, now time.Time) bool {
	snapshot := acc.Quota
	if snapshot == nil {
		return false
	}
	age := now.Sub(snapshot.FetchedAt)
	if age <= p.cfg.QuotaTTL {
		return snapshot.Blocked(now)
	}
	if snapshot.LimitReached || !snapshot.Allowed {
		if at := snapshot.RecoverAt(now); at.IsZero() || now.Before(at) {
			return true
		}
	}
	if age > p.cfg.QuotaStaleTTL {
		return false
	}
	return snapshot.Blocked(now)
}

func (p *accountPool) leaseLocked(acc *account, now time.Time) *lease {
	if acc.health == healthCooling || acc.health == healthQuotaExhausted {
		acc.health = healthHalfOpen
		acc.probing = true
	} else if acc.health == healthHalfOpen {
		acc.probing = true
	}
	acc.inFlight.Add(1)
	acc.lastUsed = now
	return &lease{pool: p, account: acc}
}

func (p *accountPool) clearProbe(acc *account) {
	p.mu.Lock()
	defer p.mu.Unlock()
	acc.probing = false
}

// pickLocked 用 power of two choices：随机抽两个候选取更优者。相比全局排序，
// 它天然避免多个并发请求同时选中同一个最空闲账号。
func (p *accountPool) pickLocked(candidates []*account) *account {
	if len(candidates) == 1 {
		return candidates[0]
	}
	i := p.intN(len(candidates))
	j := p.intN(len(candidates) - 1)
	if j >= i {
		j++
	}
	if betterAccount(candidates[j], candidates[i]) {
		return candidates[j]
	}
	return candidates[i]
}

func betterAccount(left, right *account) bool {
	leftPressure, rightPressure := left.Quota.Pressure(), right.Quota.Pressure()
	if leftPressure != rightPressure {
		return leftPressure < rightPressure
	}
	leftInFlight, rightInFlight := left.inFlight.Load(), right.inFlight.Load()
	if leftInFlight != rightInFlight {
		return leftInFlight < rightInFlight
	}
	if !left.lastUsed.Equal(right.lastUsed) {
		return left.lastUsed.Before(right.lastUsed)
	}
	return left.ID < right.ID
}

func (p *accountPool) intN(n int) int {
	if n <= 1 {
		return 0
	}
	p.rngMu.Lock()
	defer p.rngMu.Unlock()
	return p.rng.IntN(n)
}

func (p *accountPool) bindStickyLocked(key, accountID string, now time.Time) {
	p.sticky[key] = &stickyBinding{accountID: accountID, expiresAt: now.Add(p.cfg.StickyTTL), lastUsed: now}
	if p.cfg.StickyMaxEntries > 0 && len(p.sticky) > p.cfg.StickyMaxEntries {
		p.evictStickyLocked()
	}
}

// evictStickyLocked 按最后使用时间淘汰最旧的 10%，避免每请求全表排序。
func (p *accountPool) evictStickyLocked() {
	if len(p.sticky) <= p.cfg.StickyMaxEntries {
		return
	}
	type entry struct {
		key  string
		used time.Time
	}
	entries := make([]entry, 0, len(p.sticky))
	for key, binding := range p.sticky {
		entries = append(entries, entry{key, binding.lastUsed})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].used.Before(entries[j].used) })
	target := p.cfg.StickyMaxEntries - p.cfg.StickyMaxEntries/10
	for i := 0; i < len(entries) && len(p.sticky) > target; i++ {
		delete(p.sticky, entries[i].key)
	}
}

// sweepStickyLocked 清理过期绑定。全表扫描只在确有需要时发生，且表有容量上限。
func (p *accountPool) sweepStickyLocked(now time.Time) {
	if len(p.sticky) == 0 {
		return
	}
	for key, binding := range p.sticky {
		if now.After(binding.expiresAt) {
			delete(p.sticky, key)
		}
	}
}

func (p *accountPool) emptyLocked(now time.Time) error {
	failure := &poolEmptyError{Reason: "all_unavailable"}
	if len(p.accounts) == 0 {
		failure.Reason = "no_accounts"
		return failure
	}
	var disabled, dead, quota, cooling, busy int
	var earliest time.Time
	for _, acc := range p.accounts {
		switch {
		case !acc.Enabled:
			disabled++
		case acc.health == healthAuthDead:
			dead++
		case p.cfg.QuotaEnabled && p.quotaBlocksLocked(acc, now):
			quota++
			earliest = earlierTime(earliest, acc.quotaRecoverAt(now))
		case acc.health == healthCooling || acc.health == healthQuotaExhausted:
			cooling++
			earliest = earlierTime(earliest, acc.openUntil)
		default:
			busy++
		}
	}
	total := len(p.accounts)
	switch {
	case disabled == total:
		failure.Reason = "all_disabled"
	case quota+disabled+dead == total:
		failure.Reason = "all_quota_exhausted"
	case cooling+disabled+dead == total:
		failure.Reason = "all_circuit_open"
	case busy+disabled+dead == total:
		failure.Reason = "all_busy"
	}
	if !earliest.IsZero() {
		failure.RecoverAt = earliest
	}
	return failure
}

func earlierTime(current, candidate time.Time) time.Time {
	switch {
	case candidate.IsZero():
		return current
	case current.IsZero():
		return candidate
	case candidate.Before(current):
		return candidate
	default:
		return current
	}
}

// ---------- 结果回报与状态机 ----------

type failureAction int

const (
	actionNone failureAction = iota
	actionAuthDead
	actionQuotaExhausted
	actionRateLimit
	actionTransient
)

type failureClass struct {
	status        int
	code          string
	action        failureAction
	switchAccount bool
	retryAfter    time.Duration
}

// 额度类错误码：与限流区分，它们意味着「等到 reset_at 之前都不会恢复」。
var quotaExhaustedCodes = map[string]bool{
	"usage_limit_reached":               true,
	"usage_not_included":                true,
	"insufficient_quota":                true,
	"credit_balance_exhausted":          true,
	"organization_spend_limit_exceeded": true,
	"project_spend_limit_exceeded":      true,
	"organization_usage_limit_exceeded": true,
}

// classifyUpstreamFailure 把一次失败映射成「是否换号 + 对账号做什么」。
// 换号白名单是封闭集合：只有 401、429/402、传输层失败可以换号；
// 4xx 客户端错误与 5xx 上游整体故障都不换号、不改账号状态。
func classifyUpstreamFailure(err error) failureClass {
	if err == nil {
		return failureClass{action: actionNone}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return failureClass{action: actionNone}
	}
	var failure *responseFailureError
	if errors.As(err, &failure) {
		code := strings.TrimSpace(failure.Code)
		switch {
		case failure.Status == http.StatusUnauthorized:
			return failureClass{status: failure.Status, code: firstNonEmpty(code, "upstream_unauthorized"), action: actionAuthDead, switchAccount: true}
		case failure.Status == http.StatusTooManyRequests || failure.Status == http.StatusPaymentRequired:
			if quotaExhaustedCodes[code] {
				return failureClass{status: failure.Status, code: code, action: actionQuotaExhausted, switchAccount: true}
			}
			advice, _ := parseRetryAfter(failure.RetryAfter)
			return failureClass{status: failure.Status, code: code, action: actionRateLimit, switchAccount: true, retryAfter: advice}
		case failure.Status >= 500:
			// 上游整体故障，换号无收益且会放大故障面。
			return failureClass{status: failure.Status, code: code, action: actionNone}
		default:
			// 400/404/422 等：请求本身的问题，绝不换号也绝不动账号状态。
			return failureClass{status: failure.Status, code: code, action: actionNone}
		}
	}
	var backendErr *backendError
	if errors.As(err, &backendErr) {
		if backendErr.Status == http.StatusUnauthorized {
			// 本地凭据刷新失败也会以 401 返回，必须当作认证死亡而不是网络抖动，
			// 否则这个号会被反复选中、反复 401。
			return failureClass{status: http.StatusUnauthorized, code: "auth_failed", action: actionAuthDead, switchAccount: true}
		}
		return failureClass{status: backendErr.Status, code: "transport_error", action: actionTransient, switchAccount: true}
	}
	return failureClass{action: actionNone}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (p *accountPool) report(acc *account, err error) {
	now := p.now()
	class := classifyUpstreamFailure(err)

	p.mu.Lock()
	defer p.mu.Unlock()
	acc.probing = false

	if err == nil {
		acc.failures = 0
		acc.backoff = 0
		acc.health = healthHealthy
		acc.lastErrorCode = ""
		return
	}
	if class.status != 0 {
		acc.lastErrorCode = class.code
		acc.lastErrorAt = now
	}

	switch class.action {
	case actionNone:
		return
	case actionAuthDead:
		acc.health = healthAuthDead
		acc.failures++
		acc.lastErrorCode = firstNonEmpty(class.code, "upstream_unauthorized")
		p.logEvent("auth_dead", acc.ID, "code="+acc.lastErrorCode)
		log.Printf("pool.account.state id=%s state=auth_dead code=%s", acc.ID, acc.lastErrorCode)
	case actionQuotaExhausted:
		acc.health = healthQuotaExhausted
		acc.failures++
		until := now.Add(p.cfg.QuotaCooldown)
		if snapshot := acc.Quota; snapshot != nil {
			if at := snapshot.RecoverAt(now); !at.IsZero() {
				until = at
			}
		}
		if !until.After(now) {
			until = now.Add(time.Second)
		}
		acc.openUntil = until
		acc.backoff = 0
		p.logEvent("quota_exhausted", acc.ID, "code="+class.code+" recover_at="+until.Format(time.RFC3339))
		log.Printf("pool.account.state id=%s state=quota_exhausted code=%s recover_at=%s", acc.ID, class.code, until.Format(time.RFC3339))
		go p.refreshQuota(acc, true)
	case actionRateLimit:
		acc.health = healthCooling
		acc.failures++
		acc.backoff = p.nextBackoff(acc.failures)
		delay := class.retryAfter
		if delay <= 0 {
			delay = acc.backoff
		}
		if delay > maxRetryAdvice {
			delay = maxRetryAdvice
		}
		if delay < p.cfg.CooldownBase {
			delay = p.cfg.CooldownBase
		}
		acc.openUntil = now.Add(delay)
		p.logEvent("cooling", acc.ID, "code="+class.code+" delay="+delay.String())
		log.Printf("pool.account.state id=%s state=cooling code=%s delay=%s", acc.ID, class.code, delay)
	case actionTransient:
		acc.failures++
		if acc.health == healthHalfOpen || acc.failures >= p.cfg.FailureThreshold {
			acc.health = healthCooling
			acc.backoff = p.nextBackoff(acc.failures)
			acc.openUntil = now.Add(acc.backoff)
			p.logEvent("cooling", acc.ID, "code="+class.code+" failures="+strconv.Itoa(acc.failures))
			log.Printf("pool.account.state id=%s state=cooling code=%s failures=%d delay=%s", acc.ID, class.code, acc.failures, acc.backoff)
		}
	}
}

func (p *accountPool) nextBackoff(failures int) time.Duration {
	exponent := failures - p.cfg.FailureThreshold
	if exponent < 0 {
		exponent = 0
	}
	if exponent > 20 {
		exponent = 20
	}
	delay := p.cfg.CooldownBase * time.Duration(1<<exponent)
	if delay > p.cfg.CooldownMax {
		delay = p.cfg.CooldownMax
	}
	if delay <= 0 {
		delay = p.cfg.CooldownBase
	}
	return delay
}

// ---------- 凭据与额度刷新 ----------

func (p *accountPool) borrowFor(ctx context.Context) (credentials, error) {
	if l := leaseFromContext(ctx); l != nil {
		return l.credentials(), nil
	}
	return credentials{}, errors.New("account pool: request has no account lease")
}

func (p *accountPool) reloadFor(ctx context.Context) (credentials, error) {
	l := leaseFromContext(ctx)
	if l == nil {
		return credentials{}, errors.New("account pool: request has no account lease")
	}
	if err := p.refreshAccountToken(l.account); err != nil {
		return credentials{}, err
	}
	return l.credentials(), nil
}

// refreshAccountToken 串行化同一账号的刷新，避免并发 401 打出多次 refresh。
func (p *accountPool) refreshAccountToken(acc *account) error {
	acc.refreshMu.Lock()
	defer acc.refreshMu.Unlock()
	if strings.TrimSpace(acc.RefreshToken) == "" {
		return newAuthFailure(authCodeExpiredWithoutRefresh, "access token expired and no refresh token is available; add the account again")
	}
	tokens, err := refreshCodexToken(p.refreshClient, acc.RefreshToken)
	if err != nil {
		return err
	}
	access := stringValue(tokens["access_token"])
	if access == "" {
		return newAuthFailure(authCodeRefreshFailed, "invalid token refresh response: missing access token")
	}
	p.mu.Lock()
	acc.AccessToken = access
	if value := stringValue(tokens["refresh_token"]); value != "" {
		acc.RefreshToken = value
	}
	if value := stringValue(tokens["id_token"]); value != "" {
		acc.IDToken = value
	}
	if exp, ok := jwtNumber(access, "exp"); ok {
		acc.ExpiresAt = int64(exp)
	}
	if id := accountID(map[string]any{"access_token": access, "id_token": acc.IDToken}); id != "" {
		acc.AccountID = id
	}
	acc.UpdatedAt = p.now().Unix()
	p.mu.Unlock()
	return nil
}

// refreshQuota 拉取一次额度快照。force=false 时受 QuotaInterval 节流，
// 用于避免快照持续失败导致的刷新风暴。
func (p *accountPool) refreshQuota(acc *account, force bool) {
	if !p.cfg.QuotaEnabled || p.fetcher == nil {
		return
	}
	now := p.now()
	p.mu.Lock()
	if acc.quotaFetching {
		p.mu.Unlock()
		return
	}
	if !force && !acc.quotaAttempt.IsZero() && now.Sub(acc.quotaAttempt) < p.cfg.QuotaInterval {
		p.mu.Unlock()
		return
	}
	acc.quotaFetching = true
	acc.quotaAttempt = now
	cred := credentials{AccessToken: acc.AccessToken, AccountID: acc.AccountID}
	p.mu.Unlock()

	defer func() {
		p.mu.Lock()
		acc.quotaFetching = false
		p.mu.Unlock()
	}()

	fetchQuota := func(credentials credentials) (*quotaSnapshot, int, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return p.fetcher.fetch(ctx, credentials)
	}
	snapshot, status, err := fetchQuota(cred)
	if status == http.StatusUnauthorized {
		if refreshErr := p.refreshAccountToken(acc); refreshErr != nil {
			p.markAuthDead(acc, "quota_unauthorized")
			return
		}
		p.mu.RLock()
		cred = credentials{AccessToken: acc.AccessToken, AccountID: acc.AccountID}
		p.mu.RUnlock()
		// 刷新 token 与重新拉取额度必须拥有独立超时，不能复用已经
		// 消耗过时间的 30 秒 context。
		snapshot, status, err = fetchQuota(cred)
	}
	if err != nil || snapshot == nil {
		p.recordQuotaError(acc, err)
		return
	}
	p.mu.Lock()
	acc.Quota = snapshot
	if snapshot.PlanType != "" {
		acc.PlanType = snapshot.PlanType
	}
	// 额度端点返回 200 本身证明凭据有效，是「未知 → 健康」的可靠证据。
	// 只对 unknown 生效：冷却与配额耗尽必须各自走 openUntil / RecoverAt。
	if acc.health == healthUnknown {
		acc.health = healthHealthy
		acc.failures = 0
		acc.lastErrorCode = ""
	}
	p.mu.Unlock()
}

func (p *accountPool) markAuthDead(acc *account, code string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	acc.health = healthAuthDead
	acc.probing = false
	acc.lastErrorCode = code
	acc.lastErrorAt = p.now()
	log.Printf("pool.account.state id=%s state=auth_dead code=%s", acc.ID, code)
}

func (p *accountPool) recordQuotaError(acc *account, err error) {
	message := "usage request failed"
	if err != nil {
		message = redactSensitive(err.Error())
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if acc.Quota == nil {
		// 保留 Allowed=true 与零值 FetchedAt：调度把它当作「未知」，不拦截。
		acc.Quota = &quotaSnapshot{Allowed: true}
	}
	acc.Quota.Err = message
	log.Printf("pool.quota.error id=%s message=%q", acc.ID, message)
}

// ---------- 换号重试 ----------

type attemptState struct {
	committed   atomic.Bool
	started     time.Time
	firstOutput atomic.Int64 // unixnano，0 表示尚未向客户端写出任何事件

	usageMu sync.Mutex
	tokens  usageTokens
}

func (s *attemptState) markOutput() {
	if s == nil {
		return
	}
	s.committed.Store(true)
	if s.firstOutput.Load() == 0 {
		s.firstOutput.CompareAndSwap(0, time.Now().UnixNano())
	}
}

// recordTokens 从 response.completed / response.incomplete 事件里取 usage。
// 只在终态事件上累加，避免中间帧重复计数。
func (s *attemptState) recordTokens(event map[string]any) {
	if s == nil {
		return
	}
	response := mapAny(event["response"])
	if response == nil {
		return
	}
	usage := mapAny(response["usage"])
	if usage == nil {
		return
	}
	tokens := usageTokens{
		Input:  int64(intValue(usage["input_tokens"])),
		Output: int64(intValue(usage["output_tokens"])),
		Total:  int64(intValue(usage["total_tokens"])),
	}
	if details := mapAny(usage["input_tokens_details"]); details != nil {
		tokens.Cached = int64(intValue(details["cached_tokens"]))
	}
	if tokens.Total == 0 {
		tokens.Total = tokens.Input + tokens.Output
	}
	s.usageMu.Lock()
	s.tokens.add(tokens)
	s.usageMu.Unlock()
}

func (s *attemptState) snapshotTokens() (usageTokens, time.Duration) {
	if s == nil {
		return usageTokens{}, 0
	}
	s.usageMu.Lock()
	tokens := s.tokens
	s.usageMu.Unlock()
	var ttft time.Duration
	if first := s.firstOutput.Load(); first != 0 && !s.started.IsZero() {
		ttft = time.Unix(0, first).Sub(s.started)
	}
	return tokens, ttft
}

// runWithRetry 是池级换号循环。它只负责「换谁」，是否允许换由 switchable 决定，
// 而 switchable 又受 committed 闸门约束：一旦有事件写给客户端，就绝不换号重放。
func (p *accountPool) runWithRetry(ctx context.Context, fn func(context.Context) error) error {
	sticky := stickyFromContext(ctx)
	attempts := p.cfg.MaxAttempts
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		l, err := p.Acquire(ctx, sticky)
		if err != nil {
			if lastErr != nil {
				return lastErr
			}
			return err
		}
		state := &attemptState{started: time.Now()}
		attemptCtx := withAttemptState(withLease(ctx, l), state)
		runErr := fn(attemptCtx)
		l.Report(runErr)
		l.Release()

		tokens, ttft := state.snapshotTokens()
		p.usage.record(l.account.ID, usageOutcome{
			Success:   runErr == nil,
			ErrorCode: failureCode(runErr),
			Tokens:    tokens,
			Latency:   time.Since(state.started),
			TTFT:      ttft,
		}, time.Now())
		traceFrom(ctx).noteAttempt(accountTag(l.account), tokens, ttft, runErr)

		if runErr == nil {
			return nil
		}
		lastErr = runErr
		if ctx.Err() != nil {
			return runErr
		}
		if state.committed.Load() || !classifyUpstreamFailure(runErr).switchAccount {
			return runErr
		}
		p.usage.markSwitchAway(l.account.ID)
		p.logEvent("switch_account", l.account.ID, "code="+firstNonEmpty(failureCode(runErr), "unknown"))
		select {
		case <-ctx.Done():
			return lastErr
		case <-time.After(switchJitter()):
		}
	}
	return lastErr
}

func switchJitter() time.Duration {
	return 50*time.Millisecond + time.Duration(rand.IntN(150))*time.Millisecond
}

// ---------- context 传递 ----------

type stickyContextKey struct{}
type leaseContextKey struct{}
type attemptStateContextKey struct{}

func withStickyKey(ctx context.Context, key string) context.Context {
	if key == "" {
		return ctx
	}
	return context.WithValue(ctx, stickyContextKey{}, key)
}

func stickyFromContext(ctx context.Context) string {
	value, _ := ctx.Value(stickyContextKey{}).(string)
	return value
}

func withLease(ctx context.Context, l *lease) context.Context {
	return context.WithValue(ctx, leaseContextKey{}, l)
}

func leaseFromContext(ctx context.Context) *lease {
	value, _ := ctx.Value(leaseContextKey{}).(*lease)
	return value
}

func withAttemptState(ctx context.Context, state *attemptState) context.Context {
	return context.WithValue(ctx, attemptStateContextKey{}, state)
}

func attemptStateFrom(ctx context.Context) *attemptState {
	value, _ := ctx.Value(attemptStateContextKey{}).(*attemptState)
	return value
}

// ---------- 从现有 auth.json 导入 ----------

// seedFromAuthFile 把一个现有 auth.json 导入池中，作为老部署的升级路径。
func (p *accountPool) seedFromAuthFile(path string) error {
	data, err := os.ReadFile(expandHome(path))
	if err != nil {
		return err
	}
	acc, err := accountFromAuthJSON(data)
	if err != nil {
		return err
	}
	return p.add(acc)
}

// accountFromAuthJSON 解析 Codex auth.json。与 authProvider 共享同一份校验口径，
// 但不写回文件：池模式下的刷新结果由池自己持有。
func accountFromAuthJSON(data []byte) (*account, error) {
	var doc map[string]any
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, newAuthFailure(authCodeInvalidJSON, "invalid Codex auth JSON; add the account again")
	}
	if stringValue(doc["auth_mode"]) != "chatgpt" {
		return nil, newAuthFailure(authCodeUnsupportedMode, "expected Codex auth_mode 'chatgpt'")
	}
	tokens, ok := doc["tokens"].(map[string]any)
	if !ok {
		return nil, newAuthFailure(authCodeMissingAccessToken, "no ChatGPT tokens found; add the account again")
	}
	access := stringValue(tokens["access_token"])
	if access == "" {
		return nil, newAuthFailure(authCodeMissingAccessToken, "no ChatGPT access token found; add the account again")
	}
	acc := &account{
		AccountID:    accountID(tokens),
		AccessToken:  access,
		RefreshToken: stringValue(tokens["refresh_token"]),
		IDToken:      stringValue(tokens["id_token"]),
		Enabled:      true,
	}
	if exp, ok := jwtNumber(access, "exp"); ok {
		acc.ExpiresAt = int64(exp)
	}
	acc.Email = firstNonEmpty(jwtString(acc.IDToken, "email"), jwtString(access, "email"))
	acc.PlanType = firstNonEmpty(planTypeFromToken(acc.IDToken), planTypeFromToken(access))
	acc.ID = acc.AccountID
	if acc.ID == "" {
		acc.ID = shortHash(firstNonEmpty(acc.Email, access))
	}
	if acc.ExpiresAt != 0 && acc.ExpiresAt < time.Now().Unix() && acc.RefreshToken == "" {
		return nil, newAuthFailure(authCodeExpiredWithoutRefresh, "access token expired and no refresh token is available")
	}
	return acc, nil
}

func jwtString(token, key string) string {
	if payload := jwtPayload(token); payload != nil {
		return stringValue(payload[key])
	}
	return ""
}

func planTypeFromToken(token string) string {
	payload := jwtPayload(token)
	if payload == nil {
		return ""
	}
	if nested, ok := payload["https://api.openai.com/auth"].(map[string]any); ok {
		if value := stringValue(nested["chatgpt_plan_type"]); value != "" {
			return value
		}
	}
	return stringValue(payload["chatgpt_plan_type"])
}

// refreshAllQuotas 在启动后为每个账号拉一次额度快照，避免冷启动时全盲。
// 并发上限 2，避免一口气打出几十个请求。
func (p *accountPool) refreshAllQuotas() {
	p.mu.RLock()
	accounts := append([]*account(nil), p.accounts...)
	p.mu.RUnlock()
	sem := make(chan struct{}, 2)
	var wg sync.WaitGroup
	for _, acc := range accounts {
		wg.Add(1)
		sem <- struct{}{}
		go func(acc *account) {
			defer wg.Done()
			defer func() { <-sem }()
			p.refreshQuota(acc, true)
		}(acc)
	}
	wg.Wait()
}

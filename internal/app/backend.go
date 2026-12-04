package app

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

var defaultModels = []string{"gpt-5.1", "gpt-5.1-codex-max", "gpt-5.1-codex-mini", "gpt-5.2", "gpt-5.2-codex", "gpt-5.3-codex", "gpt-5.3-codex-spark", "gpt-5.4", "gpt-5.4-mini", "gpt-5.5", "gpt-5.6-sol", "gpt-5.6-terra", "gpt-5.6-luna"}

const maxSSEEventBytes = 128 << 20
const replayBodyMemoryLimit = 1 << 20

type backend struct {
	cfg          config
	streamClient *http.Client
	client       *http.Client
	// auth 仅在单账号模式下非空，保留具体类型是为了不破坏既有测试与诊断路径。
	auth       *authProvider
	creds      credentialProvider
	pool       *accountPool
	startupErr error

	// 模型目录缓存：面板要展示能力矩阵，而上游 /models 不宜每次点击都打。
	catalogMu sync.Mutex
	catalogAt time.Time
	catalog   []modelInfo

	// overloadCircuit 用于跨请求抑制持续过载时的重试风暴；单个请求的
	// 退避仍由 retryDelay 决定，这里只控制新请求在上游调用前的准入。
	overloadCircuit overloadCircuit
}
type backendError struct {
	Status  int
	Message string
}

func (e *backendError) Error() string { return e.Message }

const (
	retryBaseDelay = 200 * time.Millisecond
	// A longer server-advised wait is left to the client through Retry-After.
	maxRetryAdvice = 30 * time.Second
	// overload 类失败不采信上游的 retry-after。实测（2026-12-04，plus 号）
	// 上游稳定给 330~360 秒，而同一账号在同一秒内既有 503 又有 200：
	// 这是逐请求的准入拒绝，不是持续封锁，等 6 分钟等于把一次瞬时抖动
	// 放大成硬失败。改用本地短退避，上限只留 5 秒。
	maxOverloadRetryDelay = 5 * time.Second
	// 重试间隔按序号放大（×retryBaseDelay，生产环境即 1.2s 与 3s）。
	// 200ms 级别没有意义：实测过载是持续几十秒到几分钟的「波」，
	// 间隔太短的第二次尝试几乎必然落在同一波里，白白多花 8 秒。
	// 只重试两次是有意的：每次上游尝试要 6~9 秒才下发拒绝，再多就把
	// 最坏耗时推到 40 秒以上，逼近客户端默认超时。
)

// overloadFailure 判断失败是否属于「上游容量准入拒绝」，而不是额度或请求错误。
// 这类失败可以立刻重试：拒绝是逐请求随机的，重试收益远高于等待。
func overloadFailure(code string) bool {
	switch code {
	case "server_is_overloaded", "policy_capacity_unavailable", "slow_down":
		return true
	}
	return false
}

// overloadRetryFactors 是 overload 重试间隔相对 retryBaseDelay 的倍数。
// 长度即最大重试次数；写成变量是为了让测试把它压成零延迟。
var overloadRetryFactors = []int{6, 15}

type overloadCircuit struct {
	mu          sync.Mutex
	consecutive int
	openUntil   time.Time
	probe       bool
}

const (
	overloadCircuitThreshold = 5
	overloadCircuitCooldown  = 5 * time.Second
)

func (c *overloadCircuit) allow(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.openUntil.IsZero() {
		return true
	}
	if now.Before(c.openUntil) || c.probe {
		return false
	}
	c.probe = true
	return true
}

func (c *overloadCircuit) report(code string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if overloadFailure(code) {
		c.consecutive++
		if c.consecutive >= overloadCircuitThreshold {
			c.openUntil = now.Add(overloadCircuitCooldown)
			c.probe = false
		}
		return
	}
	// 任意非 overload 结果都结束当前过载波。尤其是 half-open 探测：
	// 成功或其它明确错误都必须清掉 probe，否则熔断器会永久拒绝后续请求。
	c.consecutive = 0
	c.openUntil = time.Time{}
	c.probe = false
}

var (
	errSSELimit    = errors.New("Codex SSE size limit exceeded")
	errStreamIdle  = errors.New("Codex stream idle timeout")
	errRetryStream = errors.New("retry Codex stream")
)

// responseFailureError is a failure Codex reported through a response status or
// an event in a 2xx stream.
type responseFailureError struct {
	backendError
	Type, Code, RetryAfter string
	Param                  any
}

func (e *responseFailureError) Unwrap() error { return &e.backendError }

// responseFailure builds and logs the client error for a failure detail. The code
// is logged because a stream may have already reported HTTP 200.
func responseFailure(detail map[string]any) error {
	err := newResponseFailure(detail)
	var failure *responseFailureError
	if errors.As(err, &failure) {
		log.Printf("codex.response.failed code=%s status=%d", failure.Code, failure.Status)
	}
	return err
}

// newResponseFailure builds the client error for a failure detail from Codex.
// Text fields are redacted.
func newResponseFailure(detail map[string]any) error {
	code := redactSensitive(stringValue(detail["code"]))
	upstreamType := redactSensitive(stringValue(detail["type"]))
	if code == "" && responseFailureStatus(upstreamType) == http.StatusTooManyRequests {
		// Usage errors name themselves in type rather than code.
		code = upstreamType
	}
	message := failureFallbackMessages[code]
	if message == "" {
		message = "Codex backend response failed."
	}
	if text := strings.TrimSpace(stringValue(detail["message"])); text != "" {
		message = redactSensitive(text)
	}
	status := responseFailureStatus(code)
	if explicit := intValue(detail["status"]); explicit >= 400 && explicit < 600 {
		status = explicit
	}
	errorType := upstreamType
	if errorType == "" {
		switch status {
		case http.StatusBadRequest, http.StatusNotFound:
			errorType = "invalid_request_error"
		case http.StatusUnauthorized:
			errorType = "authentication_error"
		case http.StatusTooManyRequests:
			errorType = "rate_limit_error"
		default:
			errorType = "api_error"
		}
	}
	var param any
	if text := stringValue(detail["param"]); text != "" {
		param = redactSensitive(text)
	}
	return &responseFailureError{backendError{status, message}, errorType, code, retryAfterAdvice(detail), param}
}

var failureFallbackMessages = map[string]string{
	"invalid_prompt":                "Invalid request.",
	"cyber_policy":                  "This request has been flagged for possible cybersecurity risk.",
	"bio_policy":                    "This content was flagged for possible biological risk.",
	"misalignment_policy_violation": "This request was blocked due to a misalignment policy violation.",
}

func responseFailureStatus(code string) int {
	switch code {
	case "invalid_api_key":
		return http.StatusUnauthorized
	case "model_not_found":
		return http.StatusNotFound
	case "rate_limit_exceeded", "insufficient_quota", "usage_limit_reached", "usage_not_included",
		"credit_balance_exhausted", "organization_spend_limit_exceeded", "project_spend_limit_exceeded",
		"organization_usage_limit_exceeded", "flex_unavailable":
		return http.StatusTooManyRequests
	case "server_is_overloaded", "slow_down", "policy_capacity_unavailable":
		return http.StatusServiceUnavailable
	case "context_length_exceeded", "unsupported_parameter", "content_filter",
		"cyber_policy", "bio_policy", "misalignment_policy_violation",
		"audio_too_large", "audio_too_short", "missing_audio_sample_rate":
		return http.StatusBadRequest
	}
	if strings.HasPrefix(code, "invalid_") {
		return http.StatusBadRequest
	}
	return http.StatusBadGateway
}

// retryAfterAdvice returns a valid Retry-After value from a failure's headers.
func retryAfterAdvice(detail map[string]any) string {
	for key, value := range mapAny(detail["headers"]) {
		if strings.EqualFold(key, "retry-after") {
			advice := strings.TrimSpace(stringValue(value))
			if _, ok := parseRetryAfter(advice); ok {
				return advice
			}
		}
	}
	return ""
}

func parseRetryAfter(value string) (time.Duration, bool) {
	if seconds, err := strconv.ParseFloat(value, 64); err == nil {
		return time.Duration(seconds * float64(time.Second)), seconds >= 0 && seconds <= math.MaxInt32
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(time.Until(at), 0), true
	}
	return 0, false
}

// failureDetail reads an upstream error value, which is an object or a message.
func failureDetail(value any) map[string]any {
	if detail := mapAny(value); detail != nil {
		return detail
	}
	if text := stringValue(value); text != "" {
		return map[string]any{"message": text}
	}
	return nil
}

// errorEventDetail reads an error event, which holds its fields either directly
// or under "error", and may give an HTTP status beside them.
func errorEventDetail(event map[string]any) map[string]any {
	detail := cloneMap(failureDetail(event["error"]))
	if detail == nil {
		detail = cloneMap(event)
		delete(detail, "type")
	}
	if detail["status"] == nil {
		detail["status"] = event["status"]
	}
	return detail
}

// failedResponseError returns the client error for a response that failed.
func failedResponseError(response map[string]any) error {
	if stringValue(response["status"]) != "failed" {
		return nil
	}
	return responseFailure(failureDetail(response["error"]))
}

func newBackend(cfg config) *backend {
	client := &http.Client{Timeout: cfg.Timeout}
	b := &backend{
		cfg:    cfg,
		client: client,
		// stream applies cfg.Timeout between events, so a long response can finish.
		streamClient: &http.Client{},
	}
	if cfg.Pool.Enabled {
		p := newAccountPool(poolConfigFrom(cfg.Pool), newQuotaFetcher(cfg), &http.Client{Timeout: authRefreshTimeout})
		p.setBackend(cfg.BackendURL, fmt.Sprintf("openai-api-server-via-codex/%s", cfg.ClientVersion))
		// 持久层的加载错误不在此处直接返回：newBackend 的签名没有 error。
		// 把它挂到 startupErr，由 preflight 统一报告，避免池半加载后继续服务。
		b.startupErr = p.loadFromStore(newPoolStore(cfg.Pool.AccountsFile, cfg.Pool.UsageFile))
		b.pool = p
		b.creds = p
	} else {
		b.auth = &authProvider{
			path:          cfg.AuthJSON,
			refreshClient: &http.Client{Timeout: authRefreshTimeout},
		}
		b.creds = b.auth
	}
	return b
}

func (b *backend) borrowCredentials(ctx context.Context) (credentials, error) {
	return b.creds.borrowFor(ctx)
}

func (b *backend) reloadCredentials(ctx context.Context) (credentials, error) {
	return b.creds.reloadFor(ctx)
}

// runWithAccount 是池模式的唯一入口：池关闭时直通，但不跳过统计。
func (b *backend) runWithAccount(ctx context.Context, fn func(context.Context) error) error {
	if b.pool != nil {
		return b.pool.runWithRetry(ctx, fn)
	}
	// 单账号模式同样需要 attemptState：token 用量与 TTFT 都挂在它上面，
	// 缺了它统计恒为 0。同时补一次尝试记录，否则请求日志只有状态码、
	// 没有错误码，排障只能去翻会被轮转掉的容器日志。
	state := &attemptState{started: time.Now()}
	err := fn(withAttemptState(ctx, state))
	tokens, ttft := state.snapshotTokens()
	traceFrom(ctx).noteAttempt("", tokens, ttft, err)
	return err
}

// preflight 在开始监听前验证凭据可用性。池模式下不再要求有一个预先存在的
// auth.json，但如果池为空则尝试把现有 auth.json 导入为第一个账号，
// 保证老部署升级后仍能直接用。
func (b *backend) preflight() error {
	if b.pool != nil {
		if b.startupErr != nil {
			return fmt.Errorf("load account pool state: %w", b.startupErr)
		}
		if b.pool.size() == 0 {
			if err := b.pool.seedFromAuthFile(b.cfg.AuthJSON); err != nil {
				return fmt.Errorf(
					"account pool is empty and %s could not be imported (%v); add an account through the admin API or set pool.enabled=false",
					b.cfg.AuthJSON, err,
				)
			}
			// 导入后立即落盘，升级路径下一次启动就不再依赖 auth.json 是否存在。
			b.pool.persistAccounts()
		}
		b.pool.startBackground()
		go b.pool.refreshAllQuotas()
		return nil
	}
	if _, err := b.borrowCredentials(context.Background()); err != nil {
		return preflightAuthError(err)
	}
	return nil
}

func (b *backend) headers(cred credentials, stream bool, requestID string) http.Header {
	h := make(http.Header)
	h.Set("Authorization", "Bearer "+cred.AccessToken)
	h.Set("originator", "openai-api-server-via-codex")
	h.Set("User-Agent", fmt.Sprintf("openai-api-server-via-codex/%s (%s; %s)", b.cfg.ClientVersion, runtime.GOOS, runtime.GOARCH))
	if cred.AccountID != "" {
		h.Set("ChatGPT-Account-ID", cred.AccountID)
	}
	if stream {
		h.Set("Accept", "text/event-stream")
		h.Set("Content-Type", "application/json")
		h.Set("OpenAI-Beta", "responses=experimental")
	}
	if requestID != "" {
		h.Set("session_id", requestID)
		h.Set("x-client-request-id", requestID)
	}
	return h
}

func (b *backend) doAuthenticatedWith(ctx context.Context, client *http.Client, makeRequest func(credentials) (*http.Request, error)) (*http.Response, error) {
	cred, err := b.borrowCredentials(ctx)
	if err != nil {
		logAuthFailure("request", err)
		return nil, &backendError{401, err.Error()}
	}
	for attempt := 0; attempt < 2; attempt++ {
		req, err := makeRequest(cred)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusUnauthorized {
			return resp, nil
		}
		if attempt == 1 {
			log.Printf("codex.auth.unauthorized code=upstream_unauthorized stage=upstream attempt=2 action=return_401")
			return resp, nil
		}
		log.Printf("codex.auth.unauthorized code=upstream_unauthorized stage=upstream attempt=1 action=reload_and_retry")
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		previousAccessToken := cred.AccessToken
		cred, err = b.reloadCredentials(ctx)
		if err != nil {
			logAuthFailure("reload_after_401", err)
			return nil, &backendError{401, err.Error()}
		}
		b.debugf("codex.auth.reloaded_after_unauthorized credentials_changed=%t", previousAccessToken != cred.AccessToken)
	}
	panic("unreachable")
}

func logAuthFailure(stage string, err error) {
	log.Printf(
		"codex.auth.error stage=%s code=%s message=%q",
		stage,
		authFailureCode(err),
		redactSensitive(err.Error()),
	)
}

func prepareCodexPayload(payload map[string]any, dropParams []string) map[string]any {
	return normalizeCodexPayload(cloneMap(payload), dropParams)
}

func normalizeCodexPayload(prepared map[string]any, dropParams []string) map[string]any {
	for _, name := range dropParams {
		delete(prepared, name)
	}
	delete(prepared, "max_output_tokens")
	for _, item := range sliceAny(prepared["input"]) {
		for _, part := range sliceAny(mapAny(item)["content"]) {
			delete(mapAny(part), "prompt_cache_breakpoint")
		}
	}
	prepared["stream"], prepared["store"] = true, false
	setDefault(prepared, "tool_choice", "auto")
	setDefault(prepared, "parallel_tool_calls", true)
	text, _ := prepared["text"].(map[string]any)
	if text == nil {
		text = map[string]any{}
	}
	setDefault(text, "verbosity", "low")
	prepared["text"] = text
	include := sliceAny(prepared["include"])
	found := false
	for _, v := range include {
		if v == "reasoning.encrypted_content" {
			found = true
		}
	}
	if !found {
		include = append(include, "reasoning.encrypted_content")
	}
	prepared["include"] = include
	return prepared
}

// stream delivers Codex events to fn, retrying transient failures while no output
// has reached fn. Lifecycle events wait until the attempt produces output, so a
// client never sees events from an abandoned attempt.
func (b *backend) stream(ctx context.Context, payload map[string]any, fn func(map[string]any) error) error {
	return b.runWithAccount(ctx, func(ctx context.Context) error {
		return b.streamWithRetries(ctx, payload, false, fn)
	})
}

// streamWithRetries holds every event until the terminal one when holdOutput is
// set, for a caller that shows the client nothing until the response is complete.
func (b *backend) streamWithRetries(ctx context.Context, payload map[string]any, holdOutput bool, fn func(map[string]any) error) error {
	state := attemptStateFrom(ctx)
	if !b.overloadCircuit.allow(time.Now()) {
		return &responseFailureError{
			backendError: backendError{Status: http.StatusServiceUnavailable, Message: "The upstream service is temporarily overloaded."},
			Type:         "service_unavailable_error", Code: "server_is_overloaded",
		}
	}
	for attempt := 0; ; attempt++ {
		var held []map[string]any
		var retryable, pending error
		// The final attempt has nothing to hide, so it streams without delay.
		committed := attempt >= b.cfg.MaxRetries
		commit := func() error {
			committed = true
			for _, event := range held {
				state.markOutput()
				if err := fn(event); err != nil {
					return err
				}
			}
			return nil
		}
		err := b.streamOnce(ctx, payload, func(event map[string]any) error {
			typ := stringValue(event["type"])
			// usage 必须在这里采集，不能只放在未提交分支：流式响应一旦吐出
			// 第一个内容事件就会 commit，之后的所有事件都走 committed 直通
			// 路径。此前终态事件的 usage 只在未提交时采集，于是所有流式请求
			// 的 token 统计恒为 0（非流式因全程 held 才幸免）。
			if typ == "response.completed" || typ == "response.incomplete" {
				state.recordTokens(event)
			}
			if committed {
				state.markOutput()
				return fn(event)
			}
			switch {
			case typ == "error":
				// A response.failed that follows has the authoritative code.
				pending = eventFailure(event)
				held = append(held, event)
				return nil
			case typ == "response.failed":
				failure := eventFailure(event)
				if _, ok := b.retryDelay(failure, attempt); ok {
					retryable = failure
					return errRetryStream
				}
			case typ == "response.completed" || typ == "response.incomplete":
				// usage 已在入口采集，这里只需继续走提交流程。
			case holdOutput || isLifecycleEvent(typ):
				held = append(held, event)
				return nil
			}
			if err := commit(); err != nil {
				return err
			}
			state.markOutput()
			return fn(event)
		})
		if committed {
			b.overloadCircuit.report(failureCode(err), time.Now())
			return err
		}
		failure := err
		switch {
		case errors.Is(err, errRetryStream):
			failure = retryable
		case err == nil:
			failure = pending
		}
		code := failureCode(failure)
		b.overloadCircuit.report(code, time.Now())
		delay, ok := b.retryDelay(failure, attempt)
		if !ok || ctx.Err() != nil {
			if commitErr := commit(); commitErr != nil {
				return commitErr
			}
			return failure
		}
		log.Printf("codex.stream.retry attempt=%d max_retries=%d delay_ms=%d code=%s", attempt+1, b.cfg.MaxRetries, delay.Milliseconds(), failureCode(failure))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func isLifecycleEvent(eventType string) bool {
	switch eventType {
	case "response.created", "response.queued", "response.in_progress", "response.metadata", "codex.response.metadata":
		return true
	}
	return false
}

func failureCode(err error) string {
	var failure *responseFailureError
	if errors.As(err, &failure) {
		return failure.Code
	}
	return ""
}

func eventFailure(event map[string]any) error {
	if stringValue(event["type"]) == "error" {
		return newResponseFailure(errorEventDetail(event))
	}
	return newResponseFailure(failureDetail(mapAny(event["response"])["error"]))
}

// retryDelay returns the wait before retrying after err, if err is transient and
// retries remain. Only a backend-reported failure can be transient. A stalled
// backend is not retried, because each attempt would wait out the whole timeout.
func (b *backend) retryDelay(err error, attempt int) (time.Duration, bool) {
	if b.pool != nil && classifyUpstreamFailure(err).switchAccount {
		// 池模式下，可换号的错误交给外层换号循环处理；原地重试同一个账号
		// 只会浪费一次额度，且掩盖了该号已不可用的事实。
		return 0, false
	}
	var failure *backendError
	if attempt >= b.cfg.MaxRetries || !errors.As(err, &failure) {
		return 0, false
	}
	var code, advice string
	var reported *responseFailureError
	if errors.As(err, &reported) {
		code, advice = reported.Code, reported.RetryAfter
	}
	var retry bool
	switch {
	case overloadFailure(code):
		// 容量准入拒绝：无论上游给不给 retry-after 都重试。
		retry = true
	case failure.Status == http.StatusTooManyRequests:
		retry = code == "rate_limit_exceeded" || (code == "" && advice != "")
	default:
		retry = failure.Status >= 500 && failure.Status != http.StatusGatewayTimeout
	}
	if !retry {
		return 0, false
	}
	// overload：忽略上游建议，本地短退避。attempt 已经过 MaxRetries 检查，
	// 所以这里不会越过总尝试次数上限。
	if overloadFailure(code) {
		if attempt >= len(overloadRetryFactors) {
			return 0, false
		}
		delay := min(b.cfg.retryBaseDelay*time.Duration(overloadRetryFactors[attempt]), maxOverloadRetryDelay)
		return time.Duration(float64(delay) * (0.9 + rand.Float64()*0.2)), true
	}
	if advice != "" {
		delay, _ := parseRetryAfter(advice)
		return delay, delay <= maxRetryAdvice
	}
	delay := min(b.cfg.retryBaseDelay<<min(attempt, 8), maxRetryAdvice)
	return time.Duration(float64(delay) * (0.9 + rand.Float64()*0.2)), true
}

func (b *backend) streamOnce(ctx context.Context, payload map[string]any, fn func(map[string]any) error) error {
	b.debugf("codex.stream.start model=%s endpoint=%s/responses", stringValue(payload["model"]), b.cfg.BackendURL)
	prepared := prepareCodexPayload(payload, b.cfg.DropParams)
	body, _ := json.Marshal(prepared)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := time.AfterFunc(b.cfg.Timeout, func() { cancel(errStreamIdle) })
	defer idle.Stop()
	idleError := func() error {
		if errors.Is(context.Cause(ctx), errStreamIdle) {
			return &backendError{http.StatusGatewayTimeout, "Codex backend stream timed out."}
		}
		return nil
	}
	resp, err := b.doAuthenticatedWith(ctx, b.streamClient, func(cred credentials) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.cfg.BackendURL+"/responses", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header = b.headers(cred, true, stringValue(prepared["prompt_cache_key"]))
		return req, nil
	})
	if err != nil {
		var backendErr *backendError
		if errors.As(err, &backendErr) {
			b.debugf("codex.stream.auth_error message=%s", redactSensitive(err.Error()))
			return err
		}
		if err := idleError(); err != nil {
			return err
		}
		return &backendError{502, "Codex backend request failed."}
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return decodeBackendError(resp)
	}
	reader := bufio.NewReaderSize(resp.Body, 64*1024)
	var data strings.Builder
	events := 0
	terminal, finished := false, false
	flush := func() error {
		if data.Len() == 0 {
			return nil
		}
		raw := data.String()
		data.Reset()
		if raw == "[DONE]" {
			return nil
		}
		var event map[string]any
		if json.Unmarshal([]byte(raw), &event) != nil {
			return nil
		}
		normalizeBackendEvent(event)
		events++
		switch event["type"] {
		case "error":
			terminal = true
		case "response.failed":
			terminal, finished = true, true
		case "response.completed", "response.incomplete":
			if mapAny(event["response"]) != nil {
				terminal, finished = true, true
			}
		}
		// A slow client must not count as an idle backend.
		idle.Stop()
		defer idle.Reset(b.cfg.Timeout)
		return fn(event)
	}
	for {
		line, readErr := readSSELine(reader, maxSSEEventBytes)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			b.debugf("codex.stream.error message=%s", redactSensitive(readErr.Error()))
			if terminal {
				return nil
			}
			if err := idleError(); err != nil {
				return err
			}
			if errors.Is(readErr, errSSELimit) {
				return readErr
			}
			return &backendError{502, "Codex backend stream failed."}
		}
		if line == "" {
			if err := flush(); err != nil {
				return err
			}
			if finished || errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}
		if strings.HasPrefix(line, "data:") {
			part := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if data.Len()+len(part)+1 > maxSSEEventBytes {
				return fmt.Errorf("%w: event exceeds %d bytes", errSSELimit, maxSSEEventBytes)
			}
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(part)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	if err := flush(); err != nil {
		return err
	}
	b.debugf("codex.stream.end events=%d", events)
	if !terminal {
		return &backendError{502, "Codex stream closed before the response completed."}
	}
	return nil
}

func readSSELine(reader *bufio.Reader, limit int) (string, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(line)+len(fragment) > limit {
			return "", fmt.Errorf("%w: line exceeds %d bytes", errSSELimit, limit)
		}
		line = append(line, fragment...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return "", err
		}
		line = bytes.TrimSuffix(line, []byte{'\n'})
		line = bytes.TrimSuffix(line, []byte{'\r'})
		return string(line), err
	}
}

func normalizeBackendEvent(event map[string]any) {
	if event["type"] == "response.done" {
		event["type"] = "response.completed"
	}
	response := mapAny(event["response"])
	if response == nil {
		return
	}
	status := stringValue(response["status"])
	if status != "" && !validResponseStatus(status) {
		delete(response, "status")
	}
}

func validResponseStatus(status string) bool {
	switch status {
	case "completed", "failed", "in_progress", "cancelled", "queued", "incomplete":
		return true
	default:
		return false
	}
}

func (b *backend) collect(ctx context.Context, payload map[string]any) (map[string]any, error) {
	var response map[string]any
	err := b.runWithAccount(ctx, func(ctx context.Context) error {
		var runErr error
		response, runErr = b.collectOnce(ctx, payload)
		return runErr
	})
	if err != nil {
		return nil, err
	}
	return response, nil
}

func (b *backend) collectOnce(ctx context.Context, payload map[string]any) (map[string]any, error) {
	var completed map[string]any
	var output []any
	var failure map[string]any
	err := b.streamWithRetries(ctx, payload, true, func(event map[string]any) error {
		switch event["type"] {
		case "response.output_item.done":
			if item := mapAny(event["item"]); item != nil {
				output = append(output, item)
			}
		case "error":
			failure = errorEventDetail(event)
		case "response.completed", "response.incomplete":
			completed = cloneMap(mapAny(event["response"]))
		case "response.failed":
			completed = cloneMap(mapAny(event["response"]))
			if completed == nil {
				return responseFailure(failure)
			}
			completed["status"] = "failed"
			if completed["error"] == nil && failure != nil {
				completed["error"] = failure
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if completed != nil {
		if len(sliceAny(completed["output"])) == 0 && len(output) > 0 {
			completed["output"] = output
		}
		return completed, nil
	}
	return nil, responseFailure(failure)
}

func (b *backend) listModels(ctx context.Context) []string {
	var models []string
	if err := b.runWithAccount(ctx, func(ctx context.Context) error {
		models = b.listModelsOnce(ctx)
		return nil
	}); err != nil || models == nil {
		return append([]string(nil), defaultModels...)
	}
	return models
}

func (b *backend) listModelsOnce(ctx context.Context) []string {
	resp, err := b.doAuthenticatedWith(ctx, b.client, func(cred credentials) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.cfg.BackendURL+"/models?client_version="+url.QueryEscape(b.cfg.ClientVersion), nil)
		if err != nil {
			return nil, err
		}
		req.Header = b.headers(cred, false, "")
		return req, nil
	})
	if err != nil {
		b.debugf("codex.models.fallback reason=request_or_auth_error")
		return append([]string(nil), defaultModels...)
	}
	defer resp.Body.Close()
	var doc map[string]any
	if resp.StatusCode/100 != 2 || json.NewDecoder(resp.Body).Decode(&doc) != nil {
		b.debugf("codex.models.fallback reason=invalid_response status=%d", resp.StatusCode)
		return append([]string(nil), defaultModels...)
	}
	var result []string
	for _, raw := range sliceAny(doc["models"]) {
		model := mapAny(raw)
		if boolValue(model["supported_in_api"]) && model["visibility"] == "list" && stringValue(model["slug"]) != "" {
			result = append(result, stringValue(model["slug"]))
		}
	}
	if len(result) == 0 {
		b.debugf("codex.models.fallback reason=empty_model_list")
		return append([]string(nil), defaultModels...)
	}
	b.debugf("codex.models.loaded count=%d", len(result))
	return result
}

func (b *backend) proxy(ctx context.Context, method, path, query string, headers http.Header, body io.Reader) (*http.Response, error) {
	return b.proxyTo(ctx, method, b.cfg.BackendURL, path, query, headers, body)
}

func (b *backend) proxyTo(ctx context.Context, method, baseURL, path, query string, headers http.Header, body io.Reader) (*http.Response, error) {
	target, err := resolveProxyURL(baseURL, path, query)
	if err != nil {
		return nil, &backendError{400, "Invalid proxy path."}
	}
	b.debugf("codex.proxy.start method=%s path=%s", method, redactSensitive(target.EscapedPath()))
	replay, err := newReplayBody(body)
	if err != nil {
		return nil, &backendError{400, "Read proxy request body failed."}
	}
	defer replay.Close()

	var response *http.Response
	err = b.runWithAccount(ctx, func(ctx context.Context) error {
		resp, err := b.doAuthenticatedWith(ctx, b.client, func(cred credentials) (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, method, target.String(), replay.Reader())
			if err != nil {
				return nil, err
			}
			req.Header = b.headers(cred, false, "")
			for _, name := range []string{"Accept", "Content-Type", "Idempotency-Key", "OpenAI-Beta", "OpenAI-Organization", "OpenAI-Project", "OpenAI-Version"} {
				if v := headers.Get(name); v != "" {
					req.Header.Set(name, v)
				}
			}
			return req, nil
		})
		if err != nil {
			var backendErr *backendError
			if errors.As(err, &backendErr) {
				return err
			}
			return &backendError{502, "Codex backend proxy request failed."}
		}
		response = resp
		return nil
	})
	if err != nil {
		return nil, err
	}
	b.debugf("codex.proxy.headers status=%d", response.StatusCode)
	return response, nil
}

type replayBody struct {
	data []byte
	file *os.File
	size int64
}

func newReplayBody(body io.Reader) (*replayBody, error) {
	if body == nil {
		return &replayBody{}, nil
	}
	var memory bytes.Buffer
	if _, err := io.Copy(&memory, io.LimitReader(body, replayBodyMemoryLimit+1)); err != nil {
		return nil, err
	}
	if memory.Len() <= replayBodyMemoryLimit {
		return &replayBody{data: memory.Bytes()}, nil
	}
	file, err := os.CreateTemp("", "openai-via-codex-request-*")
	if err != nil {
		return nil, err
	}
	cleanup := func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}
	if _, err := file.Write(memory.Bytes()); err != nil {
		cleanup()
		return nil, err
	}
	written, err := io.Copy(file, body)
	if err != nil {
		cleanup()
		return nil, err
	}
	return &replayBody{file: file, size: int64(memory.Len()) + written}, nil
}

func (b *replayBody) Reader() io.Reader {
	if b.file == nil {
		return bytes.NewReader(b.data)
	}
	return io.NewSectionReader(b.file, 0, b.size)
}

func (b *replayBody) Close() {
	if b.file != nil {
		name := b.file.Name()
		_ = b.file.Close()
		_ = os.Remove(name)
	}
}

func (b *backend) debugf(format string, args ...any) {
	if b.cfg.Verbose {
		log.Printf(format, args...)
	}
}

func (b *backend) transcribe(ctx context.Context, headers http.Header, body io.Reader) (*http.Response, error) {
	base := strings.TrimSuffix(b.cfg.BackendURL, "/codex")
	return b.proxyTo(ctx, http.MethodPost, base, "transcribe", "", headers, body)
}

func decodeBackendError(resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var doc map[string]any
	detail := map[string]any{}
	if json.Unmarshal(data, &doc) == nil {
		upstream := failureDetail(doc["error"])
		if upstream == nil {
			upstream = failureDetail(doc["detail"])
		}
		if upstream != nil {
			detail = cloneMap(upstream)
		}
	}
	if stringValue(detail["message"]) == "" && failureFallbackMessages[stringValue(detail["code"])] == "" {
		detail["message"] = resp.Status
	}
	detail["status"] = resp.StatusCode
	detail["headers"] = map[string]any{"retry-after": resp.Header.Get("Retry-After")}
	return responseFailure(detail)
}
func invalidProxyPath(path string) bool {
	_, err := cleanProxyPath(path)
	return err != nil
}

func cleanProxyPath(path string) (string, error) {
	if strings.Contains(path, "\\") {
		return "", errors.New("invalid proxy path")
	}
	for _, r := range path {
		if r == 0 || r < 0x20 || r == 0x7f {
			return "", errors.New("invalid proxy path")
		}
	}
	var segments []string
	for _, p := range strings.Split(path, "/") {
		if p == ".." {
			return "", errors.New("invalid proxy path")
		}
		if p != "" && p != "." {
			segments = append(segments, p)
		}
	}
	return strings.Join(segments, "/"), nil
}

func resolveProxyURL(baseURL, path, query string) (*url.URL, error) {
	cleaned, err := cleanProxyPath(path)
	if err != nil {
		return nil, err
	}
	target, err := url.Parse(baseURL)
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" || target.RawQuery != "" || target.Fragment != "" {
		return nil, errors.New("invalid backend base URL")
	}
	target.Path = strings.TrimRight(target.Path, "/") + "/" + cleaned
	target.RawPath = ""
	target.RawQuery = query
	target.Fragment = ""
	return target, nil
}

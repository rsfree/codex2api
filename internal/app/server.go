package app

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"
)

type server struct {
	cfg       config
	backend   codexBackend
	responses *responseStore
	chats     *chatStore
	slots     chan struct{}
	// pool 仅在 pool.enabled=true 时非空；为空时 /admin 一律 404。
	pool *accountPool
	// requests 是管理面板的请求日志环形缓冲（内存，重启即丢）。
	requests  *requestLogRing
	archive   *requestArchive
	wsMu      sync.Mutex
	wsWG      sync.WaitGroup
	wsCancels map[*websocket.Conn]websocketLifecycle
	wsClosing bool
}

type codexBackend interface {
	stream(context.Context, map[string]any, func(map[string]any) error) error
	collect(context.Context, map[string]any) (map[string]any, error)
	listModels(context.Context) []string
	proxy(context.Context, string, string, string, http.Header, io.Reader) (*http.Response, error)
	transcribe(context.Context, http.Header, io.Reader) (*http.Response, error)
}

const startupLogMarker = "listening on http://"

func startupLogMessage(version, address string) string {
	return fmt.Sprintf("openai-api-server-via-codex %s (Go) %s%s", version, startupLogMarker, address)
}

func serve(cfg config, version string) error {
	b := newBackend(cfg)
	if err := b.preflight(); err != nil {
		return err
	}
	s := &server{cfg: cfg, backend: b, responses: newResponseStore(cfg.MaxStored), chats: newChatStore(cfg.MaxStored), requests: newRequestLogRing(requestLogCapacity)}
	// 归档目录跟随池文件所在目录：容器里就是那个已挂载的 /data 卷。
	// 归档打不开只降级为纯内存视图，不阻断服务启动。
	if archive, archiveErr := newRequestArchive(filepath.Dir(cfg.Pool.UsageFile)); archiveErr != nil {
		log.Printf("request_archive.disabled error=%v", archiveErr)
	} else {
		s.archive = archive
		archive.loadRecentDetails(s.requests, requestLogCapacity)
		defer archive.Close()
	}
	s.pool = b.pool
	if s.pool != nil {
		defer s.pool.stopBackground()
		if warning := adminBindWarning(cfg); warning != "" {
			log.Printf("pool.admin.notice %s", warning)
		}
	}
	defer s.abortWebSockets()
	if cfg.Concurrency > 0 {
		s.slots = make(chan struct{}, cfg.Concurrency)
	}
	address := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	boundAddress := listener.Addr().String()
	httpServer := &http.Server{Addr: boundAddress, Handler: s, ReadHeaderTimeout: 10 * time.Second}
	log.Print(startupLogMessage(version, boundAddress))
	if cfg.Verbose {
		log.Printf(
			"settings.resolved host=%s port=%d model=%s timeout=%s max_retries=%d max_stored_items=%d max_concurrent_requests=%d auth_json=%s backend_base_url=%s api_key_configured=%t",
			cfg.Host, cfg.Port, cfg.Model, cfg.Timeout, cfg.MaxRetries, cfg.MaxStored, cfg.Concurrency,
			cfg.AuthJSON, cfg.BackendURL, cfg.APIKey != "",
		)
	}
	serveResult := make(chan error, 1)
	go func() { serveResult <- httpServer.Serve(listener) }()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	select {
	case err := <-serveResult:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-signals:
		shutdownTimeout := cfg.StopTimeout
		if shutdownTimeout <= 0 {
			shutdownTimeout = 10 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := s.shutdown(ctx, httpServer); err != nil {
			return err
		}
		err := <-serveResult
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

// HTTP and hijacked WebSocket connections share the caller's shutdown deadline.
func (s *server) shutdown(ctx context.Context, httpServer *http.Server) error {
	wsDone := make(chan error, 1)
	go func() { wsDone <- s.closeWebSocketsContext(ctx) }()
	httpErr := httpServer.Shutdown(ctx)
	if httpErr != nil {
		_ = httpServer.Close()
	}
	wsErr := <-wsDone
	if httpErr != nil {
		return httpErr
	}
	return wsErr
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	capture := &responseCapture{ResponseWriter: w}
	started := time.Now()
	trace := &requestTrace{}
	r = r.WithContext(withTrace(r.Context(), trace))
	if s.cfg.Verbose {
		log.Printf("request.start method=%s path=%s query=%s", r.Method, redactSensitive(r.URL.Path), redactSensitive(r.URL.RawQuery))
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			log.Printf("request.unhandled_error method=%s path=%s panic_type=%T", r.Method, redactSensitive(r.URL.Path), recovered)
			if !capture.wroteHeader {
				writeError(capture, 500, "Internal server error.", "api_error", nil, nil)
			}
		}
		path := redactSensitive(r.URL.Path)
		if r.URL.Path != "/healthz" || s.cfg.Verbose {
			log.Printf("request.end method=%s path=%s status=%d bytes=%d duration_ms=%.1f", r.Method, path, capture.statusCode(), capture.bytes, float64(time.Since(started).Microseconds())/1000)
		}
		// 只归档 API 流量。面板轮询、健康检查、根路径与 favicon 的探测
		// 不是模型调用：放进明细是噪音，进聚合会永久污染 p50 与成功率
		// （实测里 6 条 0.1ms 的 favicon 把中位数从 6s 拉到 50ms）。
		if isArchivePath(r.URL.Path) {
			state := trace.snapshot()
			errorCode := state.ErrorCode
			if errorCode == "" {
				// 兜底：以真正写给客户端的错误码为准。
				errorCode = capture.errorCode
			}
			entry := s.requests.add(requestLogEntry{
				At:           started.UnixMilli(),
				Method:       r.Method,
				Path:         path,
				Model:        state.Model,
				Account:      state.Account,
				Status:       capture.statusCode(),
				DurationMs:   float64(time.Since(started).Microseconds()) / 1000,
				TTFTMs:       float64(state.TTFT.Microseconds()) / 1000,
				TokensIn:     state.TokensIn,
				TokensOut:    state.TokensOut,
				TokensCached: state.TokensCached,
				Stream:       state.Stream,
				Attempts:     state.Attempts,
				ErrorCode:    errorCode,
				ClientIP:     clientIP(r),
			})
			// 聚合同步、明细异步：明细丢了不影响账，账丢了面板就瞎了。
			s.archive.record(entry)
		}
	}()
	s.serveHTTP(capture, r)
}

// isArchivePath 决定哪些请求进入请求日志与永久聚合。
// 口径与「模型调用」一致：只有 /v1 下的 API 路径。
func isArchivePath(path string) bool {
	return path == "/v1" || strings.HasPrefix(path, "/v1/")
}

type responseCapture struct {
	http.ResponseWriter
	status      int
	bytes       int64
	wroteHeader bool
	// errorCode 是响应体里实际给客户端的错误码。请求日志以它兜底：
	// 号池层没记到的路径（单账号、collect 提前返回等）也不能在面板上
	// 只剩一个裸状态码。
	errorCode string
}

// noteError 只保留第一个非空错误码，避免后续的兜底文案覆盖真实原因。
func (w *responseCapture) noteError(code string) {
	if code != "" && w.errorCode == "" {
		w.errorCode = code
	}
}

func (w *responseCapture) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.status = status
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *responseCapture) Write(data []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	written, err := w.ResponseWriter.Write(data)
	w.bytes += int64(written)
	return written, err
}

func (w *responseCapture) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		w.status = http.StatusSwitchingProtocols
		w.wroteHeader = true
	}
	return conn, rw, err
}

func (w *responseCapture) Flush() {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *responseCapture) statusCode() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

func (s *server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		if r.Method == http.MethodGet {
			writeJSON(w, 200, map[string]any{"status": "ok"})
		} else {
			methodNotAllowed(w)
		}
		return
	}
	// 根路径给浏览器一个入口页。只认 /v1、/admin、/healthz 的话，
	// 直接访问域名会拿到裸 404，用户不知道面板在哪。
	if r.URL.Path == "/" {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			methodNotAllowed(w)
			return
		}
		writeHTML(w, http.StatusOK, landingPageHTML)
		return
	}
	// 浏览器无条件请求 /favicon.ico，回 204 而不是让它落进 404 日志噪音。
	if r.URL.Path == "/favicon.ico" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.URL.Path == "/admin" || strings.HasPrefix(r.URL.Path, "/admin/") {
		s.serveAdmin(w, r)
		return
	}
	if r.URL.Path != "/v1" && !strings.HasPrefix(r.URL.Path, "/v1/") {
		http.NotFound(w, r)
		return
	}
	if s.cfg.APIKey != "" && !validBearer(r.Header.Get("Authorization"), s.cfg.APIKey) {
		log.Printf(
			"request.auth.error code=invalid_api_key method=%s path=%s",
			r.Method,
			redactSensitive(r.URL.Path),
		)
		writeError(w, 401, "Incorrect API key provided.", "invalid_request_error", nil, "invalid_api_key")
		return
	}
	if r.URL.Path == "/v1" {
		http.Redirect(w, r, "/v1/", http.StatusTemporaryRedirect)
		return
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	switch {
	case r.Method == http.MethodGet && path == "models":
		s.models(w, r)
	case r.Method == http.MethodGet && path == "responses":
		s.websocketResponse(w, r)
	case r.Method == http.MethodPost && path == "responses":
		s.createResponse(w, r)
	case r.Method == http.MethodPost && path == "responses/input_tokens":
		s.inputTokens(w, r)
	case strings.HasPrefix(path, "responses/") && isResponseResourceRoute(r.Method, strings.TrimPrefix(path, "responses/")):
		s.responseResource(w, r, strings.TrimPrefix(path, "responses/"))
	case (r.Method == http.MethodGet || r.Method == http.MethodPost) && path == "chat/completions":
		s.chatCollection(w, r)
	case strings.HasPrefix(path, "chat/completions/") && isChatResourceRoute(r.Method, strings.TrimPrefix(path, "chat/completions/")):
		s.chatResource(w, r, strings.TrimPrefix(path, "chat/completions/"))
	case r.Method == http.MethodPost && path == "audio/transcriptions":
		s.audio(w, r)
	case r.Method == http.MethodPost && path == "images/generations":
		s.images(w, r)
	default:
		s.proxy(w, r, path)
	}
}

func isResponseResourceRoute(method, resource string) bool {
	parts := strings.Split(resource, "/")
	if len(parts) == 1 && parts[0] != "" {
		return method == http.MethodGet || method == http.MethodDelete
	}
	if len(parts) != 2 || parts[0] == "" {
		return false
	}
	return (parts[1] == "cancel" && method == http.MethodPost) ||
		(parts[1] == "input_items" && method == http.MethodGet)
}

func isChatResourceRoute(method, resource string) bool {
	parts := strings.Split(resource, "/")
	if len(parts) == 1 && parts[0] != "" {
		return method == http.MethodGet || method == http.MethodPost || method == http.MethodDelete
	}
	return len(parts) == 2 && parts[0] != "" && parts[1] == "messages" && method == http.MethodGet
}

func validBearer(header, key string) bool {
	scheme, token, ok := strings.Cut(strings.TrimSpace(header), " ")
	if !ok || !strings.EqualFold(scheme, "bearer") {
		return false
	}
	got := []byte(strings.TrimSpace(token))
	want := []byte(key)
	return len(got) == len(want) && subtle.ConstantTimeCompare(got, want) == 1
}

// stickyKeyFor 计算会话粘性键。优先级：显式 header > prompt_cache_key >
// Codex 会话 header > 首条对话文本 > 客户端凭据 > 客户端 IP。
// 返回空表示不建立绑定，走纯负载均衡。
func stickyKeyFor(r *http.Request, payload map[string]any) string {
	if value := strings.TrimSpace(r.Header.Get("X-Sticky-Session")); value != "" {
		return "explicit:" + value
	}
	if value := strings.TrimSpace(stringValue(payload["prompt_cache_key"])); value != "" {
		return "cache:" + value
	}
	for _, name := range []string{"session_id", "x-client-request-id"} {
		if value := strings.TrimSpace(r.Header.Get(name)); value != "" {
			return "session:" + value
		}
	}
	if text := firstConversationText(payload); text != "" {
		return "conversation:" + shortHash(text)
	}
	if value := r.Header.Get("Authorization"); value != "" {
		return "client:" + shortHash(value)
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return "ip:" + host
	}
	return ""
}

// firstConversationText 取首条 system/user 的文本。多轮对话中首条内容不变，
// 因此它是一个稳定的会话指纹；用它做粘性比用整段消息哈希可靠。
func firstConversationText(payload map[string]any) string {
	switch input := payload["input"].(type) {
	case string:
		return input
	case []any:
		for _, raw := range input {
			item := mapAny(raw)
			if item == nil {
				continue
			}
			switch stringValue(item["role"]) {
			case "system", "user":
				if text := messageText(item); text != "" {
					return text
				}
			}
		}
	}
	return ""
}

func (s *server) requestContext(r *http.Request, payload map[string]any) context.Context {
	ctx := withStickyKey(r.Context(), stickyKeyFor(r, payload))
	if trace := traceFrom(ctx); trace != nil {
		model := stringValue(payload["model"])
		if model == "" {
			model = s.cfg.Model
		}
		trace.setModel(model)
		trace.setStream(boolValue(payload["stream"]))
	}
	return ctx
}

// Reject saturation explicitly: persistent WebSockets may retain every slot.
func (s *server) acquireRequest(w http.ResponseWriter, r *http.Request) bool {
	if s.slots == nil {
		return true
	}
	if r.Context().Err() != nil {
		return false
	}
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "Backend concurrency limit reached. Close idle WebSocket connections or retry later.", "api_error", nil, nil)
		return false
	}
}
func (s *server) release() {
	if s.slots != nil {
		<-s.slots
	}
}

func (s *server) models(w http.ResponseWriter, r *http.Request) {
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	ids := s.backend.listModels(r.Context())
	data := make([]any, len(ids))
	for i, id := range ids {
		data[i] = map[string]any{"id": id, "object": "model", "created": 0, "owned_by": "codex"}
	}
	writeJSON(w, 200, map[string]any{"object": "list", "data": data})
}

func (s *server) createResponse(w http.ResponseWriter, r *http.Request) {
	body, err := decodeObject(r)
	if err != nil {
		writeError(w, 400, "Invalid JSON body.", "invalid_request_error", nil, nil)
		return
	}
	if boolValue(body["background"]) {
		writeError(w, 400, backgroundUnsupportedMessage, "invalid_request_error", strPtr("background"), "unsupported_parameter")
		return
	}
	delete(body, "background")
	prepared := prepareResponse(body, s.cfg.Model)
	previous := stringValue(prepared["previous_response_id"])
	if previous != "" {
		stored := s.responses.get(previous)
		if stored == nil {
			writeError(w, 404, "Unknown previous_response_id: "+previous, "invalid_request_error", strPtr("previous_response_id"), nil)
			return
		}
		prepared["input"] = append(stored.Context, sliceAny(prepared["input"])...)
	}
	downstream := cloneMap(prepared)
	delete(downstream, "previous_response_id")
	if boolValue(body["stream"]) {
		s.streamResponse(w, r, prepared, downstream, previous)
		return
	}
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	response, err := s.backend.collect(s.requestContext(r, downstream), downstream)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	response = ensureResponse(response, prepared)
	if previous != "" {
		response["previous_response_id"] = previous
	}
	s.responses.remember(stringValue(response["id"]), sliceAny(prepared["input"]), response)
	writeJSON(w, 200, response)
}

func (s *server) streamResponse(w http.ResponseWriter, r *http.Request, prepared, downstream map[string]any, previous string) {
	setSSE(w)
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, 500, "Streaming unsupported.", "api_error", nil, nil)
		return
	}
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	var outputs []any
	stored := false
	seq := 0
	err := s.backend.stream(s.requestContext(r, downstream), downstream, func(event map[string]any) error {
		eventType := stringValue(event["type"])
		if item := mapAny(event["item"]); eventType == "response.output_item.done" && item != nil {
			outputs = append(outputs, item)
		}
		if eventType == "response.completed" || eventType == "response.incomplete" || eventType == "response.failed" {
			if response := mapAny(event["response"]); response != nil {
				if len(sliceAny(response["output"])) == 0 && len(outputs) > 0 {
					response["output"] = outputs
				}
				response = ensureResponse(response, prepared)
				if previous != "" {
					response["previous_response_id"] = previous
				}
				event["response"] = response
				if !stored {
					s.responses.remember(stringValue(response["id"]), sliceAny(prepared["input"]), response)
					stored = true
				}
			}
		}
		if event["sequence_number"] == nil {
			event["sequence_number"] = seq
		}
		seq++
		writeSSE(w, event)
		flusher.Flush()
		return nil
	})
	if err != nil {
		if seq == 0 {
			clearSSE(w)
			writeBackendError(w, err)
			return
		}
		failure := publicErrorObject(err)
		writeSSE(w, map[string]any{"type": "error", "sequence_number": seq, "code": failure["code"], "message": failure["message"], "param": failure["param"]})
	}
	io.WriteString(w, "data: [DONE]\n\n")
	flusher.Flush()
}

func (s *server) inputTokens(w http.ResponseWriter, r *http.Request) {
	body, err := decodeObject(r)
	if err != nil {
		writeError(w, 400, "Invalid JSON body.", "invalid_request_error", nil, nil)
		return
	}
	prepared := prepareResponse(body, s.cfg.Model)
	if previous := stringValue(prepared["previous_response_id"]); previous != "" {
		stored := s.responses.get(previous)
		if stored == nil {
			writeError(w, 404, "Unknown previous_response_id: "+previous, "invalid_request_error", strPtr("previous_response_id"), nil)
			return
		}
		prepared["input"] = append(stored.Context, sliceAny(prepared["input"])...)
	}
	writeJSON(w, 200, map[string]any{"object": "response.input_tokens", "input_tokens": estimateTokens(prepared)})
}

func (s *server) responseResource(w http.ResponseWriter, r *http.Request, resource string) {
	parts := strings.Split(resource, "/")
	id := parts[0]
	stored := s.responses.get(id)
	if stored == nil {
		writeError(w, 404, "Unknown response_id: "+id, "invalid_request_error", strPtr("response_id"), nil)
		return
	}
	if len(parts) == 1 {
		switch r.Method {
		case http.MethodGet:
			if r.URL.Query().Get("stream") == "true" {
				streamStoredResponse(w, stored.Response)
			} else {
				writeJSON(w, 200, stored.Response)
			}
		case http.MethodDelete:
			s.responses.delete(id)
			w.WriteHeader(204)
		default:
			methodNotAllowed(w)
		}
		return
	}
	if len(parts) == 2 && parts[1] == "cancel" && r.Method == http.MethodPost {
		status := stringValue(stored.Response["status"])
		if status != "queued" && status != "in_progress" {
			writeError(w, 409, "Only queued or in-progress background responses can be cancelled.", "invalid_request_error", strPtr("response_id"), nil)
			return
		}
		writeJSON(w, 200, s.responses.cancel(id))
		return
	}
	if len(parts) == 2 && parts[1] == "input_items" && r.Method == http.MethodGet {
		s.responseInputItems(w, r, stored)
		return
	}
	http.NotFound(w, r)
}

func streamStoredResponse(w http.ResponseWriter, response map[string]any) {
	setSSE(w)
	created := cloneMap(response)
	created["status"] = "in_progress"
	created["output"] = []any{}
	writeSSE(w, map[string]any{"type": "response.created", "sequence_number": 0, "response": created})
	seq := 1
	for i, item := range sliceAny(response["output"]) {
		writeSSE(w, map[string]any{"type": "response.output_item.done", "sequence_number": seq, "output_index": i, "item": item})
		seq++
	}
	writeSSE(w, map[string]any{"type": "response.completed", "sequence_number": seq, "response": response})
	io.WriteString(w, "data: [DONE]\n\n")
}

func (s *server) responseInputItems(w http.ResponseWriter, r *http.Request, stored *storedResponse) {
	items := make([]map[string]any, 0, len(stored.EffectiveInput))
	for i, raw := range stored.EffectiveInput {
		items = append(items, responseInputPageItem(raw, i))
	}
	items, more := paginateMaps(items, r.URL.Query())
	writeJSON(w, 200, cursorPage(items, more))
}

func responseInputPageItem(raw any, index int) map[string]any {
	item := mapAny(raw)
	if item == nil {
		return map[string]any{
			"id":      fmt.Sprintf("input_%d", index),
			"type":    "message",
			"role":    "user",
			"status":  "completed",
			"content": []any{map[string]any{"type": "input_text", "text": stringValue(raw)}},
		}
	}
	item = cloneMap(item)
	itemType := stringValue(item["type"])
	role := stringValue(item["role"])
	id := inputItemID(item, index)
	switch role {
	case "user", "system", "developer":
		return map[string]any{
			"id":      id,
			"type":    "message",
			"role":    role,
			"status":  valueOr(item["status"], "completed"),
			"content": responseInputContent(item["content"]),
		}
	case "assistant":
		page := map[string]any{
			"id": id, "type": "message", "role": role,
			"status": valueOr(item["status"], "completed"),
			"content": []any{map[string]any{
				"type": "output_text", "text": contentText(item["content"]), "annotations": []any{},
			}},
		}
		if item["phase"] != nil && item["phase"] != "" {
			page["phase"] = item["phase"]
		}
		return page
	}
	if itemType == "function_call" || itemType == "function_call_output" {
		setDefault(item, "id", id)
		setDefault(item, "status", "completed")
	}
	return item
}

func inputItemID(item map[string]any, index int) string {
	if id := stringValue(valueOr(item["id"], item["call_id"])); id != "" {
		return id
	}
	return fmt.Sprintf("input_%d", index)
}

func responseInputContent(value any) []any {
	if value == nil {
		return []any{map[string]any{"type": "input_text", "text": ""}}
	}
	if text, ok := value.(string); ok {
		return []any{map[string]any{"type": "input_text", "text": text}}
	}
	parts, ok := value.([]any)
	if !ok {
		return []any{map[string]any{"type": "input_text", "text": stringValue(value)}}
	}
	result := make([]any, 0, len(parts))
	for _, raw := range parts {
		if part := mapAny(raw); part != nil {
			result = append(result, cloneMap(part))
		}
	}
	return result
}

func (s *server) chatCollection(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		s.listChats(w, r)
		return
	}
	body, err := decodeObject(r)
	if err != nil {
		writeError(w, 400, "Invalid JSON body.", "invalid_request_error", nil, nil)
		return
	}
	responsePayload := chatToResponse(body, s.cfg.Model)
	legacy := usesLegacyFunctions(body)
	if boolValue(body["stream"]) {
		s.streamChat(w, r, responsePayload, body, legacy)
		return
	}
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	response, err := s.backend.collect(s.requestContext(r, responsePayload), responsePayload)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	if err := failedResponseError(response); err != nil {
		writeBackendError(w, err)
		return
	}
	response = ensureResponse(response, responsePayload)
	completion := responseToChat(response, stringValue(responsePayload["model"]), legacy, chatChoiceCount(body["n"]))
	if metadata := mapAny(body["metadata"]); metadata != nil {
		completion["metadata"] = cloneMap(metadata)
	}
	if boolValue(body["store"]) {
		s.chats.remember(stringValue(completion["id"]), completion, mapOrEmpty(body["metadata"]))
	}
	writeJSON(w, 200, completion)
}

func (s *server) streamChat(w http.ResponseWriter, r *http.Request, responsePayload, body map[string]any, legacy bool) {
	setSSE(w)
	// responsePayload 里没有 stream 字段（那是客户端请求体的事），
	// 这里给请求日志补上，面板才能区分流式与一次性调用。
	traceFrom(r.Context()).setStream(true)
	flusher, ok := w.(http.Flusher)
	if !ok {
		return
	}
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	state := chatStreamState{ID: newID("chatcmpl"), Created: int(time.Now().Unix()), Model: stringValue(responsePayload["model"]), ChoiceCount: chatChoiceCount(body["n"])}
	includeUsage := boolValue(mapAny(body["stream_options"])["include_usage"])
	var outputs []any
	toolCalls := map[int]*chatStreamToolCall{}
	// toolCall returns nil for a call the client must not see. A legacy
	// function_call delta has no index, so a second call would merge into the
	// first, and non-streaming responses also keep only the first call.
	toolCall := func(event map[string]any) *chatStreamToolCall {
		outputIndex := intValue(event["output_index"])
		call, ok := toolCalls[outputIndex]
		if !ok {
			call = &chatStreamToolCall{index: len(toolCalls)}
			toolCalls[outputIndex] = call
		}
		if legacy && call.index > 0 {
			return nil
		}
		return call
	}
	emit := func(v map[string]any) { writeSSE(w, v); flusher.Flush() }
	role := func() {
		if !state.RoleSent {
			state.RoleSent = true
			emit(chatChunk(state, map[string]any{"role": "assistant"}, nil, nil, nil))
		}
	}
	err := s.backend.stream(s.requestContext(r, responsePayload), responsePayload, func(event map[string]any) error {
		typ := stringValue(event["type"])
		// Keep the role back until the attempt is known to be producing a
		// response, so an early failure can still be a real HTTP error.
		if !isLifecycleEvent(typ) && typ != "error" && typ != "response.failed" {
			role()
		}
		switch typ {
		case "response.created":
			if resp := mapAny(event["response"]); resp != nil {
				state.update(resp)
			}
		case "response.output_text.delta":
			role()
			if delta := stringValue(event["delta"]); delta != "" {
				state.SawText = true
				emit(chatChunk(state, map[string]any{"content": delta}, nil, nil, nil))
			}
		case "response.output_item.added":
			item := mapAny(event["item"])
			if item != nil && item["type"] == "function_call" {
				if call := toolCall(event); call != nil {
					role()
					call.started, call.sent = true, ""
					emit(chatChunk(state, toolDelta(item, call.index, "", legacy), nil, nil, nil))
				}
			}
		case "response.function_call_arguments.delta":
			if call := toolCall(event); call != nil {
				role()
				delta := stringValue(event["delta"])
				call.started = true
				call.sent += delta
				emit(chatChunk(state, argumentsDelta(call.index, delta, legacy), nil, nil, nil))
			}
		case "response.output_item.done":
			item := mapAny(event["item"])
			if item != nil {
				outputs = append(outputs, item)
				if item["type"] == "function_call" {
					if call := toolCall(event); call != nil {
						args := stringValue(item["arguments"])
						if !call.started {
							role()
							call.started, call.sent = true, args
							emit(chatChunk(state, toolDelta(item, call.index, args, legacy), nil, nil, nil))
						} else if rest, found := strings.CutPrefix(args, call.sent); found {
							// Parallel tool calls arrive with no argument deltas, so the
							// final item carries arguments the client has not seen yet.
							if rest != "" {
								call.sent = args
								emit(chatChunk(state, argumentsDelta(call.index, rest, legacy), nil, nil, nil))
							}
						} else if !equivalentJSON(call.sent, args) {
							// Sent chunks cannot be retracted. Arguments are model output,
							// so log only their sizes.
							log.Printf("chat.stream.tool_arguments_mismatch output_index=%d sent_bytes=%d final_bytes=%d", intValue(event["output_index"]), len(call.sent), len(args))
						}
					}
				} else if item["type"] == "message" && !state.SawText {
					if text := messageText(item); text != "" {
						role()
						state.SawText = true
						emit(chatChunk(state, map[string]any{"content": text}, nil, nil, nil))
					}
				}
			}
		case "error":
			return responseFailure(errorEventDetail(event))
		case "response.completed", "response.incomplete", "response.failed":
			resp := mapAny(event["response"])
			if typ == "response.failed" {
				return responseFailure(failureDetail(resp["error"]))
			}
			if err := failedResponseError(resp); err != nil {
				return err
			}
			if resp != nil {
				if len(sliceAny(resp["output"])) == 0 && len(outputs) > 0 {
					resp["output"] = outputs
				}
				resp = ensureResponse(resp, responsePayload)
				state.update(resp)
				role()
				completion := responseToChat(resp, state.Model, legacy, state.ChoiceCount)
				if metadata := mapAny(body["metadata"]); metadata != nil {
					completion["metadata"] = cloneMap(metadata)
				}
				if boolValue(body["store"]) {
					s.chats.remember(stringValue(completion["id"]), completion, mapOrEmpty(body["metadata"]))
				}
				finish := stringValue(mapAny(sliceAny(completion["choices"])[0])["finish_reason"])
				emit(chatChunk(state, map[string]any{}, &finish, nil, nil))
				if includeUsage {
					empty := []any{}
					emit(chatChunk(state, map[string]any{}, nil, &empty, mapAny(completion["usage"])))
				}
			}
		}
		return nil
	})
	if err != nil {
		if !state.RoleSent {
			clearSSE(w)
			writeBackendError(w, err)
			return
		}
		emit(map[string]any{"error": publicErrorObject(err)})
	}
	io.WriteString(w, "data: [DONE]\n\n")
	flusher.Flush()
}

type chatStreamState struct {
	ID                string
	Created           int
	Model             string
	ChoiceCount       int
	RoleSent, SawText bool
}

// chatStreamToolCall tracks one function_call output item. index numbers tool
// calls contiguously from 0 for clients, while output_index also counts message
// and reasoning items.
type chatStreamToolCall struct {
	index   int
	started bool
	sent    string
}

func (s *chatStreamState) update(resp map[string]any) {
	if id := stringValue(resp["id"]); id != "" {
		if strings.HasPrefix(id, "resp_") {
			s.ID = strings.Replace(id, "resp_", "chatcmpl_", 1)
		} else {
			s.ID = "chatcmpl_" + id
		}
	}
	if created := intValue(resp["created_at"]); created != 0 {
		s.Created = created
	}
	if model := stringValue(resp["model"]); model != "" {
		s.Model = model
	}
}
func chatChunk(s chatStreamState, delta map[string]any, finish *string, choices *[]any, usage map[string]any) map[string]any {
	var c []any
	if choices != nil {
		c = *choices
	} else {
		for i := 0; i < s.ChoiceCount; i++ {
			var reason any
			if finish != nil {
				reason = *finish
			}
			c = append(c, map[string]any{"index": i, "delta": cloneMap(delta), "finish_reason": reason, "logprobs": nil})
		}
	}
	result := map[string]any{"id": s.ID, "object": "chat.completion.chunk", "created": s.Created, "model": s.Model, "choices": c}
	if usage != nil {
		result["usage"] = usage
	}
	return result
}
func argumentsDelta(index int, args string, legacy bool) map[string]any {
	if legacy {
		return map[string]any{"function_call": map[string]any{"arguments": args}}
	}
	return map[string]any{"tool_calls": []any{map[string]any{"index": index, "function": map[string]any{"arguments": args}}}}
}

func toolDelta(item map[string]any, index int, args string, legacy bool) map[string]any {
	fn := map[string]any{"name": stringValue(item["name"]), "arguments": args}
	if legacy {
		return map[string]any{"function_call": fn}
	}
	return map[string]any{"tool_calls": []any{map[string]any{
		"index":    index,
		"id":       stringValue(valueOr(item["call_id"], valueOr(item["id"], fmt.Sprintf("call_%d", index)))),
		"type":     "function",
		"function": fn,
	}}}
}

func equivalentJSON(left, right string) bool {
	var leftValue, rightValue any
	if json.Unmarshal([]byte(left), &leftValue) != nil || json.Unmarshal([]byte(right), &rightValue) != nil {
		return false
	}
	return reflect.DeepEqual(leftValue, rightValue)
}

func (s *server) listChats(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	metadata := map[string]any{}
	for key, values := range q {
		if strings.HasPrefix(key, "metadata[") && strings.HasSuffix(key, "]") && len(values) > 0 {
			metadata[strings.TrimSuffix(strings.TrimPrefix(key, "metadata["), "]")] = values[0]
		}
	}
	items, more := s.chats.list(q.Get("model"), metadata, q.Get("order") == "desc", q.Get("after"), positiveInt(q.Get("limit")))
	writeJSON(w, 200, cursorPage(items, more))
}
func (s *server) chatResource(w http.ResponseWriter, r *http.Request, resource string) {
	parts := strings.Split(resource, "/")
	id := parts[0]
	stored := s.chats.get(id)
	if stored == nil {
		writeError(w, 404, "Unknown completion_id: "+id, "invalid_request_error", strPtr("completion_id"), nil)
		return
	}
	if len(parts) == 2 && parts[1] == "messages" && r.Method == http.MethodGet {
		items := stored.Messages
		items, more := paginateMaps(items, r.URL.Query())
		writeJSON(w, 200, cursorPage(items, more))
		return
	}
	if len(parts) > 1 {
		http.NotFound(w, r)
		return
	}
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, 200, stored.Completion)
	case http.MethodPost:
		body, err := decodeObject(r)
		if err != nil {
			writeError(w, 400, "Invalid JSON body.", "invalid_request_error", nil, nil)
			return
		}
		metadata := mapAny(body["metadata"])
		if body["metadata"] != nil && metadata == nil {
			writeError(w, 400, "metadata must be an object or null.", "invalid_request_error", strPtr("metadata"), nil)
			return
		}
		writeJSON(w, 200, s.chats.update(id, mapOrEmpty(metadata)))
	case http.MethodDelete:
		s.chats.delete(id)
		writeJSON(w, 200, map[string]any{"id": id, "object": "chat.completion.deleted", "deleted": true})
	default:
		methodNotAllowed(w)
	}
}

func (s *server) audio(w http.ResponseWriter, r *http.Request) {
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	resp, err := s.backend.transcribe(r.Context(), r.Header, r.Body)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	defer resp.Body.Close()
	copyProxyResponse(w, resp)
}

func (s *server) images(w http.ResponseWriter, r *http.Request) {
	body, err := decodeObject(r)
	if err != nil {
		writeError(w, 400, "Invalid JSON body.", "invalid_request_error", nil, nil)
		return
	}
	if err := validateImage(body); err != nil {
		writeError(w, 400, err.Message, "invalid_request_error", strPtr(err.Param), nil)
		return
	}
	count := intValue(body["n"])
	if count == 0 {
		count = 1
	}
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	data := make([]any, 0, count)
	created := int(time.Now().Unix())
	for i := 0; i < count; i++ {
		payload := imageResponsePayload(body, s.cfg.Model)
		resp, err := s.backend.collect(r.Context(), payload)
		if err == nil {
			err = failedResponseError(resp)
		}
		if err != nil {
			writeBackendError(w, err)
			return
		}
		if v := intValue(resp["created_at"]); v != 0 {
			created = v
		}
		image := imageFromResponse(resp)
		if image == nil {
			writeError(w, 502, "Codex backend did not return an image_generation_call.", "api_error", nil, nil)
			return
		}
		data = append(data, image)
	}
	result := map[string]any{"created": created, "data": data, "output_format": valueOr(body["output_format"], "png")}
	for _, allowed := range []struct {
		key    string
		values map[string]bool
	}{
		{"background", map[string]bool{"transparent": true, "opaque": true}},
		{"quality", map[string]bool{"low": true, "medium": true, "high": true}},
		{"size", map[string]bool{"1024x1024": true, "1024x1536": true, "1536x1024": true}},
	} {
		if value := stringValue(body[allowed.key]); allowed.values[value] {
			result[allowed.key] = value
		}
	}
	writeJSON(w, 200, result)
}

func (s *server) proxy(w http.ResponseWriter, r *http.Request, path string) {
	if invalidProxyPath(path) {
		writeError(w, 400, "Invalid proxy path.", "api_error", nil, nil)
		return
	}
	if !s.acquireRequest(w, r) {
		return
	}
	defer s.release()
	resp, err := s.backend.proxy(r.Context(), r.Method, path, r.URL.RawQuery, r.Header, r.Body)
	if err != nil {
		writeBackendError(w, err)
		return
	}
	defer resp.Body.Close()
	copyProxyResponse(w, resp)
}

func decodeObject(r *http.Request) (map[string]any, error) {
	defer r.Body.Close()
	decoder := json.NewDecoder(io.LimitReader(r.Body, 32<<20))
	decoder.UseNumber()
	var body map[string]any
	if err := decoder.Decode(&body); err != nil {
		return nil, err
	}
	if body == nil {
		return nil, errors.New("expected a JSON object")
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("unexpected data after JSON object")
		}
		return nil, err
	}
	return body, nil
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, status int, message, typ string, param *string, code any) {
	if capture, ok := w.(*responseCapture); ok {
		capture.noteError(stringValue(code))
	}
	var p any
	if param != nil {
		p = *param
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": message, "type": typ, "param": p, "code": code}})
}
func writeBackendError(w http.ResponseWriter, err error) {
	if capture, ok := w.(*responseCapture); ok {
		capture.noteError(firstNonEmpty(failureCode(err), "upstream_error"))
	}
	var empty *poolEmptyError
	if errors.As(err, &empty) {
		// 池内无可用账号属于服务端容量问题，对客户端是 503 而不是 401：
		// 回 401 会诱导客户端换 key 重试，而换 key 并不能解决配额耗尽。
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "No upstream account is currently available. Retry later.", "api_error", nil, "no_available_account")
		return
	}
	var be *backendError
	if errors.As(err, &be) {
		var failure *responseFailureError
		if errors.As(err, &failure) && failure.RetryAfter != "" {
			w.Header().Set("Retry-After", failure.RetryAfter)
		}
		writeJSON(w, be.Status, map[string]any{"error": publicErrorObject(err)})
	} else {
		writeError(w, 500, "Internal server error.", "api_error", nil, nil)
	}
}
func publicErrorObject(err error) map[string]any {
	result := map[string]any{"message": publicStreamError(err), "type": "api_error", "param": nil, "code": nil}
	var failure *responseFailureError
	if errors.As(err, &failure) {
		result["type"] = failure.Type
		result["param"] = failure.Param
		if failure.Code != "" {
			result["code"] = failure.Code
		}
		return result
	}
	var backend *backendError
	if errors.As(err, &backend) {
		switch backend.Status {
		case http.StatusGatewayTimeout:
			result["code"] = "stream_timeout"
		case http.StatusBadGateway:
			result["code"] = "stream_interrupted"
		}
	}
	return result
}
func publicStreamError(err error) string {
	var failure *responseFailureError
	if errors.As(err, &failure) {
		return publicFailureMessage(failure.Code, failure.Status)
	}
	var backend *backendError
	if errors.As(err, &backend) {
		switch backend.Message {
		case "Codex stream closed before the response completed.":
			return backend.Message
		case "Codex backend stream timed out.":
			return backend.Message
		}
	}
	return "Internal server error."
}

// publicFailureMessage is the chat-adapter error boundary. Upstream messages may
// contain request IDs, URLs, account details, or provider internals; expose only
// stable, non-sensitive guidance while retaining the structured error code.
func publicFailureMessage(code string, status int) string {
	switch code {
	case "invalid_prompt", "invalid_request", "context_length_exceeded", "unsupported_parameter":
		return "The request is invalid. Check the request parameters."
	case "invalid_api_key", "upstream_unauthorized":
		return "The upstream authentication failed."
	case "model_not_found":
		return "The requested model was not found."
	case "rate_limit_exceeded", "usage_limit_reached", "insufficient_quota", "usage_not_included", "credit_balance_exhausted":
		return "The upstream usage limit has been reached."
	case "server_is_overloaded", "policy_capacity_unavailable", "slow_down":
		return "The upstream service is temporarily overloaded."
	case "content_filter", "cyber_policy", "bio_policy", "misalignment_policy_violation":
		return "The request was blocked by the upstream safety policy."
	}
	if status >= 500 {
		return "The upstream service is temporarily unavailable."
	}
	return "The upstream request failed."
}
func clearSSE(w http.ResponseWriter) {
	for _, header := range []string{"Content-Type", "Cache-Control", "Connection", "X-Accel-Buffering"} {
		w.Header().Del(header)
	}
}
func setSSE(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
}
func writeSSE(w io.Writer, value any) {
	data, _ := json.Marshal(value)
	fmt.Fprintf(w, "data: %s\n\n", data)
}
func copyProxyResponse(w http.ResponseWriter, resp *http.Response) {
	for name, values := range resp.Header {
		switch strings.ToLower(name) {
		case "connection", "content-encoding", "content-length", "keep-alive", "proxy-authenticate", "proxy-authorization", "set-cookie", "set-cookie2", "te", "trailer", "transfer-encoding", "upgrade":
			continue
		}
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	w.Header().Set("x-openai-via-codex-proxy", "codex-http")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}
func methodNotAllowed(w http.ResponseWriter) {
	writeError(w, 405, "Method not allowed.", "invalid_request_error", nil, nil)
}
func strPtr(s string) *string { return &s }
func positiveInt(s string) int {
	v, _ := strconv.Atoi(s)
	if v > 0 {
		return v
	}
	return 0
}
func chatChoiceCount(v any) int {
	n := intValue(v)
	if n < 1 {
		return 1
	}
	return n
}
func mapOrEmpty(value any) map[string]any {
	if m := mapAny(value); m != nil {
		return m
	}
	return map[string]any{}
}
func reverseMaps[T any](v []T) {
	for i, j := 0, len(v)-1; i < j; i, j = i+1, j-1 {
		v[i], v[j] = v[j], v[i]
	}
}
func paginateMaps[T interface{ map[string]any }](items []T, q url.Values) ([]T, bool) {
	if q.Get("order") == "desc" {
		reverseMaps(items)
	}
	if after := q.Get("after"); after != "" {
		for i, item := range items {
			if stringValue(item["id"]) == after {
				items = items[i+1:]
				break
			}
		}
	}
	limit := positiveInt(q.Get("limit"))
	more := limit > 0 && len(items) > limit
	if more {
		items = items[:limit]
	}
	return items, more
}
func cursorPage[T interface{ map[string]any }](items []T, more bool) map[string]any {
	var first, last any
	if len(items) > 0 {
		first = items[0]["id"]
		last = items[len(items)-1]["id"]
	}
	return map[string]any{"object": "list", "data": items, "first_id": first, "last_id": last, "has_more": more}
}

func estimateTokens(prepared map[string]any) int {
	data, _ := json.Marshal(prepared["input"])
	words := len(strings.Fields(string(data)))
	images := bytes.Count(data, []byte("input_image"))
	tools := len(sliceAny(prepared["tools"]))
	n := (len(data) + 3) / 4
	if words > n {
		n = words
	}
	n += images*85 + tools*16
	if n < 1 {
		n = 1
	}
	return n
}

type imageValidationError struct{ Message, Param string }

func validateImage(body map[string]any) *imageValidationError {
	prompt, ok := body["prompt"].(string)
	if !ok || strings.TrimSpace(prompt) == "" {
		return &imageValidationError{"prompt is required.", "prompt"}
	}
	if boolValue(body["stream"]) {
		return &imageValidationError{"stream=true is not supported for image generations.", "stream"}
	}
	if body["response_format"] != nil {
		return &imageValidationError{"response_format is not supported for GPT image generations; images are always returned as b64_json.", "response_format"}
	}
	n := 1
	if body["n"] != nil {
		var valid bool
		n, valid = exactInt(body["n"])
		if !valid {
			return &imageValidationError{"n must be an integer between 1 and 10.", "n"}
		}
	}
	if n < 1 || n > 10 {
		return &imageValidationError{"n must be between 1 and 10.", "n"}
	}
	format := stringValue(valueOr(body["output_format"], "png"))
	if !map[string]bool{"png": true, "jpeg": true, "webp": true}[format] {
		return &imageValidationError{"output_format must be one of png, jpeg, or webp.", "output_format"}
	}
	if size := stringValue(body["size"]); size != "" && size != "auto" {
		parts := strings.Split(size, "x")
		if len(parts) != 2 {
			return &imageValidationError{"size must be 'auto' or a WIDTHxHEIGHT pixel string.", "size"}
		}
		w, e1 := strconv.Atoi(parts[0])
		h, e2 := strconv.Atoi(parts[1])
		if e1 != nil || e2 != nil || w < 1 || h < 1 {
			return &imageValidationError{"size must be 'auto' or a WIDTHxHEIGHT pixel string.", "size"}
		}
	}
	for _, allowed := range []struct {
		key, message string
		values       map[string]bool
	}{
		{"quality", "quality must be one of low, medium, high, or auto.", map[string]bool{"low": true, "medium": true, "high": true, "auto": true}},
		{"background", "background must be one of transparent, opaque, or auto.", map[string]bool{"transparent": true, "opaque": true, "auto": true}},
		{"moderation", "moderation must be one of low or auto.", map[string]bool{"low": true, "auto": true}},
	} {
		if body[allowed.key] != nil && !allowed.values[stringValue(body[allowed.key])] {
			return &imageValidationError{allowed.message, allowed.key}
		}
	}
	if body["output_compression"] != nil {
		compression, valid := exactInt(body["output_compression"])
		if !valid {
			return &imageValidationError{"output_compression must be an integer between 0 and 100.", "output_compression"}
		}
		if compression < 0 || compression > 100 {
			return &imageValidationError{"output_compression must be between 0 and 100.", "output_compression"}
		}
	}
	if body["style"] != nil {
		return &imageValidationError{"style is not supported for GPT image generations.", "style"}
	}
	if body["partial_images"] != nil {
		return &imageValidationError{"partial_images requires streamed image generations, which are not supported.", "partial_images"}
	}
	return nil
}

func exactInt(value any) (int, bool) {
	switch typed := value.(type) {
	case int:
		return typed, true
	case float64:
		converted := int(typed)
		return converted, float64(converted) == typed
	case json.Number:
		converted, err := strconv.Atoi(string(typed))
		return converted, err == nil
	case string:
		converted, err := strconv.Atoi(typed)
		return converted, err == nil
	default:
		return 0, false
	}
}
func imageResponsePayload(body map[string]any, model string) map[string]any {
	format := stringValue(body["output_format"])
	if format == "" {
		format = "png"
	}
	tool := map[string]any{"type": "image_generation", "action": "generate", "output_format": format}
	for _, k := range []string{"size", "quality", "background", "moderation"} {
		if body[k] != nil {
			tool[k] = body[k]
		}
	}
	if body["output_compression"] != nil {
		compression, _ := exactInt(body["output_compression"])
		tool["output_compression"] = compression
	}
	return map[string]any{
		"model":        model,
		"instructions": "Use the image_generation tool to generate the requested image.",
		"input": []any{map[string]any{
			"role": "user",
			"content": []any{map[string]any{
				"type": "input_text", "text": strings.TrimSpace(stringValue(body["prompt"])),
			}},
		}},
		"store": false, "tools": []any{tool}, "tool_choice": "auto", "parallel_tool_calls": true,
	}
}
func imageFromResponse(response map[string]any) map[string]any {
	for _, raw := range sliceAny(response["output"]) {
		item := mapAny(raw)
		if item["type"] == "image_generation_call" && stringValue(item["result"]) != "" {
			result := map[string]any{"b64_json": item["result"]}
			if item["revised_prompt"] != nil {
				result["revised_prompt"] = item["revised_prompt"]
			}
			return result
		}
	}
	return nil
}

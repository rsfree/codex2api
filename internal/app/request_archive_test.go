package app

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newTestArchive(t *testing.T) (*requestArchive, string) {
	t.Helper()
	dir := t.TempDir()
	archive, err := newRequestArchive(dir)
	if err != nil {
		t.Fatalf("newRequestArchive: %v", err)
	}
	t.Cleanup(archive.Close)
	return archive, dir
}

func TestRequestArchiveAggregatesAndPersists(t *testing.T) {
	archive, dir := newTestArchive(t)
	now := time.Date(2026, 12, 4, 10, 0, 0, 0, logTZ)
	base := now.UnixMilli()

	entries := []requestLogEntry{
		{At: base, Method: "POST", Path: "/v1/chat/completions", Model: "gpt-6.2-sol", Account: "acc-1", Status: 200, DurationMs: 800, TTFTMs: 700, TokensIn: 10, TokensOut: 20},
		{At: base + 1000, Method: "POST", Path: "/v1/chat/completions", Model: "gpt-6.2-sol", Account: "acc-1", Status: 200, DurationMs: 1200, TTFTMs: 900, TokensIn: 5, TokensOut: 7},
		{At: base + 2000, Method: "POST", Path: "/v1/chat/completions", Model: "gpt-5.6-luna", Account: "acc-2", Status: 429, DurationMs: 60, ErrorCode: "quota_exhausted"},
	}
	for _, entry := range entries {
		archive.record(entry)
	}
	// Close 会排空明细队列并把聚合落盘，测试才不需要 sleep。
	archive.Close()

	var doc aggregateDocument
	year := now.Format("2006")
	raw, err := os.ReadFile(filepath.Join(dir, aggregateFilePrefix+year+aggregateFileSuffix))
	if err != nil {
		t.Fatalf("read aggregates: %v", err)
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse aggregates: %v", err)
	}
	day := doc.Days[dayKeyOf(now)]
	if day == nil {
		t.Fatalf("missing day %s in %+v", dayKeyOf(now), doc.Days)
	}
	if day.Requests != 3 || day.Success != 2 || day.Failed != 1 {
		t.Fatalf("day counters = %d/%d/%d, want 3/2/1", day.Requests, day.Success, day.Failed)
	}
	if day.Tokens.Input != 15 || day.Tokens.Output != 27 {
		t.Fatalf("tokens = %+v, want 15/27", day.Tokens)
	}
	if day.Errors["quota_exhausted"] != 1 {
		t.Fatalf("errors = %+v", day.Errors)
	}
	if day.Models["gpt-6.2-sol"].Requests != 2 {
		t.Fatalf("model counters = %+v", day.Models["gpt-6.2-sol"])
	}
	if day.Models["gpt-5.6-luna"].LastError != "quota_exhausted" {
		t.Fatalf("model last error = %+v", day.Models["gpt-5.6-luna"])
	}
	if day.Accounts["acc-1"].Requests != 2 || day.Accounts["acc-1"].Tokens.Output != 27 {
		t.Fatalf("account counters = %+v", day.Accounts["acc-1"])
	}
	// 分位数取桶上界：800/1200 落在 1000 与 1500 桶，p50 应为 1000。
	if got := day.Latency.quantile(0.50); got != 1000 {
		t.Fatalf("p50 = %v, want 1000 (bucket upper bound)", got)
	}
}

func TestRequestArchiveReloadsAggregates(t *testing.T) {
	first, dir := newTestArchive(t)
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, logTZ).UnixMilli()
	first.record(requestLogEntry{At: at, Method: "POST", Path: "/v1/responses", Model: "m", Status: 200, DurationMs: 100})
	first.Close()

	second, err := newRequestArchive(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer second.Close()

	summary := second.summarize(time.Date(2026, 12, 4, 12, 0, 0, 0, logTZ), 0)
	if summary.Totals.Requests != 1 {
		t.Fatalf("totals after reload = %+v, want 1 request", summary.Totals)
	}
	if summary.Totals.FirstDay != "2026-11-30" {
		t.Fatalf("first day = %q", summary.Totals.FirstDay)
	}
}

func TestRequestArchiveDetailPagingAndFilters(t *testing.T) {
	archive, dir := newTestArchive(t)
	at := time.Date(2026, 12, 4, 8, 0, 0, 0, logTZ)
	for i := 0; i < 6; i++ {
		status := 200
		model := "m-a"
		if i%2 == 1 {
			status = 500
			model = "m-b"
		}
		archive.record(requestLogEntry{
			At:     at.Add(time.Duration(i) * time.Minute).UnixMilli(),
			Method: "POST", Path: "/v1/chat/completions", Model: model,
			Status: status, DurationMs: float64(100 + i),
		})
	}
	archive.Close()

	day := dayKeyOf(at)
	page, total, err := archive.detailPage(day, 2, 0, "", false)
	if err != nil {
		t.Fatalf("detailPage: %v", err)
	}
	if total != 6 || len(page) != 2 {
		t.Fatalf("total=%d len=%d, want 6/2", total, len(page))
	}
	// 最新在前：最后写入的 status=500（i=5）。
	if page[0].Status != 500 || page[1].Status != 200 {
		t.Fatalf("page order = %+v", page)
	}

	second, _, err := archive.detailPage(day, 2, 2, "", false)
	if err != nil {
		t.Fatalf("detailPage offset: %v", err)
	}
	if len(second) != 2 || second[0].Status != 500 {
		t.Fatalf("second page = %+v", second)
	}

	failed, failedTotal, err := archive.detailPage(day, 10, 0, "", true)
	if err != nil {
		t.Fatalf("detailPage failed: %v", err)
	}
	if failedTotal != 3 || len(failed) != 3 {
		t.Fatalf("failed total=%d len=%d, want 3", failedTotal, len(failed))
	}
	for _, entry := range failed {
		if entry.Status != 500 {
			t.Fatalf("failed filter leaked %+v", entry)
		}
	}

	onlyB, bTotal, err := archive.detailPage(day, 10, 0, "m-b", false)
	if err != nil {
		t.Fatalf("detailPage model: %v", err)
	}
	if bTotal != 3 || len(onlyB) != 3 {
		t.Fatalf("model filter total=%d len=%d", bTotal, len(onlyB))
	}

	// 文件确实在预期位置，避免只验证了内存状态。
	if _, err := os.Stat(filepath.Join(dir, detailDirName, day+".jsonl")); err != nil {
		t.Fatalf("detail file missing: %v", err)
	}
}

func TestRequestArchivePrunesExpiredDetails(t *testing.T) {
	archive, dir := newTestArchive(t)
	detailDir := filepath.Join(dir, detailDirName)
	today := time.Now().In(logTZ)
	keep := dayKeyOf(today.AddDate(0, 0, -(detailRetentionDays - 1)))
	drop := dayKeyOf(today.AddDate(0, 0, -detailRetentionDays))
	for _, day := range []string{keep, drop} {
		if err := os.WriteFile(filepath.Join(detailDir, day+".jsonl"), []byte("{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	archive.pruneDetails()

	if _, err := os.Stat(filepath.Join(detailDir, keep+".jsonl")); err != nil {
		t.Fatalf("retained file was removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(detailDir, drop+".jsonl")); !os.IsNotExist(err) {
		t.Fatalf("expired file still present (err=%v)", err)
	}
}

func TestRequestArchiveSummarizeWindow(t *testing.T) {
	archive, _ := newTestArchive(t)
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, logTZ)
	archive.record(requestLogEntry{At: now.AddDate(0, 0, -10).UnixMilli(), Model: "old", Status: 200, DurationMs: 100})
	archive.record(requestLogEntry{At: now.AddDate(0, 0, -1).UnixMilli(), Model: "recent", Status: 200, DurationMs: 200})
	archive.record(requestLogEntry{At: now.UnixMilli(), Model: "recent", Status: 500, DurationMs: 300, ErrorCode: "upstream_error"})

	all := archive.summarize(now, 0)
	if all.Totals.Requests != 3 || all.Totals.Days != 3 {
		t.Fatalf("all = %+v, want 3 requests over 3 days", all.Totals)
	}
	if len(all.Models) != 2 {
		t.Fatalf("models = %+v, want 2", all.Models)
	}
	if all.Models[0].Model != "recent" || all.Models[0].Requests != 2 {
		t.Fatalf("model order = %+v, want recent first", all.Models)
	}
	if all.Totals.SuccessRate != 2.0/3.0 {
		t.Fatalf("success rate = %v", all.Totals.SuccessRate)
	}

	week := archive.summarize(now, 7)
	if week.Totals.Requests != 2 {
		t.Fatalf("7d totals = %+v, want 2 requests", week.Totals)
	}
	for _, day := range week.Days {
		if day.Day == dayKeyOf(now.AddDate(0, 0, -10)) {
			t.Fatalf("10-day-old day leaked into the 7d window: %+v", day)
		}
	}
}

func TestLatencyHistogramMergeKeepsOrder(t *testing.T) {
	var fast, slow latencyHistogram
	fast.observe(40)
	fast.observe(90)
	fast.observe(60)
	slow.observe(4000)

	var merged latencyHistogram
	merged.merge(fast)
	merged.merge(slow)
	if merged.Count != 4 || merged.Sum != 4190 {
		t.Fatalf("merged = %+v", merged)
	}
	// 分位数取所在桶的上界：40/60/90 在 (50,100]，4000 在 (3000,5000]。
	if got := merged.quantile(0.50); got != 100 {
		t.Fatalf("p50 = %v, want 100", got)
	}
	if got := merged.quantile(0.95); got != 5000 {
		t.Fatalf("p95 = %v, want 5000", got)
	}

	// 超过 120s 落在溢出桶，没有上界可用，退回均值而不是编一个 120s。
	merged.observe(180000)
	if got := merged.quantile(1); got != merged.average() {
		t.Fatalf("p100 = %v, want the mean %v for the overflow bucket", got, merged.average())
	}
}

// 端点行为：实时视图读内存，带 day 参数才读磁盘。
func TestAdminRequestsSwitchesToArchiveWithDay(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	s.requests = newRequestLogRing(requestLogCapacity)
	archive, _ := newTestArchive(t)
	s.archive = archive

	at := time.Date(2026, 12, 4, 9, 0, 0, 0, logTZ)
	archive.record(requestLogEntry{At: at.UnixMilli(), Method: "POST", Path: "/v1/chat/completions", Model: "m", Status: 200, DurationMs: 120})
	archive.record(requestLogEntry{At: at.Add(time.Minute).UnixMilli(), Method: "POST", Path: "/v1/chat/completions", Model: "m", Status: 500, DurationMs: 40, ErrorCode: "upstream_error"})
	s.requests.add(requestLogEntry{At: at.UnixMilli(), Model: "m", Status: 200})
	archive.Close()

	live := adminRequest(t, s, http.MethodGet, "/admin/api/requests?limit=10", "", "s3cret")
	if live.Code != http.StatusOK || !strings.Contains(live.Body.String(), `"source":"memory"`) {
		t.Fatalf("live view = %d %s", live.Code, live.Body.String())
	}

	day := dayKeyOf(at)
	hist := adminRequest(t, s, http.MethodGet, "/admin/api/requests?limit=10&day="+day, "", "s3cret")
	if hist.Code != http.StatusOK {
		t.Fatalf("archive view status = %d body=%s", hist.Code, hist.Body.String())
	}
	var payload struct {
		Requests []requestLogEntry `json:"requests"`
		Total    int               `json:"total"`
		Source   string            `json:"source"`
		Days     []string          `json:"days"`
	}
	if err := json.Unmarshal(hist.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Source != "archive" || payload.Total != 2 || len(payload.Requests) != 2 {
		t.Fatalf("archive payload = %+v", payload)
	}
	if len(payload.Days) != 1 || payload.Days[0] != day {
		t.Fatalf("days = %+v, want [%s]", payload.Days, day)
	}

	bad := adminRequest(t, s, http.MethodGet, "/admin/api/requests?day=2026-13-40", "", "s3cret")
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("invalid day status = %d, want 400", bad.Code)
	}
}

func TestAdminStatsReadsPermanentAggregates(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	archive, _ := newTestArchive(t)
	s.archive = archive
	now := time.Now().In(logTZ)
	archive.record(requestLogEntry{At: now.UTC().UnixMilli(), Model: "m", Status: 200, DurationMs: 220, TokensIn: 3, TokensOut: 4})
	archive.Close()

	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/stats?days=7", "", "s3cret")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	var payload struct {
		Enabled    bool             `json:"enabled"`
		Retention  int              `json:"retention_detail_days"`
		WindowDays int              `json:"window_days"`
		Summary    aggregateSummary `json:"summary"`
		DetailDays []string         `json:"detail_days"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if !payload.Enabled || payload.Retention != detailRetentionDays || payload.WindowDays != 7 {
		t.Fatalf("payload meta = %+v", payload)
	}
	if payload.Summary.Totals.Requests != 1 || len(payload.Summary.Models) != 1 {
		t.Fatalf("summary = %+v", payload.Summary)
	}

	// 非法窗口要拒绝，不能静默当成全部。
	bad := adminRequest(t, s, http.MethodGet, "/admin/api/stats?days=13", "", "s3cret")
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("bad window status = %d, want 400", bad.Code)
	}
}

// 归档不可用时 stats 必须返回 enabled=false 而不是报错：
// 面板据此提示「历史无法保留」，其余功能照常。
func TestAdminStatsDisabledWithoutArchive(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	recorder := adminRequest(t, s, http.MethodGet, "/admin/api/stats", "", "s3cret")
	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d", recorder.Code)
	}
	var payload struct {
		Enabled bool             `json:"enabled"`
		Summary aggregateSummary `json:"summary"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Enabled {
		t.Fatal("enabled must be false without an archive")
	}
	if payload.Summary.Days == nil || payload.Summary.Models == nil {
		t.Fatal("summary collections must be empty arrays, not null")
	}
}

// 回填只读尾部：条数多到跨多个读块时，仍要拿到准确的最后 N 条。
func TestRequestArchiveTailDetailReadsOnlyTail(t *testing.T) {
	archive, _ := newTestArchive(t)
	at := time.Date(2026, 12, 4, 6, 0, 0, 0, logTZ)
	const total = 900
	for i := 0; i < total; i++ {
		archive.record(requestLogEntry{
			At:     at.Add(time.Duration(i) * time.Second).UnixMilli(),
			Method: "POST", Path: "/v1/chat/completions", Model: "m",
			Status: 200, DurationMs: float64(i), ClientIP: "203.0.113.7",
		})
	}
	archive.Close()

	tail := archive.tailDetail(dayKeyOf(at), 50)
	if len(tail) != 50 {
		t.Fatalf("tail len = %d, want 50", len(tail))
	}
	if tail[0].DurationMs != float64(total-50) || tail[49].DurationMs != float64(total-1) {
		t.Fatalf("tail range = %v..%v", tail[0].DurationMs, tail[49].DurationMs)
	}
}

// 根路径、favicon、健康检查不是模型调用，进了聚合会永久污染分位数。
func TestArchiveSkipsNonAPIPaths(t *testing.T) {
	s, _ := newAdminTestServer(t, "s3cret")
	s.requests = newRequestLogRing(16)
	archive, _ := newTestArchive(t)
	s.archive = archive

	for _, path := range []string{"/", "/favicon.ico", "/healthz"} {
		recorder := httptest.NewRecorder()
		s.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	}

	if got := len(s.requests.entries()); got != 0 {
		t.Fatalf("ring kept %d entries, want 0", got)
	}
	if got := archive.summarize(time.Now(), 0).Totals.Requests; got != 0 {
		t.Fatalf("archive summed %d requests, want 0", got)
	}
	if days := archive.detailDays(); len(days) != 0 {
		t.Fatalf("detail files created for non-API paths: %v", days)
	}
}

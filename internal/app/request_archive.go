package app

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// 请求数据分两条链路落盘，分辨率与寿命刻意不同：
//
//   - 明细 <dir>/requests/YYYY-MM-DD.jsonl：按天分文件，只留 7 天。
//     排障要的是「某个请求由谁服务、多久、多少 token」，这类逐条轨迹
//     有窗口价值，长期留着只是体积与隐私面的负债。
//   - 聚合 <dir>/aggregates-YYYY.json：按年分文件，永久保留。
//     面板的趋势、模型实测、历史累计都读这里。
//
// 分位数不能靠 sum/count 合并，所以聚合里存固定边界直方图；边界值写进
// 文件，读回时按边界长度补齐，避免将来改边界导致历史数据错位。
//
// 明细异步写（队列满就丢弃并计数，绝不阻塞网关），聚合在内存里同步
// 累加（丢明细可以，丢账不行）。
const (
	detailRetentionDays = 7
	detailDirName       = "requests"
	detailQueueSize     = 4096
	detailScanLineLimit = 400000
	// 单日明细上限。按 7 天保留、单条约 300 字节估，256MB 足够 80 万条/天；
	// 超限就停止写明细（聚合照常），避免异常流量把磁盘写满。
	maxDetailFileBytes  = 256 << 20
	aggregateFilePrefix = "aggregates-"
	aggregateFileSuffix = ".json"
	aggregateVersion    = 1
	aggregateFlushEvery = 30 * time.Second
)

// logTZ 是分桶与分日文件使用的时区。容器默认 UTC，直接按 UTC 切天会让
// 「12-04」实际覆盖北京时间 4 日 08:00 到 5 日 08:00，与面板展示的时间
// 差 8 小时。中国无夏令时，固定 +08:00 不依赖 tzdata。
var logTZ = time.FixedZone("CST", 8*60*60)

func dayKeyOf(t time.Time) string {
	return t.In(logTZ).Format("2006-01-02")
}

func hourKeyOf(t time.Time) string {
	return t.In(logTZ).Format("2006-01-02T15")
}

func parseDayKey(day string) (time.Time, bool) {
	t, err := time.ParseInLocation("2006-01-02", day, logTZ)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// ---------- 延迟直方图 ----------

// latencyBoundsMs 是直方图上界（毫秒），下标 i 表示 (bounds[i-1], bounds[i]]。
// 首桶是 0~50ms，末桶是 >120s。
var latencyBoundsMs = []int64{50, 100, 200, 300, 500, 750, 1000, 1500, 2000, 3000, 5000, 7500, 10000, 15000, 20000, 30000, 60000, 120000}

type latencyHistogram struct {
	Count   int64   `json:"count"`
	Sum     int64   `json:"sum"`
	Buckets []int64 `json:"buckets"`
}

// ensure 保证桶数与当前边界一致。老文件若来自不同边界版本，按位置截断
// 或补零——位置语义不变（从低到高），不会让 p95 跳到离谱的量级。
func (h *latencyHistogram) ensure() {
	want := len(latencyBoundsMs) + 1
	if len(h.Buckets) == want {
		return
	}
	next := make([]int64, want)
	copy(next, h.Buckets)
	h.Buckets = next
}

func (h *latencyHistogram) observe(ms float64) {
	if ms <= 0 {
		return
	}
	h.ensure()
	value := int64(math.Round(ms))
	h.Count++
	h.Sum += value
	h.Buckets[latencyBucketIndex(value)]++
}

func latencyBucketIndex(ms int64) int {
	for i, bound := range latencyBoundsMs {
		if ms <= bound {
			return i
		}
	}
	return len(latencyBoundsMs)
}

func (h *latencyHistogram) merge(other latencyHistogram) {
	if other.Count == 0 {
		return
	}
	h.ensure()
	h.Count += other.Count
	h.Sum += other.Sum
	for i, count := range other.Buckets {
		if i < len(h.Buckets) {
			h.Buckets[i] += count
		}
	}
}

// average 是精确均值：sum/count 在累加时保真，不受桶边界影响。
func (h latencyHistogram) average() float64 {
	if h.Count == 0 {
		return 0
	}
	return float64(h.Sum) / float64(h.Count)
}

// quantile 返回 nearest-rank 分位数，取值是所在桶的上界。
// 这是近似值：桶内分布未知，只能保证「至少 p 比例样本 ≤ 返回值」。
func (h latencyHistogram) quantile(p float64) float64 {
	if h.Count == 0 || len(h.Buckets) == 0 {
		return 0
	}
	target := int64(math.Ceil(p * float64(h.Count)))
	if target < 1 {
		target = 1
	}
	var acc int64
	for i, count := range h.Buckets {
		acc += count
		if acc >= target {
			if i < len(latencyBoundsMs) {
				return float64(latencyBoundsMs[i])
			}
			// 溢出桶没有上界，用均值兜底，避免报出一个假的 120s。
			if h.Count > 0 {
				return float64(h.Sum) / float64(h.Count)
			}
			return 0
		}
	}
	if h.Count > 0 {
		return float64(h.Sum) / float64(h.Count)
	}
	return 0
}

// ---------- 聚合结构 ----------

type modelDayAggregate struct {
	Requests  int64            `json:"requests"`
	Success   int64            `json:"success"`
	Failed    int64            `json:"failed"`
	Tokens    usageTokens      `json:"tokens"`
	Latency   latencyHistogram `json:"latency"`
	TTFT      latencyHistogram `json:"ttft,omitempty"`
	Errors    map[string]int64 `json:"errors,omitempty"`
	LastError string           `json:"last_error,omitempty"`
	LastAt    int64            `json:"last_at,omitempty"`
}

type accountDayAggregate struct {
	Requests int64       `json:"requests"`
	Success  int64       `json:"success"`
	Failed   int64       `json:"failed"`
	Tokens   usageTokens `json:"tokens"`
	Latency  sumCount    `json:"latency_ms"`
}

type dayAggregate struct {
	Requests int64                           `json:"requests"`
	Success  int64                           `json:"success"`
	Failed   int64                           `json:"failed"`
	Tokens   usageTokens                     `json:"tokens"`
	Errors   map[string]int64                `json:"errors,omitempty"`
	Latency  latencyHistogram                `json:"latency"`
	TTFT     latencyHistogram                `json:"ttft,omitempty"`
	Models   map[string]*modelDayAggregate   `json:"models,omitempty"`
	Accounts map[string]*accountDayAggregate `json:"accounts,omitempty"`
}

func (d *dayAggregate) ensure() {
	if d.Errors == nil {
		d.Errors = map[string]int64{}
	}
	if d.Models == nil {
		d.Models = map[string]*modelDayAggregate{}
	}
	if d.Accounts == nil {
		d.Accounts = map[string]*accountDayAggregate{}
	}
	d.Latency.ensure()
	d.TTFT.ensure()
}

func (d *dayAggregate) observe(entry requestLogEntry) {
	d.ensure()
	failed := entry.Status >= 400 || entry.ErrorCode != ""
	code := entry.ErrorCode
	if failed && code == "" {
		code = "http_" + strconv.Itoa(entry.Status)
	}
	tokens := usageTokens{
		Input:  entry.TokensIn,
		Output: entry.TokensOut,
		Cached: entry.TokensCached,
		Total:  entry.TokensIn + entry.TokensOut,
	}

	d.Requests++
	if failed {
		d.Failed++
		d.Errors[code]++
	} else {
		d.Success++
	}
	d.Tokens.add(tokens)
	d.Latency.observe(entry.DurationMs)
	d.TTFT.observe(entry.TTFTMs)

	if entry.Model != "" {
		model := d.Models[entry.Model]
		if model == nil {
			model = &modelDayAggregate{}
			d.Models[entry.Model] = model
		}
		model.ensure()
		model.Requests++
		if failed {
			model.Failed++
			model.Errors[code]++
			// 只保留最新一次的错误码：面板上「最近错误」比「第一个错误」有用。
			if entry.At >= model.LastAt {
				model.LastError = code
			}
		} else {
			model.Success++
		}
		model.Tokens.add(tokens)
		model.Latency.observe(entry.DurationMs)
		model.TTFT.observe(entry.TTFTMs)
		if entry.At > model.LastAt {
			model.LastAt = entry.At
		}
	}

	if entry.Account != "" {
		account := d.Accounts[entry.Account]
		if account == nil {
			account = &accountDayAggregate{}
			d.Accounts[entry.Account] = account
		}
		account.Requests++
		if failed {
			account.Failed++
		} else {
			account.Success++
		}
		account.Tokens.add(tokens)
		if entry.DurationMs > 0 {
			account.Latency.add(int64(math.Round(entry.DurationMs)))
		}
	}
}

func (m *modelDayAggregate) ensure() {
	if m.Errors == nil {
		m.Errors = map[string]int64{}
	}
	m.Latency.ensure()
	m.TTFT.ensure()
}

// mergeFrom 把另一天的同名模型聚合并入，用于跨天汇总。
func (m *modelDayAggregate) mergeFrom(other *modelDayAggregate) {
	if other == nil {
		return
	}
	m.ensure()
	m.Requests += other.Requests
	m.Success += other.Success
	m.Failed += other.Failed
	m.Tokens.add(other.Tokens)
	m.Latency.merge(other.Latency)
	m.TTFT.merge(other.TTFT)
	for code, count := range other.Errors {
		m.Errors[code] += count
	}
	if other.LastAt >= m.LastAt {
		m.LastAt = other.LastAt
		if other.LastError != "" {
			m.LastError = other.LastError
		}
	}
}

type aggregateDocument struct {
	Version int                      `json:"version"`
	Bounds  []int64                  `json:"bounds_ms"`
	Days    map[string]*dayAggregate `json:"days"`
}

// ---------- 归档主体 ----------

type requestArchive struct {
	dir string

	// mu 保护 days 与 dirtyYears。聚合累加在每个请求的收尾路径上，
	// 只做内存操作，不做 IO。
	mu         sync.Mutex
	days       map[string]*dayAggregate
	dirtyYears map[int]bool
	since      int64

	queue  chan requestLogEntry
	stop   chan struct{}
	done   chan struct{}
	closed sync.Once

	// 明细文件的句柄与统计由 writer goroutine 独占，不需要锁。
	handle      *os.File
	handleDay   string
	handleBytes int64
	dropped     int64

	// lastErr 用于抑制重复的落盘错误日志。
	lastErrMu sync.Mutex
	lastErr   string
}

// newRequestArchive 打开归档目录并载入已有聚合。
//
// 返回值 error 只表示「目录不可用」，调用方应当记日志并降级为纯内存：
// 日志设施坏掉不能拖垮网关。
func newRequestArchive(dir string) (*requestArchive, error) {
	if dir == "" {
		return nil, fmt.Errorf("request archive directory is empty")
	}
	if err := os.MkdirAll(filepath.Join(dir, detailDirName), 0o700); err != nil {
		return nil, err
	}
	a := &requestArchive{
		dir:        dir,
		days:       map[string]*dayAggregate{},
		dirtyYears: map[int]bool{},
		queue:      make(chan requestLogEntry, detailQueueSize),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	if err := a.load(); err != nil {
		return nil, err
	}
	go a.writerLoop()
	return a, nil
}

func (a *requestArchive) aggregatePath(year int) string {
	return filepath.Join(a.dir, aggregateFilePrefix+strconv.Itoa(year)+aggregateFileSuffix)
}

func (a *requestArchive) load() error {
	entries, err := os.ReadDir(a.dir)
	if err != nil {
		return err
	}
	loaded := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, aggregateFilePrefix) || !strings.HasSuffix(name, aggregateFileSuffix) {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(a.dir, name))
		if err != nil {
			log.Printf("request_archive.load_failed file=%s error=%v", name, err)
			continue
		}
		var doc aggregateDocument
		if err := json.Unmarshal(raw, &doc); err != nil {
			log.Printf("request_archive.parse_failed file=%s error=%v", name, err)
			continue
		}
		if doc.Version > aggregateVersion {
			log.Printf("request_archive.version_skip file=%s version=%d", name, doc.Version)
			continue
		}
		for day, aggregate := range doc.Days {
			if aggregate == nil {
				continue
			}
			aggregate.ensure()
			a.days[day] = aggregate
			if ts, ok := parseDayKey(day); ok && (a.since == 0 || ts.Unix() < a.since) {
				a.since = ts.Unix()
			}
			loaded++
		}
	}
	if loaded > 0 {
		log.Printf("request_archive.loaded days=%d since=%s", loaded, time.Unix(a.since, 0).In(logTZ).Format("2006-01-02"))
	}
	return nil
}

// record 同步累加聚合，异步入队明细。调用方是请求收尾路径，
// 任何情况下都不能阻塞或 panic。
func (a *requestArchive) record(entry requestLogEntry) {
	if a == nil {
		return
	}
	at := time.UnixMilli(entry.At)
	day := dayKeyOf(at)
	a.mu.Lock()
	aggregate := a.days[day]
	if aggregate == nil {
		aggregate = &dayAggregate{}
		a.days[day] = aggregate
		if a.since == 0 || entry.At/1000 < a.since {
			a.since = entry.At / 1000
		}
	}
	aggregate.observe(entry)
	a.dirtyYears[at.In(logTZ).Year()] = true
	a.mu.Unlock()

	select {
	case a.queue <- entry:
	default:
		// 明细是尽力而为：宁可丢轨迹，也不让日志反压网关吞吐。
		atomic.AddInt64(&a.dropped, 1)
	}
}

func (a *requestArchive) droppedCount() int64 {
	return atomic.LoadInt64(&a.dropped)
}

// Close 排空队列、落盘并停止后台写入。可重复调用。
func (a *requestArchive) Close() {
	if a == nil {
		return
	}
	a.closed.Do(func() {
		close(a.stop)
		<-a.done
	})
}

func (a *requestArchive) writerLoop() {
	defer close(a.done)
	ticker := time.NewTicker(aggregateFlushEvery)
	defer ticker.Stop()
	for {
		select {
		case <-a.stop:
			// 排空已入队的明细再退出，避免重启丢掉最后几条。
			for {
				select {
				case entry := <-a.queue:
					a.appendDetail(entry)
				default:
					a.closeHandle()
					a.flushAggregates()
					return
				}
			}
		case entry := <-a.queue:
			a.appendDetail(entry)
		case <-ticker.C:
			a.flushAggregates()
			a.pruneDetails()
		}
	}
}

func (a *requestArchive) detailPath(day string) string {
	return filepath.Join(a.dir, detailDirName, day+".jsonl")
}

func (a *requestArchive) appendDetail(entry requestLogEntry) {
	day := dayKeyOf(time.UnixMilli(entry.At))
	line, err := json.Marshal(entry)
	if err != nil {
		log.Printf("request_archive.encode_failed error=%v", err)
		return
	}
	line = append(line, '\n')
	if a.handle == nil || a.handleDay != day {
		a.closeHandle()
		path := a.detailPath(day)
		handle, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			a.reportError(fmt.Sprintf("open %s: %v", filepath.Base(path), err))
			return
		}
		if info, statErr := handle.Stat(); statErr == nil {
			a.handleBytes = info.Size()
		}
		a.handle = handle
		a.handleDay = day
	}
	if a.handleBytes+int64(len(line)) > maxDetailFileBytes {
		// 到上限后停止写明细，但绝不丢聚合：账比轨迹重要。
		atomic.AddInt64(&a.dropped, 1)
		return
	}
	written, err := a.handle.Write(line)
	a.handleBytes += int64(written)
	if err != nil {
		a.reportError(fmt.Sprintf("write detail: %v", err))
		a.closeHandle()
	}
}

func (a *requestArchive) closeHandle() {
	if a.handle != nil {
		_ = a.handle.Close()
		a.handle = nil
	}
	a.handleDay = ""
	a.handleBytes = 0
}

// reportError 抑制重复的落盘错误：磁盘满时每个请求都会失败，
// 不抑制会把日志刷爆，掩盖真正的信息。
func (a *requestArchive) reportError(message string) {
	a.lastErrMu.Lock()
	defer a.lastErrMu.Unlock()
	if a.lastErr == message {
		return
	}
	a.lastErr = message
	log.Printf("request_archive.error %s", message)
}

// pruneDetails 删除超过保留窗口的明细文件。按文件名日期判断，
// 不依赖 mtime（备份还原会把 mtime 全改掉）。
func (a *requestArchive) pruneDetails() {
	entries, err := os.ReadDir(filepath.Join(a.dir, detailDirName))
	if err != nil {
		return
	}
	cutoff := time.Now().In(logTZ).AddDate(0, 0, -(detailRetentionDays - 1))
	cutoffDay := dayKeyOf(cutoff)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		day := strings.TrimSuffix(name, ".jsonl")
		if _, ok := parseDayKey(day); !ok {
			continue
		}
		if day < cutoffDay {
			if err := os.Remove(filepath.Join(a.dir, detailDirName, name)); err == nil {
				log.Printf("request_archive.pruned day=%s", day)
			}
		}
	}
}

// flushAggregates 只重写有变更的年份：历史年份一旦落盘就不再变，
// 每 30 秒重写全部年份会随运行年数线性放大写入量。
func (a *requestArchive) flushAggregates() {
	a.mu.Lock()
	if len(a.dirtyYears) == 0 {
		a.mu.Unlock()
		return
	}
	years := make([]int, 0, len(a.dirtyYears))
	for year := range a.dirtyYears {
		years = append(years, year)
	}
	sort.Ints(years)
	payload := make(map[int]aggregateDocument, len(years))
	for _, year := range years {
		days := map[string]*dayAggregate{}
		for day, aggregate := range a.days {
			// 用日期字符串前缀判断年份，避免再解析一次时间。
			if len(day) >= 4 && day[:4] == strconv.Itoa(year) {
				days[day] = aggregate
			}
		}
		payload[year] = aggregateDocument{Version: aggregateVersion, Bounds: append([]int64(nil), latencyBoundsMs...), Days: days}
	}
	a.dirtyYears = map[int]bool{}
	a.mu.Unlock()

	for _, year := range years {
		doc := payload[year]
		// 写文件时序列化可能与累加并发：这里仍然拿锁做一次快照拷贝，
		// 否则 map 并发读写会直接 panic。
		a.mu.Lock()
		snapshot := map[string]*dayAggregate{}
		for day, aggregate := range doc.Days {
			snapshot[day] = cloneDayAggregate(aggregate)
		}
		a.mu.Unlock()
		doc.Days = snapshot
		if err := writePrivateJSON(a.aggregatePath(year), doc); err != nil {
			a.reportError(fmt.Sprintf("write aggregates %d: %v", year, err))
			// 写失败要重新标脏，下个周期再试。
			a.mu.Lock()
			a.dirtyYears[year] = true
			a.mu.Unlock()
		}
	}
}

func cloneDayAggregate(in *dayAggregate) *dayAggregate {
	if in == nil {
		return nil
	}
	out := &dayAggregate{
		Requests: in.Requests,
		Success:  in.Success,
		Failed:   in.Failed,
		Tokens:   in.Tokens,
		Latency:  in.Latency,
		TTFT:     in.TTFT,
		Errors:   make(map[string]int64, len(in.Errors)),
		Models:   make(map[string]*modelDayAggregate, len(in.Models)),
		Accounts: make(map[string]*accountDayAggregate, len(in.Accounts)),
	}
	out.Latency.Buckets = append([]int64(nil), in.Latency.Buckets...)
	out.TTFT.Buckets = append([]int64(nil), in.TTFT.Buckets...)
	for code, count := range in.Errors {
		out.Errors[code] = count
	}
	for slug, model := range in.Models {
		clone := *model
		clone.Latency.Buckets = append([]int64(nil), model.Latency.Buckets...)
		clone.TTFT.Buckets = append([]int64(nil), model.TTFT.Buckets...)
		clone.Errors = make(map[string]int64, len(model.Errors))
		for code, count := range model.Errors {
			clone.Errors[code] = count
		}
		out.Models[slug] = &clone
	}
	for id, account := range in.Accounts {
		clone := *account
		out.Accounts[id] = &clone
	}
	return out
}

// ---------- 读取 ----------

// detailDays 返回当前保留的明细日期，从新到旧。
func (a *requestArchive) detailDays() []string {
	if a == nil {
		return nil
	}
	entries, err := os.ReadDir(filepath.Join(a.dir, detailDirName))
	if err != nil {
		return nil
	}
	days := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		day := strings.TrimSuffix(name, ".jsonl")
		if _, ok := parseDayKey(day); ok {
			days = append(days, day)
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(days)))
	return days
}

// detailPage 读取某天明细的一页。offset 从「最新一条」往回数，
// 返回时间倒序的条目与过滤后的总数。
func (a *requestArchive) detailPage(day string, limit, offset int, model string, onlyFailed bool) ([]requestLogEntry, int, error) {
	if a == nil {
		return nil, 0, fmt.Errorf("request archive is disabled")
	}
	if _, ok := parseDayKey(day); !ok {
		return nil, 0, fmt.Errorf("invalid day %q", day)
	}
	file, err := os.Open(a.detailPath(day))
	if err != nil {
		if os.IsNotExist(err) {
			return []requestLogEntry{}, 0, nil
		}
		return nil, 0, err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	matched := make([]requestLogEntry, 0, 256)
	scanned := 0
	for scanner.Scan() {
		scanned++
		if scanned > detailScanLineLimit {
			break
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var entry requestLogEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			// 半行（进程被杀）不该让整天不可读。
			continue
		}
		if model != "" && entry.Model != model {
			continue
		}
		if onlyFailed && entry.Status < 400 && entry.ErrorCode == "" {
			continue
		}
		matched = append(matched, entry)
	}
	if err := scanner.Err(); err != nil {
		return nil, 0, err
	}

	total := len(matched)
	if offset >= total {
		return []requestLogEntry{}, total, nil
	}
	end := total - offset
	start := end - limit
	if start < 0 {
		start = 0
	}
	page := make([]requestLogEntry, 0, end-start)
	for i := end - 1; i >= start; i-- {
		page = append(page, matched[i])
	}
	return page, total, nil
}

// tailDetail 从文件尾部按块倒着读，只解码最后 limit 行。
//
// 为什么不复用 detailPage：单日文件可以有几十万行，启动时全扫会白白
// 拖慢重启恢复，而回填只需要最后几百条。
func (a *requestArchive) tailDetail(day string, limit int) []requestLogEntry {
	file, err := os.Open(a.detailPath(day))
	if err != nil {
		return nil
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Size() == 0 {
		return nil
	}

	const chunkSize = 64 * 1024
	need := limit + 1
	var buf []byte
	offset := info.Size()
	for offset > 0 {
		size := int64(chunkSize)
		if offset < size {
			size = offset
		}
		offset -= size
		piece := make([]byte, size)
		if _, err := file.ReadAt(piece, offset); err != nil && err != io.EOF {
			return nil
		}
		buf = append(piece, buf...)
		if bytes.Count(buf, []byte{'\n'}) >= need {
			break
		}
	}

	lines := bytes.Split(buf, []byte{'\n'})
	// 从文件中部开始时首行是半行，丢掉。
	if offset > 0 && len(lines) > 0 {
		lines = lines[1:]
	}
	for len(lines) > 0 && len(lines[len(lines)-1]) == 0 {
		lines = lines[:len(lines)-1]
	}
	if len(lines) > limit {
		lines = lines[len(lines)-limit:]
	}
	entries := make([]requestLogEntry, 0, len(lines))
	for _, line := range lines {
		if len(line) == 0 {
			continue
		}
		var entry requestLogEntry
		if err := json.Unmarshal(line, &entry); err != nil {
			continue
		}
		entries = append(entries, entry)
	}
	return entries
}

// loadRecentDetails 把最近一天的尾部条目装回内存环形缓冲，
// 让面板重启后不是空白。只读最后一天：更早的数据面板按日期查文件。
func (a *requestArchive) loadRecentDetails(ring *requestLogRing, limit int) {
	if a == nil || ring == nil || limit <= 0 {
		return
	}
	days := a.detailDays()
	if len(days) == 0 {
		return
	}
	entries := a.tailDetail(days[0], limit)
	if len(entries) == 0 {
		return
	}
	// tailDetail 按文件正序返回，环形缓冲也按正序写入。
	for _, entry := range entries {
		ring.add(entry)
	}
}

// ---------- 汇总视图 ----------

type aggregateDayRow struct {
	Day       string      `json:"day"`
	Requests  int64       `json:"requests"`
	Success   int64       `json:"success"`
	Failed    int64       `json:"failed"`
	Tokens    usageTokens `json:"tokens"`
	P50Ms     float64     `json:"p50_ms"`
	P95Ms     float64     `json:"p95_ms"`
	AvgTTFTMs float64     `json:"avg_ttft_ms"`
}

type aggregateTotals struct {
	Requests    int64       `json:"requests"`
	Success     int64       `json:"success"`
	Failed      int64       `json:"failed"`
	SuccessRate float64     `json:"success_rate"`
	Tokens      usageTokens `json:"tokens"`
	P50Ms       float64     `json:"p50_ms"`
	P95Ms       float64     `json:"p95_ms"`
	AvgTTFTMs   float64     `json:"avg_ttft_ms"`
	Days        int         `json:"days"`
	FirstDay    string      `json:"first_day,omitempty"`
	LastDay     string      `json:"last_day,omitempty"`
}

type aggregateModelRow struct {
	Model       string  `json:"model"`
	Requests    int64   `json:"requests"`
	Success     int64   `json:"success"`
	Failed      int64   `json:"failed"`
	SuccessRate float64 `json:"success_rate"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
	AvgTTFTMs   float64 `json:"avg_ttft_ms"`
	TokensIn     int64   `json:"tokens_in"`
	TokensOut    int64   `json:"tokens_out"`
	TokensCached int64   `json:"tokens_cached"`
	LastError   string  `json:"last_error,omitempty"`
	LastAt      int64   `json:"last_at"`
}

type aggregateAccountRow struct {
	Account     string      `json:"account"`
	Requests    int64       `json:"requests"`
	Success     int64       `json:"success"`
	Failed      int64       `json:"failed"`
	SuccessRate float64     `json:"success_rate"`
	AvgLatency  float64     `json:"avg_latency_ms"`
	Tokens      usageTokens `json:"tokens"`
}

type aggregateSummary struct {
	Days     []aggregateDayRow     `json:"days"`
	Totals   aggregateTotals       `json:"totals"`
	Models   []aggregateModelRow   `json:"models"`
	Accounts []aggregateAccountRow `json:"accounts"`
}

// summarize 汇总最近 days 天（0 表示全部）。
func (a *requestArchive) summarize(now time.Time, days int) aggregateSummary {
	summary := aggregateSummary{Days: []aggregateDayRow{}, Models: []aggregateModelRow{}, Accounts: []aggregateAccountRow{}}
	if a == nil {
		return summary
	}
	var cutoff string
	if days > 0 {
		cutoff = dayKeyOf(now.AddDate(0, 0, -(days - 1)))
	}

	a.mu.Lock()
	keys := make([]string, 0, len(a.days))
	for day := range a.days {
		if cutoff != "" && day < cutoff {
			continue
		}
		keys = append(keys, day)
	}
	sort.Strings(keys)
	aggregates := make([]*dayAggregate, 0, len(keys))
	for _, day := range keys {
		aggregates = append(aggregates, a.days[day])
	}
	// 锁内深拷贝：聚合在请求路径上持续变化，不能拿指针出门。
	copied := make([]*dayAggregate, 0, len(aggregates))
	for _, aggregate := range aggregates {
		copied = append(copied, cloneDayAggregate(aggregate))
	}
	a.mu.Unlock()

	var totalLatency, totalTTFT latencyHistogram
	models := map[string]*modelDayAggregate{}
	accounts := map[string]*accountDayAggregate{}

	for i, aggregate := range copied {
		day := keys[i]
		summary.Totals.Requests += aggregate.Requests
		summary.Totals.Success += aggregate.Success
		summary.Totals.Failed += aggregate.Failed
		summary.Totals.Tokens.add(aggregate.Tokens)
		totalLatency.merge(aggregate.Latency)
		totalTTFT.merge(aggregate.TTFT)
		summary.Days = append(summary.Days, aggregateDayRow{
			Day:       day,
			Requests:  aggregate.Requests,
			Success:   aggregate.Success,
			Failed:    aggregate.Failed,
			Tokens:    aggregate.Tokens,
			P50Ms:     aggregate.Latency.quantile(0.50),
			P95Ms:     aggregate.Latency.quantile(0.95),
			AvgTTFTMs: aggregate.TTFT.average(),
		})
		for slug, model := range aggregate.Models {
			merged := models[slug]
			if merged == nil {
				merged = &modelDayAggregate{}
				models[slug] = merged
			}
			merged.mergeFrom(model)
		}
		for id, account := range aggregate.Accounts {
			merged := accounts[id]
			if merged == nil {
				merged = &accountDayAggregate{}
				accounts[id] = merged
			}
			merged.Requests += account.Requests
			merged.Success += account.Success
			merged.Failed += account.Failed
			merged.Tokens.add(account.Tokens)
			merged.Latency.Sum += account.Latency.Sum
			merged.Latency.Count += account.Latency.Count
		}
	}

	summary.Totals.Days = len(copied)
	if len(copied) > 0 {
		summary.Totals.FirstDay = keys[0]
		summary.Totals.LastDay = keys[len(keys)-1]
	}
	if summary.Totals.Requests > 0 {
		summary.Totals.SuccessRate = float64(summary.Totals.Success) / float64(summary.Totals.Requests)
	}
	summary.Totals.P50Ms = totalLatency.quantile(0.50)
	summary.Totals.P95Ms = totalLatency.quantile(0.95)
	summary.Totals.AvgTTFTMs = totalTTFT.average()

	for slug, model := range models {
		row := aggregateModelRow{
			Model:     slug,
			Requests:  model.Requests,
			Success:   model.Success,
			Failed:    model.Failed,
			P50Ms:     model.Latency.quantile(0.50),
			P95Ms:     model.Latency.quantile(0.95),
			AvgTTFTMs: model.TTFT.average(),
			TokensIn:     model.Tokens.Input,
			TokensOut:    model.Tokens.Output,
			TokensCached: model.Tokens.Cached,
			LastError: model.LastError,
			LastAt:    model.LastAt,
		}
		if row.Requests > 0 {
			row.SuccessRate = float64(row.Success) / float64(row.Requests)
		}
		summary.Models = append(summary.Models, row)
	}
	sort.Slice(summary.Models, func(i, j int) bool {
		if summary.Models[i].Requests != summary.Models[j].Requests {
			return summary.Models[i].Requests > summary.Models[j].Requests
		}
		return summary.Models[i].Model < summary.Models[j].Model
	})

	for id, account := range accounts {
		row := aggregateAccountRow{
			Account:    id,
			Requests:   account.Requests,
			Success:    account.Success,
			Failed:     account.Failed,
			AvgLatency: account.Latency.average(),
			Tokens:     account.Tokens,
		}
		if row.Requests > 0 {
			row.SuccessRate = float64(row.Success) / float64(row.Requests)
		}
		summary.Accounts = append(summary.Accounts, row)
	}
	sort.Slice(summary.Accounts, func(i, j int) bool {
		if summary.Accounts[i].Requests != summary.Accounts[j].Requests {
			return summary.Accounts[i].Requests > summary.Accounts[j].Requests
		}
		return summary.Accounts[i].Account < summary.Accounts[j].Account
	})
	return summary
}

package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

// accountsFileVersion 是 accounts.json 的结构版本。加载时低于当前版本的数据
// 会被就地升级；高于当前版本则拒绝加载，避免新版本写的字段被旧版本静默丢弃。
const accountsFileVersion = 1

const usageFileVersion = 1

// poolStore 负责两个 JSON 文件的原子读写。
//
// 为什么用 JSON 而不是数据库：池规模在百级，全量重写一次只有几十 KB；
// 而引入 SQLite 会破坏「单二进制 + 零新依赖」的交付形态。原子写用
// 临时文件 + rename，与现有 auth.json 的刷新写回保持同一套口径。
type poolStore struct {
	accountsPath string
	usagePath    string

	// writeMu 串行化落盘。池的状态由 pool.mu 保护，这里只保护文件本身，
	// 因此不与调度锁竞争。
	writeMu sync.Mutex
}

func newPoolStore(accountsPath, usagePath string) *poolStore {
	return &poolStore{
		accountsPath: expandHome(accountsPath),
		usagePath:    expandHome(usagePath),
	}
}

func (s *poolStore) accountsExists() bool {
	_, err := os.Stat(s.accountsPath)
	return err == nil
}

// ---------- accounts.json ----------

type accountsDocument struct {
	Version  int                `json:"version"`
	Accounts []persistedAccount `json:"accounts"`
}

// persistedAccount 是 account 的落盘投影。运行时的健康状态、并发计数、
// 锁原语一律不落盘：它们是瞬时事实，重启后由 Enabled + 首次探活重建。
type persistedAccount struct {
	ID           string         `json:"id"`
	Label        string         `json:"label,omitempty"`
	AccountID    string         `json:"account_id,omitempty"`
	Email        string         `json:"email,omitempty"`
	PlanType     string         `json:"plan_type,omitempty"`
	AccessToken  string         `json:"access_token"`
	RefreshToken string         `json:"refresh_token,omitempty"`
	IDToken      string         `json:"id_token,omitempty"`
	ExpiresAt    int64          `json:"expires_at"`
	Enabled      bool           `json:"enabled"`
	CreatedAt    int64          `json:"created_at"`
	UpdatedAt    int64          `json:"updated_at"`
	Quota        *quotaSnapshot `json:"quota,omitempty"`
}

func (a *account) persisted() persistedAccount {
	return persistedAccount{
		ID:           a.ID,
		Label:        a.Label,
		AccountID:    a.AccountID,
		Email:        a.Email,
		PlanType:     a.PlanType,
		AccessToken:  a.AccessToken,
		RefreshToken: a.RefreshToken,
		IDToken:      a.IDToken,
		ExpiresAt:    a.ExpiresAt,
		Enabled:      a.Enabled,
		CreatedAt:    a.CreatedAt,
		UpdatedAt:    a.UpdatedAt,
		Quota:        a.Quota,
	}
}

func (p persistedAccount) account() *account {
	return &account{
		ID:           p.ID,
		Label:        p.Label,
		AccountID:    p.AccountID,
		Email:        p.Email,
		PlanType:     p.PlanType,
		AccessToken:  p.AccessToken,
		RefreshToken: p.RefreshToken,
		IDToken:      p.IDToken,
		ExpiresAt:    p.ExpiresAt,
		Enabled:      p.Enabled,
		CreatedAt:    p.CreatedAt,
		UpdatedAt:    p.UpdatedAt,
		Quota:        p.Quota,
	}
}

// loadAccounts 读取并校验凭据文件。
//
// 权限位强校验：该文件内含 refresh_token，等价于账号所有权。非 0600 时
// 拒绝启动而不是自动 chmod —— 静默修权限会掩盖部署错误，让一份被其他用户
// 读过的凭据继续服役。
func (s *poolStore) loadAccounts() ([]*account, error) {
	info, err := os.Stat(s.accountsPath)
	if err != nil {
		return nil, err
	}
	if err := checkPrivateFileMode(s.accountsPath, info); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.accountsPath)
	if err != nil {
		return nil, err
	}
	var doc accountsDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", s.accountsPath, err)
	}
	if doc.Version > accountsFileVersion {
		return nil, fmt.Errorf("%s has version %d, newer than supported %d", s.accountsPath, doc.Version, accountsFileVersion)
	}
	accounts := make([]*account, 0, len(doc.Accounts))
	for _, item := range doc.Accounts {
		acc := item.account()
		if strings.TrimSpace(acc.AccessToken) == "" {
			continue
		}
		if acc.ID == "" {
			acc.ID = firstNonEmpty(acc.AccountID, shortHash(firstNonEmpty(acc.Email, acc.AccessToken)))
		}
		accounts = append(accounts, acc)
	}
	return accounts, nil
}

// checkPrivateFileMode 只对类 Unix 生效。Windows 的 stat 不返回真实 ACL，
// 一律报 0666，若照搬该规则会让 Windows 部署永远无法启动。
func checkPrivateFileMode(path string, info os.FileInfo) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		return fmt.Errorf(
			"%s is readable by other users (mode %04o); run `chmod 600 %s` and restart",
			path, mode, path,
		)
	}
	return nil
}

func (s *poolStore) saveAccounts(accounts []*account) error {
	doc := accountsDocument{Version: accountsFileVersion, Accounts: make([]persistedAccount, 0, len(accounts))}
	for _, acc := range accounts {
		doc.Accounts = append(doc.Accounts, acc.persisted())
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return writePrivateJSON(s.accountsPath, doc)
}

// ---------- usage.json ----------

type usageDocument struct {
	Version int         `json:"version"`
	State   *usageState `json:"state"`
}

func (s *poolStore) loadUsage() (*usageState, error) {
	data, err := os.ReadFile(s.usagePath)
	if os.IsNotExist(err) {
		return newUsageState(), nil
	}
	if err != nil {
		return nil, err
	}
	var doc usageDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", s.usagePath, err)
	}
	if doc.Version > usageFileVersion {
		return nil, fmt.Errorf("%s has version %d, newer than supported %d", s.usagePath, doc.Version, usageFileVersion)
	}
	if doc.State == nil {
		return newUsageState(), nil
	}
	doc.State.normalize()
	return doc.State, nil
}

func (s *poolStore) saveUsage(state *usageState) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return writePrivateJSON(s.usagePath, usageDocument{Version: usageFileVersion, State: state})
}

// writePrivateJSON 用「同目录临时文件 + fsync + rename」完成原子替换。
// rename 在同一文件系统内是原子的，因此进程崩溃时磁盘上要么是旧版本、
// 要么是新版本，绝不会是半截 JSON。
func writePrivateJSON(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	defer func() {
		// 成功 rename 后该文件已不存在，这里的删除只在失败路径生效。
		_ = os.Remove(tempName)
	}()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(tempName, path)
}

// ---------- 加号 ----------

// addAccountInput 是单个加号的入参。支持两种形态：
// 原始 JSON 文本（面板粘贴）或已解析的对象（API 调用方）。
type addAccountInput struct {
	AuthJSON     map[string]any
	AuthJSONText string
	Label        string
}

func (i addAccountInput) document() ([]byte, error) {
	if strings.TrimSpace(i.AuthJSONText) != "" {
		return []byte(i.AuthJSONText), nil
	}
	if i.AuthJSON != nil {
		return json.Marshal(i.AuthJSON)
	}
	return nil, errors.New("missing auth_json")
}

// accountAddStatus 是批量加号中单条的结果。
type accountAddStatus string

const (
	accountAddOK      accountAddStatus = "added"
	accountAddSkipped accountAddStatus = "skipped"
	accountAddFailed  accountAddStatus = "failed"
)

type accountAddResult struct {
	Index   int              `json:"index"`
	Status  accountAddStatus `json:"status"`
	ID      string           `json:"id,omitempty"`
	Reason  string           `json:"reason,omitempty"`
	Message string           `json:"message,omitempty"`
}

// addAccounts 逐条处理加号请求。任何单条失败都不影响其他条目，
// 整体仍返回 200，由 results 逐条说明。
func (p *accountPool) addAccounts(inputs []addAccountInput) []accountAddResult {
	results := make([]accountAddResult, 0, len(inputs))
	added := 0
	for index, input := range inputs {
		result := p.addOne(input, index)
		if result.Status == accountAddOK {
			added++
		}
		results = append(results, result)
	}
	if added > 0 {
		p.persistAccounts()
	}
	return results
}

func (p *accountPool) addOne(input addAccountInput, index int) accountAddResult {
	raw, err := input.document()
	if err != nil {
		return accountAddResult{Index: index, Status: accountAddFailed, Reason: "missing_auth_json"}
	}
	acc, err := accountFromAuthJSON(raw)
	if err != nil {
		return accountAddResult{Index: index, Status: accountAddFailed, Reason: authFailureCode(err), Message: redactSensitive(err.Error())}
	}
	acc.Label = strings.TrimSpace(input.Label)
	if acc.Label == "" {
		acc.Label = acc.Email
	}
	if err := p.add(acc); err != nil {
		if errors.Is(err, errDuplicateAccount) {
			return accountAddResult{Index: index, Status: accountAddSkipped, Reason: "duplicate_account_id", ID: acc.ID}
		}
		return accountAddResult{Index: index, Status: accountAddFailed, Reason: "invalid_account", Message: redactSensitive(err.Error()), ID: acc.ID}
	}
	// 加号后立即异步拉一次额度，回填 plan_type 与窗口。失败不阻断加号，
	// 面板会显示 quota_pending。
	p.logEvent("account_add", acc.ID, "plan="+acc.PlanType)
	go p.refreshQuota(acc, true)
	return accountAddResult{Index: index, Status: accountAddOK, ID: acc.ID}
}

// ---------- 持久化编排 ----------

// setStore 挂载持久层。未挂载时池是纯内存的，用于测试与 pool.enabled=false 的
// 兼容路径。
func (p *accountPool) setStore(store *poolStore) {
	p.mu.Lock()
	p.store = store
	p.mu.Unlock()
}

// loadFromStore 在启动时恢复账号与用量。文件不存在不是错误：
// 首次部署时池为空，由 preflight 决定是否从 auth.json 导入。
func (p *accountPool) loadFromStore(store *poolStore) error {
	accounts, err := store.loadAccounts()
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	now := p.now()
	p.mu.Lock()
	for _, acc := range accounts {
		if acc.CreatedAt == 0 {
			acc.CreatedAt = now.Unix()
		}
		// 恢复时把所有账号视为「未知」健康状态：配额快照会被复用，
		// 但冷却/探测位这类运行时事实必须重新建立。
		acc.health = healthUnknown
		if p.index[acc.ID] != nil {
			continue
		}
		p.accounts = append(p.accounts, acc)
		p.index[acc.ID] = acc
	}
	p.store = store
	p.mu.Unlock()

	usage, usageErr := store.loadUsage()
	if usageErr == nil && usage != nil {
		p.usage.replace(usage)
	}
	return nil
}

// persistAccounts 落盘当前账号快照。它在锁内复制、锁外写盘，
// 因此不会把磁盘 IO 抖动的代价加给调度路径。
func (p *accountPool) persistAccounts() {
	p.mu.RLock()
	store := p.store
	accounts := append([]*account(nil), p.accounts...)
	p.mu.RUnlock()
	if store == nil {
		return
	}
	if err := store.saveAccounts(accounts); err != nil {
		p.logEvent("persist_error", "", "save accounts: "+redactSensitive(err.Error()))
		return
	}
}

// persistUsage 把用量计数器落盘。由周期 flusher 与进程退出调用。
func (p *accountPool) persistUsage() {
	p.mu.RLock()
	store := p.store
	p.mu.RUnlock()
	if store == nil {
		return
	}
	if err := store.saveUsage(p.usage.snapshot()); err != nil {
		p.logEvent("persist_error", "", "save usage: "+redactSensitive(err.Error()))
	}
}

// pruneOrphanUsage 清理已删除账号的用量记录，避免 usage.json 无限增长。
func (p *accountPool) pruneOrphanUsage() {
	p.mu.RLock()
	keep := make(map[string]bool, len(p.accounts))
	for _, acc := range p.accounts {
		keep[acc.ID] = true
	}
	p.mu.RUnlock()
	p.usage.prune(keep)
}

// sortedAccountIDs 只用于测试与诊断输出的稳定排序。
func sortedAccountIDs(accounts []*account) []string {
	ids := make([]string, 0, len(accounts))
	for _, acc := range accounts {
		ids = append(ids, acc.ID)
	}
	sort.Strings(ids)
	return ids
}

// quotaExpired 判断快照是否已超过可用于门禁的新鲜期。
func quotaExpired(snapshot *quotaSnapshot, now time.Time, ttl time.Duration) bool {
	if snapshot == nil || snapshot.FetchedAt.IsZero() {
		return true
	}
	return now.Sub(snapshot.FetchedAt) > ttl
}

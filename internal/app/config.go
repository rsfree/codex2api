package app

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
)

const (
	defaultHost        = "127.0.0.1"
	defaultPort        = 18080
	defaultModel       = "gpt-5.6-luna"
	defaultBackendURL  = "https://chatgpt.com/backend-api/codex"
	defaultClient      = "1.0.0"
	defaultMaxStored   = 1000
	defaultConcurrency = 10
	defaultMaxRetries  = 2
)

type config struct {
	Host          string
	Port          int
	Model         string
	BackendURL    string
	ClientVersion string
	AuthJSON      string
	APIKey        string
	Timeout       time.Duration
	MaxStored     int
	Concurrency   int
	MaxRetries    int
	Verbose       bool
	DropParams    []string
	StateDir      string
	PIDFile       string
	LogFile       string
	StopTimeout   time.Duration
	Pool          poolOptions

	retryBaseDelay time.Duration
}

// poolOptions 是 [pool] 配置段。默认全部关闭，避免升级后行为突变；
// config-generate 产出的模板显式写 enabled = true。
type poolOptions struct {
	Enabled               bool
	AccountsFile          string
	UsageFile             string
	StickyTTL             time.Duration
	StickyMaxEntries      int
	MaxAccountAttempts    int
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
	AdminToken            string
}

func defaultPoolOptions() poolOptions {
	stateDir := defaultStateDir()
	// 池文件单独放 pool 子目录：既让「删池/搬池」是一个目录操作，也避免和
	// daemon 的 pid/log 混在同一层。
	poolDir := filepath.Join(stateDir, "pool")
	return poolOptions{
		Enabled:               false,
		AccountsFile:          filepath.Join(poolDir, "accounts.json"),
		UsageFile:             filepath.Join(poolDir, "usage.json"),
		StickyTTL:             30 * time.Minute,
		StickyMaxEntries:      10000,
		MaxAccountAttempts:    3,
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

// poolConfigFrom 把配置段转成池运行参数。
func poolConfigFrom(options poolOptions) poolConfig {
	return poolConfig{
		StickyTTL:             options.StickyTTL,
		StickyMaxEntries:      options.StickyMaxEntries,
		MaxAttempts:           options.MaxAccountAttempts,
		MaxAccountConcurrency: options.MaxAccountConcurrency,
		FailureThreshold:      options.FailureThreshold,
		CooldownBase:          options.CooldownBase,
		CooldownMax:           options.CooldownMax,
		QuotaCooldown:         options.QuotaCooldown,
		QuotaEnabled:          options.QuotaEnabled,
		QuotaTTL:              options.QuotaTTL,
		QuotaStaleTTL:         options.QuotaStaleTTL,
		QuotaInterval:         options.QuotaInterval,
		ProbeEnabled:          options.ProbeEnabled,
		ProbeInterval:         options.ProbeInterval,
	}
}

func defaultConfig() config {
	home, _ := os.UserHomeDir()
	auth := filepath.Join(home, ".codex", "auth.json")
	return config{
		Host: defaultHost, Port: defaultPort, Model: defaultModel,
		BackendURL: defaultBackendURL, ClientVersion: defaultClient, AuthJSON: auth,
		Timeout: 300 * time.Second, MaxStored: defaultMaxStored, Concurrency: defaultConcurrency,
		MaxRetries: defaultMaxRetries, retryBaseDelay: retryBaseDelay,
		StateDir: defaultStateDir(), StopTimeout: 10 * time.Second,
		Pool: defaultPoolOptions(),
	}
}

func (c *config) applyEnvironment() {
	c.Host = envString("OPENAI_VIA_CODEX_HOST", c.Host)
	c.Port = envInt("OPENAI_VIA_CODEX_PORT", c.Port)
	c.Model = envString("OPENAI_VIA_CODEX_DEFAULT_MODEL", c.Model)
	c.BackendURL = strings.TrimRight(envString("OPENAI_VIA_CODEX_BACKEND_BASE_URL", c.BackendURL), "/")
	c.ClientVersion = envString("OPENAI_VIA_CODEX_CLIENT_VERSION", c.ClientVersion)
	c.AuthJSON = envString("OPENAI_VIA_CODEX_AUTH_JSON", c.AuthJSON)
	c.APIKey = strings.TrimSpace(envString("OPENAI_VIA_CODEX_API_KEY", c.APIKey))
	c.Timeout = time.Duration(envFloat("OPENAI_VIA_CODEX_TIMEOUT", c.Timeout.Seconds()) * float64(time.Second))
	c.MaxStored = envInt("OPENAI_VIA_CODEX_MAX_STORED_ITEMS", c.MaxStored)
	c.Concurrency = envInt("OPENAI_VIA_CODEX_MAX_CONCURRENT_REQUESTS", c.Concurrency)
	c.MaxRetries = envInt("OPENAI_VIA_CODEX_MAX_RETRIES", c.MaxRetries)
	c.Verbose = envBool("OPENAI_VIA_CODEX_VERBOSE", c.Verbose)
	c.StateDir = envString("OPENAI_VIA_CODEX_STATE_DIR", c.StateDir)
	c.PIDFile = envString("OPENAI_VIA_CODEX_PID_FILE", c.PIDFile)
	c.LogFile = envString("OPENAI_VIA_CODEX_LOG_FILE", c.LogFile)
	c.StopTimeout = time.Duration(envFloat("OPENAI_VIA_CODEX_STOP_TIMEOUT", c.StopTimeout.Seconds()) * float64(time.Second))

	c.Pool.Enabled = envBool("OPENAI_VIA_CODEX_POOL_ENABLED", c.Pool.Enabled)
	c.Pool.AccountsFile = envString("OPENAI_VIA_CODEX_POOL_ACCOUNTS_FILE", c.Pool.AccountsFile)
	c.Pool.UsageFile = envString("OPENAI_VIA_CODEX_POOL_USAGE_FILE", c.Pool.UsageFile)
	c.Pool.StickyTTL = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_STICKY_TTL", c.Pool.StickyTTL.Seconds()) * float64(time.Second))
	c.Pool.StickyMaxEntries = envInt("OPENAI_VIA_CODEX_POOL_STICKY_MAX_ENTRIES", c.Pool.StickyMaxEntries)
	c.Pool.MaxAccountAttempts = envInt("OPENAI_VIA_CODEX_POOL_MAX_ACCOUNT_ATTEMPTS", c.Pool.MaxAccountAttempts)
	c.Pool.MaxAccountConcurrency = envInt("OPENAI_VIA_CODEX_POOL_MAX_ACCOUNT_CONCURRENCY", c.Pool.MaxAccountConcurrency)
	c.Pool.FailureThreshold = envInt("OPENAI_VIA_CODEX_POOL_FAILURE_THRESHOLD", c.Pool.FailureThreshold)
	c.Pool.CooldownBase = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_COOLDOWN_BASE", c.Pool.CooldownBase.Seconds()) * float64(time.Second))
	c.Pool.CooldownMax = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_COOLDOWN_MAX", c.Pool.CooldownMax.Seconds()) * float64(time.Second))
	c.Pool.QuotaCooldown = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_QUOTA_COOLDOWN", c.Pool.QuotaCooldown.Seconds()) * float64(time.Second))
	c.Pool.QuotaEnabled = envBool("OPENAI_VIA_CODEX_POOL_QUOTA_ENABLED", c.Pool.QuotaEnabled)
	c.Pool.QuotaTTL = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_QUOTA_TTL", c.Pool.QuotaTTL.Seconds()) * float64(time.Second))
	c.Pool.QuotaStaleTTL = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_QUOTA_STALE_TTL", c.Pool.QuotaStaleTTL.Seconds()) * float64(time.Second))
	c.Pool.QuotaInterval = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_QUOTA_INTERVAL", c.Pool.QuotaInterval.Seconds()) * float64(time.Second))
	c.Pool.ProbeEnabled = envBool("OPENAI_VIA_CODEX_POOL_PROBE_ENABLED", c.Pool.ProbeEnabled)
	c.Pool.ProbeInterval = time.Duration(envFloat("OPENAI_VIA_CODEX_POOL_PROBE_INTERVAL", c.Pool.ProbeInterval.Seconds()) * float64(time.Second))
	c.Pool.AdminToken = strings.TrimSpace(envString("OPENAI_VIA_CODEX_POOL_ADMIN_TOKEN", c.Pool.AdminToken))
}

func Run(args []string, version string) error {
	if len(args) == 1 && args[0] == "--version" {
		fmt.Println(version)
		return nil
	}
	command := "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		command, args = args[0], args[1:]
	}
	if command == "config-generate" {
		return runConfigGenerate(args)
	}
	if command == "start" || command == "stop" || command == "status" {
		return runDaemonCommand(command, args)
	}
	if command != "serve" && command != "daemon-run" {
		return fmt.Errorf("unsupported command %q (supported: serve, start, stop, status, config-generate)", command)
	}
	cfg, configPath, err := loadResolvedConfig(args)
	if err != nil {
		return err
	}
	fs := flag.NewFlagSet("openai-api-server-via-codex", flag.ContinueOnError)
	fs.StringVar(&configPath, "config", configPath, "configuration file path")
	fs.StringVar(&cfg.Host, "host", cfg.Host, "server bind host")
	fs.IntVar(&cfg.Port, "port", cfg.Port, "server bind port")
	fs.StringVar(&cfg.Model, "default-model", cfg.Model, "default model")
	fs.StringVar(&cfg.BackendURL, "backend-base-url", cfg.BackendURL, "Codex backend base URL")
	fs.StringVar(&cfg.ClientVersion, "client-version", cfg.ClientVersion, "client version header")
	fs.StringVar(&cfg.AuthJSON, "auth-json", cfg.AuthJSON, "Codex auth.json path")
	fs.StringVar(&cfg.APIKey, "api-key", cfg.APIKey, "incoming API key")
	timeout := cfg.Timeout.Seconds()
	fs.Float64Var(&timeout, "timeout", timeout, "backend timeout seconds; streams apply it between events")
	fs.IntVar(&cfg.MaxStored, "max-stored-items", cfg.MaxStored, "maximum in-memory stored items")
	fs.IntVar(&cfg.Concurrency, "max-concurrent-requests", cfg.Concurrency, "maximum Codex requests")
	fs.IntVar(&cfg.MaxRetries, "max-retries", cfg.MaxRetries, "retries for transient Codex failures before any output; 0 disables")
	fs.BoolVar(&cfg.Verbose, "verbose", cfg.Verbose, "verbose logging")
	stopTimeout := cfg.StopTimeout.Seconds()
	if command == "daemon-run" {
		fs.Float64Var(&stopTimeout, "stop-timeout", stopTimeout, "seconds to wait before force kill")
	}
	var dropParams string
	fs.StringVar(&dropParams, "drop-params", "", "comma-separated downstream parameters to drop")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	minimumPort := 0
	if command == "daemon-run" {
		minimumPort = 1
	}
	if cfg.MaxStored < 0 || cfg.Concurrency < 0 || cfg.MaxRetries < 0 || cfg.Port < minimumPort || cfg.Port > 65535 || timeout <= 0 || stopTimeout <= 0 {
		return errors.New("port, timeout, max-stored-items, max-concurrent-requests, max-retries, or stop-timeout is invalid")
	}
	cfg.Timeout = time.Duration(timeout * float64(time.Second))
	cfg.StopTimeout = time.Duration(stopTimeout * float64(time.Second))
	if dropParams != "" {
		for _, value := range strings.Split(dropParams, ",") {
			if value = strings.TrimSpace(value); value != "" {
				cfg.DropParams = append(cfg.DropParams, value)
			}
		}
	}
	if command == "daemon-run" {
		return runSupervised(cfg, version)
	}
	return serve(cfg, version)
}

func loadResolvedConfig(args []string) (config, string, error) {
	cfg := defaultConfig()
	configPath := configPathFromArgs(args)
	if configPath == "" {
		configPath = os.Getenv("OPENAI_VIA_CODEX_CONFIG")
	}
	if configPath == "" {
		home, _ := os.UserHomeDir()
		configPath = filepath.Join(home, ".config", "openai-api-server-via-codex", "config.toml")
	}
	if err := cfg.applyConfigFile(configPath); err != nil {
		return config{}, "", err
	}
	cfg.applyEnvironment()
	cfg.rebasePoolPaths()
	return cfg, configPath, nil
}

// rebasePoolPaths 让池文件跟随最终确定的状态目录。
//
// 池路径的默认值是在 defaultConfig() 里按 HOME 算出来的，那时
// OPENAI_VIA_CODEX_STATE_DIR 与 daemon.state_dir 都还没生效。若不重算，
// 把状态目录指到卷上（容器里的 /data）会得到「进程用 /data、池文件仍写
// 在家目录」的结果——卷里永远是空的，容器一重建账号就没了。
//
// 只重算仍是默认值的那一项：用户显式配了 *_file 就尊重用户的选择。
func (c *config) rebasePoolPaths() {
	base := defaultPoolOptions()
	poolDir := filepath.Join(c.StateDir, "pool")
	if c.Pool.AccountsFile == base.AccountsFile {
		c.Pool.AccountsFile = filepath.Join(poolDir, "accounts.json")
	}
	if c.Pool.UsageFile == base.UsageFile {
		c.Pool.UsageFile = filepath.Join(poolDir, "usage.json")
	}
}

func runConfigGenerate(args []string) error {
	fs := flag.NewFlagSet("config-generate", flag.ContinueOnError)
	stdout := fs.Bool("stdout", false, "print configuration")
	path := fs.String("config", "", "configuration path")
	force := fs.Bool("force", false, "overwrite")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	text := defaultConfigTOML()
	if *stdout {
		fmt.Print(text)
		return nil
	}
	if *path == "" {
		home, _ := os.UserHomeDir()
		*path = filepath.Join(home, ".config", "openai-api-server-via-codex", "config.toml")
	}
	if !*force {
		if _, err := os.Stat(*path); err == nil {
			return fmt.Errorf("configuration already exists at %s", *path)
		}
	}
	if err := os.MkdirAll(filepath.Dir(*path), 0700); err != nil {
		return err
	}
	return os.WriteFile(*path, []byte(text), 0600)
}

func defaultConfigTOML() string {
	pool := defaultPoolOptions()
	return fmt.Sprintf(`[server]
host = %q
port = %d
default_model = %q
timeout = 300.0
verbose = false
max_stored_items = %d
max_concurrent_requests = %d
max_retries = %d

[codex]
auth_json = "~/.codex/auth.json"
backend_base_url = %q
client_version = %q

[compat]
drop_params = []

[daemon]
state_dir = %q
stop_timeout = 10.0

[pool]
# 号池默认关闭；改成 true 后必须配 admin_token，或确保只有 loopback 能访问 /admin。
enabled = false
accounts_file = %q
usage_file = %q
sticky_ttl = %.1f
sticky_max_entries = %d
max_account_attempts = %d
max_account_concurrency = %d
failure_threshold = %d
cooldown_base = %.1f
cooldown_max = %.1f
quota_cooldown = %.1f
quota_enabled = true
quota_ttl = %.1f
quota_stale_ttl = %.1f
quota_interval = %.1f
probe_enabled = true
probe_interval = %.1f
admin_token = ""
`, defaultHost, defaultPort, defaultModel, defaultMaxStored, defaultConcurrency, defaultMaxRetries,
		defaultBackendURL, defaultClient, defaultStateDir(),
		pool.AccountsFile, pool.UsageFile, pool.StickyTTL.Seconds(), pool.StickyMaxEntries,
		pool.MaxAccountAttempts, pool.MaxAccountConcurrency, pool.FailureThreshold,
		pool.CooldownBase.Seconds(), pool.CooldownMax.Seconds(), pool.QuotaCooldown.Seconds(),
		pool.QuotaTTL.Seconds(), pool.QuotaStaleTTL.Seconds(), pool.QuotaInterval.Seconds(),
		pool.ProbeInterval.Seconds())
}

func defaultStateDir() string {
	if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
		return filepath.Join(xdg, "openai-api-server-via-codex", "run")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config", "openai-api-server-via-codex", "run")
}

func configPathFromArgs(args []string) string {
	for i, arg := range args {
		if arg == "--config" && i+1 < len(args) {
			return args[i+1]
		}
		if strings.HasPrefix(arg, "--config=") {
			return strings.TrimPrefix(arg, "--config=")
		}
	}
	return ""
}

func (c *config) applyConfigFile(path string) error {
	data, err := os.ReadFile(expandHome(path))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read config %s: %w", path, err)
	}
	var file configFile
	if err := toml.Unmarshal(data, &file); err != nil {
		return fmt.Errorf("parse config %s: %w", path, err)
	}
	for _, name := range file.Compat.DropParams {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("parse config %s: compat.drop_params must contain non-empty strings", path)
		}
	}
	file.apply(c)
	return nil
}

type configFile struct {
	Server struct {
		Host                  *string  `toml:"host"`
		Port                  *int     `toml:"port"`
		DefaultModel          *string  `toml:"default_model"`
		Timeout               *float64 `toml:"timeout"`
		Verbose               *bool    `toml:"verbose"`
		MaxStoredItems        *int     `toml:"max_stored_items"`
		MaxConcurrentRequests *int     `toml:"max_concurrent_requests"`
		MaxRetries            *int     `toml:"max_retries"`
		APIKey                *string  `toml:"api_key"`
	} `toml:"server"`
	Codex struct {
		AuthJSON       *string `toml:"auth_json"`
		BackendBaseURL *string `toml:"backend_base_url"`
		ClientVersion  *string `toml:"client_version"`
	} `toml:"codex"`
	Compat struct {
		DropParams []string `toml:"drop_params"`
	} `toml:"compat"`
	Daemon struct {
		StateDir    *string  `toml:"state_dir"`
		PIDFile     *string  `toml:"pid_file"`
		LogFile     *string  `toml:"log_file"`
		StopTimeout *float64 `toml:"stop_timeout"`
	} `toml:"daemon"`
	Pool struct {
		Enabled               *bool    `toml:"enabled"`
		AccountsFile          *string  `toml:"accounts_file"`
		UsageFile             *string  `toml:"usage_file"`
		StickyTTL             *float64 `toml:"sticky_ttl"`
		StickyMaxEntries      *int     `toml:"sticky_max_entries"`
		MaxAccountAttempts    *int     `toml:"max_account_attempts"`
		MaxAccountConcurrency *int     `toml:"max_account_concurrency"`
		FailureThreshold      *int     `toml:"failure_threshold"`
		CooldownBase          *float64 `toml:"cooldown_base"`
		CooldownMax           *float64 `toml:"cooldown_max"`
		QuotaCooldown         *float64 `toml:"quota_cooldown"`
		QuotaEnabled          *bool    `toml:"quota_enabled"`
		QuotaTTL              *float64 `toml:"quota_ttl"`
		QuotaStaleTTL         *float64 `toml:"quota_stale_ttl"`
		QuotaInterval         *float64 `toml:"quota_interval"`
		ProbeEnabled          *bool    `toml:"probe_enabled"`
		ProbeInterval         *float64 `toml:"probe_interval"`
		AdminToken            *string  `toml:"admin_token"`
	} `toml:"pool"`
}

func (file *configFile) apply(c *config) {
	if file.Server.Host != nil {
		c.Host = *file.Server.Host
	}
	if file.Server.Port != nil {
		c.Port = *file.Server.Port
	}
	if file.Server.DefaultModel != nil {
		c.Model = *file.Server.DefaultModel
	}
	if file.Server.Timeout != nil {
		c.Timeout = time.Duration(*file.Server.Timeout * float64(time.Second))
	}
	if file.Server.Verbose != nil {
		c.Verbose = *file.Server.Verbose
	}
	if file.Server.MaxStoredItems != nil {
		c.MaxStored = *file.Server.MaxStoredItems
	}
	if file.Server.MaxConcurrentRequests != nil {
		c.Concurrency = *file.Server.MaxConcurrentRequests
	}
	if file.Server.MaxRetries != nil {
		c.MaxRetries = *file.Server.MaxRetries
	}
	if file.Server.APIKey != nil {
		c.APIKey = *file.Server.APIKey
	}
	if file.Codex.AuthJSON != nil {
		c.AuthJSON = *file.Codex.AuthJSON
	}
	if file.Codex.BackendBaseURL != nil {
		c.BackendURL = strings.TrimRight(*file.Codex.BackendBaseURL, "/")
	}
	if file.Codex.ClientVersion != nil {
		c.ClientVersion = *file.Codex.ClientVersion
	}
	if file.Compat.DropParams != nil {
		c.DropParams = append([]string(nil), file.Compat.DropParams...)
	}
	if file.Daemon.StateDir != nil {
		c.StateDir = *file.Daemon.StateDir
	}
	if file.Daemon.PIDFile != nil {
		c.PIDFile = *file.Daemon.PIDFile
	}
	if file.Daemon.LogFile != nil {
		c.LogFile = *file.Daemon.LogFile
	}
	if file.Daemon.StopTimeout != nil {
		c.StopTimeout = time.Duration(*file.Daemon.StopTimeout * float64(time.Second))
	}
	if file.Pool.Enabled != nil {
		c.Pool.Enabled = *file.Pool.Enabled
	}
	if file.Pool.AccountsFile != nil {
		c.Pool.AccountsFile = *file.Pool.AccountsFile
	}
	if file.Pool.UsageFile != nil {
		c.Pool.UsageFile = *file.Pool.UsageFile
	}
	if file.Pool.StickyTTL != nil {
		c.Pool.StickyTTL = time.Duration(*file.Pool.StickyTTL * float64(time.Second))
	}
	if file.Pool.StickyMaxEntries != nil {
		c.Pool.StickyMaxEntries = *file.Pool.StickyMaxEntries
	}
	if file.Pool.MaxAccountAttempts != nil {
		c.Pool.MaxAccountAttempts = *file.Pool.MaxAccountAttempts
	}
	if file.Pool.MaxAccountConcurrency != nil {
		c.Pool.MaxAccountConcurrency = *file.Pool.MaxAccountConcurrency
	}
	if file.Pool.FailureThreshold != nil {
		c.Pool.FailureThreshold = *file.Pool.FailureThreshold
	}
	if file.Pool.CooldownBase != nil {
		c.Pool.CooldownBase = time.Duration(*file.Pool.CooldownBase * float64(time.Second))
	}
	if file.Pool.CooldownMax != nil {
		c.Pool.CooldownMax = time.Duration(*file.Pool.CooldownMax * float64(time.Second))
	}
	if file.Pool.QuotaCooldown != nil {
		c.Pool.QuotaCooldown = time.Duration(*file.Pool.QuotaCooldown * float64(time.Second))
	}
	if file.Pool.QuotaEnabled != nil {
		c.Pool.QuotaEnabled = *file.Pool.QuotaEnabled
	}
	if file.Pool.QuotaTTL != nil {
		c.Pool.QuotaTTL = time.Duration(*file.Pool.QuotaTTL * float64(time.Second))
	}
	if file.Pool.QuotaStaleTTL != nil {
		c.Pool.QuotaStaleTTL = time.Duration(*file.Pool.QuotaStaleTTL * float64(time.Second))
	}
	if file.Pool.QuotaInterval != nil {
		c.Pool.QuotaInterval = time.Duration(*file.Pool.QuotaInterval * float64(time.Second))
	}
	if file.Pool.ProbeEnabled != nil {
		c.Pool.ProbeEnabled = *file.Pool.ProbeEnabled
	}
	if file.Pool.ProbeInterval != nil {
		c.Pool.ProbeInterval = time.Duration(*file.Pool.ProbeInterval * float64(time.Second))
	}
	if file.Pool.AdminToken != nil {
		c.Pool.AdminToken = strings.TrimSpace(*file.Pool.AdminToken)
	}
}

func envString(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
func envInt(name string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return fallback
}
func envFloat(name string, fallback float64) float64 {
	if v, err := strconv.ParseFloat(os.Getenv(name), 64); err == nil {
		return v
	}
	return fallback
}
func envBool(name string, fallback bool) bool {
	if v, err := strconv.ParseBool(os.Getenv(name)); err == nil {
		return v
	}
	return fallback
}

// db-mcp 启动多数据库共享的 MCP（Model Context Protocol）Streamable HTTP 服务端，
// 内置注册 MySQL、PostgreSQL、SQLite 与 DuckDB 四种数据库驱动。
// 目标数据库连接由客户端通过 HTTP 请求头 X-DB-CFG 与 X-DB-CFG-<random>（格式 "Name=xxx, URL=scheme://dsn, Mode=ro|rw, Description=xxx"）按需传入，
// 服务端自动定期回收长时间未使用的空闲数据库连接池，启动参数仅配置 HTTP 监听、鉴权与全局执行策略。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/golang-io/db"
	_ "github.com/golang-io/db/duckdb"
	dbmcp "github.com/golang-io/db/mcp"
	_ "github.com/golang-io/db/mysql"
	_ "github.com/golang-io/db/postgres"
	_ "github.com/golang-io/db/sqlite"
	"github.com/golang-io/requests"
	"gorm.io/gorm"
)

const (
	defaultListenAddr    = ":8080"
	defaultMCPPath       = "/mcp"
	defaultDBIdleTimeout = 30 * time.Minute
)

// options 汇总 HTTP 监听参数、Bearer 令牌、连接池空闲清理时长与服务端全局 dbmcp.Config 策略配置。
type options struct {
	addr          string
	path          string
	bearerTokens  []string
	dbIdleTimeout time.Duration
	mcpCfg        dbmcp.Config
}

func main() {
	// 监听 SIGINT / SIGTERM 信号，触发 HTTP Server 平滑关停（Graceful Shutdown）与连接池释放。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Getenv, os.Stderr); err != nil {
		log.Fatal(err)
	}
}

// run 解析服务启动参数，并通过 golang-io/requests 挂载路由与启动 HTTP 服务，直至收到退出信号或发生错误。
func run(ctx context.Context, args []string, getenv func(string) string, flagOut io.Writer) error {
	opts, err := parseOptions(args, getenv, flagOut)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	return serve(ctx, opts)
}

// parseOptions 按“命令行参数 > 环境变量 > 内置默认值”的优先级解析 HTTP 监听与服务端策略配置。
func parseOptions(args []string, getenv func(string) string, flagOut io.Writer) (options, error) {
	if getenv == nil {
		getenv = func(string) string { return "" }
	}

	opts := options{
		addr:          defaultListenAddr,
		path:          defaultMCPPath,
		dbIdleTimeout: defaultDBIdleTimeout,
		mcpCfg: dbmcp.Config{
			Name:           "db",
			RequireHeader:  true,
			MaxRows:        dbmcp.DefaultMaxRows,
			QueryTimeout:   dbmcp.DefaultQueryTimeout,
			SessionTimeout: dbmcp.DefaultSessionTimeout,
		},
	}

	// 1. 先读取环境变量覆盖内置默认值，随后作为 Flag 默认值传入，使显式命令行参数具有最高优先级。
	envStr := func(key string, dst *string) {
		if v := strings.TrimSpace(getenv(key)); v != "" {
			*dst = v
		}
	}
	envStr("MCP_ADDR", &opts.addr)
	envStr("MCP_PATH", &opts.path)
	envStr("MCP_NAME", &opts.mcpCfg.Name)
	rawTokens := strings.TrimSpace(getenv("MCP_BEARER_TOKENS"))

	var err error
	if opts.mcpCfg.Writable, err = envBool(getenv, "MCP_WRITABLE", opts.mcpCfg.Writable); err != nil {
		return options{}, err
	}
	if opts.mcpCfg.Stateless, err = envBool(getenv, "MCP_STATELESS", opts.mcpCfg.Stateless); err != nil {
		return options{}, err
	}
	if opts.mcpCfg.MaxRows, err = envInt(getenv, "MCP_MAX_ROWS", opts.mcpCfg.MaxRows); err != nil {
		return options{}, err
	}
	if opts.mcpCfg.QueryTimeout, err = envDuration(getenv, "MCP_QUERY_TIMEOUT", opts.mcpCfg.QueryTimeout); err != nil {
		return options{}, err
	}
	if opts.mcpCfg.SessionTimeout, err = envDuration(getenv, "MCP_SESSION_TIMEOUT", opts.mcpCfg.SessionTimeout); err != nil {
		return options{}, err
	}
	if opts.dbIdleTimeout, err = envDuration(getenv, "MCP_DB_IDLE_TIMEOUT", opts.dbIdleTimeout); err != nil {
		return options{}, err
	}

	// 2. 解析命令行参数（Command-line Flags）。
	fs := flag.NewFlagSet("db-mcp", flag.ContinueOnError)
	if flagOut != nil {
		fs.SetOutput(flagOut)
	}
	fs.StringVar(&opts.addr, "addr", opts.addr, "HTTP listen address (env: MCP_ADDR)")
	fs.StringVar(&opts.path, "path", opts.path, "MCP Streamable HTTP endpoint path (env: MCP_PATH)")
	fs.StringVar(&opts.mcpCfg.Name, "name", opts.mcpCfg.Name, "MCP server name (env: MCP_NAME)")
	fs.BoolVar(&opts.mcpCfg.Writable, "writable", opts.mcpCfg.Writable, "allow DML/DDL write statements (env: MCP_WRITABLE)")
	fs.IntVar(&opts.mcpCfg.MaxRows, "max-rows", opts.mcpCfg.MaxRows, "max rows returned per SELECT query, <0 for unlimited (env: MCP_MAX_ROWS)")
	fs.DurationVar(&opts.mcpCfg.QueryTimeout, "query-timeout", opts.mcpCfg.QueryTimeout, "per-tool execution timeout, <0 to disable (env: MCP_QUERY_TIMEOUT)")
	fs.DurationVar(&opts.mcpCfg.SessionTimeout, "session-timeout", opts.mcpCfg.SessionTimeout, "stateful HTTP session idle timeout, <0 to disable (env: MCP_SESSION_TIMEOUT)")
	fs.DurationVar(&opts.dbIdleTimeout, "db-idle-timeout", opts.dbIdleTimeout, "idle timeout before closing unused database pools, <=0 to disable (env: MCP_DB_IDLE_TIMEOUT)")
	fs.BoolVar(&opts.mcpCfg.Stateless, "stateless", opts.mcpCfg.Stateless, "enable stateless Streamable HTTP mode (env: MCP_STATELESS)")
	fs.StringVar(&rawTokens, "bearer-tokens", rawTokens, "comma-separated static Authorization Bearer tokens (env: MCP_BEARER_TOKENS)")

	if err := fs.Parse(args); err != nil {
		return options{}, err
	}

	opts.addr = strings.TrimSpace(opts.addr)
	if opts.addr == "" {
		opts.addr = defaultListenAddr
	}
	opts.path = normalizePath(opts.path)
	opts.mcpCfg.RequireHeader = true
	opts.bearerTokens = splitCSV(rawTokens)
	return opts, nil
}

// newHTTPHandler 基于 golang-io/requests.ServeMux 挂载可选 Bearer 鉴权中间件与 MCP 处理器。
func newHTTPHandler(opts options, pools *poolManager) *requests.ServeMux {
	cfg := opts.mcpCfg
	cfg.RequireHeader = true
	if cfg.Open == nil {
		cfg.Open = pools.open
	}

	mux := requests.NewServeMux()
	if len(opts.bearerTokens) > 0 {
		mux.Use(dbmcp.BearerAuth(opts.bearerTokens...))
	}
	mux.Handle(opts.path, dbmcp.NewHandler(cfg))
	return mux
}

// serve 启动后台空闲连接池清理器与 HTTP 服务，并在 ctx 取消时执行平滑关停及全量连接池释放。
func serve(ctx context.Context, opts options) error {
	listenURL := opts.addr
	if !strings.Contains(listenURL, "://") {
		listenURL = "http://" + listenURL
	}
	if _, err := url.Parse(listenURL); err != nil {
		return fmt.Errorf("invalid listen addr %q: %w", opts.addr, err)
	}

	pools := newPoolManager(opts.dbIdleTimeout)
	cleanupPools := pools.startCleaner(ctx)
	defer cleanupPools()

	// MCP Streamable HTTP 包含长连接 SSE 事件流（GET /mcp），因此将 Timeout 置 0 关闭固定 WriteTimeout，
	// 仅在 OnStart 中设置请求头读取超时与空闲超时，单次 SQL 工具耗时由 dbmcp.Config.QueryTimeout 控制。
	err := requests.ListenAndServe(
		ctx,
		newHTTPHandler(opts, pools),
		requests.URL(listenURL),
		requests.Timeout(0),
		requests.OnStart(func(s *http.Server) {
			s.ReadHeaderTimeout = 10 * time.Second
			s.IdleTimeout = 120 * time.Second
			s.BaseContext = func(net.Listener) context.Context { return ctx }
			log.Printf("db-mcp listening on http://%s%s (writable=%v, stateless=%v, db_idle_timeout=%v)",
				s.Addr, opts.path, opts.mcpCfg.Writable, opts.mcpCfg.Stateless, opts.dbIdleTimeout)
		}),
	)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// poolEntry 记录单个动态托管数据库实例的最近访问时间与并发状态。
type poolEntry struct {
	gdb      *gorm.DB
	lastUsed time.Time
	inflight int           // 正在进行中的 open 调用计数，大于 0 时禁止淘汰
	closing  chan struct{} // 非 nil 表示正在执行 db.CloseDB，并发新请求等待其关闭完成后再重新建连
}

// poolManager 跟踪动态创建的数据库连接池，定期淘汰关闭长时间未访问且无活跃查询的空闲实例。
type poolManager struct {
	idleTimeout time.Duration
	mu          sync.Mutex
	entries     map[string]*poolEntry
}

func newPoolManager(idleTimeout time.Duration) *poolManager {
	return &poolManager{
		idleTimeout: idleTimeout,
		entries:     make(map[string]*poolEntry),
	}
}

// open 获取或创建指定数据库实例连接池，并刷新最近访问时间（不在锁内执行网络建连）。
func (pm *poolManager) open(ctx context.Context, name, rawURL string) (*gorm.DB, error) {
	var entry *poolEntry
	for {
		pm.mu.Lock()
		entry = pm.entries[name]
		if entry != nil && entry.closing != nil {
			waitCh := entry.closing
			pm.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-waitCh:
				continue
			}
		}
		if entry == nil {
			entry = &poolEntry{}
			pm.entries[name] = entry
		}
		entry.inflight++
		entry.lastUsed = time.Now()
		pm.mu.Unlock()
		break
	}

	gdb, err := db.GetOrCreateDB(ctx, db.Options{Name: name, URL: rawURL, MaskPassword: true})

	pm.mu.Lock()
	entry.inflight--
	if err == nil && gdb != nil && gdb.Error == nil {
		entry.gdb = gdb
		entry.lastUsed = time.Now()
	} else if entry.gdb == nil && entry.inflight == 0 && entry.closing == nil {
		// 首次建连即失败时移除空追踪项，避免无效名称占用追踪字典。
		delete(pm.entries, name)
	}
	pm.mu.Unlock()

	return gdb, err
}

// startCleaner 启动后台定时清理协程，返回停止协程并关闭剩余全部连接池的清理函数。
func (pm *poolManager) startCleaner(ctx context.Context) func() {
	if pm.idleTimeout <= 0 {
		return pm.closeAll
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	interval := sweepInterval(pm.idleTimeout)

	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case now := <-ticker.C:
				pm.evictIdle(now)
			}
		}
	}()

	return func() {
		close(stopCh)
		<-doneCh
		pm.closeAll()
	}
}

// evictIdle 扫描并关闭空闲超过 idleTimeout、无在途建连且底层连接池无活跃借出连接的数据库实例。
func (pm *poolManager) evictIdle(now time.Time) {
	if pm.idleTimeout <= 0 {
		return
	}
	type candidate struct {
		name  string
		entry *poolEntry
		ch    chan struct{}
	}
	var toEvict []candidate

	pm.mu.Lock()
	for name, e := range pm.entries {
		if e.closing != nil || e.inflight > 0 || now.Sub(e.lastUsed) < pm.idleTimeout {
			continue
		}
		if hasActiveConn(e.gdb) {
			e.lastUsed = now
			continue
		}
		ch := make(chan struct{})
		e.closing = ch
		toEvict = append(toEvict, candidate{name: name, entry: e, ch: ch})
	}
	pm.mu.Unlock()

	for _, c := range toEvict {
		_ = db.CloseDB(c.name)
		pm.mu.Lock()
		if pm.entries[c.name] == c.entry {
			delete(pm.entries, c.name)
		}
		close(c.ch)
		pm.mu.Unlock()
	}
}

// closeAll 在服务退出时关闭并清空当前追踪字典中的全部数据库实例。
func (pm *poolManager) closeAll() {
	pm.mu.Lock()
	names := make([]string, 0, len(pm.entries))
	for name, e := range pm.entries {
		if e.closing == nil {
			names = append(names, name)
		}
	}
	clear(pm.entries)
	pm.mu.Unlock()

	for _, name := range names {
		_ = db.CloseDB(name)
	}
}

func hasActiveConn(gdb *gorm.DB) bool {
	if gdb == nil {
		return false
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		return false
	}
	return sqlDB.Stats().InUse > 0
}

func sweepInterval(idleTimeout time.Duration) time.Duration {
	d := idleTimeout / 2
	if d > time.Minute {
		return time.Minute
	}
	if d < 10*time.Millisecond {
		return 10 * time.Millisecond
	}
	return d
}

// normalizePath 规范化 HTTP 挂载路径：补齐前导 "/" 并去除非根路径的尾部 "/"，避免 ServeMux 对 POST 请求产生重定向。
func normalizePath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return defaultMCPPath
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	if len(p) > 1 {
		p = strings.TrimRight(p, "/")
	}
	return p
}

func splitCSV(raw string) []string {
	if raw == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ",") {
		if tok := strings.TrimSpace(part); tok != "" {
			out = append(out, tok)
		}
	}
	return out
}

func envBool(getenv func(string) string, key string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s=%q: %w", key, raw, err)
	}
	return v, nil
}

func envInt(getenv func(string) string, key string, fallback int) (int, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, raw, err)
	}
	return v, nil
}

func envDuration(getenv func(string) string, key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s=%q: %w", key, raw, err)
	}
	return v, nil
}

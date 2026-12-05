package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-io/db"
	dbmcp "github.com/golang-io/db/mcp"
	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
)

var testSeq atomic.Int64

func uniqueDBName(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, testSeq.Add(1))
}

// headerRoundTripper 为测试 MCP 客户端请求按次注入自定义 HTTP Header。
type headerRoundTripper struct {
	headers func() http.Header
}

func (rt *headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	if rt.headers != nil {
		for k, vv := range rt.headers() {
			clone.Header[http.CanonicalHeaderKey(k)] = append([]string(nil), vv...)
		}
	}
	return http.DefaultTransport.RoundTrip(clone)
}

// TestParseOptions 验证默认值、环境变量解析、命令行覆盖优先级、非法环境变量报错以及已移除单库参数的拒绝行为。
func TestParseOptions(t *testing.T) {
	// 1. 内置默认值校验（RequireHeader 固定为 true）。
	def, err := parseOptions(nil, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("parseOptions defaults: %v", err)
	}
	if def.addr != ":8080" || def.path != "/mcp" ||
		def.dbIdleTimeout != defaultDBIdleTimeout ||
		def.mcpCfg.Name != "db" || !def.mcpCfg.RequireHeader ||
		def.mcpCfg.MaxRows != dbmcp.DefaultMaxRows ||
		def.mcpCfg.QueryTimeout != dbmcp.DefaultQueryTimeout ||
		def.mcpCfg.SessionTimeout != dbmcp.DefaultSessionTimeout ||
		def.mcpCfg.Writable || def.mcpCfg.Stateless ||
		len(def.bearerTokens) != 0 {
		t.Fatalf("unexpected defaults: %+v", def)
	}

	// 2. 环境变量生效校验。
	envMap := map[string]string{
		"MCP_ADDR":            "127.0.0.1:9090",
		"MCP_PATH":            "api/mcp/",
		"MCP_NAME":            "prod-mcp",
		"MCP_WRITABLE":        "true",
		"MCP_STATELESS":       "true",
		"MCP_MAX_ROWS":        "500",
		"MCP_QUERY_TIMEOUT":   "15s",
		"MCP_SESSION_TIMEOUT": "10m",
		"MCP_DB_IDLE_TIMEOUT": "5m",
		"MCP_BEARER_TOKENS":   " tok-a , , tok-b ",
	}
	getenv := func(k string) string { return envMap[k] }

	fromEnv, err := parseOptions(nil, getenv, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("parseOptions from env: %v", err)
	}
	if fromEnv.addr != "127.0.0.1:9090" || fromEnv.path != "/api/mcp" ||
		fromEnv.dbIdleTimeout != 5*time.Minute ||
		fromEnv.mcpCfg.Name != "prod-mcp" || !fromEnv.mcpCfg.RequireHeader ||
		!fromEnv.mcpCfg.Writable || !fromEnv.mcpCfg.Stateless ||
		fromEnv.mcpCfg.MaxRows != 500 || fromEnv.mcpCfg.QueryTimeout != 15*time.Second ||
		fromEnv.mcpCfg.SessionTimeout != 10*time.Minute ||
		len(fromEnv.bearerTokens) != 2 || fromEnv.bearerTokens[0] != "tok-a" || fromEnv.bearerTokens[1] != "tok-b" {
		t.Fatalf("unexpected env options: %+v", fromEnv)
	}

	// 3. 命令行参数覆盖环境变量（含布尔值显式置 false 与清空 BearerTokens）。
	overridden, err := parseOptions([]string{
		"-addr", "127.0.0.1:7070",
		"-path", "/",
		"-writable=false",
		"-max-rows", "-1",
		"-db-idle-timeout", "0",
		"-bearer-tokens", "",
	}, getenv, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("parseOptions override: %v", err)
	}
	if overridden.addr != "127.0.0.1:7070" || overridden.path != "/" ||
		overridden.dbIdleTimeout != 0 ||
		!overridden.mcpCfg.RequireHeader || overridden.mcpCfg.Writable ||
		overridden.mcpCfg.MaxRows != -1 || len(overridden.bearerTokens) != 0 {
		t.Fatalf("unexpected overridden options: %+v", overridden)
	}

	// 4. 数据库连接相关的单库启动参数不应存在，传入时应直接报错。
	for _, removedFlag := range []string{"-db-url", "-default-db", "-require-header"} {
		if _, err := parseOptions([]string{removedFlag, "x"}, nil, &bytes.Buffer{}); err == nil {
			t.Fatalf("expected removed flag %s to be rejected", removedFlag)
		}
	}

	// 5. 非法环境变量格式立即报错。
	for _, badKey := range []string{
		"MCP_WRITABLE",
		"MCP_STATELESS",
		"MCP_MAX_ROWS",
		"MCP_QUERY_TIMEOUT",
		"MCP_SESSION_TIMEOUT",
		"MCP_DB_IDLE_TIMEOUT",
	} {
		_, err := parseOptions(nil, func(k string) string {
			if k == badKey {
				return "not-valid"
			}
			return ""
		}, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), badKey) {
			t.Fatalf("expected error mentioning %s, got %v", badKey, err)
		}
	}
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func waitTCPReady(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 25*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("server at %s did not become ready in time", addr)
}

// TestServeHTTP_MultiDBHeaderRoutingAndAuth 验证基于 golang-io/requests 的 HTTP 服务端通过 Header 动态连接多库、Bearer 鉴权、只读保护与平滑关停。
func TestServeHTTP_MultiDBHeaderRoutingAndAuth(t *testing.T) {
	addr := freeLocalAddr(t)
	opts, err := parseOptions([]string{
		"-addr", addr,
		"-bearer-tokens", "secret-token-1",
	}, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	endpoint := fmt.Sprintf("http://%s%s", addr, opts.path)

	srvCtx, cancelSrv := context.WithCancel(t.Context())
	defer cancelSrv()
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- serve(srvCtx, opts)
	}()
	waitTCPReady(t, addr)

	// 1. 未携带 Bearer Token 时返回 401 Unauthorized。
	resp, err := http.Post(endpoint, "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("unauthenticated post: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", resp.StatusCode)
	}

	// 预先为 SQLite 共享内存库准备测试数据（用于验证服务端动态建连与只读查询）。
	sqliteName := uniqueDBName("orders_sqlite")
	sqliteURL := fmt.Sprintf("sqlite://file:/%s?vfs=memdb", sqliteName)
	seedDB, err := db.OpenDB(t.Context(), db.Options{Name: sqliteName, URL: sqliteURL})
	if err != nil {
		t.Fatalf("OpenDB seed sqlite: %v", err)
	}
	t.Cleanup(func() {
		_ = db.CloseDB(sqliteName)
		if sqlDB, err := seedDB.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	if err := seedDB.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL); INSERT INTO items VALUES (1, 'book'), (2, 'pen');`).Error; err != nil {
		t.Fatalf("seed items: %v", err)
	}

	duckName := uniqueDBName("metrics_duck")
	t.Cleanup(func() { _ = db.CloseDB(strings.ToLower(duckName)) })

	var extraHeaders atomic.Value
	extraHeaders.Store(http.Header{})

	client := sdkmcp.NewClient(&sdkmcp.Implementation{Name: "cli-test", Version: "1.0.0"}, nil)
	session, err := client.Connect(t.Context(), &sdkmcp.StreamableClientTransport{
		Endpoint: endpoint,
		HTTPClient: &http.Client{
			Transport: &headerRoundTripper{
				headers: func() http.Header {
					h := http.Header{"Authorization": []string{"Bearer secret-token-1"}}
					for k, vv := range extraHeaders.Load().(http.Header) {
						h[k] = vv
					}
					return h
				},
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	defer session.Close()

	// 2. 未传 X-DB-CFG 请求头时被强制拦截（RequireHeader=true）。
	noHdrRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "SELECT 1"},
	})
	if err != nil || !noHdrRes.IsError || !strings.Contains(noHdrRes.Content[0].(*sdkmcp.TextContent).Text, "X-DB-CFG") {
		t.Fatalf("expected missing X-DB-CFG error, got res=%+v err=%v", noHdrRes, err)
	}

	// 3. 首次携带错误连接串时对密码脱敏，且不会残留失败登记阻塞后续修正重试。
	extraHeaders.Store(http.Header{
		"X-DB-CFG": []string{"Name=" + sqliteName + ", URL=user:supersecret123@tcp(127.0.0.1:3306)/orders"},
	})
	badURLRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "SELECT 1"},
	})
	if err != nil || !badURLRes.IsError || strings.Contains(badURLRes.Content[0].(*sdkmcp.TextContent).Text, "supersecret123") {
		t.Fatalf("expected masked URL error, got res=%+v err=%v", badURLRes, err)
	}

	// 4. 传入标准 X-DB-CFG: "Name=..., URL=..." 动态创建 SQLite 连接池并查询数据。
	extraHeaders.Store(http.Header{
		"X-DB-CFG": []string{"Name=" + sqliteName + ", URL=" + sqliteURL},
	})
	queryRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "SELECT id, name FROM items ORDER BY id"},
	})
	if err != nil || queryRes.IsError {
		t.Fatalf("execute_sql select failed: res=%+v err=%v", queryRes, err)
	}
	if text := queryRes.Content[0].(*sdkmcp.TextContent).Text; !strings.Contains(text, `"book"`) || !strings.Contains(text, sqliteName) {
		t.Fatalf("unexpected execute_sql output: %s", text)
	}

	searchRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "search_objects",
		Arguments: map[string]any{"object_type": "table", "detail_level": "summary"},
	})
	if err != nil || searchRes.IsError || !strings.Contains(searchRes.Content[0].(*sdkmcp.TextContent).Text, `"row_count":2`) {
		t.Fatalf("search_objects reuse failed: res=%+v err=%v", searchRes, err)
	}

	writeRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "DELETE FROM items"},
	})
	if err != nil || !writeRes.IsError {
		t.Fatalf("expected read-only violation, got res=%+v err=%v", writeRes, err)
	}

	// 5. 客户端通过 X-DB-CFG 与 X-DB-CFG-<random> 同时配置多个实例（含未写 Name 回退至 -<random>），由 list_databases 发现并通过 database 参数路由。
	extraHeaders.Store(http.Header{
		"X-DB-CFG":             []string{"Name=" + sqliteName + ", URL=" + sqliteURL + ", Description=订单主库"},
		"X-DB-CFG-" + duckName: []string{"URL=duckdb://:memory:, Description=分析内存库"},
	})
	listRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{Name: "list_databases"})
	if err != nil || listRes.IsError {
		t.Fatalf("list_databases failed: res=%+v err=%v", listRes, err)
	}
	listText := listRes.Content[0].(*sdkmcp.TextContent).Text
	if !strings.Contains(listText, sqliteName) || !strings.Contains(listText, strings.ToLower(duckName)) {
		t.Fatalf("unexpected list_databases output: %s", listText)
	}

	// 多数据库下不设置 Default，省略 database 参数返回提示错误。
	ambigRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "SELECT 1"},
	})
	if err != nil || !ambigRes.IsError {
		t.Fatalf("expected error when database parameter omitted across multiple dbs, got res=%+v err=%v", ambigRes, err)
	}

	duckRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"database": duckName, "sql": "SELECT 42 AS answer"},
	})
	if err != nil || duckRes.IsError || !strings.Contains(duckRes.Content[0].(*sdkmcp.TextContent).Text, strings.ToLower(duckName)) {
		t.Fatalf("duckdb query via database param failed: res=%+v err=%v", duckRes, err)
	}
	sqliteViaParamRes, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"database": sqliteName, "sql": "SELECT name FROM items WHERE id = 1"},
	})
	if err != nil || sqliteViaParamRes.IsError || !strings.Contains(sqliteViaParamRes.Content[0].(*sdkmcp.TextContent).Text, `"book"`) {
		t.Fatalf("sqlite query via database param failed: res=%+v err=%v", sqliteViaParamRes, err)
	}

	// 7. 在客户端保持 SSE 会话期间取消服务 Context，验证 HTTP Server 立即平滑退出不阻塞。
	cancelSrv()
	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("serve returned error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not shut down promptly after context cancellation")
	}
}

// TestRun_WritableDowngradeAndHelp 验证 -h 帮助输出、服务端可写模式以及客户端通过 Mode=ro 主动降级只读。
func TestRun_WritableDowngradeAndHelp(t *testing.T) {
	var helpBuf bytes.Buffer
	if err := run(t.Context(), []string{"-h"}, nil, &helpBuf); err != nil {
		t.Fatalf("run -h returned error: %v", err)
	}
	if !strings.Contains(helpBuf.String(), "-addr") || strings.Contains(helpBuf.String(), "-db-url") {
		t.Fatalf("unexpected help output: %s", helpBuf.String())
	}

	addr := freeLocalAddr(t)
	opts, err := parseOptions([]string{"-addr", addr, "-writable", "-stateless"}, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}
	srvCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- serve(srvCtx, opts)
	}()
	waitTCPReady(t, addr)

	dbName := uniqueDBName("rw_sqlite")
	dbURL := fmt.Sprintf("sqlite://file:/%s?vfs=memdb", dbName)
	t.Cleanup(func() { _ = db.CloseDB(dbName) })

	var hdr atomic.Value
	hdr.Store(http.Header{
		"X-DB-CFG": []string{"Name=" + dbName + ", URL=" + dbURL + ", Mode=rw"},
	})

	client := sdkmcp.NewClient(&sdkmcp.Implementation{Name: "rw-cli", Version: "1.0.0"}, nil)
	session, err := client.Connect(t.Context(), &sdkmcp.StreamableClientTransport{
		Endpoint: fmt.Sprintf("http://%s%s", addr, opts.path),
		HTTPClient: &http.Client{
			Transport: &headerRoundTripper{
				headers: func() http.Header { return hdr.Load().(http.Header) },
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	defer session.Close()

	// 1. 服务端开启 -writable 后允许建表和写入。
	resWrite, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "CREATE TABLE t (v TEXT); INSERT INTO t VALUES ('ok'); SELECT v FROM t"},
	})
	if err != nil || resWrite.IsError || !strings.Contains(resWrite.Content[0].(*sdkmcp.TextContent).Text, `"ok"`) {
		t.Fatalf("writable execution failed: res=%+v err=%v", resWrite, err)
	}

	// 2. 后续请求仅传 Name 与 Mode=ro 即可复用已注册连接池并主动降级为只读保护。
	hdr.Store(http.Header{
		"X-DB-CFG": []string{"Name=" + dbName + ", Mode=ro"},
	})
	resDowngrade, err := session.CallTool(t.Context(), &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "DELETE FROM t"},
	})
	if err != nil || !resDowngrade.IsError || !strings.Contains(resDowngrade.Content[0].(*sdkmcp.TextContent).Text, "READONLY_VIOLATION") {
		t.Fatalf("expected downgrade READONLY_VIOLATION, got res=%+v err=%v", resDowngrade, err)
	}

	cancel()
	if err := <-doneCh; err != nil {
		t.Fatalf("serve shutdown: %v", err)
	}
}

// TestIdlePoolEvictionAndReconnect 验证：
// 1) 空闲超过 db-idle-timeout 的连接池被后台定时器自动从 db 字典移除并关闭；
// 2) 持有活跃借出连接（InUse > 0）的连接池在查询未结束前绝不被误关；
// 3) 被淘汰的实例在后续请求再次携带 X-DB-CFG 到来时可无感自动重建；
// 4) 服务关停时剩余追踪实例被全量关闭。
func TestIdlePoolEvictionAndReconnect(t *testing.T) {
	ctx := t.Context()

	// 1. 直接验证活跃借出连接（InUse > 0）保护：即使空闲时间已超阈值，有连接被借出时也不淘汰。
	pm := newPoolManager(40 * time.Millisecond)
	busyName := uniqueDBName("busy_sqlite")
	busyURL := fmt.Sprintf("sqlite://file:/%s?vfs=memdb", busyName)
	t.Cleanup(func() { _ = db.CloseDB(busyName) })

	gdb, err := pm.open(ctx, busyName, busyURL)
	if err != nil {
		t.Fatalf("pm.open busy: %v", err)
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		t.Fatalf("gdb.DB: %v", err)
	}
	heldConn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("sqlDB.Conn: %v", err)
	}

	pm.evictIdle(time.Now().Add(time.Second))
	if check := db.GetDB(ctx, busyName); check.Error != nil {
		_ = heldConn.Close()
		t.Fatalf("pool with active connection (InUse>0) should not be evicted, got err=%v", check.Error)
	}
	_ = heldConn.Close()

	// 归还物理连接后再次触发超期扫描，此时应被正常淘汰移除。
	pm.evictIdle(time.Now().Add(2 * time.Second))
	if check := db.GetDB(ctx, busyName); check.Error == nil || !strings.Contains(check.Error.Error(), "not found") {
		t.Fatalf("expected idle pool to be evicted after conn release, got err=%v", check.Error)
	}

	// 2. 端到端验证 HTTP 服务后台定时清理与客户端无感自动重建。
	addr := freeLocalAddr(t)
	opts, err := parseOptions([]string{
		"-addr", addr,
		"-db-idle-timeout", "60ms",
		"-stateless",
	}, nil, &bytes.Buffer{})
	if err != nil {
		t.Fatalf("parseOptions: %v", err)
	}

	srvCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- serve(srvCtx, opts)
	}()
	waitTCPReady(t, addr)

	idleDB := uniqueDBName("auto_evict")
	idleURL := fmt.Sprintf("sqlite://file:/%s?vfs=memdb", idleDB)
	// 用独立外部连接持有 memdb 数据，使服务侧连接池被淘汰重建后仍能查到表数据。
	anchor, err := db.OpenDB(ctx, db.Options{Name: idleDB + "_anchor", URL: idleURL})
	if err != nil {
		t.Fatalf("OpenDB anchor: %v", err)
	}
	t.Cleanup(func() {
		_ = db.CloseDB(idleDB)
		if raw, err := anchor.DB(); err == nil {
			_ = raw.Close()
		}
	})
	if err := anchor.Exec(`CREATE TABLE kv (v TEXT); INSERT INTO kv VALUES ('alive');`).Error; err != nil {
		t.Fatalf("seed anchor: %v", err)
	}

	client := sdkmcp.NewClient(&sdkmcp.Implementation{Name: "evict-cli", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, &sdkmcp.StreamableClientTransport{
		Endpoint: fmt.Sprintf("http://%s%s", addr, opts.path),
		HTTPClient: &http.Client{
			Transport: &headerRoundTripper{
				headers: func() http.Header {
					return http.Header{"X-DB-CFG": []string{"Name=" + idleDB + ", URL=" + idleURL}}
				},
			},
		},
	}, nil)
	if err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	defer session.Close()

	// 首次调用创建连接池。
	res1, err := session.CallTool(ctx, &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "SELECT v FROM kv"},
	})
	if err != nil || res1.IsError || !strings.Contains(res1.Content[0].(*sdkmcp.TextContent).Text, `"alive"`) {
		t.Fatalf("first query failed: res=%+v err=%v", res1, err)
	}
	if check := db.GetDB(ctx, idleDB); check.Error != nil {
		t.Fatalf("expected db %q to be registered right after call, got %v", idleDB, check.Error)
	}

	// 等待超过空闲阈值（60ms），验证后台定时器已将其从 db 字典移除。
	evicted := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if check := db.GetDB(ctx, idleDB); check.Error != nil && strings.Contains(check.Error.Error(), "not found") {
			evicted = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !evicted {
		t.Fatalf("expected idle db %q to be evicted within timeout", idleDB)
	}

	// 客户端再次发起调用时，凭借静态 X-DB-CFG 请求头无感自动重建连接池并查询成功。
	res2, err := session.CallTool(ctx, &sdkmcp.CallToolParams{
		Name:      "execute_sql",
		Arguments: map[string]any{"sql": "SELECT v FROM kv"},
	})
	if err != nil || res2.IsError || !strings.Contains(res2.Content[0].(*sdkmcp.TextContent).Text, `"alive"`) {
		t.Fatalf("reconnect query after eviction failed: res=%+v err=%v", res2, err)
	}

	// 服务平滑关停时自动关闭剩余未超期的连接池。
	cancel()
	if err := <-doneCh; err != nil {
		t.Fatalf("serve shutdown: %v", err)
	}
	if check := db.GetDB(ctx, idleDB); check.Error == nil || !strings.Contains(check.Error.Error(), "not found") {
		t.Fatalf("expected db %q to be closed on server shutdown, got err=%v", idleDB, check.Error)
	}
}

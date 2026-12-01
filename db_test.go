// db_test.go 验证日志、驱动注册、建连重试，以及可控驱动下的宕机与恢复。

package db_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/golang-io/db"
	"github.com/libtnb/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// seq 为测试名加后缀，保证 go test -count=N 时全局注册名不冲突
var seq atomic.Int64

func uniq(name string) string { return fmt.Sprintf("%s-%d", name, seq.Add(1)) }

// Test_DBLogger 验证 DBLogger 各日志方法（Info、Warn、Error）和 Trace 的输出行为。
func Test_DBLogger(t *testing.T) {
	output := log.New(os.Stdout, "[SQL] ", log.LstdFlags)
	dl := db.NewDBLogger(output, logger.Info, 100*time.Millisecond)

	ctx := context.Background()

	dl.Info(ctx, "test info %s", "hello")
	dl.Warn(ctx, "test warn %s", "world")
	dl.Error(ctx, "test error %s", "oops")

	dl.Trace(ctx, time.Now().Add(-50*time.Millisecond), func() (string, int64) {
		return "SELECT 1", 1
	}, nil)

	dl.Trace(ctx, time.Now().Add(-200*time.Millisecond), func() (string, int64) {
		return "SELECT slow_query FROM big_table", 100
	}, nil)

	dl.Trace(ctx, time.Now(), func() (string, int64) {
		return "SELECT err", 0
	}, fmt.Errorf("test error"))

	// 验证 output 传 nil 时自动回退到默认输出，不会 panic。
	nilLogger := db.NewDBLogger(nil, logger.Info, 100*time.Millisecond)
	nilLogger.Info(ctx, "fallback stdout %d", 1)
}

// TestDBLogger_RecordNotFound ErrRecordNotFound 不应打印 ERROR
func TestDBLogger_RecordNotFound(t *testing.T) {
	var buf bytes.Buffer
	dl := db.NewDBLogger(log.New(&buf, "", 0), logger.Warn, time.Second)
	dl.Trace(context.Background(), time.Now(), func() (string, int64) { return "SELECT 1", 0 }, gorm.ErrRecordNotFound)
	if buf.Len() != 0 {
		t.Fatalf("unexpected log: %s", buf.String())
	}
	dl.Trace(context.Background(), time.Now(), func() (string, int64) { return "SELECT 1", 0 }, errors.New("boom"))
	if !strings.Contains(buf.String(), "ERROR: db_test.go:") {
		t.Fatalf("want ERROR with test caller, got: %s", buf.String())
	}
}

func TestDBLogger_PreservesSQLSemantics(t *testing.T) {
	var output bytes.Buffer
	g, err := db.Open(context.Background(), sqlite.Open(":memory:"), db.Options{
		Output: &output, LogLevel: logger.Info, MaxOpenConns: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := g.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	for _, tt := range []struct{ name, query string }{
		{"literal spaces", "SELECT 'a  b'"},
		{"line comment", "SELECT 1 -- comment\n+ 1 AS n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			output.Reset()
			var actual, replay any
			if err := g.Raw(" \n\t" + tt.query + " \n").Row().Scan(&actual); err != nil {
				t.Fatal(err)
			}
			parts := strings.SplitN(output.String(), " | ", 3)
			if len(parts) != 3 {
				t.Fatalf("unexpected SQL log: %q", output.String())
			}
			if err := pool.QueryRow(parts[2]).Scan(&replay); err != nil {
				t.Fatalf("execute logged SQL: %v", err)
			}
			if !reflect.DeepEqual(actual, replay) {
				t.Fatalf("query result=%#v, logged SQL result=%#v", actual, replay)
			}
		})
	}
}

// TestDBLogger_Truncate 超长 SQL 截断时不截断多字节字符。
func TestDBLogger_Truncate(t *testing.T) {
	var buf bytes.Buffer
	dl := db.NewDBLogger(log.New(&buf, "", 0), logger.Info, time.Second)
	q := "SELECT '" + strings.Repeat("中", 1000) + "'"
	dl.Trace(context.Background(), time.Now(), func() (string, int64) { return q, 0 }, nil)
	out := strings.TrimSpace(buf.String())
	if !utf8.ValidString(out) || !strings.HasSuffix(out, "中...") {
		t.Fatalf("bad truncation: %q", out[len(out)-20:])
	}
}

func TestOptions_WithScheme(t *testing.T) {
	for _, tt := range []struct{ scheme, url, want string }{
		{"mysql", "user:pass@tcp(localhost:3306)/test", "mysql://user:pass@tcp(localhost:3306)/test"},
		{"sqlite", ":memory:", "sqlite://:memory:"},
		{"sqlite", "file:///tmp/app.db?mode=rwc", "file:///tmp/app.db?mode=rwc"},
		{"sqlite", "file:/cache?vfs=memdb", "sqlite://file:/cache?vfs=memdb"},
		{"sqlite", "sqlite://file:///tmp/app.db", "sqlite://file:///tmp/app.db"},
		{"sqlite", "./dir/with://name.db", "sqlite://./dir/with://name.db"},
		{"mysql", "user:https://example@tcp(localhost:3306)/db", "mysql://user:https://example@tcp(localhost:3306)/db"},
		{"mysql", "user:pass@tcp(localhost:3306)/db?note=https://example", "mysql://user:pass@tcp(localhost:3306)/db?note=https://example"},
		{"mysql", "mysql://test", "mysql://test"},
		{"mysql", "MYSQL://test", "MYSQL://test"},
		{"mysql", "sqlite://:memory:", "sqlite://:memory:"},
		{"mysql", "custom+db.v1://test", "custom+db.v1://test"},
		{"sqlite", "unknown://test", "unknown://test"},
		{"sqlite", "", "sqlite://"},
	} {
		opts := db.Options{Name: "test", URL: tt.url, MaxOpenConns: 1}
		want := opts
		want.URL = tt.want
		if got := opts.WithScheme(tt.scheme); !reflect.DeepEqual(got, want) {
			t.Fatalf("WithScheme(%q): got %+v, want %+v", tt.scheme, got, want)
		}
		if opts.URL != tt.url {
			t.Fatal("WithScheme modified the original options")
		}
	}
}

func TestDatabaseURL_PreservesDSN(t *testing.T) {
	scheme := uniq("custom+db.v1")
	var gotDSN, gotURL string
	db.Register(scheme, func(dsn string, opts *db.Options) (gorm.Dialector, error) {
		gotDSN, gotURL = dsn, opts.URL
		return sqlite.Open(":memory:"), nil
	})
	for _, dsn := range []string{
		"file:///tmp/app%20file.db?_pragma=journal_mode(WAL)",
		"user:https://example@tcp([::1]:3306)/db%25prod?loc=Asia%2FShanghai",
		"user:pass@tcp(localhost:3306)/db?note=https://example",
	} {
		for _, prefix := range []string{scheme, strings.ToUpper(scheme), " " + scheme + " "} {
			opts := db.Options{Name: uniq("url-dsn"), URL: prefix + "://" + dsn}
			if err := db.CreateDB(opts); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.CloseDB(opts.Name) })
			if gotDSN != dsn || gotURL != opts.URL {
				t.Fatalf("DSN=%q, URL=%q; want %q, %q", gotDSN, gotURL, dsn, opts.URL)
			}
		}
	}
}

func TestDatabaseURL_Invalid(t *testing.T) {
	for _, raw := range []string{"", ":memory:", "://dsn", "1db://dsn", "db_name://dsn", "user:https://example@tcp(localhost:3306)/db"} {
		if _, err := db.OpenDB(context.Background(), db.Options{URL: raw}); err == nil || !strings.Contains(err.Error(), "invalid database url") {
			t.Fatalf("URL=%q: want invalid URL error, got %v", raw, err)
		}
	}
	raw := uniq("unregistered") + "://dsn"
	if _, err := db.OpenDB(context.Background(), db.Options{URL: raw}); err == nil || !strings.Contains(err.Error(), "unknown database schema") {
		t.Fatalf("want unknown scheme error, got %v", err)
	}
}

// TestCreateDB_Duplicate 同名重复注册应报错；CloseDB 后可重新注册，且重复 CloseDB 幂等。
func TestCreateDB_Duplicate(t *testing.T) {
	opts := db.Options{Name: uniq("test-dup"), URL: "sqlite://:memory:"}
	if err := db.CreateDB(opts); err != nil {
		t.Fatalf("CreateDB: %v", err)
	}
	if err := db.CreateDB(opts); err == nil {
		t.Fatal("expect duplicate error")
	}
	if err := db.CloseDB(opts.Name); err != nil {
		t.Fatalf("CloseDB: %v", err)
	}
	// 关闭后配置与连接均已移除，同名可再次 CreateDB。
	if err := db.CreateDB(opts); err != nil {
		t.Fatalf("re-CreateDB after CloseDB: %v", err)
	}
	if g := db.GetDB(context.Background(), opts.Name); g == nil {
		t.Fatal("re-registered instance failed to connect")
	}
	if err := db.CloseDB(opts.Name); err != nil {
		t.Fatalf("CloseDB: %v", err)
	}
	if err := db.CloseDB(opts.Name); err != nil {
		t.Fatalf("idempotent CloseDB: %v", err)
	}
	if _, err := db.Query(context.Background(), opts.Name, "SELECT 1"); err == nil {
		t.Fatal("expect not found after CloseDB")
	}
	if err := db.CreateDB(db.Options{URL: "sqlite://:memory:"}); err == nil {
		t.Fatal("expect name required error")
	}
}

// TestCreateDB_NameOptions 名称由结构体与 Option 共同决定，Option 后应用；最终名为空则报错
func TestCreateDB_NameOptions(t *testing.T) {
	for _, tt := range []struct {
		name, original, override string
		applyOverride, wantError bool
	}{
		{name: "struct", original: "struct"},
		{name: "option", override: "option", applyOverride: true},
		{name: "override", original: "original", override: "override", applyOverride: true},
		{name: "missing", wantError: true},
		{name: "empty override", original: "original", applyOverride: true, wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			opts := db.Options{URL: "sqlite://:memory:"}
			if tt.original != "" {
				opts.Name = uniq(tt.original)
			}
			wantName := opts.Name
			var overrides []db.Option
			calls := 0
			if tt.applyOverride {
				wantName = tt.override
				if wantName != "" {
					wantName = uniq(wantName)
				}
				overrides = append(overrides, func(o *db.Options) {
					calls++
					o.Name = wantName
				})
			}
			err := db.CreateDB(opts, overrides...)
			if tt.applyOverride && calls != 1 {
				t.Fatalf("option called %d times, want 1", calls)
			}
			if tt.wantError {
				if err == nil || !strings.Contains(err.Error(), "name is required") {
					t.Fatalf("want name required error, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.CloseDB(wantName) })
			if g := db.GetDB(context.Background(), wantName); g == nil {
				t.Fatalf("GetDB(%q) returned nil", wantName)
			}
			if err := db.CreateDB(db.Options{Name: uniq("other"), URL: opts.URL}, db.Name(wantName)); err == nil {
				t.Fatal("duplicate final name must be rejected")
			}
		})
	}
}

// TestQuery_Types 驱动原生类型透传，NULL 为 nil，不 panic
func TestQuery_Types(t *testing.T) {
	name := uniq("test-query-types")
	if err := db.CreateDB(db.Options{Name: name, URL: "sqlite://:memory:", LogLevel: logger.Silent}); err != nil {
		t.Fatalf("CreateDB: %v", err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })
	rows, err := db.Query(context.Background(), name, "SELECT 1 AS a, NULL AS b, 'x' AS c, 1.5 AS d")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	want := map[string]any{"a": int64(1), "b": nil, "c": "x", "d": 1.5}
	if len(rows) != 1 || !reflect.DeepEqual(rows[0], want) {
		t.Fatalf("got %#v, want %#v", rows, want)
	}
}

func TestQuery_DuplicateColumns(t *testing.T) {
	name := uniq("test-duplicate-columns")
	if err := db.CreateDB(db.Options{Name: name, URL: "sqlite://:memory:", LogLevel: logger.Silent}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })
	ctx := context.Background()
	for _, query := range []string{
		"SELECT 1 AS id, 2 AS id",
		"SELECT 1 AS id, 2 AS id WHERE 0",
	} {
		t.Run(query, func(t *testing.T) {
			called := false
			cnt, err := db.StreamBatch(ctx, name, query, nil, 1, func([]map[string]any) error {
				called = true
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), `duplicate column name "id"`) || cnt != 0 || called {
				t.Fatalf("StreamBatch: cnt=%d, called=%v, err=%v", cnt, called, err)
			}
			rows, err := db.Query(ctx, name, query)
			if err == nil || !strings.Contains(err.Error(), `duplicate column name "id"`) || len(rows) != 0 {
				t.Fatalf("Query: rows=%v, err=%v", rows, err)
			}
		})
	}
	rows, err := db.Query(ctx, name, "SELECT 1 AS first_id, 2 AS second_id")
	want := []map[string]any{{"first_id": int64(1), "second_id": int64(2)}}
	if err != nil || !reflect.DeepEqual(rows, want) {
		t.Fatalf("unique aliases: rows=%v, err=%v, want=%v", rows, err, want)
	}
}

// TestDriverSchemeMatchesDialectorName 内置子包注册的默认 scheme 与 Dialector.Name() 保持一致。
func TestDriverSchemeMatchesDialectorName(t *testing.T) {
	for _, scheme := range []string{"mysql", "sqlite"} {
		d, err := db.GetDriver(scheme)
		if err != nil {
			t.Fatalf("GetDriver(%s): %v", scheme, err)
		}
		dialector, err := d("user:pass@tcp(localhost:3306)/x", &db.Options{})
		if err != nil {
			t.Fatalf("Dialector(%s): %v", scheme, err)
		}
		if name := dialector.Name(); name != scheme {
			t.Fatalf("scheme %q != Dialector.Name() %q", scheme, name)
		}
	}
}

// customDialector 模拟本库未内置子包的自定义方言（如 clickhouse）。
type customDialector struct {
	gorm.Dialector
	name string
}

func (d customDialector) Name() string { return d.name }

var errConfigProbe = errors.New("config probe")

type configProbeDialector struct {
	customDialector
	skip bool
}

func (d *configProbeDialector) Initialize(g *gorm.DB) error {
	d.skip = g.SkipDefaultTransaction
	return errConfigProbe
}

func TestDefaultTransaction(t *testing.T) {
	for _, name := range []string{"mysql", "sqlite", "clickhouse"} {
		t.Run(name, func(t *testing.T) {
			d := &configProbeDialector{customDialector: customDialector{sqlite.Open(":memory:"), name}}
			ctx := context.Background()
			opts := db.Options{LogLevel: logger.Silent}
			if _, err := db.Open(ctx, d, opts); !errors.Is(err, errConfigProbe) {
				t.Fatalf("Open: %v", err)
			}
			if want := name != "clickhouse"; d.skip != want {
				t.Fatalf("Open SkipDefaultTransaction=%v, want %v", d.skip, want)
			}
			scheme := uniq("config-probe")
			db.Register(scheme, func(string, *db.Options) (gorm.Dialector, error) { return d, nil })
			opts.URL = scheme + "://test"
			if _, err := db.OpenDB(ctx, opts); !errors.Is(err, errConfigProbe) {
				t.Fatalf("OpenDB: %v", err)
			}
			if want := name != "clickhouse"; d.skip != want {
				t.Fatalf("OpenDB SkipDefaultTransaction=%v, want %v", d.skip, want)
			}
		})
	}
}

func TestPrepareStmtDisabledByDefault(t *testing.T) {
	ctx := context.Background()
	for _, entry := range []string{"Open", "OpenDB", "GetDB"} {
		t.Run(entry, func(t *testing.T) {
			opts := memoryOpts(uniq("prepare-disabled"))
			var g *gorm.DB
			var err error
			switch entry {
			case "Open":
				g, err = db.Open(ctx, sqlite.Open(":memory:"), opts)
			case "OpenDB":
				g, err = db.OpenDB(ctx, opts)
			case "GetDB":
				err = db.CreateDB(opts)
				if err == nil {
					t.Cleanup(func() { _ = db.CloseDB(opts.Name) })
					g = db.GetDB(ctx, opts.Name)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if entry != "GetDB" {
				pool, err := g.DB()
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = pool.Close() })
			}
			if g.PrepareStmt {
				t.Fatal("PrepareStmt must be disabled by default")
			}
			for _, pool := range []gorm.ConnPool{g.ConnPool, g.Statement.ConnPool} {
				if _, ok := pool.(*gorm.PreparedStmtDB); ok {
					t.Fatal("unexpected prepared statement cache")
				}
			}
		})
	}
}

// TestOpen_WithoutRegister Open 直接使用传入的方言，无需 Register
func TestOpen_WithoutRegister(t *testing.T) {
	d := customDialector{sqlite.Open(":memory:"), uniq("custom-test")}
	g, err := db.Open(context.Background(), d, db.Options{LogLevel: logger.Silent})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if pool, err := g.DB(); err == nil {
		t.Cleanup(func() { _ = pool.Close() })
	}
	var n int
	if err := g.Raw("SELECT 1").Scan(&n).Error; err != nil || n != 1 {
		t.Fatalf("query: n=%d, err=%v", n, err)
	}
}

// TestOpen_NameDefaults Open / OpenDB 的名称为空时回落到 default，Option 覆盖结构体
func TestOpen_NameDefaults(t *testing.T) {
	for _, tt := range []struct {
		name, original, override, want string
		applyOverride                  bool
	}{
		{name: "default", want: "default"},
		{name: "struct", original: "original", want: "original"},
		{name: "option", original: "original", override: "override", want: "override", applyOverride: true},
		{name: "empty option", original: "original", want: "default", applyOverride: true},
	} {
		for _, entry := range []string{"Open", "OpenDB"} {
			t.Run(entry+"/"+tt.name, func(t *testing.T) {
				opts := db.Options{Name: tt.original, LogLevel: logger.Silent}
				var overrides []db.Option
				calls := 0
				if tt.applyOverride {
					overrides = append(overrides, func(o *db.Options) {
						calls++
						o.Name = tt.override
					})
				}
				probe := &configProbeDialector{customDialector: customDialector{sqlite.Open(":memory:"), "sqlite"}}
				if entry == "OpenDB" {
					scheme := uniq("name-probe")
					db.Register(scheme, func(_ string, o *db.Options) (gorm.Dialector, error) {
						if o.Name != tt.want {
							t.Errorf("factory name=%q, want %q", o.Name, tt.want)
						}
						return probe, nil
					})
					opts.URL = scheme + "://probe"
				}
				var err error
				if entry == "Open" {
					_, err = db.Open(context.Background(), probe, opts, overrides...)
				} else {
					_, err = db.OpenDB(context.Background(), opts, overrides...)
				}
				if !errors.Is(err, errConfigProbe) || !strings.Contains(err.Error(), "name="+tt.want+",") {
					t.Fatalf("want probe error with name %q, got %v", tt.want, err)
				}
				if tt.applyOverride && calls != 1 {
					t.Fatalf("option called %d times, want 1", calls)
				}
			})
		}
	}
}

// TestStreamBatch_InvalidBatch batch<=0 或回调为 nil 应立即返回错误，而不是 panic 或退化为一次性加载。
func TestStreamBatch_InvalidBatch(t *testing.T) {
	name := uniq("test-batch-invalid")
	if err := db.CreateDB(db.Options{Name: name, URL: "sqlite://:memory:", LogLevel: logger.Silent}); err != nil {
		t.Fatalf("CreateDB: %v", err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })
	for _, b := range []int{0, -1} {
		if _, err := db.StreamBatch(context.Background(), name, "SELECT 1", nil, b, func([]map[string]any) error { return nil }); err == nil {
			t.Fatalf("batch=%d: expect error", b)
		}
	}
	if _, err := db.Stream(context.Background(), name, "SELECT 1 WHERE 0", nil, nil); err == nil {
		t.Fatal("Stream with nil handle must return error even on empty result set")
	}
	if _, err := db.StreamBatch(context.Background(), name, "SELECT 1 WHERE 0", nil, 10, nil); err == nil {
		t.Fatal("StreamBatch with nil callback must return error even on empty result set")
	}

	// 验证空结果集不触发回调、多批次与尾批切分正确且回调直接保留批次切片时互不覆盖。
	ctx := context.Background()
	cnt, err := db.StreamBatch(ctx, name, "SELECT 1 AS n WHERE 0", nil, 2, func([]map[string]any) error {
		t.Fatal("callback must not be called on empty result set")
		return nil
	})
	if err != nil || cnt != 0 {
		t.Fatalf("empty StreamBatch: cnt=%d, err=%v", cnt, err)
	}

	var retained [][]map[string]any
	cnt, err = db.StreamBatch(ctx, name, "SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5", nil, 2, func(rows []map[string]any) error {
		retained = append(retained, rows)
		return nil
	})
	wantBatches := [][]map[string]any{
		{{"n": int64(1)}, {"n": int64(2)}},
		{{"n": int64(3)}, {"n": int64(4)}},
		{{"n": int64(5)}},
	}
	if err != nil || cnt != 5 || !reflect.DeepEqual(retained, wantBatches) {
		t.Fatalf("StreamBatch: cnt=%d, err=%v, got=%v, want=%v", cnt, err, retained, wantBatches)
	}
	if cap(retained[0]) != 2 || cap(retained[1]) != 2 || cap(retained[2]) != 1 {
		t.Fatalf("batch capacities = [%d, %d, %d], want [2, 2, 1]", cap(retained[0]), cap(retained[1]), cap(retained[2]))
	}

	// 验证超大 batch（含 math.MaxInt）下不触发 makeslice panic，且仅返回 1 行尾批时容量缩容为 1，不占住整批底层数组。
	for _, hugeBatch := range []int{1_000_000, math.MaxInt} {
		var tail []map[string]any
		cnt, err = db.StreamBatch(ctx, name, "SELECT 1 AS n", nil, hugeBatch, func(rows []map[string]any) error {
			tail = rows
			return nil
		})
		if err != nil || cnt != 1 || len(tail) != 1 || cap(tail) != 1 {
			t.Fatalf("batch=%d tail: cnt=%d, len=%d, cap=%d, err=%v; want len=1, cap=1", hugeBatch, cnt, len(tail), cap(tail), err)
		}
	}
}

// TestGetDB_Unreachable MaxRetry<0 时无超时的调用持续等待直至 CloseDB 唤醒；
// 带超时的 GetDB / Query 则按各自 ctx 提前返回 DeadlineExceeded，且不中断后台共享拨号。
func TestGetDB_Unreachable(t *testing.T) {
	name := uniq("test-unreachable")
	if err := db.CreateDB(db.Options{Name: name, URL: "mysql://root:root@tcp(127.0.0.1:1)/db?charset=utf8mb4", MaxRetry: -1}); err != nil {
		t.Fatalf("CreateDB: %v", err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })

	// 无超时的调用在库不可达时保持等待。
	returned := make(chan *gorm.DB, 1)
	go func() {
		returned <- db.GetDB(context.Background(), name)
	}()

	// 带超时的 GetDB 与 Query 在等待期间按 ctx 提前退出，不阻塞协程。
	shortCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if err := db.GetDB(shortCtx, name).Exec("SELECT 1").Error; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("GetDB with timeout ctx: want DeadlineExceeded, got %v", err)
	}
	qCtx, qCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer qCancel()
	if _, err := db.Query(qCtx, name, "SELECT 1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Query with timeout ctx: want DeadlineExceeded, got %v", err)
	}

	select {
	case <-returned:
		t.Fatal("background GetDB returned while the database is still unreachable")
	default:
	}

	if err := db.CloseDB(name); err != nil {
		t.Fatalf("CloseDB: %v", err)
	}
	select {
	case g := <-returned:
		if g == nil || g.Error == nil || !strings.Contains(g.Error.Error(), "closed") {
			t.Fatalf("want closed error handle when woken by CloseDB, got %v", g)
		}
		if err := g.Exec("SELECT 1").Error; err == nil || !strings.Contains(err.Error(), "closed") {
			t.Fatalf("want chained closed error, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("CloseDB did not wake blocked GetDB waiter")
	}

	if err := db.GetDB(context.Background(), name).Exec("SELECT 1").Error; err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("want chained not found error after CloseDB, got %v", err)
	}
}

// TestGetDB_ContextCancelDoesNotAbortSharedDial 短超时请求提前取消时，仅退出自身等待，后台拨号完成后后续请求直接复用。
func TestGetDB_ContextCancelDoesNotAbortSharedDial(t *testing.T) {
	name := uniq("ctx-shared-dial")
	d := newBlocking()
	db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent}, d, 0)
	t.Cleanup(func() { _ = db.CloseDB(name) })

	shortCtx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- db.GetDB(shortCtx, name).Exec("SELECT 1").Error
	}()
	<-d.started
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled caller did not exit promptly")
	}

	// 放行后台拨号后，后续调用可直接拿到已完成初始化的连接池。
	close(d.release)
	var n int
	if err := db.GetDB(context.Background(), name).Raw("SELECT 1").Scan(&n).Error; err != nil || n != 1 {
		t.Fatalf("shared dial result unavailable: n=%d, err=%v", n, err)
	}
}

// TestConnectDB_TimeoutWaitersDoNotAccumulateChannels 验证单轮拨号阻塞期间多波次请求超时退出时，
// 始终复用唯一共享拨号轮次（*dialCall），不产生额外拨号轮次，且 CloseDB 后正确摘除并回收旧池。
func TestConnectDB_TimeoutWaitersDoNotAccumulateChannels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		name := uniq("timeout-no-chan-leak")
		d := newBlocking()
		db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent}, d, 0)
		defer func() { _ = db.CloseDB(name) }()

		if got := db.DialRoundForTest(name); got != 0 {
			t.Fatalf("dial round before first call = %#x, want 0", got)
		}

		runTimeoutWave := func(n int) {
			var wg sync.WaitGroup
			for range n {
				wg.Go(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
					defer cancel()
					if _, err := db.Query(ctx, name, "SELECT 1"); !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("want DeadlineExceeded, got %v", err)
					}
				})
			}
			wg.Wait()
		}

		// 首轮触发共享拨号，阻塞在 d.release 上。
		runTimeoutWave(64)
		<-d.started
		round := db.DialRoundForTest(name)
		if round == 0 {
			close(d.release)
			t.Fatal("expected active shared dial round")
		}

		// 多波次并发等待者超时退出期间，必须始终共用同一个 dialCall，不新建拨号轮次（若重复 Initialize，d.started 会 panic）。
		for wave := range 8 {
			runTimeoutWave(128)
			if got := db.DialRoundForTest(name); got != round {
				close(d.release)
				t.Fatalf("wave %d dial round = %#x, want %#x", wave, got, round)
			}
		}

		// CloseDB 立即注销实例，放行阻塞中的旧拨号后旧连接池被自动关闭。
		if err := db.CloseDB(name); err != nil {
			close(d.release)
			t.Fatalf("CloseDB: %v", err)
		}
		if got := db.DialRoundForTest(name); got != 0 {
			close(d.release)
			t.Fatalf("dial round after CloseDB = %#x, want 0", got)
		}

		close(d.release)
		synctest.Wait()
		if pool := d.Pool(); pool == nil || pool.Ping() == nil {
			t.Fatalf("stale pool created after CloseDB must be closed, pool=%v", pool)
		}
	})
}

type countLogger struct {
	infos atomic.Int32
	errs  atomic.Int32
}

func (l *countLogger) Info(context.Context, string, ...any)  { l.infos.Add(1) }
func (l *countLogger) Warn(context.Context, string, ...any)  {}
func (l *countLogger) Error(context.Context, string, ...any) { l.errs.Add(1) }

// TestGetDB_MaxRetryZero 不重试：首次建连失败不缓存连接并返回携带错误的会话，故障恢复后再次 GetDB 懒建连成功并缓存。
func TestGetDB_MaxRetryZero(t *testing.T) {
	name := uniq("test-maxretry-zero")
	logCount := &countLogger{}
	db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent, MaxRetry: 0, Log: logCount}, &flakyDialector{Dialector: sqlite.Open(":memory:"), failures: 1}, 0)
	t.Cleanup(func() { _ = db.CloseDB(name) })

	if err := db.GetDB(context.Background(), name).Exec("SELECT 1").Error; err == nil || !strings.Contains(err.Error(), "initialize failed") {
		t.Fatalf("MaxRetry=0 must propagate dial error on first failure, got %v", err)
	}
	if logCount.errs.Load() != 1 {
		t.Fatalf("error log count=%d, want 1", logCount.errs.Load())
	}

	// 首次失败未缓存连接，后续调用重新懒建连成功后缓存并返回可用连接。
	g := db.GetDB(context.Background(), name)
	if g == nil || g.Error != nil {
		t.Fatalf("subsequent GetDB must redial and succeed after fault recovery, err=%v", g.Error)
	}
	var n int
	if err := g.Raw("SELECT 1").Scan(&n).Error; err != nil || n != 1 {
		t.Fatalf("SELECT 1 = %d, err=%v", n, err)
	}
	if logCount.infos.Load() != 1 {
		t.Fatalf("info log count=%d, want 1", logCount.infos.Load())
	}
}

// TestGetDB_MaxRetryExhausted 有限重试耗尽后 GetDB 返回携带错误的会话，不再无限等待。
func TestGetDB_MaxRetryExhausted(t *testing.T) {
	name := uniq("test-maxretry-exhausted")
	db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent, MaxRetry: 2}, &flakyDialector{Dialector: sqlite.Open(":memory:"), failures: 100}, 20*time.Millisecond)
	t.Cleanup(func() { _ = db.CloseDB(name) })

	start := time.Now()
	g := db.GetDB(context.Background(), name)
	if g == nil || g.Error == nil {
		t.Fatal("expected error handle after MaxRetry exhausted")
	}
	// 2 次重试间隔约 40ms，允许调度抖动。
	if d := time.Since(start); d < 40*time.Millisecond {
		t.Fatalf("returned too fast: %v", d)
	}
}

// TestMaxRetryOption 验证 db.MaxRetry Option 可覆盖结构体配置（含显式覆盖为 0 与覆盖为正整数重试）。
func TestMaxRetryOption(t *testing.T) {
	t.Run("override negative with zero", func(t *testing.T) {
		scheme := uniq("maxretry-opt-zero")
		var attempts atomic.Int32
		db.Register(scheme, func(string, *db.Options) (gorm.Dialector, error) {
			return &flakyDialector{
				Dialector: sqlite.Open(":memory:"),
				failures:  10,
				onAttempt: func() { attempts.Add(1) },
			}, nil
		})
		name := uniq("maxretry-opt-zero")
		if err := db.CreateDB(
			db.Options{Name: name, URL: scheme + "://test", MaxRetry: -1, LogLevel: logger.Silent},
			db.MaxRetry(0),
		); err != nil {
			t.Fatalf("CreateDB: %v", err)
		}
		t.Cleanup(func() { _ = db.CloseDB(name) })

		if g := db.GetDB(context.Background(), name); g == nil || g.Error == nil {
			t.Fatal("expected error handle when db.MaxRetry(0) overrides MaxRetry=-1")
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts = %d, want 1", got)
		}
	})

	t.Run("override zero with positive", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			scheme := uniq("maxretry-opt-pos")
			var attempts atomic.Int32
			db.Register(scheme, func(string, *db.Options) (gorm.Dialector, error) {
				return &flakyDialector{
					Dialector: sqlite.Open(":memory:"),
					failures:  2,
					onAttempt: func() { attempts.Add(1) },
				}, nil
			})
			name := uniq("maxretry-opt-pos")
			if err := db.CreateDB(
				db.Options{Name: name, URL: scheme + "://test", MaxRetry: 0, LogLevel: logger.Silent},
				db.MaxRetry(2),
			); err != nil {
				t.Fatalf("CreateDB: %v", err)
			}
			defer func() { _ = db.CloseDB(name) }()

			start := time.Now()
			g := db.GetDB(context.Background(), name)
			if g == nil || g.Error != nil {
				t.Fatalf("expected connection after 2 retries, err=%v", g.Error)
			}
			// 默认重试间隔 10s，2 次重试虚拟时间推进 20s。
			if elapsed := time.Since(start); elapsed < 20*time.Second {
				t.Fatalf("elapsed = %v, want >= 20s", elapsed)
			}
			if got := attempts.Load(); got != 3 {
				t.Fatalf("attempts = %d, want 3", got)
			}
		})
	})
}

// TestQueryAndStream_ConnectFailure 验证懒建连失败或等待期间关闭时 Query / Stream / StreamBatch 返回错误。
func TestQueryAndStream_ConnectFailure(t *testing.T) {
	ctx := context.Background()

	t.Run("dial error propagated", func(t *testing.T) {
		name := uniq("stream-dial-fail")
		db.CreateForTest(
			db.Options{Name: name, LogLevel: logger.Silent, MaxRetry: 0},
			&flakyDialector{Dialector: sqlite.Open(":memory:"), failures: 10},
			0,
		)
		t.Cleanup(func() { _ = db.CloseDB(name) })

		if _, err := db.Query(ctx, name, "SELECT 1"); err == nil || !strings.Contains(err.Error(), "initialize failed") {
			t.Fatalf("Query: want initialize failed error, got %v", err)
		}
		if _, err := db.Stream(ctx, name, "SELECT 1", nil, func(int64, []any) error { return nil }); err == nil || !strings.Contains(err.Error(), "initialize failed") {
			t.Fatalf("Stream: want initialize failed error, got %v", err)
		}
		if _, err := db.StreamBatch(ctx, name, "SELECT 1", nil, 10, func([]map[string]any) error { return nil }); err == nil || !strings.Contains(err.Error(), "initialize failed") {
			t.Fatalf("StreamBatch: want initialize failed error, got %v", err)
		}
	})

	t.Run("closed during dial", func(t *testing.T) {
		name := uniq("stream-close-during-dial")
		d := newBlocking()
		db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent}, d, 0)

		errCh := make(chan error, 1)
		go func() {
			_, err := db.Query(ctx, name, "SELECT 1")
			errCh <- err
		}()
		<-d.started
		if err := db.CloseDB(name); err != nil {
			t.Fatalf("CloseDB: %v", err)
		}
		select {
		case err := <-errCh:
			if err == nil || !strings.Contains(err.Error(), "closed") {
				t.Fatalf("Query during CloseDB: want closed error, got %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Query did not exit after CloseDB")
		}
		close(d.release)
		deadline := time.Now().Add(2 * time.Second)
		for pool := d.Pool(); pool == nil || pool.Ping() == nil; {
			if time.Now().After(deadline) {
				t.Fatal("pool created during CloseDB must be closed")
			}
			time.Sleep(5 * time.Millisecond)
			pool = d.Pool()
		}
	})
}

func TestGetDB_ConcurrentWaitersKeepTheirDialResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		name := uniq("test-synctest-round")
		release := make(chan struct{})
		d := &flakyDialector{Dialector: sqlite.Open(":memory:"), failures: 1, releaseFailure: release}
		db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent}, d, 0)
		defer func() { _ = db.CloseDB(name) }()

		const waiters = 8
		ctx := context.Background()
		results := make(chan *gorm.DB, waiters)
		for range waiters {
			go func() { results <- db.GetDB(ctx, name) }()
		}
		synctest.Wait()
		close(release)
		if g := <-results; g == nil || g.Error == nil {
			t.Fatal("first dial should fail")
		}
		if g := db.GetDB(ctx, name); g == nil || g.Error != nil {
			t.Fatalf("a new caller should redial successfully, err=%v", g.Error)
		}
		for range waiters - 1 {
			if g := <-results; g == nil || g.Error == nil {
				t.Fatal("waiter received a connection from the next dial")
			}
		}
	})
}

// flakyDialector 前 failures 次 Initialize 直接失败，之后委托真实 dialector。
type flakyDialector struct {
	gorm.Dialector
	failures       int
	releaseFailure <-chan struct{}
	onAttempt      func()
}

func (d *flakyDialector) Initialize(gdb *gorm.DB) error {
	if d.onAttempt != nil {
		d.onAttempt()
	}
	if d.failures > 0 {
		if d.releaseFailure != nil {
			<-d.releaseFailure
		}
		d.failures--
		return errors.New("initialize failed (test)")
	}
	return d.Dialector.Initialize(gdb)
}

// failingPlugin 在 Initialize 里记录建出的连接池。Initialize 由拨号 goroutine 调用，
// 测试主 goroutine 会并发读取，因此用原子指针保存，避免数据竞争。
type failingPlugin struct {
	pool atomic.Pointer[sql.DB]
	err  error
}

func (*failingPlugin) Name() string { return "failing-plugin" }

func (p *failingPlugin) Initialize(g *gorm.DB) error {
	pool, _ := g.DB()
	p.pool.Store(pool)
	return p.err
}

// Pool 安全读取 Initialize 记录的连接池，未初始化前返回 nil。
func (p *failingPlugin) Pool() *sql.DB { return p.pool.Load() }

type pluginDialector struct {
	gorm.Dialector
	plugin *failingPlugin
}

func (d pluginDialector) Apply(c *gorm.Config) error {
	c.Plugins = map[string]gorm.Plugin{d.plugin.Name(): d.plugin}
	return nil
}

func TestOpen_PluginFailureClosesPool(t *testing.T) {
	for _, entry := range []string{"Open", "OpenDB", "GetDB"} {
		t.Run(entry, func(t *testing.T) {
			want := errors.New("plugin initialization failed")
			plugin := &failingPlugin{err: want}
			d := pluginDialector{Dialector: sqlite.Open(":memory:"), plugin: plugin}
			opts := db.Options{Name: uniq("plugin-failure"), LogLevel: logger.Silent}
			var g *gorm.DB
			var err error
			switch entry {
			case "Open":
				g, err = db.Open(context.Background(), d, opts)
			case "OpenDB":
				scheme := uniq("plugin-failure")
				db.Register(scheme, func(string, *db.Options) (gorm.Dialector, error) { return d, nil })
				opts.URL = scheme + "://test"
				g, err = db.OpenDB(context.Background(), opts)
			case "GetDB":
				db.CreateForTest(opts, d, time.Hour)
				t.Cleanup(func() { _ = db.CloseDB(opts.Name) })
				go func() { db.GetDB(context.Background(), opts.Name) }()
				deadline := time.Now().Add(2 * time.Second)
				for {
					if pool := plugin.Pool(); pool != nil {
						if err := pool.Ping(); err != nil && strings.Contains(err.Error(), "closed") {
							break
						}
					}
					if time.Now().After(deadline) {
						t.Fatal("failed initialization must close pool")
					}
					time.Sleep(5 * time.Millisecond)
				}
			}
			if entry != "GetDB" && !errors.Is(err, want) {
				t.Fatalf("want plugin error, got %v", err)
			}
			if g != nil {
				t.Fatal("failed open must not return a GORM instance")
			}
			pool := plugin.Pool()
			if pool == nil {
				t.Fatal("plugin did not receive initialized pool")
			}
			t.Cleanup(func() { _ = pool.Close() })
			if err := pool.Ping(); err == nil || !strings.Contains(err.Error(), "closed") {
				t.Fatalf("failed initialization must close pool, got %v", err)
			}
		})
	}
}

// TestQuery_NotFound 未注册的实例名返回 error 而不是 panic
func TestQuery_NotFound(t *testing.T) {
	if _, err := db.Query(context.Background(), uniq("not-registered"), "SELECT 1"); err == nil {
		t.Fatal("expect not found error")
	}
}

// TestGetDB_ChainableErrors 验证未注册实例与建连失败实例返回的 *gorm.DB 均支持全套 GORM 链式调用并保留原始错误链。
func TestGetDB_ChainableErrors(t *testing.T) {
	type sample struct {
		ID   uint `gorm:"primaryKey"`
		Name string
	}

	dialErr := errors.New("root dial refused")
	failName := uniq("chain-dial-fail")
	db.CreateForTest(
		db.Options{Name: failName, LogLevel: logger.Silent, MaxRetry: 0},
		&pluginDialector{Dialector: sqlite.Open(":memory:"), plugin: &failingPlugin{err: dialErr}},
		0,
	)
	t.Cleanup(func() { _ = db.CloseDB(failName) })

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	for _, tt := range []struct {
		name            string
		inst            string
		ctx             context.Context
		cancelAfterOpen bool
		wantSub         string
		wantIs          error
	}{
		{"not found", uniq("missing-inst"), context.Background(), false, "not found", nil},
		{"not found nil ctx", uniq("missing-nil-ctx"), nil, false, "not found", nil},
		{"not found canceled ctx", uniq("missing-canceled-ctx"), canceledCtx, false, "not found", nil},
		{"dial failed", failName, context.Background(), false, "root dial refused", dialErr},
		{"dial failed then ctx canceled", failName, context.Background(), true, "root dial refused", dialErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			check := func(op string, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), tt.wantSub) {
					t.Fatalf("%s: got err=%v, want substring %q", op, err, tt.wantSub)
				}
				if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
					t.Fatalf("%s: error chain lost %v: got %v", op, tt.wantIs, err)
				}
				if errors.Is(err, gorm.ErrInvalidTransaction) || errors.Is(err, gorm.ErrInvalidDB) {
					t.Fatalf("%s: error polluted with GORM placeholder error: %v", op, err)
				}
				if errors.Is(err, context.Canceled) {
					t.Fatalf("%s: original error overwritten by context.Canceled: %v", op, err)
				}
			}

			ctx := tt.ctx
			var cancelReq context.CancelFunc
			if tt.cancelAfterOpen {
				ctx, cancelReq = context.WithCancel(ctx)
				defer cancelReq()
			}
			g := db.GetDB(ctx, tt.inst)
			if cancelReq != nil {
				cancelReq()
			}
			if g == nil {
				t.Fatal("GetDB returned nil")
			}
			check("g.Error", g.Error)

			var list []sample
			check("Where+Find", g.Where("name = ?", "alice").Order("id").Limit(5).Find(&list).Error)
			check("Create", g.Create(&sample{Name: "alice"}).Error)
			check("Updates", g.Model(&sample{ID: 1}).Updates(map[string]any{"name": "bob"}).Error)
			check("Delete", g.Delete(&sample{ID: 1}).Error)

			var cnt int64
			check("Count", g.Table("samples").Count(&cnt).Error)

			var n int
			check("Raw+Scan", g.Raw("SELECT 1").Scan(&n).Error)
			check("Exec", g.Exec("DELETE FROM samples").Error)

			rows, err := g.Raw("SELECT 1").Rows()
			if rows != nil {
				_ = rows.Close()
				t.Fatal("Rows returned non-nil *sql.Rows")
			}
			check("Rows", err)
			check("Row+Scan", g.Raw("SELECT 1").Row().Scan(&n))

			var s string
			check("Model+Row+Scan", g.Model(&sample{}).Select("name").Where("id = ?", 1).Row().Scan(&s))
			check("Table+Row+Scan", g.Table("samples").Select("name").Row().Scan(&s))
			modelRows, err := g.Model(&sample{}).Select("name").Rows()
			if modelRows != nil {
				_ = modelRows.Close()
				t.Fatal("Model+Rows returned non-nil *sql.Rows")
			}
			check("Model+Rows", err)
			var scanned sample
			check("Model+Scan", g.Model(&sample{}).Where("id = ?", 1).Scan(&scanned).Error)

			txCalled := false
			check("Transaction", g.Transaction(func(*gorm.DB) error {
				txCalled = true
				return nil
			}))
			if txCalled {
				t.Fatal("Transaction callback must not run on failed handle")
			}
			check("Begin", g.Begin().Error)
			check("Connection", g.Connection(func(*gorm.DB) error {
				txCalled = true
				return nil
			}))

			sqlDB, err := g.DB()
			if sqlDB != nil {
				t.Fatal("DB() returned non-nil *sql.DB")
			}
			check("DB", err)
			check("AutoMigrate", g.AutoMigrate(&sample{}))
		})
	}
}

// blockingDialector Initialize 先通知 started，等 release 后再真正建连，并记下建出的连接池。
// pool 由拨号 goroutine 写入、测试主 goroutine 读取，用原子指针避免数据竞争。
type blockingDialector struct {
	gorm.Dialector
	started, release chan struct{}
	pool             atomic.Pointer[sql.DB]
}

func (d *blockingDialector) Initialize(gdb *gorm.DB) error {
	close(d.started)
	<-d.release
	if err := d.Dialector.Initialize(gdb); err != nil {
		return err
	}
	pool, _ := gdb.DB()
	d.pool.Store(pool)
	return nil
}

// Pool 安全读取建出的连接池，未建出前返回 nil。
func (d *blockingDialector) Pool() *sql.DB { return d.pool.Load() }

func newBlocking() *blockingDialector {
	return &blockingDialector{Dialector: sqlite.Open(":memory:"), started: make(chan struct{}), release: make(chan struct{})}
}

// TestClose_DuringConnect 建连过程中 CloseDB（含同名重新注册）：等待者立即唤醒并返回携带 closed 错误的会话，
// 旧实例后台建连完成后的连接池被立即关闭，不会污染同名新注册实例。
func TestClose_DuringConnect(t *testing.T) {
	name := uniq("test-close-connect")
	d := newBlocking()
	db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent}, d, 0)
	returned := make(chan *gorm.DB, 1)
	go func() { returned <- db.GetDB(context.Background(), name) }()
	<-d.started
	if err := db.CloseDB(name); err != nil {
		t.Fatalf("CloseDB: %v", err)
	}
	// 底层拨号尚未放行时，CloseDB 已应唤醒等待者并返回 closed 错误会话。
	select {
	case g := <-returned:
		if g == nil || g.Error == nil || !strings.Contains(g.Error.Error(), "closed") {
			t.Fatalf("GetDB must return closed error after CloseDB, got %v", g)
		}
	case <-time.After(time.Second):
		t.Fatal("GetDB did not exit after CloseDB")
	}

	// 旧拨号尚未结束时立即同名重新 CreateDB 并建连，放行旧拨号后新实例不得被覆盖。
	if err := db.CreateDB(memoryOpts(name)); err != nil {
		t.Fatalf("re-CreateDB: %v", err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })
	newG := db.GetDB(context.Background(), name)
	if newG == nil || newG.Error != nil {
		t.Fatalf("re-registered GetDB failed: %v", newG)
	}
	newPool, err := newG.DB()
	if err != nil {
		t.Fatal(err)
	}

	close(d.release)
	deadline := time.Now().Add(2 * time.Second)
	for pool := d.Pool(); pool == nil || pool.Ping() == nil; {
		if time.Now().After(deadline) {
			t.Fatal("pool created during CloseDB must be closed")
		}
		time.Sleep(5 * time.Millisecond)
		pool = d.Pool()
	}

	afterPool, err := db.GetDB(context.Background(), name).DB()
	if err != nil || afterPool != newPool || afterPool.Ping() != nil {
		t.Fatalf("re-registered instance pool corrupted: same=%v, err=%v", afterPool == newPool, err)
	}
}

// TestClose_BeforeConnect 未建连就 CloseDB：配置已注销，不发起拨号，后续访问报未找到。
func TestClose_BeforeConnect(t *testing.T) {
	name := uniq("test-close-before")
	d := newBlocking()
	close(d.release)
	db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent}, d, 0)
	if err := db.CloseDB(name); err != nil {
		t.Fatalf("CloseDB: %v", err)
	}
	if _, err := db.Query(context.Background(), name, "SELECT 1"); err == nil {
		t.Fatal("expect not found error after CloseDB")
	}
	select {
	case <-d.started:
		t.Fatal("dialed after CloseDB")
	default:
	}
}

// TestTransaction_CommitAndRollback 已连上的实例可以提交和回滚。
func TestTransaction_CommitAndRollback(t *testing.T) {
	ctx := context.Background()
	run := func(name string, fn func(*gorm.DB) error) error {
		return db.GetDB(ctx, name).Transaction(fn)
	}

	name := uniq("transaction-healthy")
	if err := db.CreateDB(memoryOpts(name)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })
	g := db.GetDB(ctx, name)
	if err := g.Exec("CREATE TABLE t(id INTEGER)").Error; err != nil {
		t.Fatal(err)
	}
	if err := run(name, func(tx *gorm.DB) error { return tx.Exec("INSERT INTO t VALUES (1)").Error }); err != nil {
		t.Fatalf("commit: %v", err)
	}
	rollbackErr := errors.New("rollback test")
	if err := run(name, func(tx *gorm.DB) error {
		if err := tx.Exec("INSERT INTO t VALUES (2)").Error; err != nil {
			return err
		}
		return rollbackErr
	}); !errors.Is(err, rollbackErr) {
		t.Fatalf("rollback: %v", err)
	}
	var count int64
	g = db.GetDB(ctx, name)
	if err := g.Table("t").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("count=%d, err=%v; want only committed row", count, err)
	}
}

// TestGetDB_RetryUntilConnected 第一次拨号失败时 GetDB 继续等，重试成功后缓存至实例并返回可用连接。
func TestGetDB_RetryUntilConnected(t *testing.T) {
	name := uniq("test-retry")
	db.CreateForTest(db.Options{Name: name, LogLevel: logger.Silent, MaxRetry: 1}, &flakyDialector{Dialector: sqlite.Open(":memory:"), failures: 1}, 100*time.Millisecond)
	t.Cleanup(func() { _ = db.CloseDB(name) })

	start := time.Now()
	got := make(chan *gorm.DB, 1)
	go func() { got <- db.GetDB(context.Background(), name) }()
	var g *gorm.DB
	select {
	case g = <-got:
	case <-time.After(5 * time.Second):
		t.Fatal("GetDB still waiting")
	}
	if g == nil {
		t.Fatal("GetDB returned nil")
	}
	if d := time.Since(start); d < 100*time.Millisecond {
		t.Fatalf("GetDB returned in %v, want to wait for the retry", d)
	}
	var n int
	if err := g.Raw("SELECT 1").Scan(&n).Error; err != nil || n != 1 {
		t.Fatalf("SELECT 1 = %d, err=%v", n, err)
	}
}

// 以下用可控驱动观察「连上 → 中断 → 恢复」。
// 真实 MySQL 只能看到池指针；这里能数清本库有没有重新 Initialize，以及坏连接错误类型是否会换物理连接。

var (
	errDown   = errors.New("database is down (test)")
	errBroken = errors.New("connection reset (test)")
)

// outageServer 模拟数据库宕机与重启：down 时拒绝新连接，重启后 epoch 变化使旧连接失效。
type outageServer struct {
	down  atomic.Bool
	epoch atomic.Int64
	dials atomic.Int64 // 物理连接建立次数
	inits atomic.Int64 // Dialector.Initialize 次数，即本库拨号次数
	plain bool         // 旧连接失效时报普通错误，而不是 driver.ErrBadConn
}

func (s *outageServer) Connect(context.Context) (driver.Conn, error) {
	if s.down.Load() {
		return nil, errDown
	}
	s.dials.Add(1)
	return &outageConn{s: s, epoch: s.epoch.Load()}, nil
}

func (s *outageServer) Driver() driver.Driver { return outageDriver{s} }

type outageDriver struct{ s *outageServer }

func (d outageDriver) Open(string) (driver.Conn, error) { return d.s.Connect(context.Background()) }

type outageConn struct {
	s      *outageServer
	epoch  int64
	broken atomic.Bool
}

func (c *outageConn) check() error {
	if c.broken.Load() {
		return errBroken
	}
	if c.s.down.Load() || c.epoch != c.s.epoch.Load() {
		if c.s.plain {
			c.broken.Store(true) // 普通错误不会让 database/sql 丢弃这条坏连接
			return errBroken
		}
		return driver.ErrBadConn
	}
	return nil
}

func (c *outageConn) QueryContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	return &oneRow{}, nil
}

func (c *outageConn) Ping(context.Context) error          { return c.check() }
func (c *outageConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *outageConn) Begin() (driver.Tx, error)           { return nil, errors.New("unsupported") }
func (c *outageConn) Close() error                        { return nil }

type oneRow struct{ done bool }

func (r *oneRow) Columns() []string { return []string{"n"} }
func (r *oneRow) Close() error      { return nil }
func (r *oneRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(1)
	return nil
}

// outageDialector 把可控连接池注入 GORM，其余方法复用 sqlite 方言。
type outageDialector struct {
	gorm.Dialector
	s *outageServer
}

func (d *outageDialector) Initialize(g *gorm.DB) error {
	d.s.inits.Add(1)
	g.ConnPool = sql.OpenDB(d.s)
	return nil
}

// TestGetDB_OutageAndRecover 连上之后数据库异常：GetDB 不阻塞、不重拨。
// driver.ErrBadConn 会换物理连接并恢复；普通错误会把坏连接留在池里。
func TestGetDB_OutageAndRecover(t *testing.T) {
	for _, tt := range []struct {
		name  string
		plain bool
	}{
		{"driver reports bad conn", false},
		{"driver reports plain error", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &outageServer{plain: tt.plain}
			name := uniq("outage")
			opts := db.Options{Name: name, LogLevel: logger.Silent, Output: io.Discard, MaxOpenConns: 1, MaxIdleConns: 1}
			db.CreateForTest(opts, &outageDialector{Dialector: sqlite.Open(":memory:"), s: s}, 0)
			t.Cleanup(func() { _ = db.CloseDB(name) })
			ctx := context.Background()

			rows, err := db.Query(ctx, name, "SELECT 1")
			if err != nil || len(rows) != 1 || rows[0]["n"] != int64(1) {
				t.Fatalf("before outage: rows=%v, err=%v", rows, err)
			}
			g := db.GetDB(ctx, name)
			pool, err := g.DB()
			if err != nil {
				t.Fatal(err)
			}
			if n := s.inits.Load(); n != 1 {
				t.Fatalf("inits=%d, want 1", n)
			}

			s.down.Store(true)
			dials := s.dials.Load()
			_, err = db.Query(ctx, name, "SELECT 1")
			if err == nil {
				t.Fatal("query must fail during outage")
			}
			t.Logf("during outage: err=%v, inits=%d, dials=%d", err, s.inits.Load(), s.dials.Load())
			done := make(chan struct{})
			go func() { db.GetDB(ctx, name); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("GetDB blocked during outage")
			}
			g2 := db.GetDB(ctx, name)
			pool2, err := g2.DB()
			if err != nil || pool2 != pool {
				t.Fatalf("pool replaced: %v", err)
			}
			if n := s.inits.Load(); n != 1 {
				t.Fatalf("reconnected: inits=%d, want 1", n)
			}

			s.epoch.Add(1)
			s.down.Store(false)
			rows, err = db.Query(ctx, name, "SELECT 1")
			t.Logf("after recovery: rows=%v, err=%v, inits=%d, dials=%d", rows, err, s.inits.Load(), s.dials.Load())
			if !tt.plain {
				if err != nil || len(rows) != 1 || rows[0]["n"] != int64(1) {
					t.Fatalf("want auto recovery, got rows=%v, err=%v", rows, err)
				}
				if s.dials.Load() <= dials {
					t.Fatal("expected a new physical connection")
				}
			} else {
				if err == nil {
					t.Fatal("plain error connection must stay broken")
				}
				if s.dials.Load() != dials {
					t.Fatal("unexpected new physical connection")
				}
			}

			if !tt.plain {
				s.epoch.Add(1)
				rows, err = db.Query(ctx, name, "SELECT 1")
				t.Logf("idle restart: rows=%v, err=%v, dials=%d", rows, err, s.dials.Load())
				if err != nil || len(rows) != 1 || rows[0]["n"] != int64(1) {
					t.Fatalf("want auto recovery on first query, got rows=%v, err=%v", rows, err)
				}
			}
			if n := s.inits.Load(); n != 1 {
				t.Fatalf("inits=%d, want 1 (no reconnect by this library)", n)
			}
		})
	}
}

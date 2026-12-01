package postgres_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-io/db"
	"github.com/golang-io/db/postgres"
	"github.com/libtnb/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func dialectorDSN(t *testing.T, d gorm.Dialector) string {
	t.Helper()
	v := reflect.ValueOf(d)
	for v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	f := v.FieldByName("DSN")
	if !f.IsValid() {
		t.Fatalf("dialector %T does not expose DSN field", d)
	}
	return f.String()
}

func dialectorOptionCount(t *testing.T, d gorm.Dialector) int {
	t.Helper()
	v := reflect.ValueOf(d)
	for v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	f := v.FieldByName("OptionOpenDB")
	if !f.IsValid() {
		t.Fatalf("dialector %T does not expose OptionOpenDB field", d)
	}
	return f.Len()
}

func TestPostgresDriverRegistration(t *testing.T) {
	const want = "postgres://user:pass@localhost:5432/mydb?sslmode=disable"
	for _, scheme := range []string{"postgres", "postgresql"} {
		factory, err := db.GetDriver(scheme)
		if err != nil {
			t.Fatalf("GetDriver(%s) failed: %v", scheme, err)
		}
		d, err := factory("user:pass@localhost:5432/mydb?sslmode=disable", &db.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if d.Name() != "postgres" {
			t.Fatalf("expected dialector name postgres, got %s", d.Name())
		}
		if dsn := dialectorDSN(t, d); dsn != want {
			t.Fatalf("%s dsn = %q, want %q", scheme, dsn, want)
		}
	}
}

func TestPostgresDialectorDSN(t *testing.T) {
	for _, tt := range []struct{ name, dsn, want string }{
		{"url", "user:pass@localhost:5432/mydb", "postgres://user:pass@localhost:5432/mydb"},
		{"query", "user:pass@localhost:5432/mydb?sslmode=require&connect_timeout=5", "postgres://user:pass@localhost:5432/mydb?sslmode=require&connect_timeout=5"},
		{"empty", "", "postgres://"},
		{"postgres prefix", "postgres://host/db", "postgres://host/db"},
		{"postgresql prefix", "postgresql://host/db", "postgresql://host/db"},
		{"uppercase postgres prefix", "POSTGRES://host/db", "postgres://host/db"},
		{"uppercase postgresql prefix", "POSTGRESQL://host/db", "postgresql://host/db"},
		{"mixed-case prefix", "PoStGrEsQl://host/db", "postgresql://host/db"},
		{"url in query", "user:pass@localhost/db?note=https%3A%2F%2Fexample.com", "postgres://user:pass@localhost/db?note=https%3A%2F%2Fexample.com"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if dsn := dialectorDSN(t, postgres.Dialector(tt.dsn)); dsn != tt.want {
				t.Fatalf("dsn = %q, want %q", dsn, tt.want)
			}
		})
	}
}

func TestPostgresNewDSN(t *testing.T) {
	for _, prefix := range []string{"", "postgres://", "POSTGRESQL://"} {
		name := t.TempDir()
		opts := db.Options{URL: prefix + "user:pass@localhost:5432/mydb?sslmode=disable"}
		if err := postgres.New(opts, db.Name(name)); err != nil {
			t.Fatalf("postgres.New DSN: %v", err)
		}
		t.Cleanup(func() { _ = db.CloseDB(name) })
	}
}

// TestPostgresInvalidDSN 非法 URL 或非法参数在 CreateDB / OpenDB / New / Open 阶段立即返回错误，不登记实例。
func TestPostgresInvalidDSN(t *testing.T) {
	for _, tt := range []struct {
		name string
		dsn  string
	}{
		{"key value format", "host=localhost user=demo dbname=app"},
		{"invalid port", "user:pass@localhost:notaport/mydb"},
		{"unclosed ipv6 bracket", "user:pass@[::1:5432/mydb"},
		{"invalid percent encoding", "user:pa%zz@localhost:5432/mydb"},
		{"invalid connect_timeout", "user:pass@localhost:5432/mydb?connect_timeout=abc"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			name := t.TempDir()
			if err := postgres.New(db.Options{Name: name, URL: tt.dsn}); err == nil {
				_ = db.CloseDB(name)
				t.Fatalf("postgres.New(%q) succeeded, want parse error", tt.dsn)
			}
			if _, err := postgres.Open(context.Background(), db.Options{URL: tt.dsn, LogLevel: logger.Silent}); err == nil {
				t.Fatalf("postgres.Open(%q) succeeded, want parse error", tt.dsn)
			}
			if err := db.CreateDB(db.Options{Name: name, URL: "postgres://" + tt.dsn}); err == nil {
				_ = db.CloseDB(name)
				t.Fatalf("db.CreateDB(%q) succeeded, want parse error", tt.dsn)
			}
		})
	}
}

// TestPostgresRetryDoesNotMutateDialector 含 TimeZone 参数的方言重复 Initialize（模拟后台重试）不得污染原切片。
func TestPostgresRetryDoesNotMutateDialector(t *testing.T) {
	d := postgres.Dialector("user:pass@127.0.0.1:1/mydb?sslmode=disable&TimeZone=UTC&connect_timeout=1")
	for range 3 {
		g, err := gorm.Open(d, &gorm.Config{
			DisableAutomaticPing: true,
			Logger:               logger.Default.LogMode(logger.Silent),
		})
		if err != nil {
			t.Fatalf("Initialize without ping failed: %v", err)
		}
		if sqlDB, dbErr := g.DB(); dbErr == nil {
			_ = sqlDB.Close()
		}
	}
	if got := dialectorOptionCount(t, d); got != 0 {
		t.Fatalf("shared dialector OptionOpenDB len = %d after retries, want 0", got)
	}
}

// TestPostgresSavePointPropagatesAndQuotes 验证包装后的 SavePoint / RollbackTo 正确转义双引号并透传执行错误。
func TestPostgresSavePointPropagatesAndQuotes(t *testing.T) {
	sp, ok := postgres.Dialector("localhost/mydb").(gorm.SavePointerDialectorInterface)
	if !ok {
		t.Fatal("postgres.Dialector does not implement gorm.SavePointerDialectorInterface")
	}

	g, err := db.Open(context.Background(), sqlite.Open(":memory:"), db.Options{
		MaxOpenConns: 1,
		LogLevel:     logger.Silent,
	})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := g.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	if err := g.Exec("CREATE TABLE t(id INTEGER); INSERT INTO t VALUES (1)").Error; err != nil {
		t.Fatal(err)
	}

	tx := g.Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()

	// 回滚不存在的保存点必须返回错误，不能静默吞掉。
	if err := sp.RollbackTo(tx.Session(&gorm.Session{}), "missing"); err == nil {
		t.Fatal("RollbackTo missing savepoint returned nil error")
	}

	// 含双引号与分号的保存点名称必须被安全引用，不发生语法错误或 SQL 注入。
	name := `save"point; DROP TABLE t; --`
	if err := sp.SavePoint(tx, name); err != nil {
		t.Fatalf("SavePoint(%q): %v", name, err)
	}
	if err := tx.Exec("INSERT INTO t VALUES (2)").Error; err != nil {
		t.Fatal(err)
	}
	if err := sp.RollbackTo(tx, name); err != nil {
		t.Fatalf("RollbackTo(%q): %v", name, err)
	}
	if err := tx.Commit().Error; err != nil {
		t.Fatal(err)
	}

	var count int64
	if err := g.Table("t").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("count = %d, err = %v, want 1", count, err)
	}

	// 已提交事务上执行 SavePoint / RollbackTo 必须返回错误。
	if err := sp.SavePoint(tx.Session(&gorm.Session{}), "after_commit"); err == nil {
		t.Fatal("SavePoint on committed tx returned nil error")
	}
	if err := sp.RollbackTo(tx.Session(&gorm.Session{}), name); err == nil {
		t.Fatal("RollbackTo on committed tx returned nil error")
	}

	// DryRun 核对生成的 SQL 文本。
	dry := g.Session(&gorm.Session{DryRun: true})
	stmt := dry.Exec(`SAVEPOINT "` + strings.ReplaceAll(name, `"`, `""`) + `"`).Statement
	if !strings.Contains(stmt.SQL.String(), `SAVEPOINT "save""point; DROP TABLE t; --"`) {
		t.Fatalf("unexpected quoted SQL: %s", stmt.SQL.String())
	}
}

// TestPostgresRegistrationSnapshotsTarget 验证注册阶段解析出的连接目标会被后续懒拨号直接复用，
// 注册完成后修改外部 servicefile 不会使首次 GetDB 漂移到新端口。
func TestPostgresRegistrationSnapshotsTarget(t *testing.T) {
	startProbeListener := func(t *testing.T) (port int, hits *atomic.Int32) {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		counter := &atomic.Int32{}
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				counter.Add(1)
				_ = conn.Close()
			}
		}()
		return ln.Addr().(*net.TCPAddr).Port, counter
	}

	port1, hits1 := startProbeListener(t)
	port2, hits2 := startProbeListener(t)

	serviceFile := filepath.Join(t.TempDir(), "pg_service.conf")
	writeService := func(port int) {
		content := fmt.Sprintf("[app]\nhost=127.0.0.1\nport=%d\nuser=demo\ndbname=mydb\nsslmode=disable\nconnect_timeout=1\n", port)
		if err := os.WriteFile(serviceFile, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	writeService(port1)
	name := t.TempDir()
	dsn := "?service=app&servicefile=" + serviceFile
	if err := postgres.New(db.Options{Name: name, URL: dsn, LogLevel: logger.Silent}); err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })

	// 注册完成后改写 servicefile 指向第二个端口，首次懒拨号仍须连向注册时固定的第一个端口。
	writeService(port2)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = db.GetDB(ctx, name).Exec("SELECT 1").Error

	if hits1.Load() == 0 {
		t.Fatal("expected initial dial to connect to original port1")
	}
	if got := hits2.Load(); got != 0 {
		t.Fatalf("dial drifted to modified servicefile port2: hits2=%d, want 0", got)
	}
}

// TestPostgresEncodedTimeZoneStartupPacket 通过本地 PostgreSQL v3 握手桩验证 URL 编码时区参数：
// 启动包发出的 timezone 已百分号解码且不含冗余的 TimeZone / time_zone 键，同时 OptionAfterConnect 中 LoadLocation 成功执行。
func TestPostgresEncodedTimeZoneStartupPacket(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	startupCh := make(chan map[string]string, 8)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				var header [8]byte
				if _, err := io.ReadFull(c, header[:]); err != nil {
					return
				}
				msgLen := int(binary.BigEndian.Uint32(header[:4]))
				if msgLen < 8 {
					return
				}
				body := make([]byte, msgLen-8)
				if _, err := io.ReadFull(c, body); err != nil {
					return
				}
				params := make(map[string]string)
				fields := strings.Split(strings.TrimRight(string(body), "\x00"), "\x00")
				for i := 0; i+1 < len(fields); i += 2 {
					params[fields[i]] = fields[i+1]
				}
				startupCh <- params
				// 回复 AuthenticationOk ('R', len=8, code=0) 与 ReadyForQuery ('Z', len=5, 'I') 完成连接握手。
				_, _ = c.Write([]byte{'R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'})
				_, _ = io.Copy(io.Discard, c)
			}(conn)
		}
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	for _, tt := range []struct {
		name     string
		dsn      string
		wantTZ   string
		hasTZKey bool
	}{
		{
			name:     "TimeZone encoded slash",
			dsn:      fmt.Sprintf("user:pass@127.0.0.1:%d/mydb?sslmode=disable&TimeZone=America%%2FNew_York", port),
			wantTZ:   "America/New_York",
			hasTZKey: true,
		},
		{
			name:     "time_zone encoded slash",
			dsn:      fmt.Sprintf("user:pass@127.0.0.1:%d/mydb?sslmode=disable&time_zone=Asia%%2FShanghai", port),
			wantTZ:   "Asia/Shanghai",
			hasTZKey: true,
		},
		{
			name:     "timezone literal plus",
			dsn:      fmt.Sprintf("user:pass@127.0.0.1:%d/mydb?sslmode=disable&timezone=Etc/GMT+8", port),
			wantTZ:   "Etc/GMT+8",
			hasTZKey: true,
		},
		{
			name:     "timezone encoded plus",
			dsn:      fmt.Sprintf("user:pass@127.0.0.1:%d/mydb?sslmode=disable&TimeZone=Etc%%2FGMT%%2B8", port),
			wantTZ:   "Etc/GMT+8",
			hasTZKey: true,
		},
		{
			name:     "password and unrelated param ignored",
			dsn:      fmt.Sprintf("user:p%%3Ftimezone%%3DBad@127.0.0.1:%d/mydb?sslmode=disable&my_timezone=Ignored", port),
			hasTZKey: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g, err := gorm.Open(postgres.Dialector(tt.dsn), &gorm.Config{
				DisableAutomaticPing: true,
				Logger:               logger.Default.LogMode(logger.Silent),
			})
			if err != nil {
				t.Fatalf("gorm.Open: %v", err)
			}
			sqlDB, err := g.DB()
			if err != nil {
				t.Fatal(err)
			}
			defer sqlDB.Close()

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			conn, err := sqlDB.Conn(ctx)
			if err != nil {
				t.Fatalf("sqlDB.Conn (startup + AfterConnect): %v", err)
			}
			_ = conn.Close()

			params := <-startupCh
			if _, dup := params["TimeZone"]; dup {
				t.Fatalf("unexpected duplicate TimeZone key in startup packet: %v", params)
			}
			if _, dup := params["time_zone"]; dup {
				t.Fatalf("unexpected invalid time_zone key in startup packet: %v", params)
			}
			if tt.hasTZKey {
				if got := params["timezone"]; got != tt.wantTZ {
					t.Fatalf("startup timezone = %q, want %q (all params=%v)", got, tt.wantTZ, params)
				}
			} else if got, exists := params["timezone"]; exists && (got == "Bad" || got == "Ignored") {
				t.Fatalf("unexpected timezone leaked into startup packet: %v", params)
			}
		})
	}
}

// Package duckdb 提供 DuckDB 驱动接入（底层 github.com/duckdb/duckdb-go/v2，需要 CGO）。
//
// 引入该包（如 `_ "github.com/golang-io/db/duckdb"`）会自动向 db 注册 "duckdb" scheme。
// DSN 为文件路径；空字符串或 ":memory:" 为内存库。同一个 *sql.DB 的所有连接共享同一个库，
// 内存库在连接池关闭前一直存在，不需要像 SQLite 那样限制单连接或禁止回收。
package duckdb

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/golang-io/db"
	"gorm.io/gorm"
)

// ErrNotSupport 表示不支持的操作，可用 errors.Is 判断。
var ErrNotSupport = fmt.Errorf("duckdb: notsupport: %w", gorm.ErrUnsupportedDriver)

func init() {
	db.Register("duckdb", func(dsn string, _ *db.Options) (gorm.Dialector, error) {
		if err := validateDSN(dsn); err != nil {
			return nil, err
		}
		return Dialector(dsn), nil
	})
}

// validateDSN 按 duckdb-go 规则预校验 DSN 的 URL 语法；若解析失败，剥离 *url.Error 中回显的原始连接串以防泄露查询参数凭据。
func validateDSN(dsn string) error {
	if dsn == ":memory:" || strings.HasPrefix(dsn, ":memory:?") {
		dsn = dsn[len(":memory:"):]
	}
	if _, err := url.Parse(dsn); err != nil {
		if urlErr, ok := errors.AsType[*url.Error](err); ok && urlErr.Err != nil {
			return urlErr.Err
		}
		return err
	}
	return nil
}

// Dialector 返回 DuckDB 方言驱动。
func Dialector(dsn string) gorm.Dialector {
	return dialect{dsn: dsn}
}

// Open 立即打开 DuckDB 连接，不注册全局实例；调用方负责关闭。
func Open(ctx context.Context, options db.Options, opts ...db.Option) (*gorm.DB, error) {
	return db.OpenDB(ctx, options.WithScheme("duckdb"), opts...)
}

// New 按名登记 DuckDB 托管配置，首次 GetDB 时懒加载建连（失败按 MaxRetry 重试）。
func New(options db.Options, opts ...db.Option) error {
	return db.CreateDB(options.WithScheme("duckdb"), opts...)
}

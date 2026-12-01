// Package sqlite 提供 SQLite 驱动接入。
//
// 引入该包（如 `_ "github.com/golang-io/db/sqlite"`）会自动向 db 注册 "sqlite" scheme。
// WAL 等 PRAGMA 通过 DSN 的 _pragma 参数配置。
// 多连接共享的内存库用 memdb：URL 写 "file:/cache?vfs=memdb"，名字须以 / 开头。
package sqlite

import (
	"context"
	"errors"
	"net/url"
	"strings"

	"github.com/golang-io/db"
	"github.com/libtnb/sqlite"
	"gorm.io/gorm"
)

func init() {
	db.Register("sqlite", func(dsn string, opts *db.Options) (gorm.Dialector, error) {
		if err := validateDSN(dsn); err != nil {
			return nil, err
		}
		return dialectorOf(dsn, opts), nil
	})
}

// validateDSN 校验 SQLite 连接串：拒绝空串，以及含原始 NUL 字节或 %00 的 file URI
// （底层 C 引擎 sqlite3ParseUri 遇到 %00 会截断后续路径，导致打开截断后的文件或与 Go 侧内存库判定分歧）。
func validateDSN(dsn string) error {
	if dsn == "" {
		return errors.New("empty dsn: use a file path, :memory: or file: URI")
	}
	if strings.IndexByte(dsn, 0) >= 0 || strings.HasPrefix(dsn, "file:") && strings.Contains(dsn, "%00") {
		return errors.New("dsn must not contain NUL or %00")
	}
	return nil
}

// Dialector 返回 SQLite 方言驱动，供 db.Open 使用；内存库的连接池参数不会自动设置，需在 Options 中自行配置。
func Dialector(dsn string) gorm.Dialector {
	return dialectorOf(dsn, &db.Options{})
}

// dialectorOf 解析一次 DSN，生成方言并按库的类型设置连接池参数：
//   - 事务：DSN 未指定 _txlock 时追加 _txlock=immediate，事务开始即拿写锁，避免多连接下"先读后写"的事务
//     在升级写锁时直接报 database is locked（此时 busy_timeout 不生效）。事务外的读仍可并发。
//   - 内存库：数据挂在连接上，最后一个连接关闭即销毁，所以连接永不回收。
//     至少保留一个空闲连接，防止 MaxIdleConns <= 0 导致连接归还时销毁数据库。
//   - 私有内存库（:memory:、未以 / 开头的 memdb 等）：每个连接各自一个库，所以只能单连接。
func dialectorOf(dsn string, opts *db.Options) gorm.Dialector {
	dsnErr := validateDSN(dsn)
	fileURI := strings.HasPrefix(dsn, "file:")
	if fileURI {
		// SQLite sqlite3ParseUri 忽略 #fragment，但下游 Go 驱动（libtnb/sqlite、modernc.org/sqlite）
		// 按 '?' 切分查询串时不剥离 '#'，保留片段会导致参数值粘连 "#..." 建连失败或与 C 引擎解析分歧。
		dsn, _, _ = strings.Cut(dsn, "#")
	}
	name, query, _ := strings.Cut(dsn, "?")
	params, _ := url.ParseQuery(query)
	d := dialector{Dialector: sqlite.Dialector{DSN: dsn}, err: dsnErr}
	if dsn != "" && !params.Has("_txlock") {
		// 空查询串（如 "app.db?"）直接衔接参数，避免拼出 "?&"。
		if query == "" {
			d.DSN = name + "?_txlock=immediate"
		} else {
			d.DSN = name + "?" + query + "&_txlock=immediate"
		}
	}

	if fileURI {
		if u, err := url.Parse(name); err == nil {
			name = u.Path
			if u.Opaque != "" {
				name, _ = url.PathUnescape(u.Opaque)
			}
		}
	}
	mode := sqliteURIParam(query, "mode")
	cache := sqliteURIParam(query, "cache")
	var private bool
	switch {
	case name == ":memory:" || fileURI && mode == "memory":
		// SQLite 匿名空名字（file:?mode=memory&cache=shared）属于临时库，不会进入共享缓存列表。
		private = !(fileURI && name != "" && cache == "shared")
	case params.Get("vfs") == "memdb": // memdb：名字以 / 开头才在连接间共享
		private = len(name) < 2 || name[0] != '/' && name[0] != '\\'
	default: // 文件库
		return d
	}
	opts.ConnMaxLifeTime, opts.ConnMaxIdleTime = -1, -1
	opts.MaxIdleConns = max(opts.MaxIdleConns, 1)
	if private {
		opts.MaxOpenConns = 1
	}
	return d
}

// sqliteURIParam 按 SQLite sqlite3ParseUri 规则解析 URI 查询参数：
// 按 & 分隔并解码 %XX（不把 + 转为空格），同名参数重复出现时以最后一次为准。
func sqliteURIParam(query, key string) string {
	var val string
	for part := range strings.SplitSeq(query, "&") {
		k, v, _ := strings.Cut(part, "=")
		if k == "" {
			continue
		}
		if uk, err := url.PathUnescape(k); err == nil {
			k = uk
		}
		if k == key {
			if uv, err := url.PathUnescape(v); err == nil {
				v = uv
			}
			val = v
		}
	}
	return val
}

// dialector 统一拦截直接传入 Dialector 时的非法 DSN，并修正上游保存点操作未返回执行错误的问题。
type dialector struct {
	sqlite.Dialector
	err error
}

func (d dialector) Initialize(gdb *gorm.DB) error {
	if d.err != nil {
		return d.err
	}
	return d.Dialector.Initialize(gdb)
}

func (dialector) SavePoint(tx *gorm.DB, name string) error {
	return tx.Exec(`SAVEPOINT "` + strings.ReplaceAll(name, `"`, `""`) + `"`).Error
}

func (dialector) RollbackTo(tx *gorm.DB, name string) error {
	return tx.Exec(`ROLLBACK TO SAVEPOINT "` + strings.ReplaceAll(name, `"`, `""`) + `"`).Error
}

// Open 立即打开 SQLite 连接，不注册全局实例；调用方负责关闭。
func Open(ctx context.Context, options db.Options, opts ...db.Option) (*gorm.DB, error) {
	return db.OpenDB(ctx, withScheme(options), opts...)
}

// New 按名登记 SQLite 托管配置，首次 GetDB 时懒加载建连（失败按 MaxRetry 重试）。
func New(options db.Options, opts ...db.Option) error {
	return db.CreateDB(withScheme(options), opts...)
}

// withScheme 补齐 sqlite://，保留原始 DSN。
func withScheme(o db.Options) db.Options {
	if strings.HasPrefix(o.URL, "file:") {
		o.URL = "sqlite://" + o.URL
		return o
	}
	return o.WithScheme("sqlite")
}

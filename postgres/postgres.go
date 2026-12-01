// Package postgres 提供 PostgreSQL 驱动接入。
//
// 引入该包（如 `_ "github.com/golang-io/db/postgres"`）会自动向 db 注册 "postgres" 与 "postgresql" scheme。
// DSN 使用 URL 格式；根包去掉外层 scheme 后，工厂会补回 "postgres://" 并由 pgx.ParseConfig 预校验配置错误。
package postgres

import (
	"context"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/golang-io/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"
	gormpg "gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// parseURLTimeZone 按 libpq / pgx URI 规则提取并百分号解码查询串中的时区参数（time_zone / TimeZone / timezone）：
// 跳过认证信息段，按 '&' 切分且不将 '+' 转为空格（保留 Etc/GMT+8），同名参数重复出现时以最后一次为准。
func parseURLTimeZone(dsn string) (tz string, ok bool) {
	_, p, hasScheme := strings.Cut(dsn, "://")
	if !hasScheme {
		p = dsn
	}
	if i := strings.IndexAny(p, "@/"); i >= 0 && p[i] == '@' {
		p = p[i+1:]
	}
	_, query, hasQuery := strings.Cut(p, "?")
	if !hasQuery {
		return "", false
	}
	for part := range strings.SplitSeq(query, "&") {
		rawKey, rawVal, found := strings.Cut(part, "=")
		if !found {
			continue
		}
		key, err := url.PathUnescape(strings.Trim(rawKey, " "))
		if err != nil {
			continue
		}
		if key == "time_zone" || key == "TimeZone" || key == "timezone" {
			val, err := url.PathUnescape(strings.Trim(rawVal, " "))
			if err != nil {
				continue
			}
			tz, ok = val, true
		}
	}
	return tz, ok
}

func init() {
	// TODO: 当 URL 未显式配置 connect_timeout 且 opts.DialTimeout > 0 时，通过 stdlib.OptionBeforeConnect 回填 ConnectTimeout。
	factory := func(dsn string, _ *db.Options) (gorm.Dialector, error) {
		fullDSN := withScheme(dsn)
		// 在 CreateDB / OpenDB 阶段解析并固定连接配置（含 servicefile、passfile、环境变量等），
		// 使语法/参数错误立即返回，且后续懒建连与重试直接复用已解析配置，避免连接目标随外部文件或环境漂移。
		parsed, err := pgx.ParseConfig(fullDSN)
		if err != nil {
			return nil, err
		}
		return newDialector(fullDSN, parsed), nil
	}
	db.Register("postgres", factory)
	db.Register("postgresql", factory)
}

// Dialector 返回 PostgreSQL 方言驱动，dsn 可省略 postgres:// 前缀（已有前缀忽略大小写规范化为小写）。
// 只支持 URL 格式 DSN，key=value 格式请自行注册方言工厂。
func Dialector(dsn string) gorm.Dialector {
	fullDSN := withScheme(dsn)
	parsed, _ := pgx.ParseConfig(fullDSN)
	return newDialector(fullDSN, parsed)
}

func newDialector(fullDSN string, parsed *pgx.ConnConfig) gorm.Dialector {
	return dialector{
		Dialector: gormpg.Dialector{Config: &gormpg.Config{DSN: fullDSN}},
		parsed:    parsed,
	}
}

// withScheme 补回并规范化小写 URL scheme：pgx 仅把小写的 postgres:// 或 postgresql:// 开头的 DSN 当作 URL 解析。
func withScheme(dsn string) string {
	for _, prefix := range []string{"postgresql://", "postgres://"} {
		if len(dsn) >= len(prefix) && strings.EqualFold(dsn[:len(prefix)], prefix) {
			return prefix + dsn[len(prefix):]
		}
	}
	return "postgres://" + dsn
}

// dialector 包装上游 gorm.io/driver/postgres.Dialector，修正四处上游行为：
//  1. 复用构造阶段已解析的 *pgx.ConnConfig（深拷贝隔离），防止懒建连或重试期间外部配置变更导致目标漂移；
//  2. 隔离 Config 副本，防止含 TimeZone 参数的 DSN 在托管后台重试 Initialize 时向共享切片 OptionOpenDB 无限追加回调；
//  3. 对 URL 查询串中的时区参数做百分号解码并归一化为 timezone，避免 America%2FNew_York 等编码串原样发往启动包或令 LoadLocation 失败；
//  4. 修正 SavePoint / RollbackTo 丢弃 tx.Exec 返回值导致错误被吞掉且未转义标识符的问题（与 sqlite 子包一致）。
type dialector struct {
	gormpg.Dialector
	parsed *pgx.ConnConfig
}

func (d dialector) Initialize(gdb *gorm.DB) error {
	if d.Config != nil {
		cfg := *d.Config
		cfg.OptionOpenDB = slices.Clone(d.Config.OptionOpenDB)
		if d.parsed != nil && cfg.Conn == nil && cfg.DriverName == "" {
			connCfg := d.parsed.Copy()
			if cfg.PreferSimpleProtocol {
				connCfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
			}
			if tz, ok := parseURLTimeZone(cfg.DSN); ok {
				delete(connCfg.RuntimeParams, "time_zone")
				delete(connCfg.RuntimeParams, "TimeZone")
				connCfg.RuntimeParams["timezone"] = tz
				cfg.OptionOpenDB = append(cfg.OptionOpenDB, stdlib.OptionAfterConnect(func(_ context.Context, conn *pgx.Conn) error {
					loc, err := time.LoadLocation(tz)
					if err != nil {
						return err
					}
					conn.TypeMap().RegisterType(&pgtype.Type{
						Name:  "timestamp",
						OID:   pgtype.TimestampOID,
						Codec: &pgtype.TimestampCodec{ScanLocation: loc},
					})
					return nil
				}))
			}
			cfg.Conn = stdlib.OpenDB(*connCfg, cfg.OptionOpenDB...)
		}
		d.Config = &cfg
	}
	return d.Dialector.Initialize(gdb)
}

func (dialector) SavePoint(tx *gorm.DB, name string) error {
	return tx.Exec(`SAVEPOINT "` + strings.ReplaceAll(name, `"`, `""`) + `"`).Error
}

func (dialector) RollbackTo(tx *gorm.DB, name string) error {
	return tx.Exec(`ROLLBACK TO SAVEPOINT "` + strings.ReplaceAll(name, `"`, `""`) + `"`).Error
}

// Open 立即打开 PostgreSQL 连接，不注册全局实例；调用方负责关闭。
func Open(ctx context.Context, options db.Options, opts ...db.Option) (*gorm.DB, error) {
	return db.OpenDB(ctx, options.WithScheme("postgres"), opts...)
}

// New 按名登记 PostgreSQL 托管配置，首次 GetDB 时懒加载建连（失败按 MaxRetry 重试）。
func New(options db.Options, opts ...db.Option) error {
	return db.CreateDB(options.WithScheme("postgres"), opts...)
}

// Package db 封装 GORM，提供多驱动、命名实例和流式查询。
package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/callbacks"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

// Options 数据库连接配置，支持 YAML 反序列化。
// 零值字段使用默认值；负数表示按 database/sql 原生语义（不限制 / 不保留 / 不回收 / 不超时）。
// MaxRetry 例外：0 表示不重试（有明确语义），不套用“零值补默认”；小于 0 表示无限重试。
type Options struct {
	Name            string          `yaml:"Name"`            // 实例名；CreateDB 必填，OpenDB / Open 默认 "default"
	URL             string          `yaml:"URL"`             // 连接串，格式 scheme://dsn，如 mysql://... 或 sqlite://...
	MaskPassword    bool            `yaml:"MaskPassword"`    // URL 格式错误中的密码打码，默认关闭
	MaxIdleConns    int             `yaml:"MaxIdleConns"`    // 连接池最大空闲连接数，默认 10
	MaxOpenConns    int             `yaml:"MaxOpenConns"`    // 连接池最大打开连接数，默认 50
	ConnMaxLifeTime time.Duration   `yaml:"ConnMaxLifeTime"` // 连接最大存活时间，默认 1h
	ConnMaxIdleTime time.Duration   `yaml:"ConnMaxIdleTime"` // 连接最大空闲时间，默认 10m
	DialTimeout     time.Duration   `yaml:"DialTimeout"`     // 建连超时，默认 3s；由驱动工厂应用
	ReadTimeout     time.Duration   `yaml:"ReadTimeout"`     // 读超时，默认不设置；作用于后续查询
	WriteTimeout    time.Duration   `yaml:"WriteTimeout"`    // 写超时，默认不设置；由驱动工厂应用
	LongQueryTime   time.Duration   `yaml:"LongQueryTime"`   // 慢查询阈值，默认 5s
	MaxRetry        int             `yaml:"MaxRetry"`        // 建连失败后的最大重试次数：0 不重试直接报错；>0 再试 MaxRetry 次后报错；<0 无限重试
	Output          io.Writer       `yaml:"-"`               // SQL 日志输出，默认 os.Stdout
	Log             Logger          `yaml:"-"`               // 连接与重试日志，默认不输出
	LogLevel        logger.LogLevel `yaml:"-"`               // GORM 日志级别，默认 Warn
}

// Option 在默认值和 Options 配置之后覆盖字段，可显式设置零值。
type Option func(*Options)

// newOptions 补齐默认值，再应用显式覆盖项。
func newOptions(o Options, opts ...Option) Options {
	if o.MaxIdleConns == 0 {
		o.MaxIdleConns = 10
	}
	if o.MaxOpenConns == 0 {
		o.MaxOpenConns = 50
	}
	if o.ConnMaxLifeTime == 0 {
		o.ConnMaxLifeTime = time.Hour
	}
	if o.ConnMaxIdleTime == 0 {
		o.ConnMaxIdleTime = 10 * time.Minute
	}
	if o.DialTimeout == 0 {
		o.DialTimeout = 3 * time.Second
	}
	if o.LongQueryTime == 0 {
		o.LongQueryTime = 5 * time.Second
	}
	if o.Output == nil {
		o.Output = os.Stdout
	}
	if o.Log == nil {
		o.Log = noLogger{}
	}
	if o.LogLevel == 0 {
		o.LogLevel = logger.Warn
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

func Name(name string) Option                { return func(o *Options) { o.Name = name } }
func MaskPassword(enabled bool) Option       { return func(o *Options) { o.MaskPassword = enabled } }
func MaxIdleConns(n int) Option              { return func(o *Options) { o.MaxIdleConns = n } }
func MaxOpenConns(n int) Option              { return func(o *Options) { o.MaxOpenConns = n } }
func ConnMaxLifeTime(d time.Duration) Option { return func(o *Options) { o.ConnMaxLifeTime = d } }
func ConnMaxIdleTime(d time.Duration) Option { return func(o *Options) { o.ConnMaxIdleTime = d } }
func DialTimeout(d time.Duration) Option     { return func(o *Options) { o.DialTimeout = d } }
func ReadTimeout(d time.Duration) Option     { return func(o *Options) { o.ReadTimeout = d } }
func WriteTimeout(d time.Duration) Option    { return func(o *Options) { o.WriteTimeout = d } }
func LongQueryTime(d time.Duration) Option   { return func(o *Options) { o.LongQueryTime = d } }
func MaxRetry(n int) Option                  { return func(o *Options) { o.MaxRetry = n } }
func LogLevel(level logger.LogLevel) Option  { return func(o *Options) { o.LogLevel = level } }

// SQLOutput 设置 SQL 日志输出。
func SQLOutput(w io.Writer) Option {
	return func(o *Options) {
		if w != nil {
			o.Output = w
		}
	}
}

// Log 设置连接与重试日志输出。
func Log(l Logger) Option {
	return func(o *Options) {
		if l != nil {
			o.Log = l
		}
	}
}

// open 建立连接并配置连接池，初始化失败时关闭已创建的池。
func open(dialector gorm.Dialector, opts Options) (*gorm.DB, error) {
	// ClickHouse 批量写入通过默认事务的 Commit 发送数据。
	config := &gorm.Config{
		SkipDefaultTransaction:                   dialector.Name() != "clickhouse",
		DisableForeignKeyConstraintWhenMigrating: true,
		Logger: NewDBLogger(
			log.New(opts.Output, "", log.LstdFlags|log.Lmicroseconds),
			opts.LogLevel,
			opts.LongQueryTime,
		),
	}
	gdb, err := gorm.Open(dialector, config)
	if err != nil {
		_ = closeDB(gdb)
		return nil, fmt.Errorf("open db error: name=%s, %w", opts.Name, err)
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		_ = closeDB(gdb)
		return nil, fmt.Errorf("get sql.DB error: name=%s, %w", opts.Name, err)
	}
	// 先更新打开连接数上限，避免空闲连接数被已有池的旧上限截断。
	sqlDB.SetMaxOpenConns(opts.MaxOpenConns)
	sqlDB.SetMaxIdleConns(opts.MaxIdleConns)
	sqlDB.SetConnMaxLifetime(opts.ConnMaxLifeTime)
	sqlDB.SetConnMaxIdleTime(opts.ConnMaxIdleTime)
	return gdb, nil
}

// dialCall 保存单轮共享懒建连（lazy dial）的完成信号与建连结果。
// 同轮并发请求共用同一个 done 通道广播唤醒；请求因 ctx 超时或 CloseDB 提前退出 select 时，
// 运行时自动从通道等待队列摘除节点，不在本轮拨号中残留任何结果通道。
type dialCall struct {
	done chan struct{}
	gdb  *gorm.DB
	err  error
}

// dbInstance 保存托管数据库实例的配置、拨号协调状态与已就绪连接池。
// CreateDB 时登记至 instances（此时 db 为 nil）；首次建连成功后在锁内写入 db。
type dbInstance struct {
	opts      Options
	dialector gorm.Dialector
	db        *gorm.DB      // 已建连可用的连接池，受 mu 保护；未建连或已关闭时为 nil
	retry     time.Duration // 重试休眠间隔，默认 10s
	stop      chan struct{} // CloseDB 时关闭，立即唤醒等待者并中止重试休眠
	dialMu    sync.Mutex    // 保护 dialing，实例级互斥，避免慢实例建连阻塞其他实例
	dialing   *dialCall     // 当前进行中的共享拨号轮次；未在拨号时为 nil
}

func newDBInstance(opts Options, dialector gorm.Dialector) *dbInstance {
	return &dbInstance{
		opts:      opts,
		dialector: dialector,
		retry:     10 * time.Second,
		stop:      make(chan struct{}),
	}
}

func (inst *dbInstance) isStopped() bool {
	select {
	case <-inst.stop:
		return true
	default:
		return false
	}
}

func (inst *dbInstance) closedErr() error {
	return fmt.Errorf("db %q closed", inst.opts.Name)
}

// dial 按 MaxRetry 建连，成功后在锁内将可用连接池写入 inst.db。
// MaxRetry=0：首次失败立即返回；MaxRetry>0：再试 MaxRetry 次后返回；MaxRetry<0：无限重试直到成功或 CloseDB。
func (inst *dbInstance) dial() (*gorm.DB, error) {
	name := inst.opts.Name
	for attempt := 0; !inst.isStopped(); attempt++ {
		gdb, err := open(inst.dialector, inst.opts)
		if err == nil {
			mu.Lock()
			if instances[name] != inst {
				mu.Unlock()
				_ = closeDB(gdb)
				return nil, inst.closedErr()
			}
			inst.db = gdb
			mu.Unlock()
			inst.opts.Log.Info(context.Background(), "db connected", "name", name)
			return gdb, nil
		}
		inst.opts.Log.Error(context.Background(), "connect db error", "name", name, "attempt", attempt+1, "err", err)
		if inst.opts.MaxRetry >= 0 && attempt >= inst.opts.MaxRetry {
			return nil, err
		}
		timer := time.NewTimer(inst.retry)
		select {
		case <-inst.stop:
			timer.Stop()
			return nil, inst.closedErr()
		case <-timer.C:
		}
	}
	return nil, inst.closedErr()
}

// closeDB 关闭连接池，忽略尚未完成初始化的连接。
func closeDB(gdb *gorm.DB) error {
	if gdb == nil {
		return nil
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		return nil
	}
	return sqlDB.Close()
}

var (
	mu        sync.RWMutex
	instances = map[string]*dbInstance{} // CreateDB 登记的托管数据库实例
)

// sharedDial 获取当前正在进行的共享拨号轮次；若无在途拨号则启动新一轮。
// 拨号结束时先写入 d.gdb / d.err 并清空 inst.dialing，最后关闭 d.done 广播唤醒同轮等待者。
func (inst *dbInstance) sharedDial() *dialCall {
	inst.dialMu.Lock()
	defer inst.dialMu.Unlock()
	if inst.dialing == nil {
		d := &dialCall{done: make(chan struct{})}
		inst.dialing = d
		go func() {
			defer func() {
				inst.dialMu.Lock()
				inst.dialing = nil
				inst.dialMu.Unlock()
				close(d.done)
			}()
			mu.RLock()
			valid := instances[inst.opts.Name] == inst
			existing := inst.db
			mu.RUnlock()
			if !valid {
				d.err = inst.closedErr()
			} else if existing != nil {
				d.gdb = existing
			} else {
				d.gdb, d.err = inst.dial()
			}
		}()
	}
	return inst.dialing
}

// connectDB 获取已就绪连接；若尚未建连则懒建连并在成功后写入 inst.db。
// 等待建连期间若 ctx 取消或超时，当前调用提前返回 ctx.Err()，但不中断后台共享的拨号流程。
func connectDB(ctx context.Context, name string) (gdb *gorm.DB, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	mu.RLock()
	inst := instances[name]
	if inst != nil {
		gdb = inst.db
	}
	mu.RUnlock()
	if inst == nil {
		return nil, fmt.Errorf("db %q not found", name)
	}
	if gdb != nil {
		return gdb, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if inst.isStopped() {
		return nil, inst.closedErr()
	}

	d := inst.sharedDial()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-inst.stop:
		return nil, inst.closedErr()
	case <-d.done:
		if inst.isStopped() {
			return nil, inst.closedErr()
		}
		return d.gdb, d.err
	}
}

// CloseDB 移除托管实例并关闭已缓存的连接池；未注册时幂等返回 nil。
func CloseDB(name string) error {
	mu.Lock()
	inst := instances[name]
	delete(instances, name)
	var gdb *gorm.DB
	if inst != nil {
		gdb = inst.db
		inst.db = nil
		close(inst.stop)
	}
	mu.Unlock()
	return closeDB(gdb)
}

// errPool 为未注册或建连失败的会话提供错误占位连接池（gorm.ConnPool / driver.Connector），
// 确保链式查询、Row().Scan()、Transaction 与 DB() 均原样透传底层错误。
type errPool struct {
	err error
}

func (p errPool) Connect(context.Context) (driver.Conn, error)              { return nil, p.err }
func (p errPool) Driver() driver.Driver                                     { return nil }
func (p errPool) PrepareContext(context.Context, string) (*sql.Stmt, error) { return nil, p.err }
func (p errPool) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	return nil, p.err
}
func (p errPool) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	return nil, p.err
}

// QueryRowContext 构造携带 p.err 的 *sql.Row；内部固定传 context.Background()，
// 避免标准库 sql.DB.QueryRowContext 在调用 Connect 前因请求 ctx 已取消而覆盖原始错误。
func (p errPool) QueryRowContext(_ context.Context, _ string, _ ...any) *sql.Row {
	d := sql.OpenDB(p)
	row := d.QueryRowContext(context.Background(), "")
	_ = d.Close()
	return row
}
func (p errPool) BeginTx(context.Context, *sql.TxOptions) (gorm.ConnPool, error) { return p, nil }
func (p errPool) GetDBConn() (*sql.DB, error)                                    { return nil, p.err }

// errDialector 提供无网络连接的最小方言，支撑错误会话上的链式子句构造与 Migrator 调用。
type errDialector struct{}

func (errDialector) Name() string { return "error" }
func (errDialector) Initialize(gdb *gorm.DB) error {
	callbacks.RegisterDefaultCallbacks(gdb, &callbacks.Config{})
	return nil
}
func (d errDialector) Migrator(gdb *gorm.DB) gorm.Migrator {
	return migrator.Migrator{Config: migrator.Config{DB: gdb, Dialector: d}}
}
func (errDialector) DataTypeOf(*schema.Field) string { return "" }
func (errDialector) DefaultValueOf(*schema.Field) clause.Expression {
	return clause.Expr{SQL: "DEFAULT"}
}
func (errDialector) BindVarTo(w clause.Writer, _ *gorm.Statement, _ any) {
	_ = w.WriteByte('?')
}
func (errDialector) QuoteTo(w clause.Writer, s string) { _, _ = w.WriteString(s) }
func (errDialector) Explain(sql string, vars ...any) string {
	return logger.ExplainSQL(sql, nil, `'`, vars...)
}

var baseErrorDB = sync.OnceValue(func() *gorm.DB {
	gdb, _ := gorm.Open(errDialector{}, &gorm.Config{
		SkipDefaultTransaction: true,
		DisableAutomaticPing:   true,
		Logger:                 logger.Discard,
	})
	// GORM 在 db.Error != nil 时跳过 RowQuery，且 Model(...) 会预先将 stmt.Dest 设为模型对象；
	// 需检查 Dest 是否已是有效非空 *sql.Row，否则补齐携带错误的 *sql.Row 避免 .Row().Scan() 空指针崩溃。
	_ = gdb.Callback().Row().After("gorm:row").Register("db:err_row", func(tx *gorm.DB) {
		isRows, _ := tx.Get("rows")
		wantRows, _ := isRows.(bool)
		row, ok := tx.Statement.Dest.(*sql.Row)
		if !wantRows && (!ok || row == nil) && tx.Error != nil {
			tx.Statement.Dest = errPool{err: tx.Error}.QueryRowContext(tx.Statement.Context, "")
		}
	})
	return gdb
})

// newErrorDB 构造携带错误的非空 *gorm.DB，使未找到实例或建连失败均通过链式调用返回原始错误。
func newErrorDB(ctx context.Context, err error) *gorm.DB {
	if ctx == nil {
		ctx = context.Background()
	}
	tx := baseErrorDB().WithContext(ctx)
	pool := errPool{err: err}
	tx.Config.ConnPool = pool
	tx.Statement.ConnPool = pool
	tx.Error = err
	return tx
}

// GetDB 返回绑定 ctx 的会话句柄（*gorm.DB）；尚未连上时懒加载建连并缓存至托管实例。
// 实例未注册（含 CloseDB 移除后）、建连等待期间调用 CloseDB、ctx 取消/超时或本轮 MaxRetry 耗尽时，
// 均返回携带对应 Error 的非空 *gorm.DB（不返回 nil、不触发 panic），可在链式调用末尾（如 .Find(...).Error）或 gdb.Error 读取错误。
// 建连等待期间 ctx 取消仅使当前调用提前返回 ctx.Err()，不会中断后台正在进行的共享建连。
//
// 与 CloseDB 并发时的连接池边界（遵循 database/sql 原生关闭语义）：
//   - CloseDB 完成之后调用 GetDB：实例已移除，返回的 *gorm.DB 携带 not found 错误；
//   - CloseDB 之前已借出物理连接的操作（执行中的 SQL、已打开的 *sql.Rows、已开启的 *sql.Tx 事务）：
//     可正常执行完毕并提交，物理连接在归还池时自动关闭；
//   - CloseDB 之前仅拿到 *gorm.DB 句柄、尚未向池借出物理连接（或非事务的两次独立查询之间）发生 CloseDB：
//     后续借连接时返回 "sql: database is closed" 错误。
func GetDB(ctx context.Context, name string) *gorm.DB {
	gdb, err := connectDB(ctx, name)
	if err != nil {
		return newErrorDB(ctx, err)
	}
	return gdb.WithContext(ctx)
}

# db

基于 [GORM](https://gorm.io) 的数据库连接封装，提供统一 URL 接入、命名多实例管理、懒加载建连、连接池配置、双通道日志与流式查询。

## 安装

要求 Go **1.26+**。

```bash
go get github.com/golang-io/db
```

## 快速开始

```go
package main

import (
	"context"
	"log"

	"github.com/golang-io/db"
	_ "github.com/golang-io/db/sqlite"
)

func main() {
	if err := db.CreateDB(db.Options{Name: "default", URL: "sqlite://:memory:"}); err != nil {
		log.Fatal(err)
	}
	defer db.CloseDB("default")

	if err := db.GetDB(context.Background(), "default").Exec("SELECT 1").Error; err != nil {
		log.Fatal(err)
	}
}
```

不需要全局实例管理时，可直接打开连接（由调用方负责关闭）：

```go
gdb, err := db.OpenDB(ctx, db.Options{URL: os.Getenv("DB_URL")})
// 或直接使用子包（URL 可省略 scheme:// 前缀）：
gdb, err := sqlite.Open(ctx, db.Options{URL: ":memory:"})
```

## 驱动与 URL 格式

`CreateDB` / `OpenDB` 使用 `scheme://dsn` 格式的 `URL`（`scheme` 不区分大小写，外层前缀只剥离一次，DSN 原样传给驱动）。按需空白导入对应子包即可自动注册驱动；各子包同时提供 `New`、`Open`、`Dialector`，调用子包 `New` / `Open` 时可省略 `scheme://` 前缀。

| Scheme | 驱动子包 | URL 示例 |
|--------|----------|----------|
| `mysql` | `github.com/golang-io/db/mysql` | `mysql://user:pass@tcp(127.0.0.1:3306)/mydb?charset=utf8mb4&parseTime=True&loc=Local` |
| `postgres` / `postgresql` | `github.com/golang-io/db/postgres` | `postgres://user:pass@localhost:5432/mydb?sslmode=disable` |
| `sqlite` | `github.com/golang-io/db/sqlite` | `sqlite:///data/app.db`、`sqlite://file:/cache?vfs=memdb` |
| `duckdb` | `github.com/golang-io/db/duckdb` | `duckdb:///data/app.duckdb`、`duckdb://:memory:` |

各驱动要点：

- **MySQL**：DSN 未显式配置超时时，自动回填 `Options` 的 `DialTimeout` / `ReadTimeout` / `WriteTimeout`；生产环境建议配置 `readTimeout`（如 `readTimeout=30s`），防止握手或探活无响应时长期阻塞。
- **PostgreSQL**：仅支持 URL 格式 DSN（用户名或密码含 `@`、`:`、`/` 等字符需百分号编码）；`Options` 超时字段不回填，建连超时请通过 DSN 参数 `connect_timeout=<秒>` 设置。
- **SQLite**：纯 Go 实现（无需 CGO）。默认追加 `_txlock=immediate` 避免读写升级锁冲突，并自动为内存库关闭连接回收；进程内并发内存查询请使用共享内存库 `file:/name?vfs=memdb`（而非单连接的 `:memory:`），详见 [sqlite/README.md](sqlite/README.md)。
- **DuckDB**：依赖 CGO，内置 GORM 方言与迁移器；同一连接池共享内存库，不支持 `SAVEPOINT` 嵌套事务及修改已有列类型或约束。

### 注册其他驱动

未内置的 GORM 方言（如 ClickHouse）可在 `init()` 中通过 `db.Register` 注册（同名不可重复注册；`dialector.Name() == "clickhouse"` 时会自动保留 GORM 默认事务以支持批量写入）：

```go
import (
	"github.com/golang-io/db"
	"gorm.io/driver/clickhouse"
	"gorm.io/gorm"
)

func init() {
	db.Register("clickhouse", func(dsn string, _ *db.Options) (gorm.Dialector, error) {
		return clickhouse.Open("clickhouse://" + dsn), nil
	})
}
```

## 核心 API

| 函数 | 说明 |
|------|------|
| `CreateDB(options, ...Option) error` | 按 `Name` 登记配置并调用驱动工厂校验 URL / DSN 语法（引擎运行期配置项在建连时校验），不立即建连；首次 `GetDB` 时懒建连（并发合并） |
| `GetDB(ctx, name) *gorm.DB` | 返回绑定 `ctx` 的非空 `*gorm.DB`；未注册、等待期 `CloseDB`、`ctx` 取消/超时或本轮重试耗尽时将错误写入返回句柄的 `Error` 字段，随链式调用透出（`ctx` 取消仅退出当前等待，不中断后台建连） |
| `CloseDB(name) error` | 移除注册配置与缓存实例并关闭连接池，同时中止正在进行的重试等待；未注册时返回 `nil` |
| `OpenDB(ctx, options, ...Option)` | 按 URL 立即建连并返回 `*gorm.DB`，不注册、不重试 |
| `Open(ctx, dialector, options, ...Option)` | 使用指定 `gorm.Dialector` 立即建连（忽略 `URL` 与超时字段；若使用自带连接池需独占） |
| `Query(ctx, name, query, args...)` | 执行原生查询并返回 `[]map[string]any` |
| `Stream` / `StreamBatch` | 基于 `database/sql` 的逐行 / 分批流式查询，适合大结果集（列名在 `StreamBatch` 中须唯一） |
| `Register(scheme, factory)` / `GetDriver(scheme)` | 在 `init()` 中注册方言工厂或按名称获取工厂 |

`Query`、`Stream`、`StreamBatch` 返回的列值为驱动原生类型，`NULL` 为 `nil`，`[]byte` 自动转为 `string`。事务内请使用回调参数 `tx`，不要在事务或单连接 `:memory:` 的流式回调中再次调用 `GetDB`。

完整接口定义参见 [pkg.go.dev](https://pkg.go.dev/github.com/golang-io/db)。

## 配置项（`Options`）

`Options` 支持 YAML 反序列化，也可通过同名 `Option` 函数（如 `db.MaxOpenConns(100)`、`db.SQLOutput(w)`）覆盖。零值字段取默认值，负数按 `database/sql` 原生语义表示不限制或不回收（`MaxRetry` 除外）。

| 字段 | 默认值 | 说明 |
|------|--------|------|
| `Name` | `CreateDB` 必填；`OpenDB` / `Open` 为 `"default"` | 实例名称 |
| `URL` | 必填（`Open` 忽略） | 连接串，格式 `scheme://dsn` |
| `MaskPassword` | `false` | 外层 `scheme://dsn` 格式错误时对连接串中的密码打码；内层驱动解析与建连错误原样透传 |
| `MaxIdleConns` / `MaxOpenConns` | `10` / `50` | 最大空闲连接数 / 最大打开连接数 |
| `ConnMaxLifeTime` / `ConnMaxIdleTime` | `1h` / `10m` | 连接最大存活时间 / 最大空闲时间 |
| `DialTimeout` / `ReadTimeout` / `WriteTimeout` | `3s` / 不设置 / 不设置 | 建连 / 读 / 写超时（由驱动工厂按需应用） |
| `LongQueryTime` | `5s` | 慢查询日志阈值（超出标记 `SLOW:`） |
| `MaxRetry` | `0` | 懒建连失败重试次数（间隔 10s）：`0` 不重试，`>0` 重试 N 次，`<0` 无限重试 |
| `Output` | `os.Stdout` | SQL 日志输出目标（`yaml:"-"`，对应 `db.SQLOutput`） |
| `Log` | 空实现 | 连接与重试日志，兼容 `slog` 风格键值对（`yaml:"-"`） |
| `LogLevel` | `logger.Warn` | GORM SQL 日志级别（`yaml:"-"`） |

### YAML 配置示例

```yaml
Name: default
URL: mysql://user:pass@tcp(127.0.0.1:3306)/mydb?charset=utf8mb4&parseTime=True&loc=Local
MaskPassword: true
MaxIdleConns: 20
MaxOpenConns: 100
ConnMaxLifeTime: 30m
LongQueryTime: 1s
MaxRetry: 3
```

## 许可证

[MIT License](LICENSE)

// migrator_test.go 验证 DuckDB 迁移器的自增列与唯一约束处理。

package duckdb_test

import (
	"errors"
	"testing"
	"time"

	"github.com/golang-io/db/duckdb"
	"gorm.io/gorm"
)

func TestAddColumnRejectsAutoIncrement(t *testing.T) {
	for _, direct := range []bool{false, true} {
		name := "AutoMigrate"
		if direct {
			name = "AddColumn"
		}
		t.Run(name, func(t *testing.T) {
			g := open(t, "")
			if err := g.Exec("CREATE TABLE items(id UBIGINT PRIMARY KEY)").Error; err != nil {
				t.Fatal(err)
			}
			model := &struct {
				ID     uint
				Label  string
				Serial int64 `gorm:"autoIncrement"`
			}{}
			var err error
			if direct {
				err = g.Table("items").Migrator().AddColumn(model, "Label")
			} else {
				err = g.Table("items").AutoMigrate(&struct {
					ID    uint
					Label string
				}{})
			}
			if err != nil {
				t.Fatalf("ordinary column: %v", err)
			}
			if direct {
				err = g.Table("items").Migrator().AddColumn(model, "Serial")
			} else {
				err = g.Table("items").AutoMigrate(model)
			}
			if !errors.Is(err, duckdb.ErrNotSupport) {
				t.Fatalf("want unsupported, got %v", err)
			}
			if g.Migrator().HasColumn("items", "serial") {
				t.Fatal("rejected column was created")
			}
			var count int64
			if err := g.Raw("SELECT count(*) FROM duckdb_sequences()").Scan(&count).Error; err != nil || count != 0 {
				t.Fatalf("sequence count=%d, err=%v", count, err)
			}
			ignored := &struct {
				Serial int64 `gorm:"autoIncrement;-:migration"`
			}{}
			if err := g.Table("items").Migrator().AddColumn(ignored, "Serial"); err != nil {
				t.Fatalf("ignored field: %v", err)
			}
		})
	}
}

func TestAutoIncrementRepeatedMigration(t *testing.T) {
	type item struct {
		ID     uint
		Serial int64 `gorm:"autoIncrement;column:serial_no;unique"`
	}
	g := open(t, "")
	model := &item{}
	if err := g.Table("renamed").AutoMigrate(model); err != nil {
		t.Fatal(err)
	}
	stmt := &gorm.Statement{DB: g}
	if err := stmt.ParseWithSpecialTableName(model, "renamed"); err != nil {
		t.Fatal(err)
	}
	field := stmt.Schema.LookUpField("Serial")
	before := field.DefaultValue
	for range 2 {
		if err := g.Table("renamed").AutoMigrate(model); err != nil {
			t.Fatalf("repeat: %v", err)
		}
	}
	if field.DefaultValue != before {
		t.Fatal("cached schema field mutated")
	}
	row := &item{}
	if err := g.Table("renamed").Create(row).Error; err != nil || row.Serial == 0 {
		t.Fatalf("insert serial=%d err=%v", row.Serial, err)
	}
	noUnique := &struct {
		ID     uint
		Serial int64 `gorm:"autoIncrement;column:serial_no"`
	}{}
	if err := g.Table("renamed").AutoMigrate(noUnique); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("unique check skipped: %v", err)
	}
}

func TestAutoIncrementMigrationMismatch(t *testing.T) {
	for _, kind := range []string{"missing default", "wrong sequence", "wrong type"} {
		t.Run(kind, func(t *testing.T) {
			g := open(t, "")
			model := &struct {
				ID     uint
				Serial int64 `gorm:"autoIncrement"`
			}{}
			if err := g.Table("items").AutoMigrate(model); err != nil {
				t.Fatal(err)
			}
			var query string
			switch kind {
			case "missing default":
				query = "ALTER TABLE items ALTER COLUMN serial DROP DEFAULT"
			case "wrong sequence":
				if err := g.Exec("CREATE SEQUENCE other_seq").Error; err != nil {
					t.Fatal(err)
				}
				query = "ALTER TABLE items ALTER COLUMN serial SET DEFAULT nextval('other_seq')"
			case "wrong type":
				query = "ALTER TABLE items ALTER COLUMN serial TYPE VARCHAR"
			}
			if err := g.Exec(query).Error; err != nil {
				t.Fatal(err)
			}
			if err := g.Table("items").AutoMigrate(model); !errors.Is(err, duckdb.ErrNotSupport) {
				t.Fatalf("mismatch accepted: %v", err)
			}
		})
	}
}

func TestAutoIncrementExplicitDefault(t *testing.T) {
	for _, tt := range []struct {
		name          string
		model         any
		want          [2]int64
		wantSequences int64
	}{
		{
			name: "constant",
			model: &struct {
				ID     uint
				Serial int64 `gorm:"autoIncrement;default:7"`
			}{},
			want: [2]int64{7, 7},
		},
		{
			name: "dash",
			model: &struct {
				ID      uint
				Serial  int64 `gorm:"autoIncrement;default:(-)"`
				Ignored int64 `gorm:"autoIncrement;-:migration"`
			}{},
			want:          [2]int64{1, 2},
			wantSequences: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := open(t, "")
			for range 2 {
				if err := g.Table("items").AutoMigrate(tt.model); err != nil {
					t.Fatalf("migrate: %v", err)
				}
			}
			for range 2 {
				if err := g.Exec("INSERT INTO items DEFAULT VALUES").Error; err != nil {
					t.Fatal(err)
				}
			}
			var values []int64
			if err := g.Raw("SELECT serial FROM items ORDER BY id").Scan(&values).Error; err != nil {
				t.Fatal(err)
			}
			if len(values) != 2 || values[0] != tt.want[0] || values[1] != tt.want[1] {
				t.Fatalf("serial values=%v, want %v", values, tt.want)
			}
			var count int64
			if err := g.Raw("SELECT count(*) FROM duckdb_sequences() WHERE sequence_name = 'items_serial_seq'").Scan(&count).Error; err != nil {
				t.Fatal(err)
			}
			if count != tt.wantSequences {
				t.Fatalf("serial sequences=%d, want %d", count, tt.wantSequences)
			}
			if err := g.Raw("SELECT count(*) FROM duckdb_sequences() WHERE sequence_name = 'items_ignored_seq'").Scan(&count).Error; err != nil || count != 0 {
				t.Fatalf("ignored field must not create sequence: count=%d, err=%v", count, err)
			}
		})
	}
}

func TestAutoMigrateUnique(t *testing.T) {
	type account struct {
		ID    uint
		Email string `gorm:"unique"`
	}
	g := open(t, "")
	for range 2 {
		if err := g.AutoMigrate(&account{}); err != nil {
			t.Fatalf("migrate unchanged unique constraint: %v", err)
		}
	}
	if err := g.Create(&account{Email: "a@example.com"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Create(&account{Email: "a@example.com"}).Error; err == nil {
		t.Fatal("unique constraint must reject duplicate email")
	}

	withoutUnique := &struct {
		ID    uint
		Email string
	}{}
	if err := g.Table("accounts").AutoMigrate(withoutUnique); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("removing unique constraint must return ErrNotSupport, got %v", err)
	}
	if err := g.Create(&account{Email: "a@example.com"}).Error; err == nil {
		t.Fatal("failed migration must leave unique constraint in place")
	}
}

func TestAutoMigrateAddUnique(t *testing.T) {
	g := open(t, "")
	if err := g.Exec("CREATE TABLE accounts(id UBIGINT PRIMARY KEY, email VARCHAR)").Error; err != nil {
		t.Fatal(err)
	}
	withUnique := &struct {
		ID    uint
		Email string `gorm:"unique"`
	}{}
	if err := g.Table("accounts").AutoMigrate(withUnique); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("adding unique constraint must return ErrNotSupport, got %v", err)
	}
}

func TestAddUniqueColumn(t *testing.T) {
	for _, entry := range []string{"AddColumn", "AutoMigrate"} {
		t.Run(entry, func(t *testing.T) {
			g := open(t, "")
			if err := g.Exec("CREATE TABLE accounts(id UBIGINT PRIMARY KEY); INSERT INTO accounts VALUES (1),(2)").Error; err != nil {
				t.Fatal(err)
			}
			model := &struct {
				ID    uint
				Email string `gorm:"column:contact_email;unique"`
			}{}
			var err error
			if entry == "AddColumn" {
				err = g.Table("accounts").Migrator().AddColumn(model, "Email")
			} else {
				err = g.Table("accounts").AutoMigrate(model)
			}
			if err != nil {
				t.Fatal(err)
			}
			var nullCount int64
			if err := g.Table("accounts").Where("contact_email IS NULL").Count(&nullCount).Error; err != nil || nullCount != 2 {
				t.Fatalf("existing rows: null count=%d, err=%v", nullCount, err)
			}
			if err := g.Exec("INSERT INTO accounts(id,contact_email) VALUES (3,'same')").Error; err != nil {
				t.Fatal(err)
			}
			if err := g.Exec("INSERT INTO accounts(id,contact_email) VALUES (4,'same')").Error; err == nil {
				t.Fatal("new unique column must reject duplicate values")
			}
			if err := g.Table("accounts").AutoMigrate(model); err != nil {
				t.Fatalf("repeat migration: %v", err)
			}
		})
	}
}

func TestAddUniqueColumnDuplicateDefault(t *testing.T) {
	for _, entry := range []string{"AddColumn", "AutoMigrate"} {
		t.Run(entry, func(t *testing.T) {
			g := open(t, "")
			if err := g.Exec("CREATE TABLE accounts(id UBIGINT PRIMARY KEY); INSERT INTO accounts VALUES (1),(2)").Error; err != nil {
				t.Fatal(err)
			}
			model := &struct {
				ID    uint
				Email string `gorm:"unique;default:same"`
			}{}
			var err error
			if entry == "AddColumn" {
				err = g.Table("accounts").Migrator().AddColumn(model, "Email")
			} else {
				err = g.Table("accounts").AutoMigrate(model)
			}
			if err == nil {
				t.Fatal("duplicate default values must fail to add a unique column")
			}
			if g.Migrator().HasColumn("accounts", "email") {
				t.Fatal("failed statement must not leave a column without its unique constraint")
			}
			var count int64
			if err := g.Table("accounts").Count(&count).Error; err != nil || count != 2 {
				t.Fatalf("existing rows: count=%d, err=%v", count, err)
			}
		})
	}
}

func TestColumnTypesUniqueMetadata(t *testing.T) {
	g := open(t, "")
	if err := g.Exec(`
		CREATE TABLE accounts(
			id UBIGINT PRIMARY KEY,
			email VARCHAR UNIQUE,
			tenant_id BIGINT,
			code VARCHAR,
			indexed VARCHAR,
			UNIQUE(tenant_id, code)
		);
		CREATE UNIQUE INDEX idx_accounts_indexed ON accounts(indexed);
		CREATE SCHEMA other;
		CREATE TABLE other.accounts(code VARCHAR UNIQUE);
		ATTACH ':memory:' AS other_db;
		CREATE TABLE other_db.accounts(code VARCHAR UNIQUE);
	`).Error; err != nil {
		t.Fatal(err)
	}
	columns, err := g.Migrator().ColumnTypes("accounts")
	if err != nil {
		t.Fatal(err)
	}
	for _, column := range columns {
		unique, known := column.Unique()
		if !known || unique != (column.Name() == "email") {
			t.Errorf("column %q: unique=%v, known=%v", column.Name(), unique, known)
		}
	}
	model := &struct {
		ID       uint
		Email    string `gorm:"unique"`
		TenantID int64
		Code     string
		Indexed  string `gorm:"uniqueIndex:idx_accounts_indexed"`
	}{}
	if err := g.Table("accounts").AutoMigrate(model); err != nil {
		t.Fatalf("composite unique and unique index must not be mistaken for column unique: %v", err)
	}
}

// TestAttachedDatabaseCatalogIsolation 验证 ATTACH 挂载的其他数据库存在同名表、列、索引、约束时，
// 当前数据库的 HasTable / GetTables / HasColumn / HasIndex / HasConstraint / AutoMigrate 不会被跨库污染。
func TestAttachedDatabaseCatalogIsolation(t *testing.T) {
	g := open(t, "")
	if err := g.Exec(`
		ATTACH ':memory:' AS other_db;
		CREATE TABLE other_db.widgets(
			id UBIGINT PRIMARY KEY,
			code VARCHAR,
			extra VARCHAR,
			CONSTRAINT uni_widgets_code UNIQUE (code)
		);
		CREATE INDEX idx_widgets_code ON other_db.widgets(code);
	`).Error; err != nil {
		t.Fatal(err)
	}

	type widget struct {
		ID   uint   `gorm:"primaryKey"`
		Code string `gorm:"index:idx_widgets_code"`
	}

	mig := g.Migrator()
	if mig.HasTable(&widget{}) {
		t.Fatal("HasTable matched table in attached database")
	}
	tables, err := mig.GetTables()
	if err != nil {
		t.Fatalf("GetTables: %v", err)
	}
	if len(tables) != 0 {
		t.Fatalf("GetTables = %v, want empty in current database", tables)
	}

	// 在当前库创建简版表（不含 extra 列、索引和唯一约束），确认各项检查不会误命中 other_db.widgets。
	if err := g.Exec(`CREATE TABLE widgets(id UBIGINT PRIMARY KEY, code VARCHAR)`).Error; err != nil {
		t.Fatal(err)
	}
	if mig.HasColumn(&widget{}, "extra") {
		t.Fatal("HasColumn matched column in attached database")
	}
	if mig.HasIndex(&widget{}, "idx_widgets_code") {
		t.Fatal("HasIndex matched index in attached database")
	}
	if mig.HasConstraint(&widget{}, "uni_widgets_code") {
		t.Fatal("HasConstraint matched constraint in attached database")
	}

	// AutoMigrate 应在当前库的 widgets 上补齐 idx_widgets_code 索引，而不是因误判 other_db 已有索引而跳过。
	if err := g.AutoMigrate(&widget{}); err != nil {
		t.Fatalf("AutoMigrate with attached database: %v", err)
	}
	if !mig.HasIndex(&widget{}, "idx_widgets_code") {
		t.Fatal("AutoMigrate skipped creating index in current database")
	}

	// 新模型在当前库不存在而 other_db 存在同名表时，AutoMigrate 必须在当前库建表。
	if err := g.Exec(`CREATE TABLE other_db.orders(id UBIGINT PRIMARY KEY)`).Error; err != nil {
		t.Fatal(err)
	}
	type order struct {
		ID uint `gorm:"primaryKey"`
	}
	if err := g.AutoMigrate(&order{}); err != nil {
		t.Fatalf("AutoMigrate order: %v", err)
	}
	if err := g.Create(&order{}).Error; err != nil {
		t.Fatalf("insert into current database orders: %v", err)
	}
}

// TestGetTypeAliases 验证类型别名表大小写无关查询、返回独立切片副本（防止跨实例污染）及 AutoMigrate 等价类型匹配。
func TestGetTypeAliases(t *testing.T) {
	g := open(t, "")
	mig := g.Migrator()
	got := mig.GetTypeAliases("INTEGER")
	if len(got) != 2 || got[0] != "int" || got[1] != "int4" {
		t.Fatalf("GetTypeAliases(INTEGER) = %v", got)
	}
	if got := mig.GetTypeAliases("unknown_type"); got != nil {
		t.Fatalf("GetTypeAliases(unknown_type) = %v, want nil", got)
	}
	// 原地改写一个实例返回的别名切片，不得影响另一独立实例或后续迁移判定。
	got[0] = "mutated_type"
	g2 := open(t, "")
	if got2 := g2.Migrator().GetTypeAliases("integer"); len(got2) != 2 || got2[0] != "int" || got2[1] != "int4" {
		t.Fatalf("GetTypeAliases mutated across instances: got %v", got2)
	}
	if err := g.Exec(`CREATE TABLE aliased(id UBIGINT PRIMARY KEY, count INTEGER, note VARCHAR, score DOUBLE, raw BLOB)`).Error; err != nil {
		t.Fatal(err)
	}
	model := &struct {
		ID    uint    `gorm:"primaryKey"`
		Count int     `gorm:"type:int4"`
		Note  string  `gorm:"type:text"`
		Score float64 `gorm:"type:float8"`
		Raw   []byte  `gorm:"type:bytea"`
	}{}
	if err := g.Table("aliased").AutoMigrate(model); err != nil {
		t.Fatalf("AutoMigrate with type aliases: %v", err)
	}
}

// TestDuplicateIndexNameAcrossTables 验证跨表同名索引在创建时显式报告冲突，且 DropIndex 核对表归属不误删其他表索引。
func TestDuplicateIndexNameAcrossTables(t *testing.T) {
	type firstTable struct {
		ID   uint   `gorm:"primaryKey"`
		Code string `gorm:"uniqueIndex:idx_shared_code"`
	}
	type secondTable struct {
		ID   uint   `gorm:"primaryKey"`
		Code string `gorm:"uniqueIndex:idx_shared_code"`
	}

	g := open(t, "")
	if err := g.AutoMigrate(&firstTable{}); err != nil {
		t.Fatalf("AutoMigrate firstTable: %v", err)
	}
	// 同一张表二次迁移仍保持幂等。
	if err := g.AutoMigrate(&firstTable{}); err != nil {
		t.Fatalf("re-AutoMigrate firstTable: %v", err)
	}
	// 第二张表使用同名 uniqueIndex：建表迁移在表后创建索引冲突时须报错并原子回滚表与自增序列，不留半成品表。
	if err := g.AutoMigrate(&secondTable{}); err == nil {
		t.Fatal("expected cross-table index name conflict on CreateTable, got nil")
	}
	if g.Migrator().HasTable(&secondTable{}) {
		t.Fatal("failed CreateTable must roll back half-created second_tables")
	}
	var seqCount int64
	if err := g.Raw(`SELECT count(*) FROM duckdb_sequences() WHERE sequence_name = 'second_tables_id_seq'`).Scan(&seqCount).Error; err != nil || seqCount != 0 {
		t.Fatalf("failed CreateTable must roll back sequence: count=%d, err=%v", seqCount, err)
	}
	// 当第二张表已存在（无该索引）时，二次 AutoMigrate 补建同名索引同样须报告跨表冲突。
	if err := g.Exec(`CREATE TABLE second_tables(id UBIGINT PRIMARY KEY, code VARCHAR)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.AutoMigrate(&secondTable{}); err == nil {
		t.Fatal("expected cross-table index name conflict on existing table AutoMigrate, got nil")
	}
	// 从第二张表按索引名或字段名调用 DropIndex 均须拒绝，不得误删第一张表的唯一索引。
	for _, target := range []string{"idx_shared_code", "Code"} {
		if err := g.Migrator().DropIndex(&secondTable{}, target); err == nil {
			t.Fatalf("DropIndex(%q) on secondTable must fail", target)
		}
	}
	if !g.Migrator().HasIndex(&firstTable{}, "idx_shared_code") {
		t.Fatal("firstTable index was mistakenly dropped")
	}
	if err := g.Create(&firstTable{Code: "dup"}).Error; err != nil {
		t.Fatalf("insert first row: %v", err)
	}
	if err := g.Create(&firstTable{Code: "dup"}).Error; err == nil {
		t.Fatal("firstTable unique index no longer enforces uniqueness")
	}
	// 从归属表正常删除索引应成功，重复删除不存在的索引应返回错误。
	if err := g.Migrator().DropIndex(&firstTable{}, "idx_shared_code"); err != nil {
		t.Fatalf("DropIndex on owner firstTable: %v", err)
	}
	if g.Migrator().HasIndex(&firstTable{}, "idx_shared_code") {
		t.Fatal("index still exists after DropIndex on owner")
	}
	if err := g.Migrator().DropIndex(&firstTable{}, "idx_shared_code"); err == nil {
		t.Fatal("dropping non-existent index must return an error")
	}
}

// TestDropIndexSchemaIsolationAndTransaction 验证显式 schema / 挂载库下的 DropIndex 仅操作目标表索引，
// 不会误删默认 schema 同名索引，支持外层事务复用，且并发事务改建同名索引时触发写写冲突中止而非误删新表索引。
func TestDropIndexSchemaIsolationAndTransaction(t *testing.T) {
	type record struct {
		ID   uint   `gorm:"primaryKey"`
		Code string `gorm:"uniqueIndex:idx_records_code"`
	}

	g := open(t, "")
	if err := g.Exec(`
		CREATE SCHEMA alternate;
		ATTACH ':memory:' AS other_db;
		CREATE SCHEMA other_db.alt;
	`).Error; err != nil {
		t.Fatal(err)
	}
	// main.records 拥有唯一索引，alternate.records 无该索引时，对 alternate.records 调用 DropIndex 必须报错且保留 main 索引。
	if err := g.Table("records").AutoMigrate(&record{}); err != nil {
		t.Fatal(err)
	}
	if err := g.Exec(`CREATE TABLE alternate.records(id UBIGINT PRIMARY KEY, code VARCHAR)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Table("alternate.records").Migrator().DropIndex(&record{}, "idx_records_code"); err == nil {
		t.Fatal("DropIndex on alternate.records without index must fail")
	}
	if err := g.Migrator().DropIndex("alternate.records", "idx_records_code"); err == nil {
		t.Fatal("DropIndex(string) on alternate.records without index must fail")
	}
	if !g.Migrator().HasIndex(&record{}, "idx_records_code") {
		t.Fatal("main.records index was mistakenly dropped")
	}

	// 当 main、alternate、other_db.alt 三处均存在同名索引时，删除 alternate 的索引不得波及其他两处。
	if err := g.Table("alternate.records").AutoMigrate(&record{}); err != nil {
		t.Fatal(err)
	}
	if err := g.Table("other_db.alt.records").AutoMigrate(&record{}); err != nil {
		t.Fatal(err)
	}
	if err := g.Table("alternate.records").Migrator().DropIndex(&record{}, "idx_records_code"); err != nil {
		t.Fatalf("DropIndex on alternate.records: %v", err)
	}
	if g.Table("alternate.records").Migrator().HasIndex(&record{}, "idx_records_code") {
		t.Fatal("alternate.records index still exists after DropIndex")
	}
	if !g.Migrator().HasIndex(&record{}, "idx_records_code") {
		t.Fatal("main.records index was mistakenly dropped when dropping alternate.records index")
	}
	if !g.Table("other_db.alt.records").Migrator().HasIndex(&record{}, "idx_records_code") {
		t.Fatal("other_db.alt.records index was mistakenly dropped")
	}

	// 已处于外层事务中调用 DropIndex 时应直接复用当前事务，不触发 SAVEPOINT 错误。
	if err := g.Transaction(func(tx *gorm.DB) error {
		return tx.Table("other_db.alt.records").Migrator().DropIndex(&record{}, "idx_records_code")
	}); err != nil {
		t.Fatalf("DropIndex inside outer transaction: %v", err)
	}
	if g.Table("other_db.alt.records").Migrator().HasIndex(&record{}, "idx_records_code") {
		t.Fatal("other_db.alt.records index still exists after tx DropIndex")
	}

	// 同一 schema 内并发事务把同名索引迁移到另一张表时，旧快照事务的 DropIndex 必须报错中止且保留新表索引。
	tx1 := g.Begin()
	if tx1.Error != nil {
		t.Fatal(tx1.Error)
	}
	defer tx1.Rollback()
	// 先在 tx1 中读取快照，再由另一提交事务将 idx_records_code 移到 other_records。
	if !tx1.Migrator().HasIndex(&record{}, "idx_records_code") {
		t.Fatal("tx1 expected idx_records_code on main.records")
	}
	if err := g.Exec(`
		DROP INDEX idx_records_code;
		CREATE TABLE other_records(id UBIGINT PRIMARY KEY, code VARCHAR);
		CREATE UNIQUE INDEX idx_records_code ON other_records(code);
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := tx1.Migrator().DropIndex(&record{}, "idx_records_code"); err == nil {
		t.Fatal("expected catalog conflict when concurrent tx moved index to another table")
	}
	if !g.Migrator().HasIndex("other_records", "idx_records_code") {
		t.Fatal("concurrently recreated index on other_records was mistakenly dropped")
	}
}

// TestExplicitSchemaAndCaseInsensitiveMigration 验证显式 schema / catalog 元数据隔离、ASCII 大小写无关标识符匹配及非 ASCII 区分。
func TestExplicitSchemaAndCaseInsensitiveMigration(t *testing.T) {
	type account struct {
		ID    uint   `gorm:"primaryKey"`
		Email string `gorm:"unique"`
	}

	g := open(t, "")
	if err := g.Exec(`
		CREATE SCHEMA alternate;
		CREATE TABLE accounts(id UBIGINT PRIMARY KEY, email VARCHAR UNIQUE);
		CREATE TABLE alternate.accounts(id UBIGINT PRIMARY KEY, email VARCHAR);
	`).Error; err != nil {
		t.Fatal(err)
	}
	// main.accounts 有 UNIQUE 而 alternate.accounts 没有时，迁移 alternate.accounts 必须检测出缺失并报 ErrNotSupport。
	if err := g.Table("alternate.accounts").AutoMigrate(&account{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("AutoMigrate(alternate.accounts) want ErrNotSupport, got %v", err)
	}
	// 切换当前默认 schema 到 alternate 后，显式指定 main.accounts 仍须精确命中 main schema。
	if err := g.Exec(`SET schema = 'alternate'`).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Table("main.accounts").AutoMigrate(&account{}); err != nil {
		t.Fatalf("AutoMigrate(main.accounts) with current_schema=alternate: %v", err)
	}
	if err := g.Exec(`SET schema = 'main'`).Error; err != nil {
		t.Fatal(err)
	}

	// main 不存在该表而显式 schema 存在完整表（含自增序列与唯一约束）时，二次迁移保持幂等且约束生效。
	type seqItem struct {
		ID     uint   `gorm:"primaryKey"`
		Serial int64  `gorm:"autoIncrement"`
		Email  string `gorm:"unique"`
	}
	for range 2 {
		if err := g.Table("alternate.seq_items").AutoMigrate(&seqItem{}); err != nil {
			t.Fatalf("AutoMigrate(alternate.seq_items): %v", err)
		}
	}
	if err := g.Table("alternate.seq_items").Create(&seqItem{Email: "u@example.com"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Table("alternate.seq_items").Create(&seqItem{Email: "u@example.com"}).Error; err == nil {
		t.Fatal("alternate.seq_items must enforce UNIQUE on email")
	}

	// ASCII 大小写表名与列名：先迁移 rows 再迁移 ROWS 应识别为同一张表并幂等通过。
	type rowModel struct {
		ID     uint   `gorm:"primaryKey"`
		Serial int64  `gorm:"autoIncrement"`
		Code   string `gorm:"unique;index:Idx_Rows_Code;check:chk_rows_code,code <> ''"`
	}
	if err := g.Table("rows").AutoMigrate(&rowModel{}); err != nil {
		t.Fatalf("AutoMigrate(rows): %v", err)
	}
	if err := g.Table("ROWS").AutoMigrate(&rowModel{}); err != nil {
		t.Fatalf("AutoMigrate(ROWS) must match existing table case-insensitively, got %v", err)
	}

	// 大写物理列名与小写模型列名在 AutoMigrate 中应正确对齐而不重复加列。
	if err := g.Exec(`CREATE TABLE upper_cols("ID" UBIGINT PRIMARY KEY, "EMAIL" VARCHAR UNIQUE)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Table("upper_cols").AutoMigrate(&account{}); err != nil {
		t.Fatalf("AutoMigrate with uppercase physical columns: %v", err)
	}

	// 非 ASCII 标识符在 DuckDB 中区分大小写（"Ümlaut" 与 "ümlaut" 为两张独立表），不得被误折叠合并。
	if err := g.Exec(`CREATE TABLE "Ümlaut"(id UBIGINT PRIMARY KEY)`).Error; err != nil {
		t.Fatal(err)
	}
	if g.Migrator().HasTable("ümlaut") {
		t.Fatal("HasTable must not fold non-ASCII identifier ümlaut to Ümlaut")
	}
}

// TestFloatAndDoubleNotAliased 验证 32 位 FLOAT 与 64 位 DOUBLE 互不等价，避免 float64 静默落入单精度列丢失精度。
func TestFloatAndDoubleNotAliased(t *testing.T) {
	g := open(t, "")
	if err := g.Exec(`CREATE TABLE float_metrics(id UBIGINT PRIMARY KEY, val FLOAT)`).Error; err != nil {
		t.Fatal(err)
	}
	doubleModel := &struct {
		ID  uint `gorm:"primaryKey"`
		Val float64
	}{}
	if err := g.Table("float_metrics").AutoMigrate(doubleModel); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("FLOAT column with float64 model must return ErrNotSupport, got %v", err)
	}

	// 真正的 32 位单精度同宽别名（REAL / FLOAT4）与 64 位同宽别名（DOUBLE / FLOAT8）仍正常匹配。
	realModel := &struct {
		ID  uint    `gorm:"primaryKey"`
		Val float32 `gorm:"type:real"`
	}{}
	if err := g.Table("float_metrics").AutoMigrate(realModel); err != nil {
		t.Fatalf("FLOAT column with type:real must succeed, got %v", err)
	}

	if err := g.Exec(`CREATE TABLE double_metrics(id UBIGINT PRIMARY KEY, val DOUBLE)`).Error; err != nil {
		t.Fatal(err)
	}
	floatTagModel := &struct {
		ID  uint    `gorm:"primaryKey"`
		Val float32 `gorm:"type:float"`
	}{}
	if err := g.Table("double_metrics").AutoMigrate(floatTagModel); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("DOUBLE column with type:float must return ErrNotSupport, got %v", err)
	}

	// 使用默认 DOUBLE 建表后写入 2^24+1 (16777217) 必须无损读回。
	type preciseMetric struct {
		ID  uint `gorm:"primaryKey"`
		Val float64
	}
	if err := g.AutoMigrate(&preciseMetric{}); err != nil {
		t.Fatal(err)
	}
	const exact = 16777217.0
	if err := g.Create(&preciseMetric{ID: 1, Val: exact}).Error; err != nil {
		t.Fatal(err)
	}
	var got preciseMetric
	if err := g.First(&got, 1).Error; err != nil || got.Val != exact {
		t.Fatalf("got Val=%v, want %v, err=%v", got.Val, exact, err)
	}
}

// TestTempObjectShadowingRejected 验证存在同名 TEMP TABLE / TEMP VIEW 时，未限定表名与 2 段 main.table 直接报错，
// 防止 DropIndex 误删永久表索引，也防止 AutoMigrate / DropTable / AddColumn 错指目标；完全限定路径仍精确生效。
func TestTempObjectShadowingRejected(t *testing.T) {
	type record struct {
		ID   uint   `gorm:"primaryKey;autoIncrement:false"`
		Code string `gorm:"uniqueIndex:idx_perm_code"`
	}

	g := open(t, "")
	if err := g.AutoMigrate(&record{}); err != nil {
		t.Fatal(err)
	}
	if err := g.Create(&record{ID: 1, Code: "perm"}).Error; err != nil {
		t.Fatal(err)
	}
	// 创建同名临时表（无索引），遮蔽未限定 records 与 2 段 main.records。
	if err := g.Exec(`CREATE TEMP TABLE records(id UBIGINT PRIMARY KEY, code VARCHAR)`).Error; err != nil {
		t.Fatal(err)
	}

	for _, tbl := range []string{"", "main.records"} {
		tx := g
		if tbl != "" {
			tx = g.Table(tbl)
		}
		if err := tx.Migrator().DropIndex(&record{}, "idx_perm_code"); err == nil {
			t.Fatalf("DropIndex(tbl=%q) must fail when shadowed by TEMP TABLE", tbl)
		}
		if err := tx.AutoMigrate(&record{}); err == nil {
			t.Fatalf("AutoMigrate(tbl=%q) must fail when shadowed by TEMP TABLE", tbl)
		}
		if err := tx.Migrator().DropTable(&record{}); err == nil {
			t.Fatalf("DropTable(tbl=%q) must fail when shadowed by TEMP TABLE", tbl)
		}
	}
	if err := g.Migrator().DropIndex("records", "idx_perm_code"); err == nil {
		t.Fatal("DropIndex(string) must fail when shadowed by TEMP TABLE")
	}

	// 永久表的唯一索引与数据必须完好无损。
	if !g.Table("memory.main.records").Migrator().HasIndex(&record{}, "idx_perm_code") {
		t.Fatal("permanent table index was mistakenly dropped")
	}
	if err := g.Exec(`INSERT INTO memory.main.records VALUES (2, 'perm')`).Error; err == nil {
		t.Fatal("permanent table unique index no longer enforces uniqueness")
	}

	// 显式指定 temp.main.records / memory.main.records 时目标唯一确定，可各自独立迁移与删索引。
	type tempRecord struct {
		ID   uint   `gorm:"primaryKey;autoIncrement:false"`
		Code string `gorm:"index:idx_temp_only"`
	}
	if err := g.Table("temp.main.records").AutoMigrate(&tempRecord{}); err != nil {
		t.Fatalf("AutoMigrate(temp.main.records): %v", err)
	}
	if err := g.Table("temp.records").Migrator().DropIndex(&tempRecord{}, "idx_temp_only"); err != nil {
		t.Fatalf("DropIndex(temp.records): %v", err)
	}
	if !g.Table("memory.records").Migrator().HasIndex(&record{}, "idx_perm_code") {
		t.Fatal("dropping temp index affected permanent index")
	}

	// 同名临时视图（TEMP VIEW）遮蔽永久表时同样必须报错，不得误删永久表索引。
	if err := g.Exec(`
		CREATE TABLE view_items(id UBIGINT PRIMARY KEY, code VARCHAR);
		CREATE UNIQUE INDEX idx_view_items_code ON view_items(code);
		CREATE TEMP VIEW view_items AS SELECT 1 AS id, 'v' AS code;
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Migrator().DropIndex("view_items", "idx_view_items_code"); err == nil {
		t.Fatal("DropIndex must fail when shadowed by TEMP VIEW")
	}
	if !g.Migrator().HasIndex("memory.main.view_items", "idx_view_items_code") {
		t.Fatal("permanent view_items index was mistakenly dropped")
	}
}

// TestCustomSearchPathRejectedWithoutShadowing 验证自定义 search_path 或非 main 默认 schema 下，
// 未可靠限定的迁移操作直接报错，不会建出空表遮蔽原表，也不会误删其他 schema 的表或索引。
func TestCustomSearchPathRejectedWithoutShadowing(t *testing.T) {
	type order struct {
		ID   uint   `gorm:"primaryKey;autoIncrement:false"`
		Code string `gorm:"uniqueIndex:idx_orders_code"`
	}

	t.Run("multi_schema_front_empty", func(t *testing.T) {
		g := open(t, "")
		if err := g.AutoMigrate(&order{}); err != nil {
			t.Fatal(err)
		}
		if err := g.Create(&order{ID: 1, Code: "orig"}).Error; err != nil {
			t.Fatal(err)
		}
		if err := g.Exec(`CREATE SCHEMA s1; SET search_path = 's1,main'`).Error; err != nil {
			t.Fatal(err)
		}
		if err := g.AutoMigrate(&order{}); err == nil {
			t.Fatal("AutoMigrate with search_path='s1,main' must fail instead of creating shadowing table")
		}
		if err := g.Migrator().DropTable(&order{}); err == nil {
			t.Fatal("DropTable with search_path='s1,main' must fail")
		}
		// s1 下不得建出空表，未限定查询仍须命中 main.orders 原表数据。
		var s1Count int64
		if err := g.Raw(`SELECT count(*) FROM duckdb_tables() WHERE schema_name = 's1' AND table_name = 'orders'`).Scan(&s1Count).Error; err != nil || s1Count != 0 {
			t.Fatalf("shadowing table created in s1: count=%d, err=%v", s1Count, err)
		}
		var code string
		if err := g.Raw(`SELECT code FROM orders WHERE id = 1`).Scan(&code).Error; err != nil || code != "orig" {
			t.Fatalf("original table shadowed or lost: code=%q, err=%v", code, err)
		}
	})

	t.Run("multi_schema_main_first", func(t *testing.T) {
		g := open(t, "")
		if err := g.Exec(`
			CREATE SCHEMA s2;
			CREATE TABLE s2.orders(id UBIGINT PRIMARY KEY, code VARCHAR);
			INSERT INTO s2.orders VALUES (1, 'from_s2');
			SET search_path = 'main,s2';
		`).Error; err != nil {
			t.Fatal(err)
		}
		if err := g.AutoMigrate(&order{}); err == nil {
			t.Fatal("AutoMigrate with search_path='main,s2' must fail instead of shadowing s2.orders")
		}
		var code string
		if err := g.Raw(`SELECT code FROM orders WHERE id = 1`).Scan(&code).Error; err != nil || code != "from_s2" {
			t.Fatalf("s2.orders shadowed: code=%q, err=%v", code, err)
		}
	})

	t.Run("non_main_current_schema_implicit_fallback", func(t *testing.T) {
		g := open(t, "")
		if err := g.AutoMigrate(&order{}); err != nil {
			t.Fatal(err)
		}
		if err := g.Create(&order{ID: 1, Code: "in_main"}).Error; err != nil {
			t.Fatal(err)
		}
		if err := g.Exec(`CREATE SCHEMA alt; SET schema = 'alt'`).Error; err != nil {
			t.Fatal(err)
		}
		// DuckDB 在 SET schema='alt' 下仍隐式回退查找 main.orders，未限定 AutoMigrate 必须拒绝在 alt 下建空表遮蔽 main.orders。
		if err := g.AutoMigrate(&order{}); err == nil {
			t.Fatal("unqualified AutoMigrate under SET schema='alt' must fail")
		}
		var code string
		if err := g.Raw(`SELECT code FROM orders WHERE id = 1`).Scan(&code).Error; err != nil || code != "in_main" {
			t.Fatalf("main.orders shadowed after SET schema='alt': code=%q, err=%v", code, err)
		}
		// 显式指定 2 段 schema.table 或 3 段 catalog.schema.table 时目标明确，可正常迁移。
		if err := g.Table("main.orders").AutoMigrate(&order{}); err != nil {
			t.Fatalf("explicit main.orders under SET schema='alt': %v", err)
		}
	})

	t.Run("use_attached_non_main_catalog_two_part", func(t *testing.T) {
		g := open(t, "")
		if err := g.Exec(`
			ATTACH ':memory:' AS other_db;
			CREATE SCHEMA other_db.alt;
		`).Error; err != nil {
			t.Fatal(err)
		}
		if err := g.Table("other_db.main.orders").AutoMigrate(&order{}); err != nil {
			t.Fatal(err)
		}
		if err := g.Exec(`USE other_db.alt`).Error; err != nil {
			t.Fatal(err)
		}
		// USE other_db.alt 下 2 段 other_db.orders 在 DuckDB 中指向 other_db.alt.orders，不得误删 other_db.main.orders 的索引。
		if err := g.Table("other_db.orders").Migrator().DropIndex(&order{}, "idx_orders_code"); err == nil {
			t.Fatal("DropIndex(other_db.orders) under USE other_db.alt must fail")
		}
		if !g.Table("other_db.main.orders").Migrator().HasIndex(&order{}, "idx_orders_code") {
			t.Fatal("other_db.main.orders index was mistakenly dropped")
		}
	})
}

// TestAmbiguousAndInvalidTableNamesRejected 验证 catalog/schema 同名歧义、非法表名语法及特殊双引号标识符处理。
func TestAmbiguousAndInvalidTableNamesRejected(t *testing.T) {
	type item struct {
		ID   uint   `gorm:"primaryKey;autoIncrement:false"`
		Code string `gorm:"uniqueIndex:idx_ambig_code"`
	}

	g := open(t, "")
	if err := g.Exec(`
		ATTACH ':memory:' AS ambig;
		CREATE SCHEMA ambig;
		CREATE SCHEMA memory;
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Table("ambig.main.items").AutoMigrate(&item{}); err != nil {
		t.Fatal(err)
	}

	// 挂载库同名 schema（ambig.items）及当前库同名 schema（memory.items）均须报歧义错误，不得建表或误删索引。
	for _, raw := range []string{"ambig.items", "memory.items"} {
		if err := g.Table(raw).AutoMigrate(&item{}); err == nil {
			t.Fatalf("AutoMigrate(%q) must fail on catalog/schema ambiguity", raw)
		}
		if err := g.Table(raw).Migrator().DropIndex(&item{}, "idx_ambig_code"); err == nil {
			t.Fatalf("DropIndex(%q) must fail on catalog/schema ambiguity", raw)
		}
	}
	if !g.Table("ambig.main.items").Migrator().HasIndex(&item{}, "idx_ambig_code") {
		t.Fatal("ambig.main.items index was mistakenly dropped")
	}

	// 非法标识符、空段、未闭合双引号、别名表达式与超长段数均须报错。
	for _, bad := range []string{
		"", `""`, "a.", ".b", "a..b", `"unclosed`, `"a"b`, `a"b"`,
		"items AS i", "items i", "`items`", "(SELECT 1)", "a.b.c.d",
	} {
		if err := g.Migrator().DropIndex(bad, "idx_ambig_code"); err == nil {
			t.Fatalf("DropIndex(%q) must fail", bad)
		}
		if err := g.Migrator().DropTable(bad); err == nil {
			t.Fatalf("DropTable(%q) must fail", bad)
		}
	}
	for _, badTableExpr := range []string{
		`""`, "a.", ".b", "a..b", "items AS i", "items i", "`items`", "(SELECT 1)", "a.b.c.d",
	} {
		if err := g.Table(badTableExpr).Migrator().CreateTable(&item{}); err == nil {
			t.Fatalf("CreateTable(Table(%q)) must fail", badTableExpr)
		}
	}
	if err := g.Table("?", gorm.Expr("items")).AutoMigrate(&item{}); err == nil {
		t.Fatal("dynamic TableExpr with bind vars must fail")
	}

	// 单段双引号含点号表名与连字符/数字开头表名：无自增列时可正常建表、幂等二次迁移、改删列、同 schema 改表名及删索引。
	for _, special := range []string{`"my.dotted"`, "tenant-123", "2026_logs"} {
		idxModel := &struct {
			ID    uint `gorm:"primaryKey;autoIncrement:false"`
			Extra string
		}{}
		for range 2 {
			if err := g.Table(special).AutoMigrate(idxModel); err != nil {
				t.Fatalf("AutoMigrate(%q): %v", special, err)
			}
		}
		if err := g.Table(special).Migrator().RenameColumn(idxModel, "Extra", "note"); err != nil {
			t.Fatalf("RenameColumn(%q): %v", special, err)
		}
		if err := g.Table(special).Migrator().DropColumn(idxModel, "note"); err != nil {
			t.Fatalf("DropColumn(%q): %v", special, err)
		}
	}
	if err := g.Migrator().RenameTable("tenant-123", "tenant-456"); err != nil {
		t.Fatalf("RenameTable same schema: %v", err)
	}
	if err := g.Migrator().RenameTable("tenant-456", "ambig.main.tenant_moved"); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("RenameTable across catalog/schema want ErrNotSupport, got %v", err)
	}

	withAutoInc := &struct {
		ID     uint  `gorm:"primaryKey"`
		Serial int64 `gorm:"autoIncrement"`
	}{}
	for _, badSeqTbl := range []string{`"my.seq"`, "tenant-seq", "2026_seq"} {
		if err := g.Table(badSeqTbl).AutoMigrate(withAutoInc); err == nil {
			t.Fatalf("auto-increment on %q must fail with invalid sequence name", badSeqTbl)
		}
	}
}

// TestExplicitPrecisionTypeMismatchRejected 验证显式指定 FLOAT8、TIMESTAMP_NS、INT8 等高精度类型时，
// 面对低精度同名/前缀粘连物理列（FLOAT、TIMESTAMP、INTEGER、TIME）会返回 ErrNotSupport，防止迁移静默成功后写入丢精度；
// 同时验证新建表使用 FLOAT8 与 TIMESTAMP_NS 时二次迁移幂等且完整保留双精度与纳秒精度。
func TestExplicitPrecisionTypeMismatchRejected(t *testing.T) {
	g := open(t, "")
	if err := g.Exec(`
		CREATE TABLE float_tbl(id UBIGINT PRIMARY KEY, val FLOAT);
		CREATE TABLE ts_tbl(id UBIGINT PRIMARY KEY, ts TIMESTAMP);
		CREATE TABLE ts_pk_tbl(ts TIMESTAMP PRIMARY KEY);
		CREATE TABLE time_tbl(id UBIGINT PRIMARY KEY, ts TIME);
		CREATE TABLE int4_tbl(id UBIGINT PRIMARY KEY, n INTEGER);
		CREATE TABLE int8_tbl(id UBIGINT PRIMARY KEY, n BIGINT);
		CREATE TABLE dec_tbl(id UBIGINT PRIMARY KEY, amount DECIMAL(10,2));
	`).Error; err != nil {
		t.Fatal(err)
	}

	// 1. 32 位 FLOAT 物理列不得放行显式 FLOAT8 / DOUBLE PRECISION。
	for _, model := range []any{
		&struct {
			ID  uint    `gorm:"primaryKey"`
			Val float64 `gorm:"type:FLOAT8"`
		}{},
		&struct {
			ID  uint    `gorm:"primaryKey"`
			Val float64 `gorm:"type:double precision"`
		}{},
	} {
		if err := g.Table("float_tbl").AutoMigrate(model); !errors.Is(err, duckdb.ErrNotSupport) {
			t.Fatalf("FLOAT column with explicit 64-bit float tag want ErrNotSupport, got %v", err)
		}
	}

	// 2. 微秒级 TIMESTAMP 物理列不得放行 TIMESTAMP_NS / TIMESTAMP_MS / TIMESTAMP_S / TIMESTAMPTZ / TIMESTAMP WITH TIME ZONE。
	for _, model := range []any{
		&struct {
			ID uint      `gorm:"primaryKey"`
			Ts time.Time `gorm:"type:TIMESTAMP_NS"`
		}{},
		&struct {
			ID uint      `gorm:"primaryKey"`
			Ts time.Time `gorm:"type:timestamp_ms"`
		}{},
		&struct {
			ID uint      `gorm:"primaryKey"`
			Ts time.Time `gorm:"type:timestamp_s"`
		}{},
		&struct {
			ID uint      `gorm:"primaryKey"`
			Ts time.Time `gorm:"type:TIMESTAMPTZ"`
		}{},
		&struct {
			ID uint      `gorm:"primaryKey"`
			Ts time.Time `gorm:"type:timestamp with time zone"`
		}{},
	} {
		if err := g.Table("ts_tbl").AutoMigrate(model); !errors.Is(err, duckdb.ErrNotSupport) {
			t.Fatalf("TIMESTAMP column with mismatched timestamp tag want ErrNotSupport, got %v", err)
		}
	}
	// 主键列显式声明 TIMESTAMP_NS，或未声明 type 标签的 time.Time / float64 主键面对低精度物理列（TIMESTAMP_S / TIMESTAMP_MS / FLOAT 等）均须返回 ErrNotSupport。
	if err := g.Table("ts_pk_tbl").AutoMigrate(&struct {
		Ts time.Time `gorm:"primaryKey;type:TIMESTAMP_NS"`
	}{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("TIMESTAMP primary key with explicit TIMESTAMP_NS want ErrNotSupport, got %v", err)
	}
	for _, ddl := range []string{
		`CREATE TABLE low_ts_pk(ts TIMESTAMP_S PRIMARY KEY)`,
		`CREATE TABLE low_ms_pk(code VARCHAR, ts TIMESTAMP_MS, PRIMARY KEY (code, ts))`,
		`CREATE TABLE date_pk(ts DATE PRIMARY KEY)`,
	} {
		if err := g.Exec(ddl).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, tbl := range []string{"low_ts_pk", "date_pk"} {
		if err := g.Table(tbl).AutoMigrate(&struct {
			Ts time.Time `gorm:"primaryKey"`
		}{}); !errors.Is(err, duckdb.ErrNotSupport) {
			t.Fatalf("%s with untagged time.Time primary key want ErrNotSupport, got %v", tbl, err)
		}
	}
	if err := g.Table("low_ms_pk").AutoMigrate(&struct {
		Code string    `gorm:"primaryKey"`
		Ts   time.Time `gorm:"primaryKey"`
	}{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("low_ms_pk composite primary key want ErrNotSupport, got %v", err)
	}
	if err := g.Exec(`CREATE TABLE float_pk_tbl(val FLOAT PRIMARY KEY)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := g.Table("float_pk_tbl").AutoMigrate(&struct {
		Val float64 `gorm:"primaryKey"`
	}{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("FLOAT primary key with untagged float64 want ErrNotSupport, got %v", err)
	}
	// 默认微秒级 TIMESTAMP 主键与无标签 time.Time 主键保持幂等，且同一秒内不同微秒值不碰撞、无损读回。
	type tsPKRow struct {
		Ts time.Time `gorm:"primaryKey"`
	}
	for range 2 {
		if err := g.Table("ts_pk_tbl").AutoMigrate(&tsPKRow{}); err != nil {
			t.Fatalf("AutoMigrate matching TIMESTAMP primary key: %v", err)
		}
	}
	t1 := time.Date(2026, 12, 2, 0, 1, 2, 123456000, time.UTC)
	t2 := time.Date(2026, 12, 2, 0, 1, 2, 654321000, time.UTC)
	for _, ts := range []time.Time{t1, t2} {
		if err := g.Table("ts_pk_tbl").Create(&tsPKRow{Ts: ts}).Error; err != nil {
			t.Fatalf("insert microsecond PK %v: %v", ts, err)
		}
	}
	var gotPK []tsPKRow
	if err := g.Table("ts_pk_tbl").Order("ts").Find(&gotPK).Error; err != nil || len(gotPK) != 2 || !gotPK[0].Ts.Equal(t1) || !gotPK[1].Ts.Equal(t2) {
		t.Fatalf("microsecond PK roundtrip got=%+v, err=%v", gotPK, err)
	}
	// TIME 物理列不得因前缀 "time" 匹配而放行 TIMESTAMP 或 TIMETZ。
	if err := g.Table("time_tbl").AutoMigrate(&struct {
		ID uint `gorm:"primaryKey"`
		Ts time.Time
	}{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("TIME column with TIMESTAMP model want ErrNotSupport, got %v", err)
	}

	// 3. INTEGER（别名 int）不得放行 INT8，BIGINT 不得放行显式 INT；DECIMAL 不同精度不得放行。
	if err := g.Table("int4_tbl").AutoMigrate(&struct {
		ID uint  `gorm:"primaryKey"`
		N  int64 `gorm:"type:INT8"`
	}{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("INTEGER column with INT8 model want ErrNotSupport, got %v", err)
	}
	if err := g.Table("int8_tbl").AutoMigrate(&struct {
		ID uint  `gorm:"primaryKey"`
		N  int64 `gorm:"type:INT"`
	}{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("BIGINT column with explicit INT tag want ErrNotSupport, got %v", err)
	}
	if err := g.Table("dec_tbl").AutoMigrate(&struct {
		ID     uint    `gorm:"primaryKey"`
		Amount float64 `gorm:"type:DECIMAL(10,4)"`
	}{}); !errors.Is(err, duckdb.ErrNotSupport) {
		t.Fatalf("DECIMAL(10,2) column with DECIMAL(10,4) want ErrNotSupport, got %v", err)
	}

	// 4. 新建表使用显式 FLOAT8 与 TIMESTAMP_NS：二次迁移幂等，且写入 2^24+1 与纳秒级时间戳无损读回。
	type preciseEvent struct {
		ID  uint      `gorm:"primaryKey"`
		Val float64   `gorm:"type:FLOAT8"`
		Ts  time.Time `gorm:"type:TIMESTAMP_NS"`
	}
	for range 2 {
		if err := g.AutoMigrate(&preciseEvent{}); err != nil {
			t.Fatalf("AutoMigrate preciseEvent: %v", err)
		}
	}
	wantVal := 16777217.0
	wantTs := time.Date(2026, 12, 2, 1, 12, 34, 123456789, time.UTC)
	if err := g.Create(&preciseEvent{ID: 1, Val: wantVal, Ts: wantTs}).Error; err != nil {
		t.Fatalf("insert preciseEvent: %v", err)
	}
	var got preciseEvent
	if err := g.First(&got, 1).Error; err != nil {
		t.Fatalf("query preciseEvent: %v", err)
	}
	if got.Val != wantVal {
		t.Fatalf("FLOAT8 lost precision: got %v, want %v", got.Val, wantVal)
	}
	if !got.Ts.Equal(wantTs) || got.Ts.Nanosecond() != 123456789 {
		t.Fatalf("TIMESTAMP_NS lost nanosecond precision: got %v (ns=%d), want %v", got.Ts, got.Ts.Nanosecond(), wantTs)
	}
}

// TestCreateTablePoolSchemaIsolation 验证连接池中同时存在 main 与 alternate schema 的物理连接时，
// CreateTable 在同一事务连接上完成目标表校验、自增 SEQUENCE 创建、建表与索引创建，不会将表误建到未经校验的 alternate schema，
// 且支持外层事务复用与回滚。
func TestCreateTablePoolSchemaIsolation(t *testing.T) {
	type pooledItem struct {
		ID     uint   `gorm:"primaryKey"`
		Serial int64  `gorm:"autoIncrement"`
		Code   string `gorm:"uniqueIndex:idx_pooled_items_code"`
	}

	t.Run("validate_main_never_creates_in_alternate", func(t *testing.T) {
		g := open(t, "")
		sqlDB, err := g.DB()
		if err != nil {
			t.Fatal(err)
		}
		sqlDB.SetMaxOpenConns(2)
		sqlDB.SetMaxIdleConns(2)

		if err := g.Exec(`CREATE SCHEMA alternate`).Error; err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		cMain, err := sqlDB.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cAlt, err := sqlDB.Conn(ctx)
		if err != nil {
			_ = cMain.Close()
			t.Fatal(err)
		}
		if _, err := cMain.ExecContext(ctx, `SET schema = 'main'`); err != nil {
			t.Fatal(err)
		}
		if _, err := cAlt.ExecContext(ctx, `SET schema = 'alternate'`); err != nil {
			t.Fatal(err)
		}
		// 先归还 main 连接供 HasTable 与 CreateTable 起始借用；在首条 DDL（CREATE SEQUENCE）执行前，
		// 若 main 连接未被事务持有则将其借走并仅留 alternate 连接在池中，验证校验与后续全部 DDL 始终绑定在同一连接。
		if err := cMain.Close(); err != nil {
			t.Fatal(err)
		}
		released := false
		t.Cleanup(func() {
			if !released {
				_ = cAlt.Close()
			}
		})
		if err := g.Callback().Raw().Before("gorm:raw").Register("test:swap_pool_conn", func(*gorm.DB) {
			if released {
				return
			}
			released = true
			if sqlDB.Stats().Idle > 0 {
				if stolen, err := sqlDB.Conn(ctx); err == nil {
					t.Cleanup(func() { _ = stolen.Close() })
				}
			}
			_ = cAlt.Close()
		}); err != nil {
			t.Fatal(err)
		}

		if err := g.AutoMigrate(&pooledItem{}); err != nil {
			t.Fatalf("AutoMigrate on main connection failed: %v", err)
		}
		var mainTables, altTables, altSeqs int64
		if err := g.Raw(`SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'main' AND table_name = 'pooled_items'`).Scan(&mainTables).Error; err != nil || mainTables != 1 {
			t.Fatalf("expected table in main schema: count=%d, err=%v", mainTables, err)
		}
		if err := g.Raw(`SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'alternate'`).Scan(&altTables).Error; err != nil || altTables != 0 {
			t.Fatalf("unexpected table in alternate schema: count=%d, err=%v", altTables, err)
		}
		if err := g.Raw(`SELECT count(*) FROM duckdb_sequences() WHERE schema_name = 'alternate'`).Scan(&altSeqs).Error; err != nil || altSeqs != 0 {
			t.Fatalf("unexpected sequence in alternate schema: count=%d, err=%v", altSeqs, err)
		}
		if !g.Table("memory.main.pooled_items").Migrator().HasIndex(&pooledItem{}, "idx_pooled_items_code") {
			t.Fatal("expected index idx_pooled_items_code on memory.main.pooled_items")
		}
	})

	t.Run("existing_main_table_not_shadowed_via_dirty_pool", func(t *testing.T) {
		g := open(t, "")
		sqlDB, err := g.DB()
		if err != nil {
			t.Fatal(err)
		}
		sqlDB.SetMaxOpenConns(2)
		sqlDB.SetMaxIdleConns(2)

		if err := g.AutoMigrate(&pooledItem{}); err != nil {
			t.Fatal(err)
		}
		if err := g.Create(&pooledItem{Code: "keep_main"}).Error; err != nil {
			t.Fatal(err)
		}
		if err := g.Exec(`CREATE SCHEMA alternate`).Error; err != nil {
			t.Fatal(err)
		}

		ctx := t.Context()
		cMain, err := sqlDB.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cAlt, err := sqlDB.Conn(ctx)
		if err != nil {
			_ = cMain.Close()
			t.Fatal(err)
		}
		if _, err := cMain.ExecContext(ctx, `SET schema = 'main'`); err != nil {
			t.Fatal(err)
		}
		if _, err := cAlt.ExecContext(ctx, `SET schema = 'alternate'`); err != nil {
			t.Fatal(err)
		}
		// 让 HasTable 命中 alternate 连接（报错后返回 false 进入 CreateTable），随后放回 main 连接使池内同时存在两条不同 schema 连接。
		if err := cAlt.Close(); err != nil {
			t.Fatal(err)
		}
		releasedMain := false
		t.Cleanup(func() {
			if !releasedMain {
				_ = cMain.Close()
			}
		})
		if err := g.Callback().Row().After("gorm:row").Register("test:release_main_conn", func(*gorm.DB) {
			if !releasedMain {
				releasedMain = true
				_ = cMain.Close()
			}
		}); err != nil {
			t.Fatal(err)
		}

		if err := g.AutoMigrate(&pooledItem{}); err == nil {
			t.Fatal("AutoMigrate must fail instead of creating shadowing table in alternate")
		}
		var altTables int64
		if err := g.Raw(`SELECT count(*) FROM duckdb_tables() WHERE schema_name = 'alternate'`).Scan(&altTables).Error; err != nil || altTables != 0 {
			t.Fatalf("shadowing table created in alternate: count=%d, err=%v", altTables, err)
		}
		var code string
		if err := g.Raw(`SELECT code FROM memory.main.pooled_items WHERE id = 1`).Scan(&code).Error; err != nil || code != "keep_main" {
			t.Fatalf("main.pooled_items corrupted: code=%q, err=%v", code, err)
		}
	})

	t.Run("outer_transaction_reuse_and_rollback", func(t *testing.T) {
		g := open(t, "")
		rollbackErr := errors.New("abort migration")
		err := g.Transaction(func(tx *gorm.DB) error {
			if err := tx.AutoMigrate(&pooledItem{}); err != nil {
				return err
			}
			return rollbackErr
		})
		if !errors.Is(err, rollbackErr) {
			t.Fatalf("want rollbackErr, got %v", err)
		}
		if g.Migrator().HasTable(&pooledItem{}) {
			t.Fatal("rolled back outer transaction must not leave table behind")
		}
		if err := g.Transaction(func(tx *gorm.DB) error {
			return tx.AutoMigrate(&pooledItem{})
		}); err != nil {
			t.Fatalf("AutoMigrate inside outer transaction: %v", err)
		}
		if !g.Migrator().HasTable(&pooledItem{}) {
			t.Fatal("committed outer transaction must create table")
		}
	})
}

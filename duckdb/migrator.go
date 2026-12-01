package duckdb

import (
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/migrator"
	"gorm.io/gorm/schema"
)

// Migrator DuckDB schema 迁移器：HasTable/HasColumn/索引走 DuckDB catalog，Alter 复杂操作明确拒绝。
type Migrator struct {
	migrator.Migrator
}

// foldASCII 按 DuckDB 标识符规则仅将 ASCII 大写折叠为小写，保留非 ASCII 字符区分。
func foldASCII(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, s)
}

// foldSQL 生成 SQL 侧 ASCII 大小写折叠表达式，避免 SQL lower() 对非 ASCII 字符做 Unicode 折叠导致误匹配。
func foldSQL(col string) string {
	return "translate(" + col + ", 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')"
}

// quoteIdent 将已知的单段物理标识符安全转义为双引号包裹的 SQL delimited identifier，避免内部 "." 或 '"' 被方言 QuoteTo 误拆。
func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

// quoteTable 生成完全限定的三段表或索引引用表达式（"catalog"."schema"."name"）。
func quoteTable(catalog, schemaName, name string) clause.Expr {
	return clause.Expr{SQL: quoteIdent(catalog) + "." + quoteIdent(schemaName) + "." + quoteIdent(name)}
}

// splitTableParts 严格拆分 1~3 段 SQL 标识符（[catalog.][schema.]table），支持双引号包裹及 "" 转义；
// 空串、空段、未闭合双引号、引号内外字符混拼、含空白/表达式的未加引号片段或超过 3 段均直接返回错误。
func splitTableParts(raw string) ([]string, error) {
	if raw == "" || !utf8.ValidString(raw) {
		return nil, fmt.Errorf("duckdb: invalid table name %q", raw)
	}
	var parts []string
	for i := 0; i < len(raw); {
		if raw[i] == '"' {
			i++
			var buf strings.Builder
			closed := false
			for i < len(raw) {
				if raw[i] == '"' {
					if i+1 < len(raw) && raw[i+1] == '"' {
						buf.WriteByte('"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				if raw[i] == 0 {
					return nil, fmt.Errorf("duckdb: invalid table name %q", raw)
				}
				buf.WriteByte(raw[i])
				i++
			}
			if !closed || buf.Len() == 0 {
				return nil, fmt.Errorf("duckdb: invalid table name %q", raw)
			}
			parts = append(parts, buf.String())
		} else {
			start := i
			for i < len(raw) && raw[i] != '.' {
				i++
			}
			seg := raw[start:i]
			// 未加双引号片段禁止空段及空白、引号、括号、分号等表达式分隔符，防止 SQL 别名或子查询表达式被误当成表名。
			if seg == "" || strings.ContainsFunc(seg, func(r rune) bool {
				switch r {
				case ' ', '\t', '\n', '\r', '"', '\'', '`', '(', ')', ';', 0:
					return true
				}
				return false
			}) {
				return nil, fmt.Errorf("duckdb: invalid table name %q", raw)
			}
			parts = append(parts, seg)
		}
		if i < len(raw) {
			if raw[i] != '.' || i+1 == len(raw) {
				return nil, fmt.Errorf("duckdb: invalid table name %q", raw)
			}
			i++
		}
	}
	if len(parts) > 3 {
		return nil, fmt.Errorf("duckdb: invalid table name %q", raw)
	}
	return parts, nil
}

// rawTable 提取本次迁移操作的完整表路径，避免 GORM Table("schema.table") 截断 stmt.Table 后丢失前缀；
// 带绑定参数的动态 TableExpr 无法可靠静态解析，直接返回错误。
func (m Migrator) rawTable(value any, stmt *gorm.Statement) (string, error) {
	if s, ok := value.(string); ok {
		if m.DB.Statement != nil && m.DB.Statement.TableExpr != nil && s == m.DB.Statement.Table {
			if len(m.DB.Statement.TableExpr.Vars) > 0 {
				return "", fmt.Errorf("duckdb: unsupported table expression %q", m.DB.Statement.TableExpr.SQL)
			}
			return m.DB.Statement.TableExpr.SQL, nil
		}
		return s, nil
	}
	if stmt.TableExpr != nil {
		if len(stmt.TableExpr.Vars) > 0 {
			return "", fmt.Errorf("duckdb: unsupported table expression %q", stmt.TableExpr.SQL)
		}
		return stmt.TableExpr.SQL, nil
	}
	return stmt.Table, nil
}

// tempShadowSQL 生成检测 temp catalog 中是否存在同名临时表或临时视图（TEMP TABLE / TEMP VIEW）的 SQL 子表达式。
func tempShadowSQL() string {
	return "EXISTS (" +
		"SELECT 1 FROM duckdb_tables() WHERE database_name = 'temp' AND " + foldSQL("table_name") + " = ? " +
		"UNION ALL " +
		"SELECT 1 FROM duckdb_views() WHERE database_name = 'temp' AND " + foldSQL("view_name") + " = ?" +
		")"
}

// resolveTable 按 DuckDB 绑定规则解析目标 (catalog, schema, table)，仅在目标可唯一可靠确定时返回：
//   - 1 段仅在默认 main schema（无多段或非 main 的自定义 search_path）且未被 temp 临时对象遮蔽时确定为 (current_database(), "main", table)；
//   - 2 段拒绝多段 search_path、catalog/schema 同名歧义、受非 main search_path 影响的当前库 catalog.table，以及被 temp.main 遮蔽的 main.table；
//   - 3 段完全限定路径直接拆解返回。
func resolveTable(tx *gorm.DB, raw string) (catalog, schemaName, table string, err error) {
	parts, err := splitTableParts(raw)
	if err != nil {
		return "", "", "", err
	}
	// 使用独立新 Statement 但保留当前连接池/外层事务连接，并关闭 DryRun 以确保元数据查询真实执行。
	q := tx.Session(&gorm.Session{NewDB: true})
	q.DryRun = false

	switch len(parts) {
	case 1:
		folded := foldASCII(parts[0])
		var spCount int
		var hasTemp bool
		if err = q.Raw(
			"SELECT current_database(), current_schema(), len(current_schemas(false)), "+tempShadowSQL(),
			folded, folded,
		).Row().Scan(&catalog, &schemaName, &spCount, &hasTemp); err != nil {
			return "", "", "", err
		}
		// DuckDB 在 current_schema() != 'main' 时仍隐式回退查找 main，多段或非 main 的 search_path 会导致查询目标与建表目标错位。
		if spCount > 1 || foldASCII(schemaName) != "main" {
			return "", "", "", fmt.Errorf("duckdb: cannot reliably resolve unqualified table %q with custom search_path; qualify with schema", raw)
		}
		if hasTemp {
			return "", "", "", fmt.Errorf("duckdb: table %q is shadowed by temporary object; qualify with catalog.schema.table", raw)
		}
		return catalog, schemaName, parts[0], nil
	case 2:
		prefix := foldASCII(parts[0])
		foldedTable := foldASCII(parts[1])
		var curDB, curSchema string
		var spCount int
		var hasSchema, hasCatalog, hasTemp bool
		if err = q.Raw(
			"SELECT current_database(), current_schema(), len(current_schemas(false)), "+
				"EXISTS (SELECT 1 FROM duckdb_schemas() WHERE database_name = current_database() AND "+foldSQL("schema_name")+" = ?), "+
				"EXISTS (SELECT 1 FROM duckdb_databases() WHERE "+foldSQL("database_name")+" = ?), "+
				tempShadowSQL(),
			prefix, prefix, foldedTable, foldedTable,
		).Row().Scan(&curDB, &curSchema, &spCount, &hasSchema, &hasCatalog, &hasTemp); err != nil {
			return "", "", "", err
		}
		if spCount > 1 {
			return "", "", "", fmt.Errorf("duckdb: cannot reliably resolve %q with multi-schema search_path; qualify with catalog.schema.table", raw)
		}
		if hasSchema && hasCatalog {
			return "", "", "", fmt.Errorf("duckdb: ambiguous reference to catalog or schema %q", parts[0])
		}
		if hasCatalog {
			if prefix != "temp" && foldASCII(curDB) == prefix && foldASCII(curSchema) != "main" {
				return "", "", "", fmt.Errorf("duckdb: cannot reliably resolve %q with custom search_path; qualify with catalog.schema.table", raw)
			}
			return parts[0], "main", parts[1], nil
		}
		// DuckDB 搜索路径中 temp.main 排在持久库 main 之前，存在同名临时对象时 2 段 main.table 会绑定到 temp.main。
		if prefix == "main" && hasTemp {
			return "", "", "", fmt.Errorf("duckdb: table %q is shadowed by temporary object; qualify with catalog.schema.table", raw)
		}
		return curDB, parts[0], parts[1], nil
	case 3:
		return parts[0], parts[1], parts[2], nil
	default:
		return "", "", "", fmt.Errorf("duckdb: invalid table name %q", raw)
	}
}

// resolveStmtTable 从迁移上下文提取原始表路径并解析唯一定位的 (catalog, schema, table)。
func (m Migrator) resolveStmtTable(tx *gorm.DB, value any, stmt *gorm.Statement) (catalog, schemaName, table string, err error) {
	raw, err := m.rawTable(value, stmt)
	if err != nil {
		return "", "", "", err
	}
	return resolveTable(tx, raw)
}

// inTx 在同一事务内执行 fn；若当前会话已处于外层事务中则直接复用，避免触发 DuckDB 不支持的 SAVEPOINT。
func inTx(db *gorm.DB, fn func(*gorm.DB) error) error {
	if db.Statement != nil {
		if _, ok := db.Statement.ConnPool.(gorm.TxCommitter); ok {
			return fn(db)
		}
	}
	if _, ok := db.ConnPool.(gorm.TxCommitter); ok {
		return fn(db)
	}
	return db.Transaction(fn)
}

// isIdentWord 判断标识符段是否为合法的简单未加引号单词（非空、非数字开头、仅含 ASCII 字母/数字/下划线），用于校验拼接序列名。
func isIdentWord(s string) bool {
	return s != "" && !(s[0] >= '0' && s[0] <= '9') && !strings.ContainsFunc(s, func(r rune) bool {
		return r != '_' && !(r >= 'a' && r <= 'z') && !(r >= 'A' && r <= 'Z') && !(r >= '0' && r <= '9')
	})
}

// seqNameFromParts 为自增列生成序列名（ASCII 小写归一化，显式限定 schema/catalog 时保留限定前缀）。
func seqNameFromParts(parts []string, column string) string {
	base := fmt.Sprintf("%s_%s_seq", foldASCII(parts[len(parts)-1]), foldASCII(column))
	if len(parts) > 1 {
		prefix := make([]string, len(parts)-1)
		for i, p := range parts[:len(parts)-1] {
			prefix[i] = foldASCII(p)
		}
		return strings.Join(prefix, ".") + "." + base
	}
	return base
}

// usesSequence 判断字段是否使用 DuckDB 自动序列（SEQUENCE + DEFAULT nextval）。
// 忽略迁移的字段不处理；显式指定了具体默认值的自增列优先使用该默认值，空默认值或 default:(-) 使用自动序列。
func usesSequence(field *schema.Field) bool {
	return !field.IgnoreMigration && field.AutoIncrement && (field.DefaultValue == "" || field.DefaultValue == "(-)")
}

// FullDataTypeOf 在 GORM 标准列定义基础上，为使用自动序列的自增列追加 DEFAULT nextval(...)。
func (m Migrator) FullDataTypeOf(field *schema.Field) clause.Expr {
	expr := m.Migrator.FullDataTypeOf(field)
	if usesSequence(field) {
		var raw string
		if m.DB.Statement != nil {
			if m.DB.Statement.TableExpr != nil && m.DB.Statement.TableExpr.SQL != "" {
				raw = m.DB.Statement.TableExpr.SQL
			} else {
				raw = m.DB.Statement.Table
			}
		}
		if raw == "" && field.Schema != nil {
			raw = field.Schema.Table
		}
		if parts, err := splitTableParts(raw); err == nil {
			// DEFAULT nextval('table_col_seq')；配合 RETURNING 取回新自增 ID（DuckDB LastInsertId 不可靠）。
			expr.SQL += " DEFAULT nextval('" + seqNameFromParts(parts, field.DBName) + "')"
		}
	}
	return expr
}

// CurrentDatabase 返回当前数据库名。
func (m Migrator) CurrentDatabase() (name string) {
	m.DB.Raw("SELECT current_database()").Scan(&name)
	return
}

// CreateTable 在同一事务连接上完成目标表唯一性校验、自增 SEQUENCE 创建、建表与表后索引创建：
//   - 防止 AutoMigrate 在 HasTable 因歧义/自定义 search_path 返回 false，或连接池跨连接 schema 不一致时误建表遮蔽原表；
//   - 建表或表后创建索引失败时原子回滚，避免残留缺失约束/索引的半成品表或孤立序列。
func (m Migrator) CreateTable(values ...any) error {
	for _, value := range m.ReorderModels(values, false) {
		if err := inTx(m.DB.Session(&gorm.Session{}), func(tx *gorm.DB) error {
			sub := m
			sub.DB = tx
			if err := sub.RunWithValue(value, func(stmt *gorm.Statement) error {
				if stmt.Schema == nil {
					return fmt.Errorf("duckdb: CreateTable: schema is nil")
				}
				raw, err := sub.rawTable(value, stmt)
				if err != nil {
					return err
				}
				if _, _, _, err := resolveTable(tx, raw); err != nil {
					return err
				}
				parts, err := splitTableParts(raw)
				if err != nil {
					return err
				}
				for _, dbName := range stmt.Schema.DBNames {
					field := stmt.Schema.FieldsByDBName[dbName]
					if !usesSequence(field) {
						continue
					}
					name := seqNameFromParts(parts, field.DBName)
					if slices.ContainsFunc(parts, func(p string) bool { return !isIdentWord(p) }) || !isIdentWord(field.DBName) {
						return fmt.Errorf("duckdb: invalid sequence name %q: auto increment table/column name must only contain letters, digits and _", name)
					}
					if err := tx.Exec("CREATE SEQUENCE IF NOT EXISTS " + name + " START 1").Error; err != nil {
						return fmt.Errorf("duckdb: create sequence %s: %w", name, err)
					}
				}
				return nil
			}); err != nil {
				return err
			}
			return sub.Migrator.CreateTable(value)
		}); err != nil {
			return err
		}
	}
	return nil
}

// DropTable 仅在目标 (catalog, schema, table) 可唯一确定时按完全限定表名删除，防止临时表或自定义 search_path 下误删其他表。
func (m Migrator) DropTable(values ...any) error {
	values = m.ReorderModels(values, false)
	for i := len(values) - 1; i >= 0; i-- {
		tx := m.DB.Session(&gorm.Session{})
		if err := m.RunWithValue(values[i], func(stmt *gorm.Statement) error {
			catalog, schemaName, tableName, err := m.resolveStmtTable(tx, values[i], stmt)
			if err != nil {
				return err
			}
			return tx.Exec("DROP TABLE IF EXISTS ?", quoteTable(catalog, schemaName, tableName)).Error
		}); err != nil {
			return err
		}
	}
	return nil
}

// RenameTable 校验新旧表路径均可唯一确定且位于同一 catalog.schema 后执行同 schema 重命名。
func (m Migrator) RenameTable(oldName, newName any) error {
	var oldCat, oldSch, oldTbl string
	if err := m.RunWithValue(oldName, func(stmt *gorm.Statement) (err error) {
		oldCat, oldSch, oldTbl, err = m.resolveStmtTable(m.DB, oldName, stmt)
		return err
	}); err != nil {
		return err
	}
	var newCat, newSch, newTbl string
	if err := m.RunWithValue(newName, func(stmt *gorm.Statement) (err error) {
		newCat, newSch, newTbl, err = m.resolveStmtTable(m.DB, newName, stmt)
		return err
	}); err != nil {
		return err
	}
	if foldASCII(oldCat) != foldASCII(newCat) || foldASCII(oldSch) != foldASCII(newSch) {
		return fmt.Errorf("duckdb: RenameTable across schemas (%s.%s -> %s.%s): %w", oldCat, oldSch, newCat, newSch, ErrNotSupport)
	}
	return m.DB.Exec("ALTER TABLE ? RENAME TO ?", quoteTable(oldCat, oldSch, oldTbl), clause.Expr{SQL: quoteIdent(newTbl)}).Error
}

// HasTable 按目标 catalog、schema 与 DuckDB ASCII 大小写无关标识符规则检查表是否存在。
func (m Migrator) HasTable(value any) bool {
	var count int64
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		return m.DB.Raw(
			`SELECT count(*) FROM duckdb_tables() WHERE `+foldSQL("database_name")+` = ? AND `+foldSQL("schema_name")+` = ? AND `+foldSQL("table_name")+` = ?`,
			foldASCII(catalog), foldASCII(schemaName), foldASCII(tableName),
		).Scan(&count).Error
	})
	return count > 0
}

// GetTables 列出当前数据库、当前 schema 下用户表。
func (m Migrator) GetTables() (tableList []string, err error) {
	err = m.DB.Raw(
		`SELECT table_name FROM duckdb_tables() WHERE database_name = current_database() AND schema_name = current_schema() ORDER BY table_name`,
	).Scan(&tableList).Error
	return
}

// HasColumn 按目标 catalog、schema 与 DuckDB 标识符规则检查列是否存在。
func (m Migrator) HasColumn(value any, field string) bool {
	var count int64
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		name := field
		if stmt.Schema != nil {
			if f := stmt.Schema.LookUpField(field); f != nil {
				name = f.DBName
			}
		}
		return m.DB.Raw(
			`SELECT count(*) FROM duckdb_columns() WHERE `+foldSQL("database_name")+` = ? AND `+foldSQL("schema_name")+` = ? AND `+foldSQL("table_name")+` = ? AND `+foldSQL("column_name")+` = ?`,
			foldASCII(catalog), foldASCII(schemaName), foldASCII(tableName), foldASCII(name),
		).Scan(&count).Error
	})
	return count > 0
}

// AddColumn 校验目标表唯一确定后按完全限定表名加列；支持声明 UNIQUE，拒绝新增自增列。
func (m Migrator) AddColumn(value any, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		if stmt.Schema == nil {
			return fmt.Errorf("duckdb: AddColumn: schema is nil")
		}
		field := stmt.Schema.LookUpField(name)
		if field == nil {
			return fmt.Errorf("duckdb: failed to look up field with name: %s", name)
		}
		if field.IgnoreMigration {
			return nil
		}
		if field.AutoIncrement {
			return fmt.Errorf("duckdb: AddColumn auto increment field=%s: %w", field.DBName, ErrNotSupport)
		}
		columnType := m.DB.Migrator().FullDataTypeOf(field)
		if field.Unique {
			columnType.SQL += " UNIQUE"
		}
		return m.DB.Exec("ALTER TABLE ? ADD ? ?", quoteTable(catalog, schemaName, tableName), clause.Expr{SQL: quoteIdent(field.DBName)}, columnType).Error
	})
}

// DropColumn 校验目标表唯一确定后按完全限定表名删除列。
func (m Migrator) DropColumn(value any, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		if stmt.Schema != nil {
			if field := stmt.Schema.LookUpField(name); field != nil {
				name = field.DBName
			}
		}
		return m.DB.Exec("ALTER TABLE ? DROP COLUMN ?", quoteTable(catalog, schemaName, tableName), clause.Expr{SQL: quoteIdent(name)}).Error
	})
}

// RenameColumn 校验目标表唯一确定后按完全限定表名重命名列。
func (m Migrator) RenameColumn(value any, oldName, newName string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		if stmt.Schema != nil {
			if field := stmt.Schema.LookUpField(oldName); field != nil {
				oldName = field.DBName
			}
			if field := stmt.Schema.LookUpField(newName); field != nil {
				newName = field.DBName
			}
		}
		return m.DB.Exec("ALTER TABLE ? RENAME COLUMN ? TO ?", quoteTable(catalog, schemaName, tableName), clause.Expr{SQL: quoteIdent(oldName)}, clause.Expr{SQL: quoteIdent(newName)}).Error
	})
}

// normalizeDataType 归一化 SQL 类型名（转小写、折叠连续空白、紧缩括号空白，并将 numeric/单参 decimal 对齐为 decimal(p,s)）。
func normalizeDataType(t string) string {
	s := strings.Join(strings.Fields(strings.ToLower(t)), " ")
	s = strings.ReplaceAll(s, " (", "(")
	s = strings.ReplaceAll(s, "( ", "(")
	s = strings.ReplaceAll(s, " )", ")")
	s = strings.ReplaceAll(s, " ,", ",")
	s = strings.ReplaceAll(s, ", ", ",")
	if strings.HasPrefix(s, "numeric(") {
		s = "decimal(" + s[len("numeric("):]
	}
	if strings.HasPrefix(s, "decimal(") && strings.HasSuffix(s, ")") && !strings.Contains(s, ",") {
		s = s[:len(s)-1] + ",0)"
	}
	return s
}

// columnTypeMatches 按完整类型名（而非前缀）比对模型字段类型与数据库物理列类型，
// 防止上游 strings.HasPrefix 将 FLOAT8 误匹配 FLOAT、TIMESTAMP_NS 误匹配 TIMESTAMP 或 INT8 误匹配 INT 导致写入静默丢精度。
func (m Migrator) columnTypeMatches(field *schema.Field, columnType gorm.ColumnType) bool {
	fieldType := normalizeDataType(m.DataTypeOf(field))
	realType := normalizeDataType(columnType.DatabaseTypeName())
	if fieldType == realType {
		return true
	}
	// DuckDB 忽略 VARCHAR(n) 长度修饰符，物理存储统一为 VARCHAR。
	if realType == "varchar" {
		for _, prefix := range []string{"varchar(", "character varying("} {
			if strings.HasPrefix(fieldType, prefix) && strings.HasSuffix(fieldType, ")") && len(fieldType) > len(prefix)+1 {
				return true
			}
		}
	}
	return slices.Contains(m.GetTypeAliases(realType), fieldType)
}

// MigrateColumn 先按完整类型名校验物理列类型等价性（不匹配直接走 AlterColumn 返回 ErrNotSupport），再补齐非主键自增字段默认值并执行其余比较。
func (m Migrator) MigrateColumn(value any, field *schema.Field, columnType gorm.ColumnType) error {
	if field.IgnoreMigration {
		return nil
	}
	// 非主键列、显式指定 type 标签的主键列，以及易静默截断精度的时间/浮点主键列均须严格比对物理类型。
	if _, explicitType := field.TagSettings["TYPE"]; !field.PrimaryKey || explicitType || field.GORMDataType == schema.Time || field.GORMDataType == schema.Float {
		if !m.columnTypeMatches(field, columnType) {
			return m.AlterColumn(value, field.DBName)
		}
	}
	if field.PrimaryKey || !usesSequence(field) {
		return m.Migrator.MigrateColumn(value, field, columnType)
	}
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		raw, err := m.rawTable(value, stmt)
		if err != nil {
			return err
		}
		if _, _, _, err := resolveTable(m.DB, raw); err != nil {
			return err
		}
		parts, err := splitTableParts(raw)
		if err != nil {
			return err
		}
		normalized := *field
		normalized.DefaultValue = fmt.Sprintf("nextval('%s')", seqNameFromParts(parts, field.DBName))
		return m.Migrator.MigrateColumn(value, &normalized, columnType)
	})
}

// ColumnTypes 按目标 catalog、schema 查询列类型，并补齐驱动未提供的默认值与单列唯一约束元数据。
func (m Migrator) ColumnTypes(value any) ([]gorm.ColumnType, error) {
	var columnTypes []gorm.ColumnType
	err := m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		rows, err := m.DB.Session(&gorm.Session{NewDB: true}).Raw(
			"SELECT * FROM ? LIMIT 0",
			quoteTable(catalog, schemaName, tableName),
		).Rows()
		if err != nil {
			return err
		}
		rawTypes, err := rows.ColumnTypes()
		closeErr := rows.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}

		var columns []struct {
			ColumnName    string
			ColumnDefault sql.NullString
			IsUnique      bool
		}
		if err := m.DB.Raw(
			`SELECT c.column_name, c.column_default,
			 EXISTS (
			   SELECT 1 FROM duckdb_constraints() k
			   WHERE k.database_name = c.database_name AND k.schema_name = c.schema_name
			     AND k.table_name = c.table_name AND k.constraint_type = 'UNIQUE'
			     AND len(k.constraint_column_names) = 1
			     AND `+foldSQL("k.constraint_column_names[1]")+` = `+foldSQL("c.column_name")+`
			 ) AS is_unique
			 FROM duckdb_columns() c
			 WHERE `+foldSQL("c.database_name")+` = ? AND `+foldSQL("c.schema_name")+` = ? AND `+foldSQL("c.table_name")+` = ?`,
			foldASCII(catalog), foldASCII(schemaName), foldASCII(tableName),
		).Scan(&columns).Error; err != nil {
			return err
		}

		// 按 ASCII 折叠列名建立下标映射，并在模型迁移时对齐 DBName 大小写，单次遍历补齐默认值与唯一约束元数据。
		byName := make(map[string]int, len(rawTypes))
		columnTypes = make([]gorm.ColumnType, len(rawTypes))
		var schemaNames map[string]string
		if stmt.Schema != nil {
			schemaNames = make(map[string]string, len(stmt.Schema.DBNames))
			for _, dbName := range stmt.Schema.DBNames {
				schemaNames[foldASCII(dbName)] = dbName
			}
		}
		for i, raw := range rawTypes {
			ct := migrator.ColumnType{SQLColumnType: raw}
			key := foldASCII(raw.Name())
			if dbName, ok := schemaNames[key]; ok && dbName != raw.Name() {
				ct.NameValue = sql.NullString{String: dbName, Valid: true}
			}
			byName[key] = i
			columnTypes[i] = ct
		}
		for _, column := range columns {
			if i, known := byName[foldASCII(column.ColumnName)]; known {
				dv := column.ColumnDefault
				if strings.EqualFold(dv.String, "NULL") {
					dv.Valid = false
				} else if len(dv.String) >= 2 && dv.String[0] == '\'' && dv.String[len(dv.String)-1] == '\'' {
					dv.String = strings.ReplaceAll(dv.String[1:len(dv.String)-1], "''", "'")
				}
				ct := columnTypes[i].(migrator.ColumnType)
				ct.DefaultValueValue = dv
				ct.UniqueValue = sql.NullBool{Bool: column.IsUnique, Valid: true}
				columnTypes[i] = ct
			}
		}
		return nil
	})
	return columnTypes, err
}

// MigrateColumnUnique 保留已有单列唯一约束；变更需显式迁移，不能静默跳过。
// 组合唯一约束与独立唯一索引不属于字段的 unique 标签。
func (m Migrator) MigrateColumnUnique(value any, field *schema.Field, columnType gorm.ColumnType) error {
	if field.PrimaryKey {
		return nil
	}
	actual, known := columnType.Unique()
	if !known {
		return fmt.Errorf("duckdb: unique metadata unavailable for column %q", field.DBName)
	}
	if actual == field.Unique {
		return nil
	}
	return fmt.Errorf("duckdb: changing UNIQUE on column %q requires explicit migration: %w", field.DBName, ErrNotSupport)
}

// AlterColumn P0 不支持改列类型（DuckDB ALTER 能力有限，避免半迁移）。
func (m Migrator) AlterColumn(value any, field string) error {
	return fmt.Errorf("duckdb: AlterColumn field=%s (recreate table or AddColumn only): %w", field, ErrNotSupport)
}

// HasIndex 按目标 catalog、schema 与表名检查索引是否存在。
func (m Migrator) HasIndex(value any, name string) bool {
	var count int64
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		if stmt.Schema != nil {
			if idx := stmt.Schema.LookIndex(name); idx != nil {
				name = idx.Name
			}
		}
		return m.DB.Raw(
			`SELECT count(*) FROM duckdb_indexes() WHERE `+foldSQL("database_name")+` = ? AND `+foldSQL("schema_name")+` = ? AND `+foldSQL("table_name")+` = ? AND `+foldSQL("index_name")+` = ?`,
			foldASCII(catalog), foldASCII(schemaName), foldASCII(tableName), foldASCII(name),
		).Scan(&count).Error
	})
	return count > 0
}

// CreateIndex 校验目标表唯一确定后按完全限定表名创建普通/唯一索引；不使用 IF NOT EXISTS，以便跨表同名索引冲突时显式报错。
func (m Migrator) CreateIndex(value any, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		catalog, schemaName, tableName, err := m.resolveStmtTable(m.DB, value, stmt)
		if err != nil {
			return err
		}
		if stmt.Schema == nil {
			return fmt.Errorf("duckdb: CreateIndex: schema is nil")
		}
		idx := stmt.Schema.LookIndex(name)
		if idx == nil {
			return fmt.Errorf("duckdb: failed to create index with name %v", name)
		}
		opts := m.BuildIndexOptions(idx.Fields, stmt)
		values := []any{clause.Expr{SQL: quoteIdent(idx.Name)}, quoteTable(catalog, schemaName, tableName), opts}

		createIndexSQL := "CREATE "
		if idx.Class != "" {
			createIndexSQL += idx.Class + " "
		}
		createIndexSQL += "INDEX ? ON ?"
		if idx.Type != "" {
			createIndexSQL += " USING " + idx.Type + " ?"
		} else {
			createIndexSQL += " ?"
		}
		return m.DB.Exec(createIndexSQL, values...).Error
	})
}

// DropIndex 在同一事务内校验目标 (catalog, schema, table) 可唯一确定并核对索引归属，按完全限定索引名删除，防止临时表遮蔽、跨 schema 或并发改建误删。
func (m Migrator) DropIndex(value any, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		if stmt.Schema != nil {
			if idx := stmt.Schema.LookIndex(name); idx != nil {
				name = idx.Name
			}
		}
		raw, err := m.rawTable(value, stmt)
		if err != nil {
			return err
		}
		return inTx(m.DB, func(tx *gorm.DB) error {
			catalog, schemaName, tableName, err := resolveTable(tx, raw)
			if err != nil {
				return err
			}
			var owner struct {
				DatabaseName string
				SchemaName   string
				IndexName    string
			}
			if err := tx.Raw(
				`SELECT database_name, schema_name, index_name FROM duckdb_indexes()
				 WHERE `+foldSQL("database_name")+` = ? AND `+foldSQL("schema_name")+` = ? AND `+foldSQL("table_name")+` = ? AND `+foldSQL("index_name")+` = ?`,
				foldASCII(catalog), foldASCII(schemaName), foldASCII(tableName), foldASCII(name),
			).Scan(&owner).Error; err != nil {
				return err
			}
			if owner.IndexName == "" {
				return fmt.Errorf("duckdb: index %q does not exist on table %q", name, raw)
			}
			return tx.Exec("DROP INDEX ?", quoteTable(owner.DatabaseName, owner.SchemaName, owner.IndexName)).Error
		})
	})
}

// constraintTable 解析表级约束所属的模型约束定义及对应原始表路径（外键约束可能归属于关联子表）。
func (m Migrator) constraintTable(value any, stmt *gorm.Statement, name string) (schema.ConstraintInterface, string, error) {
	constraint, table := m.GuessConstraintInterfaceAndTable(stmt, name)
	raw, err := m.rawTable(value, stmt)
	if err != nil {
		return nil, "", err
	}
	if table != "" && table != stmt.Table && (stmt.Schema == nil || table != stmt.Schema.Table) {
		raw = table
	}
	return constraint, raw, nil
}

// CreateConstraint 校验目标表可唯一确定后按完全限定表名添加表级约束。
func (m Migrator) CreateConstraint(value any, name string) error {
	return m.RunWithValue(value, func(stmt *gorm.Statement) error {
		constraint, raw, err := m.constraintTable(value, stmt, name)
		if err != nil {
			return err
		}
		catalog, schemaName, tableName, err := resolveTable(m.DB, raw)
		if err != nil {
			return err
		}
		if constraint == nil {
			return nil
		}
		sqlStr, values := constraint.Build()
		return m.DB.Exec("ALTER TABLE ? ADD "+sqlStr, append([]any{quoteTable(catalog, schemaName, tableName)}, values...)...).Error
	})
}

// HasConstraint 按目标 catalog、schema 检查表级约束；DuckDB 不保留 CHECK 自定义名称，改为比较规范化表达式。
func (m Migrator) HasConstraint(value any, name string) bool {
	var count int64
	_ = m.RunWithValue(value, func(stmt *gorm.Statement) error {
		constraint, raw, err := m.constraintTable(value, stmt, name)
		if err != nil {
			return err
		}
		catalog, schemaName, tableName, err := resolveTable(m.DB, raw)
		if err != nil {
			return err
		}
		if check, ok := constraint.(*schema.CheckConstraint); ok {
			return m.DB.Raw(
				`SELECT count(*) FROM duckdb_constraints()
				 WHERE `+foldSQL("database_name")+` = ? AND `+foldSQL("schema_name")+` = ? AND `+foldSQL("table_name")+` = ?
				 AND constraint_type = 'CHECK'
				 AND json_deserialize_sql(json_serialize_sql('SELECT ' || expression))
				   = json_deserialize_sql(json_serialize_sql('SELECT ' || ?))`,
				foldASCII(catalog), foldASCII(schemaName), foldASCII(tableName), check.Constraint,
			).Scan(&count).Error
		}
		if constraint != nil {
			name = constraint.GetName()
		}
		return m.DB.Raw(
			`SELECT count(*) FROM information_schema.table_constraints
			 WHERE `+foldSQL("table_catalog")+` = ? AND `+foldSQL("table_schema")+` = ? AND `+foldSQL("table_name")+` = ? AND `+foldSQL("constraint_name")+` = ?`,
			foldASCII(catalog), foldASCII(schemaName), foldASCII(tableName), foldASCII(name),
		).Scan(&count).Error
	})
	return count > 0
}

// DropConstraint P0 不支持（DuckDB 对部分约束 DROP 支持不完整）。
func (m Migrator) DropConstraint(value any, name string) error {
	return fmt.Errorf("duckdb: DropConstraint name=%s: %w", name, ErrNotSupport)
}

// RenameIndex P0 不支持。
func (m Migrator) RenameIndex(value any, oldName, newName string) error {
	return fmt.Errorf("duckdb: RenameIndex: %w", ErrNotSupport)
}

// typeAliases DuckDB 列类型等价别名表（包级只读），供 AutoMigrate 比较列定义时查询。
// 单精度（FLOAT/FLOAT4/REAL，32 位）与双精度（DOUBLE/FLOAT8，64 位）严格区分，防止静默丢失精度。
var typeAliases = map[string][]string{
	"int": {"integer", "int4"}, "integer": {"int", "int4"}, "int4": {"integer", "int"},
	"bigint": {"int8"}, "int8": {"bigint"},
	"smallint": {"int2"}, "int2": {"smallint"},
	"double": {"float8", "double precision"}, "float8": {"double", "double precision"}, "double precision": {"double", "float8"},
	"float": {"float4", "real"}, "float4": {"float", "real"}, "real": {"float", "float4"},
	"boolean": {"bool"}, "bool": {"boolean"},
	"varchar": {"character varying", "text"}, "text": {"varchar", "character varying"},
	"timestamp":   {"datetime", "timestamp without time zone"},
	"timestamptz": {"timestamp with time zone"},
	"timetz":      {"time with time zone"},
	"blob":        {"bytea", "binary"},
}

// GetTypeAliases 返回数据库类型名称（忽略大小写）对应的等价类型别名独立副本，防止外部改写污染包级只读表。
func (m Migrator) GetTypeAliases(databaseTypeName string) []string {
	return slices.Clone(typeAliases[strings.ToLower(databaseTypeName)])
}

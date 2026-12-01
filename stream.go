package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
)

// queryRows 使用已注册实例查询原生行，未注册或建连失败时返回错误。
func queryRows(ctx context.Context, name, query string, args []any) (*sql.Rows, error) {
	g, err := connectDB(ctx, name)
	if err != nil {
		return nil, err
	}
	sqlDB, err := g.DB()
	if err != nil {
		return nil, fmt.Errorf("get db: %w", err)
	}
	rows, err := sqlDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query rows: %w", err)
	}
	return rows, nil
}

// scanRow 扫描当前行到独立的列切片，复用 ptrs 作为 Scan 目标切片，并将 []byte 转为独立的 string。
func scanRow(rows *sql.Rows, ptrs []any) ([]any, error) {
	values := make([]any, len(ptrs))
	for i := range values {
		ptrs[i] = &values[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	for i, v := range values {
		if b, ok := v.([]byte); ok {
			values[i] = string(b)
		}
	}
	return values, nil
}

// Stream 逐行查询，index 从 1 开始，回调错误立即返回。
// handle 不能为空；返回读取行数；列值为驱动原生类型，NULL 为 nil，[]byte 转为 string。
func Stream(ctx context.Context, name string, query string, args []any, handle func(index int64, row []any) error) (int64, error) {
	if handle == nil {
		return 0, errors.New("stream handle must not be nil")
	}
	rows, err := queryRows(ctx, name, query, args)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return 0, fmt.Errorf("columns: %w", err)
	}

	var cnt int64
	ptrs := make([]any, len(columns))
	for rows.Next() {
		row, err := scanRow(rows, ptrs)
		if err != nil {
			return cnt, fmt.Errorf("rows scan: %w", err)
		}
		cnt++
		if err = handle(cnt, row); err != nil {
			return cnt, err
		}
	}
	return cnt, rows.Err()
}

// StreamBatch 分批查询，batch 必须大于 0 且 fun 不能为空，最后不足一批也会回调。
// 列名须唯一，列值规则同 Stream；返回读取行数和错误。
func StreamBatch(ctx context.Context, name, query string, args []any, batch int, fun func(rows []map[string]any) error) (int64, error) {
	if batch <= 0 {
		return 0, fmt.Errorf("batch must be > 0, got %d", batch)
	}
	if fun == nil {
		return 0, errors.New("stream batch callback must not be nil")
	}
	rows, err := queryRows(ctx, name, query, args)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return 0, fmt.Errorf("columns: %w", err)
	}
	seen := make(map[string]struct{}, len(columns))
	for _, col := range columns {
		if _, exists := seen[col]; exists {
			return 0, fmt.Errorf("duplicate column name %q: use unique column aliases", col)
		}
		seen[col] = struct{}{}
	}

	var cnt int64
	var batchRows []map[string]any
	ptrs := make([]any, len(columns))
	for rows.Next() {
		values, err := scanRow(rows, ptrs)
		if err != nil {
			return cnt, fmt.Errorf("rows scan: %w", err)
		}
		cnt++
		row := make(map[string]any, len(columns))
		for i, col := range columns {
			row[col] = values[i]
		}
		if batchRows == nil {
			// 限制初始预分配上限，防止调用方传入 math.MaxInt 等超大 batch 时触发 makeslice panic 或一次性预占巨量内存。
			batchRows = make([]map[string]any, 0, min(batch, 1024))
		}
		batchRows = append(batchRows, row)

		if len(batchRows) == batch {
			// 每批使用独立切片移交回调，避免回调保留批次时被后续读取覆盖。
			if err = fun(batchRows); err != nil {
				return cnt, err
			}
			batchRows = nil
		}
	}

	if err := rows.Err(); err != nil {
		return cnt, fmt.Errorf("rows err: %w", err)
	}

	if len(batchRows) > 0 {
		// 尾批行数小于预分配容量 batch，克隆缩容避免回调保留切片时占住整块底层数组。
		return cnt, fun(slices.Clone(batchRows))
	}
	return cnt, nil
}

// Query 返回全部查询结果，适用于较小的结果集。
func Query(ctx context.Context, name string, query string, args ...any) ([]map[string]any, error) {
	var results []map[string]any
	_, err := StreamBatch(ctx, name, query, args, 100, func(rows []map[string]any) error {
		results = append(results, rows...)
		return nil
	})
	return results, err
}

package db_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-io/db"
	_ "github.com/golang-io/db/sqlite"
)

// TestLifecycle_ConcurrentAddDeleteUse 验证并发添加、删除、使用同名实例时，
// GetDB 与 Query 均通过错误值平滑返回，全程无 panic、无空指针且新实例不被旧拨号污染。
func TestLifecycle_ConcurrentAddDeleteUse(t *testing.T) {
	name := fmt.Sprintf("lifecycle-%d", time.Now().UnixNano())
	ctx := context.Background()
	opts := db.Options{Name: name, URL: "sqlite://file:/lifecycle-race?vfs=memdb", LogLevel: 1}

	var stop atomic.Bool
	var errUse atomic.Int64
	var okUse atomic.Int64
	var wg sync.WaitGroup

	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if err := db.GetDB(ctx, name).Exec("SELECT 1").Error; err != nil {
					errUse.Add(1)
				} else {
					okUse.Add(1)
				}
				_, _ = db.Query(ctx, name, "SELECT 1")
			}
		}()
	}

	for i := 0; i < 50; i++ {
		if err := db.CreateDB(opts); err != nil {
			t.Fatalf("CreateDB #%d: %v", i, err)
		}
		time.Sleep(time.Millisecond)
		if err := db.CloseDB(name); err != nil {
			t.Fatalf("CloseDB #%d: %v", i, err)
		}
	}
	stop.Store(true)
	wg.Wait()

	if err := db.CreateDB(opts); err != nil {
		t.Fatalf("final CreateDB: %v", err)
	}
	t.Cleanup(func() { _ = db.CloseDB(name) })
	if err := db.GetDB(ctx, name).Exec("SELECT 1").Error; err != nil {
		t.Fatalf("final instance unusable: %v", err)
	}
	t.Logf("errUse=%d okUse=%d", errUse.Load(), okUse.Load())
}

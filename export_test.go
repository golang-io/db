package db

import (
	"reflect"
	"time"

	"gorm.io/gorm"
)

// DialRoundForTest 返回托管实例当前在途共享拨号轮次标识；实例未注册或不在拨号中时返回 0。
func DialRoundForTest(name string) uintptr {
	mu.RLock()
	inst := instances[name]
	mu.RUnlock()
	if inst == nil {
		return 0
	}
	inst.dialMu.Lock()
	defer inst.dialMu.Unlock()
	if inst.dialing == nil {
		return 0
	}
	return reflect.ValueOf(inst.dialing).Pointer()
}

// CreateForTest 用指定 dialector 和重试间隔注册托管实例（retry<=0 时使用默认 10s），供测试注入可控方言。
func CreateForTest(opts Options, d gorm.Dialector, retry time.Duration) {
	o := newOptions(opts)
	inst := newDBInstance(o, d)
	if retry > 0 {
		inst.retry = retry
	}
	mu.Lock()
	if old := instances[o.Name]; old != nil {
		old.db = nil
		close(old.stop)
	}
	instances[o.Name] = inst
	mu.Unlock()
}

// PrepareDialectorForTest 复现 OpenDB / CreateDB 建连前的路径：先 newOptions，再按 URL 调用已注册工厂。
// 不建连、不注册，供测试检查超时是否进入驱动实际使用的 DSN。
func PrepareDialectorForTest(opts Options, optFns ...Option) (gorm.Dialector, error) {
	o := newOptions(opts, optFns...)
	return o.dialector()
}

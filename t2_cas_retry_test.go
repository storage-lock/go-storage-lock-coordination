package coordination

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// conflictStorage 永远在条件写上返回 ErrVersionMiss，模拟"记录被高并发反复改写"
// 或"写路径整段故障"的后端。读、取时间、建表都正常。
type conflictStorage struct {
	*testMemoryStorage
	mu      sync.Mutex
	updates int
}

func newConflictStorage(t *testing.T) *conflictStorage {
	t.Helper()
	return &conflictStorage{testMemoryStorage: testStorage(t)}
}

func (s *conflictStorage) UpdateWithVersion(context.Context, string, storage.Version, storage.Version, *storage.LockInformation) error {
	s.mu.Lock()
	s.updates++
	s.mu.Unlock()
	return storage_lock.ErrVersionMiss
}

func (s *conflictStorage) CreateWithVersion(context.Context, string, storage.Version, *storage.LockInformation) error {
	s.mu.Lock()
	s.updates++
	s.mu.Unlock()
	return storage_lock.ErrLockAlreadyExists
}

func (s *conflictStorage) attempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updates
}

// callWithin 在后台跑 fn，最多等 limit；超时判定为"没有在 ctx 到期后退出"。
func callWithin(t *testing.T, limit time.Duration, fn func()) (timedOut bool) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
		return false
	case <-time.After(limit):
		return true
	}
}

// TestRateLimiterCASRetryHonorsContext 审查"CAS 冲突重试是否尊重 ctx"。
//
// 现状：TryAcquire / Refill 的 `for { readState → commit → continue }` 循环
// 里没有任何 ctx 检查，readState 与 commit 传给存储的 ctx 也不由循环自己
// 检查；只要后端持续返回版本冲突，调用方就算 ctx 到期也拿不回控制权。
// 这是"存储故障下无限重试"的真实形态：调用线程被永久钉住。
func TestRateLimiterCASRetryHonorsContext(t *testing.T) {
	store := newConflictStorage(t)
	limiter, err := NewRateLimiter(store, "t2-conflict", RateLimiterOptions{TokensPerSecond: 10, BurstCapacity: 10})
	if err != nil {
		t.Fatal(err)
	}

	var result error
	call := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, result = limiter.TryAcquire(ctx, 1)
	}
	if callWithin(t, 3*time.Second, call) {
		t.Fatalf("后端持续版本冲突时 TryAcquire 在 ctx 到期后仍不返回（重试 %d 次），调用方被永久钉住", store.attempts())
	}
	if result == nil {
		t.Fatal("TryAcquire 在冲突持续期间返回了 nil 错误")
	}
	if !errors.Is(result, context.DeadlineExceeded) {
		t.Fatalf("TryAcquire 返回 %v，期望 context 到期错误", result)
	}
	// 退避必须真的压住重放：100ms 预算下不能在故障后端上打几十万次。
	if attempts := store.attempts(); attempts > 2000 {
		t.Fatalf("100ms 内对故障后端重试 %d 次，退避没有生效（修复前为 660 万次量级）", attempts)
	}
}

// TestAtomicLongCASRetryHonorsContext 审查同一缺陷在原子计数器上的表现。
func TestAtomicLongCASRetryHonorsContext(t *testing.T) {
	store := newConflictStorage(t)
	counter, err := NewAtomicLong(store, "t2-conflict-counter")
	if err != nil {
		t.Fatal(err)
	}

	var result error
	call := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, result = counter.IncrementAndGet(ctx)
	}
	if callWithin(t, 3*time.Second, call) {
		t.Fatalf("后端持续版本冲突时 IncrementAndGet 在 ctx 到期后仍不返回（重试 %d 次）", store.attempts())
	}
	if !errors.Is(result, context.DeadlineExceeded) {
		t.Fatalf("IncrementAndGet 返回 %v，期望 context 到期错误", result)
	}
}

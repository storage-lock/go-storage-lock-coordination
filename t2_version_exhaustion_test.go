package coordination

import (
	"context"
	"errors"
	"testing"

	storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// versionCapStorage 允许测试把某条记录的版本号直接写成猴子值
// （比如 math.MaxUint64），用来验证"版本预算耗尽"的分支。
// 它按 Go 的 map 语义整体替换记录，不参与 CAS 语义，仅供构造初值。
type versionCapStorage struct {
	*testMemoryStorage
	seed map[string]*storage.LockInformation
}

func newVersionCapStorage(t *testing.T) *versionCapStorage {
	t.Helper()
	return &versionCapStorage{testMemoryStorage: testStorage(t), seed: make(map[string]*storage.LockInformation)}
}

// seedRecord 直接把一条记录铺进存储，绕过 Create/Update 的版本校验。
func (s *versionCapStorage) seedRecord(id string, version storage.Version, value int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[id] = (&storage.LockInformation{
		LockId:    id,
		OwnerId:   "seed",
		Version:   version,
		LockCount: int(value),
	}).ToJsonString()
}

// TestRateLimiterVersionExhaustionIsReported 审查"版本号耗尽"的处理。
//
// 现状：commit 里 `nextVersion == math.MaxUint64 → nextVersion = 1`，
// 版本号从 MaxUint64 回绕到 1 后继续 CAS 写。这跟核心库的约定相反
// （go-storage-lock 的 nextVersion(max) 返回 ErrVersionExhausted，绝不回绕）。
// 回绕的后果：观察者按"版本单调递增"识别的 fencing 顺序被打断，
// 一条记录的版本看起来倒退了 18446744073709551614。
func TestRateLimiterVersionExhaustionIsReported(t *testing.T) {
	ctx := context.Background()
	store := newVersionCapStorage(t)
	limiter, err := NewRateLimiter(store, "t2-version-cap", RateLimiterOptions{TokensPerSecond: 10, BurstCapacity: 10})
	if err != nil {
		t.Fatal(err)
	}
	store.seedRecord(limiter.BucketID(), maxVersion, 5)

	if _, err := limiter.TryAcquire(ctx, 1); !errors.Is(err, storage_lock.ErrVersionExhausted) {
		t.Fatalf("版本号已达最大值时 TryAcquire 返回 %v，期望 ErrVersionExhausted（不回绕）", err)
	}

	raw, err := store.Get(ctx, limiter.BucketID())
	if err != nil {
		t.Fatalf("读回桶记录失败: %v", err)
	}
	info, err := storage.LockInformationFromJsonString(raw)
	if err != nil {
		t.Fatal(err)
	}
	if info.Version != maxVersion {
		t.Fatalf("版本号被回绕成 %d，记录应在耗尽时保持原值不动", info.Version)
	}
}

// TestAtomicLongVersionExhaustionIsReported 审查同一缺陷在原子计数器上的表现。
func TestAtomicLongVersionExhaustionIsReported(t *testing.T) {
	ctx := context.Background()
	store := newVersionCapStorage(t)
	counter, err := NewAtomicLong(store, "t2-version-cap-counter")
	if err != nil {
		t.Fatal(err)
	}
	store.seedRecord(counter.CounterID(), maxVersion, 7)

	if _, err := counter.IncrementAndGet(ctx); !errors.Is(err, storage_lock.ErrVersionExhausted) {
		t.Fatalf("版本号已达最大值时 IncrementAndGet 返回 %v，期望 ErrVersionExhausted（不回绕）", err)
	}
}

// maxVersion 是 storage.Version (uint64) 的最大值。
const maxVersion = storage.Version(^uint64(0))

package coordination

import (
	"context"
	"testing"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
	storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// TestExpirablePermitKeepsLeaseUntilTTL 是 T2 的复现用例。
//
// 缺陷：可过期许可（PermitTTL > 0）**不启动 supervisor**（见 semaphore.go 的
// tryAcquire：ttl > 0 只走 startExpiryWatcher），也就是说整个持有期间没有任何
// 东西续租。底层 slot 的租约是 LockOptions.LeaseExpireAfter（默认 5 分钟），
// 一旦 PermitTTL 比它长，租约会在 TTL 到期之前自然失效，另一个客户端可以合法
// 抢到同一个 slot —— 此时同一个 slot 上有两个持有者，而先前的持有者因为
// 没有 supervisor，Lost() 永远不会关闭，它完全不知道自己已经失去了许可。
//
// 这违反了 permit 的文档承诺「可过期许可到期后持有者持有的 slot 被主动释放」：
// 实际上在 TTL 之前就被别人拿走了。
//
// 修复后：TTL 模式下也要在有效期内续租，到 TTL 才停止并主动释放 slot。
func TestExpirablePermitKeepsLeaseUntilTTL(t *testing.T) {
	store := mustMemoryStorage(t)
	lease := 3 * time.Second
	sem, err := NewSemaphore(store, "ttl-lease", 1, SemaphoreOptions{
		LockOptions: storage_lock.StorageLockOptions{
			LeaseExpireAfter:         lease,
			LeaseRefreshInterval:     lease / 3,
			VersionMissRetryInterval: 20 * time.Millisecond,
			DisableWatchDog:          true,
		},
		PermitTTL: 9 * time.Second,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	first, err := sem.TryAcquire(ctx)
	require.NoError(t, err)
	require.NotNil(t, first)

	// 等到超过一个完整租约、但远未到 PermitTTL。
	time.Sleep(lease + lease/2)

	// 关键断言：许可仍在有效期内（TTL 没到），另一个客户端绝不能拿到同一个 slot。
	second, err := sem.TryAcquire(ctx)
	if err == nil {
		_ = second.Release(ctx)
		t.Fatalf("同一个 slot 上出现了两个持有者：TTL=%v 未到，但租约 %v 已经过期，"+
			"说明可过期许可在持有期间完全没有续租（first=%s second=%s）",
			sem.options.PermitTTL, lease, first.OwnerID(), second.OwnerID())
	}
	require.ErrorIs(t, err, ErrNoPermitAvailable)

	// 先前的持有者必须仍然认为自己有效（Lost 未关闭）。
	select {
	case <-first.Lost():
		t.Fatal("许可仍在 TTL 有效期内，却被判定为已丢失")
	default:
	}

	// 修复后仍然要在 TTL 到点时真正让出 slot：续租不能把过期语义续没了。
	remaining, err := first.ExpiresIn(ctx)
	require.NoError(t, err)
	time.Sleep(remaining + time.Second)
	third, err := sem.TryAcquire(ctx)
	require.NoError(t, err, "TTL 到期后 slot 必须可被抢占")
	require.Equal(t, first.SlotID(), third.SlotID())
	require.NoError(t, third.Release(ctx))
	if ttl, err := first.TTL(ctx); err == nil {
		t.Fatalf("TTL 到期后底层租约仍被续租着（剩余 %v），过期语义被 supervisor 破坏", ttl)
	}
}

// mustMemoryStorage 返回一个已初始化的内存存储。
func mustMemoryStorage(t *testing.T) storage.Storage {
	t.Helper()
	s := memory_storage.NewMemoryStorage()
	require.NoError(t, s.Init(context.Background()))
	return s
}

package coordination

import (
	"context"
	"strings"
	"testing"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// adoptSemaphore 构造一个租约 5s 的信号量（测试里不需要看门狗抢时间的干扰）。
func adoptSemaphore(t *testing.T, capacity int) *Semaphore {
	t.Helper()
	options := *storage_lock.NewStorageLockOptions()
	options.LeaseExpireAfter = 5 * time.Second
	options.DisableWatchDog = true
	sem, err := NewSemaphore(memory_storage.NewMemoryStorage(), "adopt", capacity, SemaphoreOptions{LockOptions: options})
	require.NoError(t, err)
	return sem
}

// TestAdoptPermitRoundTrip 覆盖无状态服务要在 HTTP 里做的三件事：
// 采拿到许可 → 用 (slotID, ownerID) 重新装配 → 续租/释放都命中同一把锁。
func TestAdoptPermitRoundTrip(t *testing.T) {
	sem := adoptSemaphore(t, 1)
	ctx := context.Background()

	permit, err := sem.TryAcquire(ctx)
	require.NoError(t, err)
	// TryAcquire 会启动 supervisor；测试里先让它停掉，模拟"请求结束时对象被丢弃"。
	require.NoError(t, permit.Release(ctx))
	// 释放后凭证失效：重新装配必须报 ErrPermitLost，不能悄悄成功。
	_, err = sem.AdoptPermit(ctx, permit.SlotID(), permit.OwnerID())
	require.ErrorIs(t, err, ErrPermitLost)

	// 再拿一个，这一回不释放，靠 AdoptPermit 续租。
	permit, err = sem.TryAcquire(ctx)
	require.NoError(t, err)
	adopted, err := sem.AdoptPermit(ctx, permit.SlotID(), permit.OwnerID())
	require.NoError(t, err)
	require.Equal(t, permit.SlotID(), adopted.SlotID())
	require.Equal(t, permit.FencingToken(), adopted.FencingToken())

	// 续租前有一条硬约束：AdoptPermit 返回的 Permit 不能自带后台续租。
	// 原对象是"上个请求"的，这里只保留一个引用，等一小段再续租，成功说明锁仍以 ownerID 归属。
	origin := permit
	_ = origin
	require.NoError(t, adopted.Renew(ctx))

	remaining, err := adopted.TTL(ctx)
	require.NoError(t, err)
	require.Greater(t, remaining, time.Duration(0))

	require.NoError(t, adopted.Release(ctx))
	// 释放后同一个凭证再续租 = ErrPermitReleased（本对象状态），
	// 重新装配 = ErrPermitLost（记录层已不归属）。
	require.ErrorIs(t, adopted.Renew(ctx), ErrPermitReleased)
	_, err = sem.AdoptPermit(ctx, permit.SlotID(), permit.OwnerID())
	require.ErrorIs(t, err, ErrPermitLost)
}

// TestAdoptPermitRejectsForgedCredential 固定"凭证不可伪造"这条安全边界。
func TestAdoptPermitRejectsForgedCredential(t *testing.T) {
	sem := adoptSemaphore(t, 1)
	ctx := context.Background()
	permit, err := sem.TryAcquire(ctx)
	require.NoError(t, err)
	defer func() { _ = permit.Release(ctx) }()

	slotID := permit.SlotID()
	base := strings.Split(permit.OwnerID(), "/")[0]

	// 1) 业务前缀当凭证（没有 seq / nonce）。
	if _, err := sem.AdoptPermit(ctx, slotID, base); err == nil {
		t.Fatal("owner 前缀不能当作凭证")
	}
	// 2) 有 seq 但末段不是 permit/<nonce> 的随机形态。
	if _, err := sem.AdoptPermit(ctx, slotID, base+"/1/permit-their-nonce"); err == nil {
		t.Fatal("缺少随机 nonce 的 owner 不能被采纳")
	}
	// 3) 别人的 slot 编号：索引越界。
	if _, err := sem.AdoptPermit(ctx, sem.slotID(9), permit.OwnerID()); err == nil {
		t.Fatal("越界 slot 不能被采纳")
	}
	// 4) 别的 namespace 的 slotID 不能拿来顶替。
	if _, err := sem.AdoptPermit(ctx, "other/permit/0", permit.OwnerID()); err == nil {
		t.Fatal("跨 namespace 的 slotID 不能被采纳")
	}
}

// TestAdoptPermitAcceptsSlashInBusinessPrefix 业务前缀允许自带斜杠：
// 信号量 capacity 是 slot 序号的上界，owner 形态按末三段判定。
func TestAdoptPermitAcceptsSlashInBusinessPrefix(t *testing.T) {
	options := *storage_lock.NewStorageLockOptions()
	options.LeaseExpireAfter = 5 * time.Second
	options.DisableWatchDog = true
	sem, err := NewSemaphore(memory_storage.NewMemoryStorage(), "slash", 1,
		SemaphoreOptions{LockOptions: options, OwnerID: "batch/nightly"})
	require.NoError(t, err)

	ctx := context.Background()
	permit, err := sem.TryAcquire(ctx)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(permit.OwnerID(), "batch/nightly/1/permit/"))
	require.NoError(t, permit.Release(ctx))

	permit, err = sem.TryAcquire(ctx)
	require.NoError(t, err)
	defer func() { _ = permit.Release(ctx) }()
	adopted, err := sem.AdoptPermit(ctx, permit.SlotID(), permit.OwnerID())
	require.NoError(t, err)
	require.NoError(t, adopted.Renew(ctx))
}

// TestAdoptRunRoundTrip 覆盖单次任务的无状态装配：抢到 → 用 (task, owner) 完成 → 再抢已拒。
func TestAdoptRunRoundTrip(t *testing.T) {
	options := *storage_lock.NewStorageLockOptions()
	options.LeaseExpireAfter = 5 * time.Second
	options.DisableWatchDog = true
	once, err := NewOnceTask(memory_storage.NewMemoryStorage(), "schema-migrate", options)
	require.NoError(t, err)
	ctx := context.Background()

	run, err := once.TryRun(ctx, "agent-1")
	require.NoError(t, err)
	require.Equal(t, "schema-migrate", run.TaskID)
	require.Equal(t, "agent-1", run.RunOwner())

	// 别的进程用同一个 owner 装配 → 拿到执行权（owner 是凭证）。
	adopted, err := once.AdoptRun(ctx, run.RunOwner())
	require.NoError(t, err)
	require.Equal(t, run.Token(), adopted.Token())
	require.NoError(t, adopted.Renew(ctx))

	// 别的 owner 装配 → 执行权不在它手里（记录被 agent-1 持有）。
	_, err = once.AdoptRun(ctx, "agent-2")
	if err == nil {
		t.Fatalf("ownership must not transfer to another owner")
	}
	require.ErrorIs(t, err, ErrTaskBusy)

	// 完成后：任何 owner 都装配不了，再来抢也是 ErrTaskAlreadyRan。
	require.NoError(t, adopted.Complete(ctx))
	_, err = once.AdoptRun(ctx, run.RunOwner())
	require.ErrorIs(t, err, ErrTaskAlreadyRan)
	_, err = once.TryRun(ctx, "agent-3")
	require.ErrorIs(t, err, ErrTaskAlreadyRan)

	// 空 owner 是参数错误，不落到业务错误上。
	_, err = once.AdoptRun(ctx, "  ")
	require.ErrorIs(t, err, storage_lock.ErrOwnerIdEmpty)
}

// TestAdoptRunAbandonAllowsRetry 放弃执行权后任务可以被别人重新抢到。
func TestAdoptRunAbandonAllowsRetry(t *testing.T) {
	options := *storage_lock.NewStorageLockOptions()
	options.LeaseExpireAfter = 5 * time.Second
	options.DisableWatchDog = true
	once, err := NewOnceTask(memory_storage.NewMemoryStorage(), "nightly-report", options)
	require.NoError(t, err)
	ctx := context.Background()

	run, err := once.TryRun(ctx, "agent-1")
	require.NoError(t, err)
	adopted, err := once.AdoptRun(ctx, run.RunOwner())
	require.NoError(t, err)
	require.NoError(t, adopted.Abandon(ctx))

	// 放弃不是完成：没有 done 标记，别人可以接手。
	retry, err := once.TryRun(ctx, "agent-2")
	require.NoError(t, err)
	require.Equal(t, "agent-2", retry.Owner)
	require.NoError(t, retry.Complete(ctx))
}

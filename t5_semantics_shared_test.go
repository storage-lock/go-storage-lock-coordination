package coordination

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// T5：同一组语义用例要在"至少 memory + 一个持久介质"上跑。
// 具体存储由 backends 提供，这里只放与介质无关的断言逻辑。
// 之所以把用例集中在同一文件，是因为每个原语的行为契约应当与后端无关：
// 若某个后端上失败，说明该后端的 Storage 语义与契约不符，而不是原语本身不同。

type t5Backend struct {
	name  string
	store func(t *testing.T) storage.Storage
}

// t5SemanticsBackends 由各介质专属文件追加（见 t5_backends_test.go）。
var t5SemanticsBackends []t5Backend

func t5ForEachBackend(t *testing.T, run func(t *testing.T, store storage.Storage)) {
	t.Helper()
	if len(t5SemanticsBackends) == 0 {
		t.Skip("no backends registered")
	}
	for _, backend := range t5SemanticsBackends {
		backend := backend
		t.Run(backend.name, func(t *testing.T) {
			store := backend.store(t)
			t.Cleanup(func() { _ = store.Close(context.Background()) })
			run(t, store)
		})
	}
}

// t5LockOptions 用最短合法租约，让过期/崩溃路径等得短。
func t5LockOptions() storage_lock.StorageLockOptions {
	options := *storage_lock.NewStorageLockOptions()
	options.LeaseExpireAfter = 3 * time.Second
	options.LeaseRefreshInterval = time.Second
	options.VersionMissRetryInterval = 10 * time.Millisecond
	return options
}

// ---------------- Queue ----------------

func t5QueueSemantics(t *testing.T, store storage.Storage) {
	ctx := context.Background()
	options := t5LockOptions()
	options.DisableWatchDog = true
	queue, err := NewQueue(store, "t5-queue", options)
	require.NoError(t, err)

	// 正常路径：Push 后按入队顺序交付，Ack 后不再可见。
	for _, id := range []string{"q-1", "q-2", "q-3"} {
		require.NoError(t, queue.Push(ctx, id, "payload-"+id))
	}
	var delivered []string
	for i := 0; i < 3; i++ {
		item, err := queue.Claim(ctx, "consumer")
		require.NoError(t, err)
		delivered = append(delivered, item.ID)
		require.Equal(t, "payload-"+item.ID, item.Payload)
		require.NoError(t, item.Ack(ctx))
	}
	require.Equal(t, []string{"q-1", "q-2", "q-3"}, delivered)

	_, err = queue.Claim(ctx, "consumer")
	require.ErrorIs(t, err, ErrQueueEmpty)

	// 崩溃路径：认领后不 Ack，租约到期后必须能被别人重新认领，且 payload 还在。
	require.NoError(t, queue.Push(ctx, "q-crash", "survives"))
	first, err := queue.Claim(ctx, "consumer-a")
	require.NoError(t, err)
	require.Equal(t, "q-crash", first.ID)
	time.Sleep(3200 * time.Millisecond)
	reclaimed, err := queue.Claim(ctx, "consumer-b")
	require.NoError(t, err)
	require.Equal(t, "q-crash", reclaimed.ID)
	require.Equal(t, "survives", reclaimed.Payload, "payload lost across lease takeover")
	require.Greater(t, reclaimed.Token, first.Token, "fencing token must advance")
	require.NoError(t, reclaimed.Ack(ctx))
}

// ---------------- DelayedQueue ----------------

func t5DelayedQueueSemantics(t *testing.T, store storage.Storage) {
	ctx := context.Background()
	options := t5LockOptions()
	options.DisableWatchDog = true
	queue, err := NewDelayedQueue(store, "t5-dq", options)
	require.NoError(t, err)

	// 延迟未到不可见，到点后可领。
	require.NoError(t, queue.Push(ctx, "d-1", "delayed", 200*time.Millisecond))
	_, err = queue.Claim(ctx, "c")
	require.ErrorIs(t, err, ErrQueueEmpty)
	time.Sleep(300 * time.Millisecond)
	item, err := queue.Claim(ctx, "c")
	require.NoError(t, err)
	require.Equal(t, "d-1", item.ID)
	require.Equal(t, "delayed", item.Payload)
	require.NoError(t, item.Ack(ctx))
	_, err = queue.Claim(ctx, "c")
	require.ErrorIs(t, err, ErrQueueEmpty, "acked item must not reappear")

	// 非法 delay 必须被拒，且不留下记录。
	require.ErrorIs(t, queue.Push(ctx, "d-bad", "x", 0), ErrInvalidDelay)
}

// ---------------- Semaphore ----------------

func t5SemaphoreSemantics(t *testing.T, store storage.Storage) {
	ctx := context.Background()
	options := t5LockOptions()
	sem, err := NewSemaphore(store, "t5-sem", 2, SemaphoreOptions{LockOptions: options, OwnerID: "worker"})
	require.NoError(t, err)

	first, err := sem.TryAcquire(ctx)
	require.NoError(t, err)
	second, err := sem.TryAcquire(ctx)
	require.NoError(t, err)
	require.NotEqual(t, first.SlotID(), second.SlotID(), "permits share a slot")
	_, err = sem.TryAcquire(ctx)
	require.ErrorIs(t, err, ErrNoPermitAvailable)

	require.NoError(t, first.Release(ctx))
	reclaimed, err := sem.TryAcquire(ctx)
	require.NoError(t, err)
	require.Equal(t, first.SlotID(), reclaimed.SlotID(), "released slot was not reused")
	require.NoError(t, second.Release(ctx))
	require.NoError(t, reclaimed.Release(ctx))

	// 过期路径：带 TTL 的许可不释放，到期后名额自动回来。
	ttlSem, err := NewSemaphore(store, "t5-sem-ttl", 1, SemaphoreOptions{
		LockOptions: options, OwnerID: "worker", PermitTTL: 150 * time.Millisecond,
	})
	require.NoError(t, err)
	permit, err := ttlSem.TryAcquire(ctx)
	require.NoError(t, err)
	time.Sleep(250 * time.Millisecond)
	renewed, err := ttlSem.TryAcquire(ctx)
	require.NoError(t, err, "expired permit did not free the slot")
	require.NoError(t, renewed.Release(ctx))
	_ = permit
}

// ---------------- OnceTask ----------------

func t5OnceTaskSemantics(t *testing.T, store storage.Storage) {
	ctx := context.Background()
	options := t5LockOptions()
	options.LeaseExpireAfter = 5 * time.Minute

	task, err := NewOnceTask(store, "t5-once", options)
	require.NoError(t, err)
	first, err := task.TryRun(ctx, "instance-a")
	require.NoError(t, err)
	_, err = task.TryRun(ctx, "instance-b")
	require.ErrorIs(t, err, ErrTaskBusy)

	require.NoError(t, first.Complete(ctx))
	_, err = task.TryRun(ctx, "instance-b")
	require.ErrorIs(t, err, ErrTaskAlreadyRan)

	// 崩溃路径：认领后不 Complete，租约到期后别人可以接手继续执行。
	crashOptions := t5LockOptions()
	crashOptions.LeaseExpireAfter = 3 * time.Second
	crashOptions.DisableWatchDog = true
	crashTask, err := NewOnceTask(store, "t5-once-crash", crashOptions)
	require.NoError(t, err)
	_, err = crashTask.TryRun(ctx, "crashed")
	require.NoError(t, err)
	time.Sleep(3200 * time.Millisecond)
	again, err := crashTask.TryRun(ctx, "takeover")
	require.NoError(t, err, "stale once-task claim was not recoverable")
	require.NoError(t, again.Complete(ctx))
	_, err = crashTask.TryRun(ctx, "late")
	require.ErrorIs(t, err, ErrTaskAlreadyRan)
}

// ---------------- RateLimiter ----------------

func t5RateLimiterSemantics(t *testing.T, store storage.Storage) {
	ctx := context.Background()
	rl, err := NewRateLimiter(store, "t5-rl", RateLimiterOptions{TokensPerSecond: 2, BurstCapacity: 2})
	require.NoError(t, err)

	// 正常路径：突发容量耗尽需要等待。
	ok, err := rl.TryAcquire(ctx, 1)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = rl.TryAcquire(ctx, 1)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = rl.TryAcquire(ctx, 1)
	require.ErrorIs(t, err, ErrNoTokens)
	require.False(t, ok, "burst capacity was not enforced")

	// 重新灌满：等待足够时间后额度恢复。允许一次重试吸收介质时间精度。
	//
	// 注意：额度不足时 TryAcquire 返回 (false, ErrNoTokens) —— "额度不够" 是
	// 正常结果而不是故障，调用方本来就要靠这个信号决定等待还是降级，
	// 所以这里断言的是"返回了 ErrNoTokens"，而不是"没有错误"。
	deadline := time.Now().Add(3 * time.Second)
	for {
		var got bool
		got, err = rl.TryAcquire(ctx, 1)
		if got {
			require.NoError(t, err)
			break
		}
		require.ErrorIs(t, err, ErrNoTokens)
		if time.Now().After(deadline) {
			t.Fatal("tokens were never refilled by the shared clock")
		}
		time.Sleep(100 * time.Millisecond)
	}

	t5RateLimiterStateLoss(t, store, rl)
}

// t5RateLimiterStateLoss 覆盖"桶状态丢失"路径：桶记录被外部删除（运维误删、
// 存储重建、key 过期）后，限流器必须从零重建桶，而不是因为"读不到记录"
// 就当成"随便放行"——后者会让限流在最需要它的故障时刻失效。
func t5RateLimiterStateLoss(t *testing.T, store storage.Storage, rl *RateLimiter) {
	t.Helper()
	ctx := context.Background()

	raw, err := store.Get(ctx, rl.BucketID())
	require.NoError(t, err)
	info, err := storage.LockInformationFromJsonString(raw)
	require.NoError(t, err)
	require.Equal(t, rl.BucketID(), info.LockId)
	require.NoError(t, store.DeleteWithVersion(ctx, rl.BucketID(), info.Version, info))

	// 状态被删除后重新读取：令牌数必须回落到容量上限，而不是无限。
	rebuilt, err := NewRateLimiter(store, "t5-rl", RateLimiterOptions{TokensPerSecond: 2, BurstCapacity: 2})
	require.NoError(t, err)
	tokens, err := rebuilt.Tokens(ctx)
	require.NoError(t, err)
	require.LessOrEqual(t, tokens, int64(2), "rebuilt bucket must not exceed burst capacity")

	// 重建后的桶同样只允许突发的 2 个令牌。
	require.NoError(t, rebuilt.Refill(ctx, 2))
	tokens, err = rebuilt.Tokens(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), tokens)
	for i := 0; i < 2; i++ {
		ok, err := rebuilt.TryAcquire(ctx, 1)
		require.NoError(t, err)
		require.True(t, ok)
	}
	ok, err := rebuilt.TryAcquire(ctx, 1)
	require.ErrorIs(t, err, ErrNoTokens)
	require.False(t, ok)
}

// ---------------- AtomicLong ----------------

func t5AtomicLongSemantics(t *testing.T, store storage.Storage) {
	ctx := context.Background()
	counter, err := NewAtomicLong(store, "t5-counter")
	require.NoError(t, err)

	// 正常路径：并发累加不留丢更新。
	var wg sync.WaitGroup
	const workers, perWorker = 8, 10
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				if _, err := counter.AddAndGet(ctx, 1); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	value, err := counter.Get(ctx)
	require.NoError(t, err)
	require.EqualValues(t, workers*perWorker, value, "concurrent Add lost updates")
}

// ---------------- LeaderElector ----------------

func t5LeaderElectionSemantics(t *testing.T, store storage.Storage) {
	ctx := context.Background()
	options := LeaderOptions{LockOptions: t5LockOptions(), OwnerID: "node-a"}
	node, err := NewLeaderElector(store, "t5-leader", options)
	require.NoError(t, err)
	leadership, err := node.Campaign(ctx)
	require.NoError(t, err)
	// OwnerID 是本次 session 的完整 owner 标识（<业务 owner>/<序号>/<session 随机段>），
	// 业务标识只是它的前缀。断言精确相等会把内部编码方式焊死进契约。
	require.True(t, strings.HasPrefix(leadership.OwnerID(), "node-a"), "owner = %q", leadership.OwnerID())
	require.Equal(t, LeadershipActive, leadership.Status())
	require.NotZero(t, leadership.FencingToken())

	// 另一节点抢不到领导权（有等待上限）。
	other, err := NewLeaderElector(store, "t5-leader", LeaderOptions{LockOptions: t5LockOptions(), OwnerID: "node-b"})
	require.NoError(t, err)
	short, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancel()
	_, err = other.Campaign(short)
	require.Error(t, err, "second node became leader while first held it")

	// 主动放弃后为 resigned，不再续租。
	require.NoError(t, leadership.Resign(ctx))
	require.Equal(t, LeadershipResigned, leadership.Status())

	// 放弃后另一节点可以接任，且 fencing token 更大。
	next, err := other.Campaign(ctx)
	require.NoError(t, err, "leadership was not handed over after resign")
	require.Greater(t, next.FencingToken(), leadership.FencingToken())
	require.NoError(t, next.Resign(ctx))
}

// ---------------- 入口 ----------------

func TestT5QueueSemanticsAcrossBackends(t *testing.T) {
	t5ForEachBackend(t, t5QueueSemantics)
}

func TestT5DelayedQueueSemanticsAcrossBackends(t *testing.T) {
	t5ForEachBackend(t, t5DelayedQueueSemantics)
}

func TestT5SemaphoreSemanticsAcrossBackends(t *testing.T) {
	t5ForEachBackend(t, t5SemaphoreSemantics)
}

func TestT5OnceTaskSemanticsAcrossBackends(t *testing.T) {
	t5ForEachBackend(t, t5OnceTaskSemantics)
}

func TestT5RateLimiterSemanticsAcrossBackends(t *testing.T) {
	t5ForEachBackend(t, t5RateLimiterSemantics)
}

func TestT5AtomicLongSemanticsAcrossBackends(t *testing.T) {
	t5ForEachBackend(t, t5AtomicLongSemantics)
}

func TestT5LeaderElectionSemanticsAcrossBackends(t *testing.T) {
	t5ForEachBackend(t, t5LeaderElectionSemantics)
}

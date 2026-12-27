package coordination

// T2 回归测试：把修复前的三个失败逐一复现出来，再断言修复后的行为。
//
// 修复前的实测输出（同一组用例，见 T2 reproduce 阶段记录）：
//   push order = [job-1 job-2 job-3 job-4 job-5]
//   claim order = [job-3 job-1 job-2 job-5 job-4]
//   first claim payload = "the-payload" / reclaim payload = ""
//   Ack 后的墓碑被下一次 Claim 重新领走

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/golang-infrastructure/go-iterator"
	memory_storage "github.com/storage-lock/go-memory-storage"
	storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/require"
)

// TestQueueClaimIsFIFO 连续 Push 5 个元素，Claim 顺序必须与 Push 顺序一致。
// 修复前 Claim 直接按 Storage.List 的 map 遍历序交付，顺序是随机的。
func TestQueueClaimIsFIFO(t *testing.T) {
	ctx := context.Background()
	queue, err := NewQueue(memory_storage.NewMemoryStorage(), "t2-fifo", onceTestOptions())
	require.NoError(t, err)

	want := []string{"job-1", "job-2", "job-3", "job-4", "job-5"}
	for _, id := range want {
		require.NoError(t, queue.Push(ctx, id, "payload-"+id))
	}

	got := make([]string, 0, len(want))
	for range want {
		item, err := queue.Claim(ctx, "worker-"+time.Now().Format("150405.000000001"))
		require.NoError(t, err)
		got = append(got, item.ID)
		require.Equal(t, "payload-"+item.ID, item.Payload)
		require.NoError(t, item.Ack(ctx))
	}
	require.Equal(t, want, got, "Claim 必须按入队顺序交付")
}

// TestQueueClaimPayloadSurvivesCrash 处理方崩溃（不 Ack、不 Cancel）后，
// 另一个消费者在租约到期时重领，payload 必须还是原来那个。
// 修复前 payload 编码在 OwnerId 里，重领时 OwnerId 已经变成上一个 worker，payload 变成空串。
func TestQueueClaimPayloadSurvivesCrash(t *testing.T) {
	ctx := context.Background()
	store := memory_storage.NewMemoryStorage()
	options := onceTestOptions()
	options.LeaseExpireAfter = 3 * time.Second
	options.DisableWatchDog = true
	queue, err := NewQueue(store, "t2-payload", options)
	require.NoError(t, err)

	require.NoError(t, queue.Push(ctx, "job", "the-payload"))
	first, err := queue.Claim(ctx, "worker-a")
	require.NoError(t, err)
	require.Equal(t, "the-payload", first.Payload)

	// worker-a 崩溃：既不 Ack 也不 Cancel，看门狗关闭，等租约自然到期。
	time.Sleep(3200 * time.Millisecond)

	again, err := queue.Claim(ctx, "worker-b")
	require.NoError(t, err)
	require.Equal(t, "job", again.ID)
	require.Equal(t, "the-payload", again.Payload, "重领必须拿到原始 payload")
	require.Greater(t, again.Token, first.Token, "接管后 fencing token 必须更大")
	require.NoError(t, again.Ack(ctx))
}

// TestQueueAckedItemIsNotReclaimed Ack 之后元素必须永久退出队列。
// 修复前墓碑（LockCount=0）被 core 的抢占路径当成"空闲记录"，同一个任务会被反复执行。
func TestQueueAckedItemIsNotReclaimed(t *testing.T) {
	ctx := context.Background()
	queue, err := NewQueue(memory_storage.NewMemoryStorage(), "t2-acked", onceTestOptions())
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "p"))

	item, err := queue.Claim(ctx, "worker-a")
	require.NoError(t, err)
	require.NoError(t, item.Ack(ctx))

	_, err = queue.Claim(ctx, "worker-b")
	require.ErrorIs(t, err, ErrQueueEmpty, "Ack 后的元素不能再被领走")

	pending, err := queue.Peek(ctx)
	require.NoError(t, err)
	require.Empty(t, pending, "Ack 后的元素也不能出现在 Peek 里")
}

// TestQueueCancelReturnsItemImmediately Cancel 必须把元素立刻交还，且保持原 payload。
func TestQueueCancelReturnsItemImmediately(t *testing.T) {
	ctx := context.Background()
	queue, err := NewQueue(memory_storage.NewMemoryStorage(), "t2-cancel", onceTestOptions())
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "p"))

	first, err := queue.Claim(ctx, "worker-a")
	require.NoError(t, err)
	require.NoError(t, first.Cancel(ctx))

	again, err := queue.Claim(ctx, "worker-b")
	require.NoError(t, err)
	require.Equal(t, "job", again.ID)
	require.Equal(t, "p", again.Payload)
	require.Greater(t, again.Token, first.Token)
	require.NoError(t, again.Ack(ctx))
}

// delayedQueueOptions 返回短租约选项：延迟队列的用例需要"处理方崩溃后重可见"。
func delayedQueueOptions(disableWatchDog bool) storage_lock.StorageLockOptions {
	options := onceTestOptions()
	options.LeaseExpireAfter = 3 * time.Second
	options.DisableWatchDog = disableWatchDog
	return options
}

// TestDelayedQueueAckIsPermanent Ack 之后元素必须永久退出，不能因为"到点时间已过"重新显形。
func TestDelayedQueueAckIsPermanent(t *testing.T) {
	ctx := context.Background()
	queue, err := NewDelayedQueue(memory_storage.NewMemoryStorage(), "t2-dq-ack", delayedQueueOptions(true))
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "p", 50*time.Millisecond))
	time.Sleep(120 * time.Millisecond)

	item, err := queue.Claim(ctx, "consumer-a")
	require.NoError(t, err)
	require.Equal(t, "p", item.Payload)
	require.NoError(t, item.Ack(ctx))

	_, err = queue.Claim(ctx, "consumer-b")
	require.ErrorIs(t, err, ErrQueueEmpty, "Ack 后的延迟元素不能再被领走")
}

// TestDelayedQueueClaimPayloadSurvivesCrash 延迟元素被重领时 payload 必须还在。
func TestDelayedQueueClaimPayloadSurvivesCrash(t *testing.T) {
	ctx := context.Background()
	queue, err := NewDelayedQueue(memory_storage.NewMemoryStorage(), "t2-dq-payload", delayedQueueOptions(true))
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "payload-x", 50*time.Millisecond))
	time.Sleep(120 * time.Millisecond)

	first, err := queue.Claim(ctx, "consumer-a")
	require.NoError(t, err)
	require.Equal(t, "payload-x", first.Payload)

	time.Sleep(3200 * time.Millisecond) // 处理方崩溃，租约到期
	again, err := queue.Claim(ctx, "consumer-b")
	require.NoError(t, err)
	require.Equal(t, "payload-x", again.Payload)
	require.Greater(t, again.Token, first.Token)
	require.NoError(t, again.Ack(ctx))
}

// TestQueueUsesStorageTimeSource 队列判可见性必须走统一时间源：
// 把 Storage 的时间固定在过去，刚 Push 的元素（按存储时间是"未来"）不能被领走；
// 把存储时间推到 Push 之后才能领到。本机时钟在这里完全不起作用。
func TestQueueUsesStorageTimeSource(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store := newQueueTimeStorage(base)
	options := onceTestOptions()
	options.DisableWatchDog = true
	options.VersionMissRetryInterval = 5 * time.Millisecond

	queue, err := NewQueue(store, "t2-clock", options)
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "p"))

	// 存储时钟停在 Push 之前：元素还没到点。
	store.setNow(base.Add(-time.Minute))
	_, err = queue.Claim(ctx, "worker")
	require.ErrorIs(t, err, ErrQueueEmpty, "按存储时钟元素尚未就绪")

	// 存储时钟推进到 Push 之后：元素就绪。
	store.setNow(base.Add(time.Minute))
	item, err := queue.Claim(ctx, "worker")
	require.NoError(t, err)
	require.Equal(t, "job", item.ID)
	require.NoError(t, item.Ack(ctx))
}

// TestDelayedQueueUsesStorageTimeSource 延迟队列同理：就绪时刻 = 存储时间的 Push 时刻 + delay。
func TestDelayedQueueUsesStorageTimeSource(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store := newQueueTimeStorage(base)
	queue, err := NewDelayedQueue(store, "t2-clock-dq", delayedQueueOptions(true))
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "p", time.Hour))

	store.setNow(base.Add(30 * time.Minute))
	_, err = queue.Claim(ctx, "worker")
	require.ErrorIs(t, err, ErrQueueEmpty)

	store.setNow(base.Add(2 * time.Hour))
	item, err := queue.Claim(ctx, "worker")
	require.NoError(t, err)
	require.Equal(t, "job", item.ID)
	require.NoError(t, item.Ack(ctx))
}

// TestQueueTimeProviderOverride 注入 TimeProvider 后，队列必须用它而不是 Storage.GetTime，
// 与 StorageLock 内的优先级保持一致（否则锁按一个钟、队列按另一个钟）。
func TestQueueTimeProviderOverride(t *testing.T) {
	ctx := context.Background()
	storageNow := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store := newQueueTimeStorage(storageNow)
	provider := &fakeTimeProvider{now: storageNow}
	options := onceTestOptions()
	options.DisableWatchDog = true
	options.VersionMissRetryInterval = 5 * time.Millisecond
	options.TimeProvider = provider

	queue, err := NewDelayedQueue(store, "t2-provider", options)
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "p", time.Hour))

	// Storage 时钟已经走了两小时（该元素按存储时钟早就到点），
	// 但注入的时钟才走了一半：元素按注入时钟仍未就绪。
	store.setNow(storageNow.Add(2 * time.Hour))
	_, err = queue.Claim(ctx, "worker")
	require.ErrorIs(t, err, ErrQueueEmpty, "判就绪必须用注入的 TimeProvider，而不是 Storage.GetTime")

	provider.set(storageNow.Add(2 * time.Hour))
	item, err := queue.Claim(ctx, "worker")
	require.NoError(t, err)
	require.Equal(t, "job", item.ID)
	require.NoError(t, item.Ack(ctx))
}

// queueTimeStorage 是一个可控时钟的内存存储：List 返回真实记录，
// GetTime 返回测试设定的时刻，用来构造"存储时钟与本机时钟不一致"的场景。
// （testMemoryStorage 的 List 恒为空，队列这类"扫一遍再挑"的原语在它上面测不出东西。）
type queueTimeStorage struct {
	mu     sync.Mutex
	now    time.Time
	values map[string]*storage.LockInformation
}

func newQueueTimeStorage(now time.Time) *queueTimeStorage {
	return &queueTimeStorage{now: now, values: make(map[string]*storage.LockInformation)}
}

func (s *queueTimeStorage) GetName() string { return "queue-time-memory" }
func (s *queueTimeStorage) Capabilities() []storage.StorageCapability {
	return []storage.StorageCapability{storage.CapabilityCAS, storage.CapabilityReliableTime, storage.CapabilityAtomicDelete}
}
func (s *queueTimeStorage) Init(context.Context) error  { return nil }
func (s *queueTimeStorage) Close(context.Context) error { return nil }

func (s *queueTimeStorage) setNow(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
}

func (s *queueTimeStorage) GetTime(context.Context) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now, nil
}

func (s *queueTimeStorage) Get(_ context.Context, id string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	info, ok := s.values[id]
	if !ok {
		return "", storage_lock.ErrLockNotFound
	}
	return info.ToJsonStringE()
}

func (s *queueTimeStorage) List(context.Context) (iterator.Iterator[*storage.LockInformation], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slice := make([]*storage.LockInformation, 0, len(s.values))
	for _, info := range s.values {
		clone := *info
		slice = append(slice, &clone)
	}
	return iterator.FromSlice(slice), nil
}

func (s *queueTimeStorage) CreateWithVersion(_ context.Context, id string, _ storage.Version, info *storage.LockInformation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.values[id]; ok {
		return storage_lock.ErrLockAlreadyExists
	}
	clone := *info
	s.values[id] = &clone
	return nil
}

func (s *queueTimeStorage) UpdateWithVersion(_ context.Context, id string, expected, _ storage.Version, info *storage.LockInformation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.values[id]
	if !ok {
		return storage_lock.ErrVersionMiss
	}
	if old.Version != expected {
		return storage_lock.ErrVersionMiss
	}
	clone := *info
	s.values[id] = &clone
	return nil
}

func (s *queueTimeStorage) DeleteWithVersion(_ context.Context, id string, expected storage.Version, _ *storage.LockInformation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.values[id]
	if !ok {
		return storage_lock.ErrLockNotFound
	}
	if old.Version != expected {
		return storage_lock.ErrVersionMiss
	}
	delete(s.values, id)
	return nil
}

// fakeTimeProvider 是可控的注入时间源。
type fakeTimeProvider struct {
	mu  sync.Mutex
	now time.Time
}

func (p *fakeTimeProvider) GetTime(context.Context) (time.Time, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.now, nil
}

func (p *fakeTimeProvider) set(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.now = now
}

// raceListStorage 在 List 返回"旧快照"的同时，把存储里的记录改成新 payload，
// 模拟"另一个实例在 Claim 读到快照之后、抢到锁之前完成了重推"。
type raceListStorage struct {
	*queueTimeStorage
	once   sync.Once
	armed  bool
	onList func()
}

func (s *raceListStorage) List(ctx context.Context) (iterator.Iterator[*storage.LockInformation], error) {
	iter, err := s.queueTimeStorage.List(ctx)
	if s.armed {
		s.once.Do(s.onList)
	}
	return iter, err
}

// TestQueueClaimReadsPayloadAfterLock 证明 Claim 的 payload 来自"抢到锁之后重读的记录"，
// 而不是 Claim 之前那次 List 的快照。快照里的 payload 是 stale，Claim 必须返回 fresh。
func TestQueueClaimReadsPayloadAfterLock(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store := &raceListStorage{queueTimeStorage: newQueueTimeStorage(base)}
	queue, err := NewQueue(store, "t2-snapshot-race", onceTestOptions())
	require.NoError(t, err)
	require.NoError(t, queue.Push(ctx, "job", "stale-payload"))

	lockID := "queue-t2-snapshot-race-job"
	store.armed = true
	store.onList = func() {
		raw, getErr := store.Get(ctx, lockID)
		require.NoError(t, getErr)
		info, parseErr := storage.LockInformationFromJsonString(raw)
		require.NoError(t, parseErr)
		next, bumpErr := bumpVersion(info.Version)
		require.NoError(t, bumpErr)
		updated := *info
		updated.Version = next
		updated.Extra = map[string]string{queueExtraPayload: "fresh-payload"}
		require.NoError(t, store.UpdateWithVersion(ctx, lockID, info.Version, next, &updated))
	}

	item, err := queue.Claim(ctx, "worker")
	require.NoError(t, err)
	require.Equal(t, "fresh-payload", item.Payload,
		"Claim 必须重读记录，不能沿用 Claim 前的 List 快照")
	require.NoError(t, item.Ack(ctx))
}

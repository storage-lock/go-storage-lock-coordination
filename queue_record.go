package coordination

// 队列记录模型（Queue 与 DelayedQueue 共用）。
//
// 为什么不把 payload 编码进 OwnerId：一条队列记录在每次被消费者 TryLock 时
// OwnerId 都会变成"当时的持有者"。Claim 若再从 OwnerId 前缀里解析 payload，
// 等于从一条已经翻篇的记录里读旧数据——持有者崩溃后租约到期重领，payload 只能
// 拿到空串（T2 复现：first claim payload="the-payload"，reclaim payload=""）。
//
// 现在每个元素就是一条 StorageLock 记录，消费者用 TryLock 取得处理权
// （fencing token 即记录版本，租约到期后可被其他消费者接管），元素元数据放在
// LockInformation.Extra：
//
//	queue-payload    业务负载
//	queue-ready-at   就绪时刻（RFC3339Nano，取自统一时间源，不用本机时钟）
//	queue-seq        入队序号，同一就绪时刻用它决定先后
//	queue-state      queued | done
//
// 为什么 ready-at 放 Extra 而不是 LeaseExpireTime：StorageLock 的语义是
// "租约未过期 = 别人不能抢"。延迟队列若用 LeaseExpireTime 承载就绪时刻，
// 消费者一抢到核心就会把它改写成 "now + 租约"，而 Ack 之后只剩一个
// LockCount=0 的墓碑；旧实现靠"LockCount==0 一律不可见"绕过这个问题，
// 于是 Queue 的 Ack 墓碑又会被下一次 Claim 重新抢走（复现 №3）。
// 放进 Extra 后 core 的续租/释放都不会改写它：租约只回答"谁在处理"，
// ready-at 只回答"什么时候可以开始处理"，两件事彻底分开。
//
// 兼容：升级前写入的旧记录 OwnerId 带 `queue-owner:` / `dq-owner:` 前缀、
// 没有 Extra。这类记录按各队列原来的可见性规则继续可领，payload 仍从前缀解析；
// 被重领时 payload 可能为空（旧实现的缺陷），新记录不再有这个问题。

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

const (
	queueExtraPayload = "queue-payload"
	queueExtraReadyAt = "queue-ready-at"
	queueExtraSeq     = "queue-seq"
	queueExtraState   = "queue-state"

	queueStateQueued = "queued"
	queueStateDone   = "done"

	// queueScanAttempts 限制"快照过期后重扫"的次数，防止高并发下与其他消费者
	// 互相打断导致 Claim 无限重试。
	queueScanAttempts = 3

	timeFormat = time.RFC3339Nano
)

// PendingItem 是 Peek 返回的队列观测条目。
// Queue 的元素没有延迟概念，ReadyAt 保留零值。
// Held 恒为 false：Peek 只列"当前可被领走"的元素，正在被处理的不在其中。
type PendingItem struct {
	ID      string    `json:"id"`
	Payload string    `json:"payload,omitempty"`
	ReadyAt time.Time `json:"ready_at,omitzero"`
	Held    bool      `json:"held"`
}

// queueEntry 是一条解析后的队列元素记录。
type queueEntry struct {
	record *storage.LockInformation
	id     string

	payload  string
	readyAt  time.Time
	hasReady bool
	seq      int64
	hasSeq   bool
	state    string
	legacy   bool
}

// queueBinding 把 Queue 与 DelayedQueue 共用的记录操作绑定到具体队列上。
// 两者协议一致，区别只有两处：Push 时就绪时刻取 now 还是 now+delay；
// 以及旧格式（升级前）的可见性规则与 OwnerId 前缀。
type queueBinding struct {
	storage           storage.Storage
	name              string
	prefix            string
	options           storage_lock.StorageLockOptions
	legacyOwnerPrefix string
	// legacyVisible 是旧格式记录的可见性规则。升级前写入的数据没有 Extra，
	// 只能按各队列原来的规则判定，否则升级后正在处理或已 Ack 的旧元素
	// 会被重新领走。
	legacyVisible func(info *storage.LockInformation, now time.Time) bool
}

func (b *queueBinding) managerOwner() string { return "queue-manager:" + b.name }

func (b *queueBinding) managerLock(id string) (*storage_lock.StorageLock, error) {
	options := b.options
	options.LockId = b.prefix + id
	return storage_lock.NewStorageLockWithOptions(b.storage, &options)
}

// now 取统一时间源。调用方注入的 TimeProvider 优先，其次才是 Storage 自带的服务端时间，
// 与 StorageLock 内部 getTime 的优先级一致，避免"锁用注入时钟、队列用另一个时钟"。
func (b *queueBinding) now(ctx context.Context) (time.Time, error) {
	if b.options.TimeProvider != nil {
		return b.options.TimeProvider.GetTime(ctx)
	}
	return b.storage.GetTime(ctx)
}

// parse 解析一条记录。LockId 不属于本队列时返回 false。
func (b *queueBinding) parse(info *storage.LockInformation) (queueEntry, bool) {
	if info == nil || info.LockId == "" {
		return queueEntry{}, false
	}
	if !strings.HasPrefix(info.LockId, b.prefix) {
		return queueEntry{}, false
	}
	id := info.LockId[len(b.prefix):]
	if id == "" {
		return queueEntry{}, false
	}
	e := queueEntry{record: info, id: id, state: queueStateQueued}
	extra := info.Extra
	if raw := extra[queueExtraPayload]; raw != "" {
		e.payload = raw
	}
	if raw := extra[queueExtraReadyAt]; raw != "" {
		if t, err := time.Parse(timeFormat, raw); err == nil {
			e.readyAt, e.hasReady = t, true
		}
	}
	if raw := extra[queueExtraSeq]; raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
			e.seq, e.hasSeq = n, true
		}
	}
	if s := extra[queueExtraState]; s != "" {
		e.state = s
	}
	// 旧格式：没有 ready-at 与 state，payload 曾经编码在 OwnerId 前缀里。
	e.legacy = !e.hasReady && extra[queueExtraState] == ""
	if e.legacy {
		e.state = queueStateQueued
		if e.payload == "" && b.legacyOwnerPrefix != "" {
			if p, ok := strings.CutPrefix(info.OwnerId, b.legacyOwnerPrefix); ok {
				e.payload = p
			}
		}
		e.readyAt, e.hasReady = info.LeaseExpireTime, !info.LeaseExpireTime.IsZero()
	}
	return e, true
}

// visible 判定元素在当前时间是否可被抢占。
//
// 新记录：未完成，且"就绪时刻"与"最近一次处理租约"都已经过去。后者保证持有者
// 崩溃后，在它的租约有效期内别人不能抢同一个元素。
// 旧记录：交给各队列原来的规则。
func (b *queueBinding) visible(e queueEntry, now time.Time) bool {
	if e.legacy {
		return b.legacyVisible(e.record, now)
	}
	if e.state != queueStateQueued {
		return false
	}
	if now.Before(e.record.LeaseExpireTime) {
		return false
	}
	if e.hasReady && now.Before(e.readyAt) {
		return false
	}
	return true
}

// sortEntries 按（就绪时刻，入队序号，id）升序排列，得到与 Storage.List 返回顺序
// 无关的 FIFO 序。没有序号的旧记录排在最前——它们确实是最早入队的。
func sortEntries(entries []queueEntry) {
	// 小规模队列用插入排序足够，且稳定：同一 ready-at/seq 时保持 id 升序，结果可复现。
	for i := 1; i < len(entries); i++ {
		for j := i; j > 0 && lessEntry(entries[j], entries[j-1]); j-- {
			entries[j], entries[j-1] = entries[j-1], entries[j]
		}
	}
}

// lessEntry 定义队列的全序。
func lessEntry(a, b queueEntry) bool {
	if !a.readyAt.Equal(b.readyAt) {
		return a.readyAt.Before(b.readyAt)
	}
	if a.hasSeq != b.hasSeq {
		return !a.hasSeq
	}
	if a.seq != b.seq {
		return a.seq < b.seq
	}
	return a.id < b.id
}

// load 列出本队列的全部元素，并返回当前最大入队序号（用于 Push 发号）。
func (b *queueBinding) load(ctx context.Context) ([]queueEntry, int64, error) {
	iter, err := storage_lock.ListLocks(ctx, b.storage, b.prefix)
	if err != nil {
		return nil, 0, err
	}
	entries := make([]queueEntry, 0)
	var maxSeq int64
	for iter.Next() {
		e, ok := b.parse(iter.Value())
		if !ok {
			continue
		}
		if e.hasSeq && e.seq > maxSeq {
			maxSeq = e.seq
		}
		entries = append(entries, e)
	}
	return entries, maxSeq, nil
}

// reusable 报告一条已存在的记录能否被同一 id 重新入队。
// 只有已经完成（或旧格式里已释放）的元素可以复用 id。处理中/排队中的不行，
// 否则第二次 Push 会把尚未消费的元素悄悄覆盖掉。
func (b *queueBinding) reusable(e queueEntry) bool {
	if e.legacy {
		return e.record.LockCount == 0
	}
	return e.state == queueStateDone
}

// push 写入或重排一个元素。delay 为 0 表示立刻可见。
func (b *queueBinding) push(ctx context.Context, id, payload string, delay time.Duration) error {
	if id == "" {
		return storage_lock.ErrLockIdEmpty
	}
	if delay < 0 {
		return ErrInvalidDelay
	}
	lockID := b.prefix + id
	for attempt := 0; attempt < queueScanAttempts; attempt++ {
		now, err := b.now(ctx)
		if err != nil {
			return err
		}
		entries, maxSeq, err := b.load(ctx)
		if err != nil {
			return err
		}
		readyAt := now.Add(delay)
		extra := map[string]string{
			queueExtraPayload: payload,
			queueExtraReadyAt: readyAt.UTC().Format(timeFormat),
			queueExtraSeq:     strconv.FormatInt(maxSeq+1, 10),
			queueExtraState:   queueStateQueued,
		}
		fresh := &storage.LockInformation{
			LockId:          lockID,
			Version:         1,
			LockCount:       0,
			LockBeginTime:   now,
			LeaseExpireTime: readyAt,
			Extra:           extra,
		}
		var existing *storage.LockInformation
		for i := range entries {
			if entries[i].record.LockId == lockID {
				existing = entries[i].record
				if !b.reusable(entries[i]) {
					return storage_lock.ErrLockBusy
				}
				break
			}
		}
		if existing == nil {
			if err := b.storage.CreateWithVersion(ctx, lockID, fresh.Version, fresh); err != nil {
				if isQueueConflict(err) {
					continue
				}
				return err
			}
			return nil
		}
		next, err := bumpVersion(existing.Version)
		if err != nil {
			return err
		}
		fresh.Version = next
		if err := b.storage.UpdateWithVersion(ctx, lockID, existing.Version, next, fresh); err != nil {
			if isQueueConflict(err) {
				continue
			}
			return err
		}
		return nil
	}
	return storage_lock.ErrLockBusy
}

// claim 在快照里挑最早可领的元素，再 TryLock 它的记录。
// 成功返回解析后的记录、持有租约的 StorageLock（由调用方 Ack/使用 OwnedContext）。
func (b *queueBinding) claim(ctx context.Context, owner string) (*queueEntry, *storage_lock.StorageLock, error) {
	if owner == "" {
		return nil, nil, storage_lock.ErrOwnerIdEmpty
	}
	for attempt := 0; attempt < queueScanAttempts; attempt++ {
		now, err := b.now(ctx)
		if err != nil {
			return nil, nil, err
		}
		entries, _, err := b.load(ctx)
		if err != nil {
			return nil, nil, err
		}
		candidates := make([]queueEntry, 0, len(entries))
		for _, e := range entries {
			if b.visible(e, now) {
				candidates = append(candidates, e)
			}
		}
		if len(candidates) == 0 {
			return nil, nil, ErrQueueEmpty
		}
		sortEntries(candidates)

		// progressed 表示本轮至少有一个元素"看得见但领不到"。没有它，
		// 队首被别人抢占后我们会误报 ErrQueueEmpty，漏掉后面还能领的元素。
		progressed := false
		for _, candidate := range candidates {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			lock, err := b.managerLock(candidate.id)
			if err != nil {
				return nil, nil, err
			}
			if err := lock.TryLock(ctx, owner); err != nil {
				if isQueueContention(err) {
					progressed = true
					continue
				}
				return nil, nil, err
			}
			granted, err := b.snapshotClaim(ctx, lock, owner, now)
			if err != nil {
				b.dropClaim(ctx, lock, owner)
				return nil, nil, err
			}
			if granted == nil {
				// 快照里可领、但抢到手时记录已经被完成或还没就绪。
				b.dropClaim(ctx, lock, owner)
				progressed = true
				continue
			}
			return granted, lock, nil
		}
		if !progressed {
			return nil, nil, ErrQueueEmpty
		}
	}
	return nil, nil, ErrQueueEmpty
}

// snapshotClaim 在抢到租约之后重新读取记录，取它的 payload 与就绪状态。
// 不再使用 Claim 之前那次 List 的快照：那之间记录可能被别人完成并重推（payload 变了），
// 也可能刚被别人抢走又释放。返回 nil 表示记录当前不该交给这个消费者。
func (b *queueBinding) snapshotClaim(ctx context.Context, lock *storage_lock.StorageLock, owner string, now time.Time) (*queueEntry, error) {
	status, err := lock.Inspect(ctx)
	if err != nil {
		return nil, err
	}
	if !status.Held || status.Information.ReadLock || status.Information.OwnerId != owner {
		return nil, nil
	}
	granted, ok := b.parse(&status.Information)
	if !ok {
		return nil, nil
	}
	if !granted.legacy {
		if granted.state != queueStateQueued || (granted.hasReady && now.Before(granted.readyAt)) {
			return nil, nil
		}
	}
	return &granted, nil
}

// dropClaim 尽力归还一次已经抢到、但事后发现不该拿的租约。
func (b *queueBinding) dropClaim(ctx context.Context, lock *storage_lock.StorageLock, owner string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storage_lock.DefaultUnlockTimeout)
	defer cancel()
	_ = lock.UnLock(cleanupCtx, owner)
}

// release 把消费者持有的记录交还：done=true 时标记完成（永久不可见），
// 否则标记为"回到排队中"（立即可再次被领）。
//
// 两种结果都写成 LockCount=0 的墓碑，版本 +1、保留 OwnerId 与 Extra，
// 再走一次整记录 CAS。
//
// 为什么不用 StorageLock.UnLock：core 的释放只会写 LockCount=0，不会改 Extra，
// 于是 Queue 的墓碑会立刻重新可见（复现 №3），延迟队列也无法区分"处理完"和"没处理"。
// 为什么保留 OwnerId：core 的看门狗每轮先读记录、校验 OwnerId 才续租。保留它，
// 看门狗下一次刷新就会读到 LockCount=0 并自行停止；而版本已经被本次 CAS 推进，
// 它拿着旧版本写不回墓碑，所以不会把已交还的元素续活。
func (b *queueBinding) release(ctx context.Context, id, owner string, done bool) error {
	if id == "" {
		return storage_lock.ErrLockIdEmpty
	}
	if owner == "" {
		return storage_lock.ErrOwnerIdEmpty
	}
	lockID := b.prefix + id
	for attempt := 0; attempt < queueScanAttempts; attempt++ {
		raw, err := b.storage.Get(ctx, lockID)
		if err != nil {
			return err
		}
		info, err := storage.LockInformationFromJsonString(raw)
		if err != nil {
			return err
		}
		if info == nil {
			return storage_lock.ErrLockNotFound
		}
		if info.LockCount <= 0 {
			// 与 core UnLock 一致：已经释放的记录再释放就是"不存在"。
			return storage_lock.ErrLockNotFound
		}
		if info.ReadLock || info.OwnerId != owner {
			return storage_lock.ErrLockNotBelongYou
		}
		now, err := b.now(ctx)
		if err != nil {
			return err
		}
		// 完成要求租约仍然有效：租约过期说明处理权已经失效，记录可能已被别人接管，
		// 此时落"完成"会覆盖别人的处理结果。取消是尽力归还，不要求租约有效。
		if done && !now.Before(info.LeaseExpireTime) {
			return storage_lock.ErrLeaseExpired
		}
		next, err := bumpVersion(info.Version)
		if err != nil {
			return err
		}
		extra := make(map[string]string, len(info.Extra)+2)
		for key, value := range info.Extra {
			extra[key] = value
		}
		if done {
			extra[queueExtraState] = queueStateDone
		} else {
			// 取消后立即可再次被领：ready-at 挪回 now，
			// 否则延迟队列取消掉的元素还会继续隐藏到原来的 ready-at。
			extra[queueExtraState] = queueStateQueued
			extra[queueExtraReadyAt] = now.UTC().Format(timeFormat)
		}
		tombstone := *info
		tombstone.Version = next
		tombstone.LockCount = 0
		tombstone.LeaseExpireTime = now
		tombstone.Extra = extra
		if err := b.storage.UpdateWithVersion(ctx, lockID, info.Version, next, &tombstone); err != nil {
			if isQueueConflict(err) {
				if errors.Is(err, storage_lock.ErrLockNotFound) {
					return storage_lock.ErrLockNotFound
				}
				continue
			}
			return err
		}
		return nil
	}
	return storage_lock.ErrVersionMiss
}

// listPending 返回当前可见元素（只读，不抢占），用于 Peek。
func (b *queueBinding) listPending(ctx context.Context) ([]PendingItem, error) {
	now, err := b.now(ctx)
	if err != nil {
		return nil, err
	}
	entries, _, err := b.load(ctx)
	if err != nil {
		return nil, err
	}
	visible := make([]queueEntry, 0, len(entries))
	for _, e := range entries {
		if b.visible(e, now) {
			visible = append(visible, e)
		}
	}
	sortEntries(visible)
	result := make([]PendingItem, 0, len(visible))
	for _, e := range visible {
		item := PendingItem{ID: e.id, Payload: e.payload}
		if e.hasReady && !e.readyAt.IsZero() {
			item.ReadyAt = e.readyAt
		}
		result = append(result, item)
	}
	return result, nil
}

// isQueueConflict 报告条件写是否只是"记录在并发中变了"（可重试）。
func isQueueConflict(err error) bool {
	return errors.Is(err, storage_lock.ErrVersionMiss) ||
		errors.Is(err, storage_lock.ErrLockAlreadyExists) ||
		errors.Is(err, storage_lock.ErrLockNotFound)
}

// isQueueContention 报告错误是否只是"这个元素现在不能由我领"。
func isQueueContention(err error) bool {
	return errors.Is(err, storage_lock.ErrLockBusy) ||
		errors.Is(err, storage_lock.ErrNotYourTurn) ||
		isQueueConflict(err)
}

func bumpVersion(version storage.Version) (storage.Version, error) {
	if version == math.MaxUint64 {
		return 0, storage_lock.ErrVersionExhausted
	}
	return version + 1, nil
}

// errInvalidDelay 是延迟队列对"delay 必须为正"的原始错误值。
// 它的公开别名是 delayed_queue.go 里的 ErrInvalidDelay。
var errInvalidDelay = errors.New("delay must be greater than zero")

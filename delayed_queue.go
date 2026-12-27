package coordination

import (
	"context"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// 延迟队列与普通队列共用记录模型（见 queue_record.go）。唯一的区别是
// Push 时把"就绪时刻"取为 now + delay。就绪时刻放在 LockInformation.Extra 里，
// 而不是租约字段里，因此：
//
//   - 消费者抢到元素后，续租只会推后"谁在处理"，不会推迟"什么时候可处理"；
//   - Ack(/done) 与"延迟未到"是两件独立的事，不会互相干扰；
//   - 判定"到点没有"始终使用统一时间源，多机时钟偏移不影响结果。
//
// 旧实现用 LeaseExpireTime 承载就绪时刻、靠 LockCount==0 表示"已清理"，
// 结果 Ack 之后留下的墓碑（LockCount=0、ready-at 仍在过去）会被下一次 Claim
// 重新领走（T2 复现 №3），而被领走那一刻 core 又会把 ready-at 推到 now+租约。
// 新模型把两者分开之后这个问题不再存在。

// ErrInvalidDelay 表示延迟必须为正。
var ErrInvalidDelay = errInvalidDelay

// DelayedItem 是一次成功抢占到的、已到可见时间的延迟元素。
type DelayedItem struct {
	Queue   string
	ID      string
	Payload string
	ReadyAt time.Time
	Token   storage.Version
	Owner   string
	binding *queueBinding
	lease   *storage_lock.StorageLock
}

// Ack 确认元素已处理并释放它的租约；释放后元素成为墓碑，不再可见。
func (i *DelayedItem) Ack(ctx context.Context) error {
	return i.binding.release(ctx, i.ID, i.Owner, true)
}

// Cancel 放弃本次处理，把元素立刻放回可见集合（可再次被任何消费者领走）。
func (i *DelayedItem) Cancel(ctx context.Context) error {
	return i.binding.release(ctx, i.ID, i.Owner, false)
}

// Context 返回处理期间的业务上下文，持有权丢失时取消。
func (i *DelayedItem) Context(ctx context.Context) (context.Context, context.CancelFunc) {
	return i.lease.OwnedContext(ctx)
}

// Renew 手动延长处理租约。看门狗开启时不需要调用。
func (i *DelayedItem) Renew(ctx context.Context) error { return i.lease.Renew(ctx, i.Owner) }

// DelayedQueue 是分布式延迟队列。
//
// Push 写入一条记录，声明"就绪时刻 = now + delay"。延迟未到之前元素不可见
// （即使没有任何人持有它）；到点后任何客户端都可以抢占处理，处理期间由看门狗续租。
// 处理方崩溃后租约到期，元素重新可见。Ack 后记录成为墓碑，永久不可见。
type DelayedQueue struct {
	binding *queueBinding
}

// NewDelayedQueue 创建延迟队列。name 是全集群共享的队列名。
func NewDelayedQueue(s storage.Storage, name string, options storage_lock.StorageLockOptions) (*DelayedQueue, error) {
	if s == nil {
		return nil, storage_lock.ErrStorageNil
	}
	if name == "" {
		return nil, storage_lock.ErrLockIdEmpty
	}
	binding := &queueBinding{
		storage:           s,
		name:              name,
		prefix:            "dq-" + name + "-",
		options:           options,
		legacyOwnerPrefix: delayedOwnerPrefix,
		// 旧格式的可见性规则就是升级前 DelayedQueue 的规则：锁仍被持有
		// （LockCount>0）且租约未过期 = 延迟未到或被处理中，不可见；
		// LockCount==0 = 已 Ack 的墓碑，不可见；其余可见。
		// 这与 Queue 的旧规则不同，不能混用。
		legacyVisible: func(info *storage.LockInformation, now time.Time) bool {
			if info.LockCount == 0 {
				return false
			}
			return info.LeaseExpireTime.IsZero() || !info.LeaseExpireTime.After(now)
		},
	}
	return &DelayedQueue{binding: binding}, nil
}

// Push 追加一个带延迟的元素。id 在队列内唯一，重复返回 storage_lock.ErrLockBusy。
func (q *DelayedQueue) Push(ctx context.Context, id, payload string, delay time.Duration) error {
	if delay <= 0 {
		return errInvalidDelay
	}
	return q.binding.push(ctx, id, payload, delay)
}

// Claim 抢占一个已到可见时间的元素。没有可领元素时返回 ErrQueueEmpty。
// 同一时刻到点的多个元素按入队顺序交付。
func (q *DelayedQueue) Claim(ctx context.Context, owner string) (*DelayedItem, error) {
	entry, lock, err := q.binding.claim(ctx, owner)
	if err != nil {
		return nil, err
	}
	token, err := lock.GetFencingToken(ctx, owner)
	if err != nil {
		q.binding.dropClaim(ctx, lock, owner)
		return nil, err
	}
	item := &DelayedItem{
		Queue: q.binding.name, ID: entry.id, Payload: entry.payload,
		Token: token, Owner: owner, binding: q.binding, lease: lock,
	}
	if entry.hasReady {
		item.ReadyAt = entry.readyAt
	}
	return item, nil
}

// Peek 列出当前可见（延迟已到且未被领走）的元素，按 Claim 的先后顺序，只读不抢占。
// 返回值与列表快照一致，不保证与随后 Claim 的结果一一对应。
func (q *DelayedQueue) Peek(ctx context.Context) ([]PendingItem, error) {
	return q.binding.listPending(ctx)
}

// AckByOwner 按 "元素 id + owner" 确认完成，等价于 DelayedItem.Ack。
//
// Claim 与 Ack 通常发生在不同进程里（Agent 每次调用都是新进程），
// 只有 DelayedItem 的话调用方必须把对象留在内存里，跨进程做不到。
// owner 对不上时返回 ErrLockNotBelongYou，不会误删别人的元素。
func (q *DelayedQueue) AckByOwner(ctx context.Context, id, owner string) error {
	return q.binding.release(ctx, id, owner, true)
}

// CancelByOwner 按 "元素 id + owner" 放弃处理，等价于 DelayedItem.Cancel。
func (q *DelayedQueue) CancelByOwner(ctx context.Context, id, owner string) error {
	return q.binding.release(ctx, id, owner, false)
}

// delayedOwnerPrefix 是升级前 DelayedQueue 把 payload 编码进 OwnerId 时使用的前缀。
// 只为兼容旧记录保留，新记录不再使用。
const delayedOwnerPrefix = "dq-owner:"

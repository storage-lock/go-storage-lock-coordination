package coordination

import (
	"context"
	"errors"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// ErrQueueEmpty 表示队列里没有可见的任务。
var ErrQueueEmpty = errors.New("queue is empty")

// QueueItem 是一次成功租约到的队列元素。
type QueueItem struct {
	Queue   string
	ID      string
	Payload string
	Token   storage.Version
	Owner   string
	binding *queueBinding
	lease   *storage_lock.StorageLock
}

// Ack 确认元素已处理并释放它的租约。
// Ack 之后元素成为墓碑，任何消费者都不会再领到它；同一个 id 可以再次 Push。
func (i *QueueItem) Ack(ctx context.Context) error {
	return i.binding.release(ctx, i.ID, i.Owner, true)
}

// Cancel 放弃本次处理，把元素交还队列；元素立刻重新可见（可再次被任何消费者领走）。
// 用于"处理到一半发现前置条件不满足、不能完成也不能丢掉"的场景。
func (i *QueueItem) Cancel(ctx context.Context) error {
	return i.binding.release(ctx, i.ID, i.Owner, false)
}

// Context 返回处理期间的业务上下文，持有权丢失时取消。
func (i *QueueItem) Context(ctx context.Context) (context.Context, context.CancelFunc) {
	return i.lease.OwnedContext(ctx)
}

// Queue 是按入队顺序交付的分布式队列。
//
// Push 写入一条独立记录（LockCount=0、就绪时刻=入队时刻）；Claim 按
// （就绪时刻，入队序号）挑最早的元素并用租约锁占住它，处理期间由看门狗续租。
// 处理方崩溃后租约到期，元素自动重新可见；Ack 后元素永久不可见。
//
// 判定"可见/就绪"一律使用统一时间源（TimeProvider 或 Storage.GetTime），
// 不使用本机时钟，因此多机时钟偏移不会改变谁能领到哪个元素。
type Queue struct {
	binding *queueBinding
}

// NewQueue 创建队列。name 是全集群共享的队列名。
func NewQueue(s storage.Storage, name string, options storage_lock.StorageLockOptions) (*Queue, error) {
	if s == nil {
		return nil, storage_lock.ErrStorageNil
	}
	if name == "" {
		return nil, storage_lock.ErrLockIdEmpty
	}
	binding := &queueBinding{
		storage:           s,
		name:              name,
		prefix:            "queue-" + name + "-",
		options:           options,
		legacyOwnerPrefix: queueOwnerPrefix,
		// 旧格式的可见性规则就是升级前 Queue 的规则：LockCount==0 的墓碑或
		// 租约已过期的记录可领。旧元素没有"完成"标记，Ack 的墓碑被重领是
		// 升级前的既有行为；这条规则只用于让尚未消费的旧元素继续被消费，
		// 并保留它们的 payload。
		legacyVisible: func(info *storage.LockInformation, now time.Time) bool {
			return info.LockCount == 0 || !info.LeaseExpireTime.After(now)
		},
	}
	return &Queue{binding: binding}, nil
}

// Push 追加一个元素。id 在队列内唯一；只有已 Ack（或旧格式里已释放）的 id
// 可以被重新入队，重复 Push 一个仍在排队/处理中的 id 返回 storage_lock.ErrLockBusy。
func (q *Queue) Push(ctx context.Context, id, payload string) error {
	return q.binding.push(ctx, id, payload, 0)
}

// Claim 抢占一个可见元素。没有可见元素时返回 ErrQueueEmpty。
// 按入队顺序（先就绪先交付）返回，而不是按存储遍历顺序。
func (q *Queue) Claim(ctx context.Context, owner string) (*QueueItem, error) {
	entry, lock, err := q.binding.claim(ctx, owner)
	if err != nil {
		return nil, err
	}
	token, err := lock.GetFencingToken(ctx, owner)
	if err != nil {
		q.binding.dropClaim(ctx, lock, owner)
		return nil, err
	}
	return &QueueItem{
		Queue: q.binding.name, ID: entry.id, Payload: entry.payload,
		Token: token, Owner: owner, binding: q.binding, lease: lock,
	}, nil
}

// Peek 列出当前可见（未被有效持有）的元素，按 Claim 的先后顺序，只读不抢占。
//
// 存在的意义：Agent 是无状态的，每次调用都是新进程。
// 没有它，调用方只能靠"试一次 Claim"来猜队列里有没有活干，
// 而 Claim 一旦成功就已经占用了元素——观测不该产生副作用。
func (q *Queue) Peek(ctx context.Context) ([]PendingItem, error) {
	return q.binding.listPending(ctx)
}

// AckByOwner 按 "元素 id + owner" 确认完成，等价于 QueueItem.Ack。
//
// 为什么需要它：Claim 与 Ack 常常发生在**不同进程**里（Agent 每次调用都是新进程，
// 甚至可能由别的 Agent 接手）。只有 QueueItem 的话，调用方必须把整个对象留在内存里，
// 跨进程就做不到。owner 是租约的凭证，对不上时会返回 ErrLockNotBelongYou，
// 因此这不会让任何人"顺手删掉别人的元素"。
func (q *Queue) AckByOwner(ctx context.Context, id, owner string) error {
	return q.binding.release(ctx, id, owner, true)
}

// CancelByOwner 按 "元素 id + owner" 放弃处理，等价于 QueueItem.Cancel。
func (q *Queue) CancelByOwner(ctx context.Context, id, owner string) error {
	return q.binding.release(ctx, id, owner, false)
}

// queueOwnerPrefix 是升级前 Queue 把 payload 编码进 OwnerId 时使用的前缀。
// 只为兼容旧记录保留，新记录不再使用。
const queueOwnerPrefix = "queue-owner:"

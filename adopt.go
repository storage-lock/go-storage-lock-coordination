package coordination

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	storage_lock "github.com/storage-lock/go-storage-lock"
)

// AdoptPermit 在一台无状态的服务进程里重新装配一个已存在的许可。
//
// 背景：Permit 的内部 owner 由"业务前缀 + 序号 + 随机 nonce"拼成，只在产生它的
// 那个进程里存在。HTTP 这类无状态服务每个请求都是新进程状态，既拿不到 Permit 对象，
// 也无法重算那个 nonce——因此必须把 (slotID, ownerID) 当成调用方持有的凭证。
//
// 语义约束（服务端照此校验，调用方不能跳过）：
//   - ownerID 必须形如 "<base>/<seq>/permit/<nonce>"（末三段固定），且 slot 存在（索引 < capacity）；
//   - 只认这个 owner 当前确实持有该 slot；已被释放/过期/被他人抢走时返回 ErrPermitLost；
//   - 返回的 Permit 不启动 supervisor，也不做任何后台动作：调用方必须在租约内调用
//     Renew 续租，否则记录到期、slot 被其他参与者按 D2 接管。
//
// 也就是说：一个无状态的"许可能力"等于 (slotID, ownerID) 这组不透明凭证，泄露它等于泄露持有权。
func (s *Semaphore) AdoptPermit(ctx context.Context, slotID, ownerID string) (*Permit, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	index, err := s.slotIndex(slotID)
	if err != nil {
		return nil, err
	}
	if !validPermitOwner(ownerID) {
		return nil, ErrPermitLost
	}
	options := s.options.LockOptions
	options.LockId = s.slotID(index)
	options.DisableWatchDog = true
	lock, err := storage_lock.NewStorageLockWithOptions(s.storage, &options)
	if err != nil {
		return nil, err
	}
	token, err := lock.GetFencingToken(ctx, ownerID)
	if err != nil {
		// 记录已释放/过期/不属于这个 owner：许可能力已经失效。
		return nil, fmt.Errorf("%w: %v", ErrPermitLost, err)
	}
	permit := &Permit{
		lock: lock, ownerID: ownerID, slotID: slotID, token: token,
		refreshEvery: supervisorInterval(options.LeaseExpireAfter),
		lost:         make(chan struct{}), done: make(chan struct{}),
	}
	return permit, nil
}

// slotIndex 从 slotID 解出槽位序号，并校验它落在 capacity 之内。
func (s *Semaphore) slotIndex(slotID string) (int, error) {
	prefix := s.namespace + "/permit/"
	raw, ok := strings.CutPrefix(slotID, prefix)
	if !ok {
		return 0, ErrPermitLost
	}
	index, err := strconv.Atoi(raw)
	if err != nil || index < 0 || index >= s.capacity {
		return 0, ErrPermitLost
	}
	return index, nil
}

// validPermitOwner 校验 owner 形态：<base>/<seq>/permit/<nonce>，且 seq 是正整数。
//
// base 允许自带斜杠（业务前缀可以叫 "crash-test/blue"），因此看的是末三段：
// 倒数第二段必须是 "permit"，最后一段必须是 newSessionOwner 产生的随机 nonce。
// 没有随机 nonce 就等于 owner 前缀可以猜——任何人都能伪造别人的持有。
func validPermitOwner(ownerID string) bool {
	parts := strings.Split(ownerID, "/")
	if len(parts) < 4 || parts[0] == "" {
		return false
	}
	if _, err := strconv.ParseUint(parts[len(parts)-3], 10, 64); err != nil {
		return false
	}
	return parts[len(parts)-2] == "permit" && parts[len(parts)-1] != ""
}

// AdoptRun 在无状态服务里重新装配一个正在执行的单次任务。
//
// 与 AdoptPermit 同构：执行权由 (taskID, owner) 这组凭证承载。这里要求 owner 非空，
// 且任务里确实有一条以这个 owner 持有的记录；已完成（done 标记存在）的任务返回
// ErrTaskAlreadyRan，租约过期/被接管返回 ErrTaskBusy——调用方据此重试或放弃。
func (t *OnceTask) AdoptRun(ctx context.Context, owner string) (*TaskRun, error) {
	if strings.TrimSpace(owner) == "" {
		return nil, storage_lock.ErrOwnerIdEmpty
	}
	if done, err := t.completed(ctx); err != nil {
		return nil, err
	} else if done {
		return nil, ErrTaskAlreadyRan
	}
	lock, err := t.lock(owner)
	if err != nil {
		return nil, err
	}
	token, err := lock.GetFencingToken(ctx, owner)
	if err != nil {
		// 严格执行权已不在这个 owner 手里（租约过期、被接管或从未拿到）。
		return nil, fmt.Errorf("%w: %v", ErrTaskBusy, err)
	}
	return &TaskRun{TaskID: t.taskID, Owner: owner, Fence: token, storage: t.storage, lease: lock}, nil
}

// RunOwner 返回这次执行权的持有者，用于把 TaskRun 编码成跨请求的 run_id。
func (r *TaskRun) RunOwner() string { return r.Owner }


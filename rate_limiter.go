package coordination

import (
	"context"
	"errors"
	"strings"
	"time"

	storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

var (
	// ErrInvalidRateLimit 表示限流速率必须大于零。
	ErrInvalidRateLimit = errors.New("rate must be greater than zero")
	// ErrInvalidRateNamespace 表示限流器 namespace 不能为空。
	ErrInvalidRateNamespace = errors.New("rate limiter namespace must not be empty")
	// ErrTokenBurstCapacity 表示令牌桶容量不能小于每秒补充速率。
	ErrTokenBurstCapacity = errors.New("burst capacity must be >= tokens per second")
)

// ErrNoTokens 表示桶内令牌不足，本次请求未被放行。
//
// 早先这里复用 storage_lock.ErrLockBusy，导致调用方必须知道"限流内部是用锁记录实现"，
// 而且日志里会显示成"锁被别人占着"——完全误导。限流不是互斥，
// "现在额度不够"和"资源被占用"必须能区分。
var ErrNoTokens = errors.New("not enough tokens in the bucket")

// IsNoTokens 判断错误是否表示"令牌不足"。
//
// 同时识别旧的 ErrLockBusy：升级前调用方把"额度不够"当 ErrLockBusy 处理，
// 只要还可能有旧版本客户端 / 旧错误路径，就不能让它们的判断突然失效。
func IsNoTokens(err error) bool {
	return errors.Is(err, ErrNoTokens) || errors.Is(err, storage_lock.ErrLockBusy)
}

// RateLimiterOptions 配置分布式令牌桶限流器。
type RateLimiterOptions struct {
	// TokensPerSecond 每秒补充的令牌数。必须为正整数。
	TokensPerSecond int64
	// BurstCapacity 令牌桶最大容量。为 0 时默认等于 TokensPerSecond。
	BurstCapacity int64
	// OwnerID 是业务 owner 的可选标识（仅用于事件链路）。
	OwnerID string
}

// RateLimiter 是分布式令牌桶限流器。
//
// 桶状态由一条 StorageLock 记录承载，直接使用底层 Storage 的原子 CAS
// （CreateWithVersion / UpdateWithVersion）演进，不经过 StorageLock 的
// 锁语义——限流不是互斥。令牌数与上次补充时间编码在 LockCount /
// LockBeginTime 字段里，版本号承载乐观锁，天然线性一致。
type RateLimiter struct {
	storage   storage.Storage
	namespace string
	options   RateLimiterOptions
	// pause 在 CAS 冲突重试之间插入退避，避免故障后端被无节制地重放请求。
	pause retryPause
}

// NewRateLimiter 创建分布式令牌桶限流器。namespace 是全集群共享的桶名。
func NewRateLimiter(s storage.Storage, namespace string, options RateLimiterOptions) (*RateLimiter, error) {
	if s == nil {
		return nil, storage_lock.ErrStorageNil
	}
	if strings.TrimSpace(namespace) == "" {
		return nil, ErrInvalidRateNamespace
	}
	if options.TokensPerSecond < 0 {
		return nil, ErrInvalidRateLimit
	}
	burst := options.BurstCapacity
	if burst == 0 {
		burst = options.TokensPerSecond
	}
	if options.TokensPerSecond > 0 && burst < options.TokensPerSecond {
		return nil, ErrTokenBurstCapacity
	}
	options.BurstCapacity = burst
	return &RateLimiter{storage: s, namespace: namespace, options: options}, nil
}

// Namespace 返回限流器 namespace。
func (r *RateLimiter) Namespace() string { return r.namespace }

// Allow 等价于 TryAcquire(ctx, 1)，只报告是否放行。
func (r *RateLimiter) Allow(ctx context.Context) bool {
	ok, _ := r.TryAcquire(ctx, 1)
	return ok
}

// TryAcquire 尝试一次性消耗 n 个令牌（n 必须为正）。令牌不足时返回 (false, ErrLockBusy)，
// 调用方可以据此决定是否等待后重试。CAS 冲突时内部自动重试。
func (r *RateLimiter) TryAcquire(ctx context.Context, n int64) (bool, error) {
	if n <= 0 {
		return false, ErrInvalidRateLimit
	}
	for {
		if err := retryGate(ctx, &r.pause); err != nil {
			return false, err
		}
		state, err := r.readState(ctx)
		if err != nil {
			return false, err
		}
		now, err := r.storage.GetTime(ctx)
		if err != nil {
			return false, err
		}
		state = r.alignFresh(state, now)
		state.tokens, state.since = refillTokens(state.tokens, state.since, now, r.options.TokensPerSecond, r.options.BurstCapacity)
		if state.tokens < n {
			// 顺带把补充后的状态写回去（尽力而为），避免长时间无人消费时积累满桶不生效。
			// 写回时用的补充基准必须是"已结算到的整秒点"（state.since），
			// 不能是 now —— 否则不足一秒的余量每轮都被清零，高频轮询下永远补不到令牌。
			_ = r.commit(ctx, state, state.tokens, state.since)
			return false, ErrNoTokens
		}
		next := state.tokens - n
		if err := r.commit(ctx, state, next, state.since); err != nil {
			if isRetryableRateErr(err) {
				retryBump(&r.pause)
				continue
			}
			return false, err
		}
		retryDone(&r.pause)
		return true, nil
	}
}

// Refill 手动向桶里补充 n 个令牌（不超容量上限）。常与 TokensPerSecond=0 的纯手动模式配合。
func (r *RateLimiter) Refill(ctx context.Context, n int64) error {
	if n <= 0 {
		return ErrInvalidRateLimit
	}
	for {
		if err := retryGate(ctx, &r.pause); err != nil {
			return err
		}
		state, err := r.readState(ctx)
		if err != nil {
			return err
		}
		now, err := r.storage.GetTime(ctx)
		if err != nil {
			return err
		}
		state = r.alignFresh(state, now)
		// 手动补充前先把按时间已积累的令牌结算进来，并且只结算整秒，
		// 同样保留不足一秒的余量，避免手动补充顺手清掉时间余量。
		state.tokens, state.since = refillTokens(state.tokens, state.since, now, r.options.TokensPerSecond, r.options.BurstCapacity)
		next := state.tokens + n
		if next > r.options.BurstCapacity {
			next = r.options.BurstCapacity
		}
		if err := r.commit(ctx, state, next, state.since); err != nil {
			if isRetryableRateErr(err) {
				retryBump(&r.pause)
				continue
			}
			return err
		}
		retryDone(&r.pause)
		return nil
	}
}

// Tokens 返回当前桶内可用令牌数（含按时间已补充的部分），只读，不消耗。
func (r *RateLimiter) Tokens(ctx context.Context) (int64, error) {
	state, err := r.readState(ctx)
	if err != nil {
		return 0, err
	}
	now, err := r.storage.GetTime(ctx)
	if err != nil {
		return 0, err
	}
	state = r.alignFresh(state, now)
	tokens, _ := refillTokens(state.tokens, state.since, now, r.options.TokensPerSecond, r.options.BurstCapacity)
	return tokens, nil
}

// BucketID 返回桶对应的存储记录 ID。
func (r *RateLimiter) BucketID() string { return "ratelimit-" + r.namespace }

// alignFresh 给"桶记录不存在/基准时间缺失"的桶定初始状态。
//
// 为什么必须显式定，而不是留零值：零值 since 是公元 1 年，refillTokens 算出的
// elapsed 是上千年，一次结算就把桶灌满，还会把 0293 年这种荒谬时间点写回存储
// （T5 跨后端用例抓到的真实缺陷）。
//
// 初始状态按模式区分，与令牌桶的通用约定一致：
//   - TokensPerSecond > 0：新桶是满桶（= BurstCapacity），允许一次完整突发；
//   - TokensPerSecond == 0：纯手动模式，新桶为空，只能靠 Refill 注入。
//
// 基准时间用本次从存储读到的时间 now，而不是 time.Now()：多机时钟会偏，
// 补充令牌必须按统一时钟计量。
func (r *RateLimiter) alignFresh(state bucketState, now time.Time) bucketState {
	if state.version != 0 && !state.since.IsZero() {
		return state
	}
	state.since = now
	if r.options.TokensPerSecond > 0 {
		state.tokens = r.options.BurstCapacity
	} else {
		state.tokens = 0
	}
	return state
}

// bucketState 是解析后的桶状态。
type bucketState struct {
	tokens  int64
	since   time.Time
	version storage.Version
}

func (r *RateLimiter) readState(ctx context.Context) (bucketState, error) {
	raw, err := r.storage.Get(ctx, r.BucketID())
	if err != nil {
		if errors.Is(err, storage_lock.ErrLockNotFound) {
			return bucketState{}, nil
		}
		return bucketState{}, err
	}
	info, err := storage.LockInformationFromJsonString(raw)
	if err != nil {
		return bucketState{}, err
	}
	if info == nil {
		return bucketState{}, nil
	}
	return bucketState{tokens: int64(info.LockCount), version: info.Version, since: info.LockBeginTime}, nil
}

func (r *RateLimiter) commit(ctx context.Context, state bucketState, nextTokens int64, now time.Time) error {
	info := &storage.LockInformation{
		LockId:          r.BucketID(),
		OwnerId:         rateOwnerID(r.options.OwnerID),
		LockCount:       int(nextTokens),
		LockBeginTime:   now,
		LeaseExpireTime: now.Add(365 * 24 * time.Hour),
	}
	if state.version == 0 {
		info.Version = 1
		return r.storage.CreateWithVersion(ctx, r.BucketID(), 1, info)
	}
	nextVersion, err := bumpVersion(state.version)
	if err != nil {
		return err
	}
	info.Version = nextVersion
	return r.storage.UpdateWithVersion(ctx, r.BucketID(), state.version, nextVersion, info)
}

func rateOwnerID(owner string) string {
	if owner == "" {
		return "rate-limiter"
	}
	return "rate-limiter:" + owner
}

// refillTokens 把从 since 到 now 之间按 perSecond 产生的令牌累加进桶，且不超 cap。
// 返回值 second 是"已结算到"的时间点：只把整秒部分计入令牌，不足一秒的余量
// 留给下一次计算，不能把它丢掉。
//
// 为什么必须把余量留下：额度不足时 TryAcquire 会把补充后的状态回写存储，
// 曾经这里回写时把 since 直接改成 now，几十毫秒一次的轮询永远攒不到一整秒，
// 令牌永远补不进来，桶被无限期饿死（T5 跨后端用例抓到的真实缺陷）。
// 现在回写的是 since + 已结算的整秒数，余量在多次轮询之间累积。
func refillTokens(current int64, since, now time.Time, perSecond, cap int64) (tokens int64, second time.Time) {
	if perSecond <= 0 {
		return current, since
	}
	elapsed := now.Sub(since)
	if elapsed <= 0 {
		return current, since
	}
	whole := int64(elapsed) / int64(time.Second)
	if whole <= 0 {
		return current, since
	}
	current += whole * perSecond
	if current > cap {
		current = cap
	}
	return current, since.Add(time.Duration(whole) * time.Second)
}

func isRetryableRateErr(err error) bool {
	return errors.Is(err, storage_lock.ErrVersionMiss) || errors.Is(err, storage_lock.ErrLockAlreadyExists)
}

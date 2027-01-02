# Changelog

## v0.3.3
_发布日期：2027-01-02_

### 修复

- **可过期许可（`PermitTTL > 0`）在持有期间不续租，同一 slot 出现两个持有者**：
  此前 `ttl > 0` 只启 `startExpiryWatcher`、不启 supervisor，只要 `PermitTTL`
  大于 `LockOptions.LeaseExpireAfter`，底层租约就会先于 TTL 失效，别的客户端能
  合法抢到同一个 slot，而原持有者的 `Lost()` 永不关闭。现在两种许可都启 supervisor，
  TTL 模式叠加 watcher，watcher 到点先停续租再释放（`TestExpirablePermitKeepsLeaseUntilTTL`）。
- **`RateLimiter` / `AtomicLong` 在持续版本冲突下无限重试**：CAS 循环没有 ctx 检查、
  没有退避，实测 3 秒重试 660 万次且 ctx 到期也不返回。现在每轮检查 ctx，
  并按连续冲突次数做指数退避（200µs 起、封顶 25ms、±25% 抖动），成功后清零
  （`t2_cas_retry_test.go`）。
- **版本号耗尽回绕**：`RateLimiter` / `AtomicLong` 在 `Version == math.MaxUint64`
  时把版本回绕成 1 继续写，与核心库 `ErrVersionExhausted` 的约定相反，打断
  fencing 顺序。现在统一走 `bumpVersion`，返回 `ErrVersionExhausted` 且记录不动
  （`t2_version_exhaustion_test.go`）。
- 新增 `docs/audits/2027-01-02-coordination-failure-paths.md`：13 条异常路径逐条
  给出复现命令与判定，并列出 3 条已知遗留。


## v0.3.2
_发布日期：2027-01-01_

- ci: workflow 改用 `go-version-file` 读取 go.mod 的 Go 版本，不再写死 1.23/1.25
- ci: workflow 增加每周 `schedule` 触发（周一 03:00 UTC），上游依赖发新版后可自动发现下游退化

## v0.3.1
_发布日期：2026-12-30_

### 修复

- 补齐 `go.mod` 里缺失的测试依赖（`go-leveldb-storage`、`go-redis-storage`、`go-memory-storage`）：
  此前 `GOWORK=off` 下 `go test ./...` 报 `no required module provides package
  github.com/storage-lock/go-leveldb-storage`（setup failed），CI 最近 4 次全红。
  同时 go-storage-lock 升到 v0.3.8、go-storage 升到 v0.2.0。
- `go-redis-storage` 升到 v0.2.1（该版本修了 go-storage v0.2.0 的 `LeaseBinder` 测试引用）。

## v0.3.0
_发布日期：2026-12-30_

### 修复

- **`RateLimiter` 令牌桶被高频轮询饿死**：额度不足时 `TryAcquire` 的补偿回写把补充
  基准时间直接改成 `now`，不足一秒的余量每轮清零，几十毫秒一次的轮询永远攒不到一整秒，
  令牌再也不会补进来（跨后端语义用例抓到）。现在只结算整秒、余量留到下一次；
  桶记录缺失时基准时间也改为本次存储时间（原先留零值，一次结算算出上千年，
  会把 0293 年这种时间写回存储）。
- **`Queue` / `DelayedQueue` 四个缺陷**（均已先复现再修）：
  1. 非 FIFO：`Claim` 按 `Storage.List` 返回序交付（memory 后端即 map 遍历序）。现在
     每个元素带 `queue-seq`，按（就绪时刻，序号，id）全序挑选。
  2. payload 丢失：payload 曾编码在 `OwnerId` 前缀里，消费者一持锁 `OwnerId` 就翻篇，
     处理方崩溃后重领只能拿到空串。现在 payload 存在记录 `Extra` 里，跨租约交接保留。
  3. `Ack` 后仍被重领：墓碑 `LockCount=0` 被当作空闲记录重新发出去。现在 `Ack`/`Cancel`
     写显式状态（`queued`/`done`），完成即永久不可见，同 id 可重新入队且 fencing token 不回退。
  4. 本机时钟：可见性判定曾用 `time.Now`。现在就绪时刻与可见性一律走统一时间源
     （注入的 `TimeProvider` 优先，其次 `Storage.GetTime`）。
  就绪时刻放 `Extra` 而不是 `LeaseExpireTime`：租约回答"谁在处理"，ready-at 回答
  "什么时候可以开始处理"，混用会让续租把延迟推后、`Ack` 后又留下会在未来某刻显形的墓碑。
  `DelayedQueue` 因此不再需要 `writeReadyAt` 的二次改写。旧格式记录保留各自的兼容
  可见性规则，升级不影响已写入数据。

### 新增

- `Queue.Peek` / `Queue.AckByOwner`、`DelayedQueue.AckByOwner`：
  Agent 每次调用都是新进程，`Claim` 与 `Ack` 常跨进程发生，只暴露对象做不到。
  `Peek` 还让"看一眼队列"不再产生副作用。
- `AtomicLong.Set`：运维手动纠正计数器值（业务状态机仍应使用 `CompareAndSet`）。
- `PendingItem` 补 JSON tag，便于直接输出给调用方解析。
- `Semaphore.AdoptPermit(ctx, slotID, ownerID)` 与 `OnceTask.AdoptRun(ctx, owner)`：
  从 `(slotID, owner)` / `(taskID, owner)` 重建句柄，不启 supervisor。给无状态
  HTTP 服务端用——服务端不保存 `*Permit`/`*TaskRun`，只能让客户端带回凭证。

### 测试

- 补齐 Queue / DelayedQueue / Semaphore / OnceTask / RateLimiter / AtomicLong /
  LeaderElection 七原语跨后端语义用例，覆盖正常路径与崩溃/过期/状态丢失路径，
  在 memory + leveldb + redis 三个后端上跑。`testMemoryStorage.List` 由恒返回空切片
  改为返回真实记录快照（Queue 完全靠 `List` 扫描，空切片让 `List` 驱动的缺陷测不出来）。

## v0.2.0
_发布日期：2026-11-27_

### 修复

- **`TaskRun.Complete` 先释放租约再写 done 标记**：中间窗口内别的进程能抢到同一
  "一次性任务"，让 `OnceTask` 承诺的"全区只执行一次"失效。改为先写标记再释放租约；
  崩溃兜底不受影响（标记没写成时租约仍在，过期后他人可接管重试）。

### 新增

- `RateLimiter.TryAcquire` 令牌不足后的语义错误 `ErrNoTokens` 与 `IsNoTokens`
  （后者同时识别旧的 `ErrLockBusy`），调用方不必再靠 `ErrLockBusy` 猜内部实现。
  （说明：`v0.2.0` 打 tag 时 CHANGELOG 未整理成独立版本段，本段按 `67a6ce9`
  时点的文件内容补齐。）
- `Queue.Peek` / `Queue.AckByOwner`、`DelayedQueue.AckByOwner`：
  Agent 每次调用都是新进程，`Claim` 与 `Ack` 常跨进程发生，只暴露对象做不到。
  `Peek` 还让"看一眼队列"不再产生副作用。
- `AtomicLong.Set`：运维手动纠正计数器值（业务状态机仍应使用 `CompareAndSet`）。
- `PendingItem` 补 JSON tag，便于直接输出给调用方解析。

## v0.1.0
_发布日期：2026-11-18_

- build: 升级依赖到 go-storage/go-storage-lock/go-memory-storage v0.1.0

## v0.0.3
_发布日期：2026-10-23_

- feat: add distributed counters queues and rate limiting

## v0.0.2
_发布日期：2026-10-23_

- build: consume published go-events v0.0.5

## v0.0.1
_发布日期：2026-10-12_

- build: 依赖改为已发布版本，移除本地 replace

## v0.0.1-pre

- chore: 补 MIT LICENSE

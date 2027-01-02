# 协调层异常路径审计：队列 / 信号量 / 限流在存储故障下的语义

日期：2027-01-02
范围：`go-storage-lock-coordination`（Queue、DelayedQueue、Semaphore、RateLimiter、AtomicLong、OnceTask、LeaderElector、CompositeLock）
问题：存储报错、持续版本冲突、超时三种故障形态下，各原语是否存在无限重试、把失败当成功、条目永久卡在不可见状态。

## 一、逐条结论

| # | 原语 | 场景（命令/复现方式） | 现状（修复前） | 判定 |
|---|------|----------------------|----------------|------|
| 1 | Semaphore 可过期许可 | `GOWORK=off go test -run TestExpirablePermitKeepsLeaseUntilTTL`；lease=3s、PermitTTL=9s | `PermitTTL>0` 时只启 `startExpiryWatcher`、**不启 supervisor**，全程不续租；租约 3s 后失效，第二个客户端在 TTL 未到时抢到同一 slot，原持有者 `Lost()` 永不关闭 | **BUG（互斥失效，双持有者）→ 已修** |
| 2 | RateLimiter | `GOWORK=off go test -run TestRateLimiterCASRetryHonorsContext`；后端持续返回 `ErrVersionMiss` | `for { 读 → 条件写 → 冲突继续 }` 循环**无 ctx 检查、无退避**；实测 3s 内重试 659 万次，ctx 到期也拿不回控制权 | **BUG（无限重试 + 放大故障）→ 已修** |
| 3 | AtomicLong | `GOWORK=off go test -run TestAtomicLongCASRetryHonorsContext` | 同上，5 个 CAS 循环全部无 ctx 检查，3s 内重试 646 万次 | **BUG → 已修** |
| 4 | RateLimiter 版本号 | `GOWORK=off go test -run TestRateLimiterVersionExhaustionIsReported`；预置记录 Version=MaxUint64 | `Version+1 == MaxUint64` 时回绕成 1 继续写，与核心库 `nextVersion` 返回 `ErrVersionExhausted` 的约定相反，fencing 顺序被打断 | **BUG（版本语义不一致）→ 已修** |
| 5 | AtomicLong 版本号 | `GOWORK=off go test -run TestAtomicLongVersionExhaustionIsReported` | 同上，回绕后 CAS 写成功 | **BUG → 已修** |
| 6 | AtomicLong 值溢出 | 读 `AddAndGet` 源码 | `next := value + delta` 无溢出检查；`int` 在 64 位机上溢出会静默回绕 | **已知边界，未修（见遗留）** |
| 7 | Queue / DelayedQueue | `GOWORK=off go test -run TestQueue`（T5 跨后端语义套件 + `t2_queue_regression_test.go`） | 领/还/完成全部走 `snapshotClaim` 复核（`queue_record.go:372`）：抢到租约后重读记录，`Held && OwnerId==owner` 才交付，否则丢弃。存储报错时返回错误而非交付陈旧数据 | 判定正确，无缺陷 |
| 8 | Queue 的 `dropClaim` | `queue_record.go:392` | 归还失败时 `_ = UnLock`，但抢到的记录本身仍是"已领"状态，残留由租约过期兜底 | 可接受（有兜底） |
| 9 | OnceTask | `once.go:109`、`:123` | `Inspect` 只在 `ErrLockNotFound` 时继续，其他错误原样返回；`GetFencingToken` 失败会先 `UnLock` 再返回错误 | 判定正确，无缺陷 |
| 10 | LeaderElector | `leader.go:200` 起 | `Resign` 释放失败置 `uncertain` 并关 `lostCh`，不谎报成功；supervisor 一次失败即停并 `markLost` | 判定正确，无缺陷 |
| 11 | CompositeLock | `composite.go:86`、`:117` | 获取中途失败按逆序回滚，回滚 `UnLock` 错误被忽略，但回滚失败意味着底层可能仍持锁——由租约过期兜底；已释放后再 `Release` 返回 `ErrLockNotFound` | 可接受（有兜底） |
| 12 | Semaphore 许可续租失败 | `semaphore.go` `startSupervisor` | 续租一次失败即退出循环并 `markLost`，`Lost()` 关闭——不吞错 | 判定正确，无缺陷 |
| 13 | 演示二：限流器拒不转录 | `GOWORK=off go test -run TestRateLimiter` | `state.tokens < n` 时 `_ = r.commit(...)` 忽略写回错误后返回 `ErrNoTokens`——把"额度不足"与"写回失败"混为一谈 | **未修：影响面小（下次读会重算），但与"不吞错"原则不符（见遗留）** |

## 二、修复内容

### 1. 可过期许可必须续租（`semaphore.go`）

`tryAcquire` 里两种许可都启动 `startSupervisor()`；`PermitTTL > 0` 时再叠加
`startExpiryWatcher(ttl)`。`startExpiryWatcher` 到点先关 `done`（停续租）再
`UnLock`，保证过期语义不被续租破坏。

- 复现前：`TestExpirablePermitKeepsLeaseUntilTTL` 报「同一个 slot 上出现了两个持有者」。
- 修复后：同用例通过；追加断言「TTL 到期后 slot 可被抢占，且 `Permit.TTL` 报错」
  确认续租没有把过期语义续没了。
- 既有 6 条 `TestExpirableSemaphore*` 全部保持通过。

### 2. CAS 重试尊重 ctx 并有退避（`retry_gate.go` + `rate_limiter.go` + `atomic_long.go`）

新增进程内退避状态 `retryPause`：每轮循环开头 `retryGate(ctx, &pause)`（ctx 到期立即返回；
连续冲突时指数退避，基准 200µs、封顶 25ms、±25% 抖动），冲突时 `retryBump`，
成功后 `retryDone` 清零。

- 修复前：100ms 预算内 660 万次重试且不返回。
- 修复后：100ms 预算下重试次数被断言压在 2000 次以内，返回 `context.DeadlineExceeded`。

### 3. 版本号耗尽不再回绕（`rate_limiter.go` / `atomic_long.go` 改用 `bumpVersion`）

`bumpVersion` 在 `Version == MaxUint64` 时返回 `storage_lock.ErrVersionExhausted`，
与核心库 `nextVersion`（`go-storage-lock/storage_lock_lease.go:232`）一致。

- 修复前：预置 Version=MaxUint64 后 `TryAcquire` / `IncrementAndGet` 返回 nil（写成功，版本回绕成 1）。
- 修复后：返回 `ErrVersionExhausted`，且记录版本保持 MaxUint64 不动。

## 三、验证

```
cd go-storage-lock-coordination
GOWORK=off go vet ./...                          # 无输出
GOWORK=off go test -count=1 ./...                # ok  github.com/storage-lock/go-storage-lock-coordination  47.350s
```

新增用例：

- `t2_permit_lease_test.go`：`TestExpirablePermitKeepsLeaseUntilTTL`
- `t2_cas_retry_test.go`：`TestRateLimiterCASRetryHonorsContext`、`TestAtomicLongCASRetryHonorsContext`
- `t2_version_exhaustion_test.go`：`TestRateLimiterVersionExhaustionIsReported`、`TestAtomicLongVersionExhaustionIsReported`

## 四、遗留

1. **AtomicLong 值溢出**：`value + delta` 未检查 `int` 溢出，跨过 `MaxInt64`/`MinInt64` 会静默回绕。
   属于边界场景（需要 2^63 次自增或一次超大 delta），单独任务处理。
2. **限流器额度不足时的写回错误被忽略**（`rate_limiter.go:112`）：`_ = r.commit(...)`
   后返回 `ErrNoTokens`，无法区分"真没额度"与"写回失败/记录已变"。修复需要改动
   `TryAcquire` 的返回契约（调用方现有判断会发生行为变化），留待单独评估。
3. **`dropClaim` / 回滚路径忽略 `UnLock` 错误**：均以租约过期兜底，未观察到"永久卡住"。
   若后续要为"释放失败"提供可观测信号，应统一接入指标而非逐个改返回值。

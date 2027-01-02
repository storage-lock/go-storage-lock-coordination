package coordination

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// retryPause 是 CAS 冲突重试用的进程内退避状态。
//
// 为什么需要它：限流器 / 原子计数器的写路径是 `for { 读 → 条件写 → 冲突就再来 }`。
// 存储一旦进入"持续版本冲突"的故障态（抖动、热点写、后端限速），这个循环
// 没有任何间隔地把请求打回后端——实测 3 秒重试 640 万次，既拿不回控制权，
// 又把故障后端压得更死。这里给重试加一个次数越滚越大的短退避（封顶 25ms），
// 并让 ctx 到期能真正中断循环。
type retryPause struct {
	mu     sync.Mutex
	fails  int // 连续冲突次数；成功后清零
}

const (
	retryPauseBase = 200 * time.Microsecond
	retryPauseMax  = 25 * time.Millisecond
)

// retryGate 在每轮重试循环开头调用：ctx 已到期就立即返回，否则按连续冲突
// 次数插入一小段带抖动的退避。成功路径由 retryDone 清零。
func retryGate(ctx context.Context, p *retryPause) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	fails := p.fails
	p.mu.Unlock()
	if fails == 0 {
		return nil
	}
	delay := retryPauseBase
	for i := 1; i < fails && delay < retryPauseMax; i++ {
		delay *= 2
	}
	if delay > retryPauseMax {
		delay = retryPauseMax
	}
	// 抖动 ±25%，避免多个调用方在故障恢复瞬间同时打回存储。
	delay = delay/2 + time.Duration(rand.Int64N(int64(delay)))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// retryBump 在遇到可重试冲突时调用，递增退避档位。
func retryBump(p *retryPause) {
	p.mu.Lock()
	if p.fails < 16 {
		p.fails++
	}
	p.mu.Unlock()
}

// retryDone 在写成功后调用，清空退避档位。
func retryDone(p *retryPause) {
	p.mu.Lock()
	p.fails = 0
	p.mu.Unlock()
}

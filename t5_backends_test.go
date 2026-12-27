package coordination

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	leveldb_storage "github.com/storage-lock/go-leveldb-storage"
	memory_storage "github.com/storage-lock/go-memory-storage"
	redis_storage "github.com/storage-lock/go-redis-storage"
	storage "github.com/storage-lock/go-storage"
)

// T5 要求同一组语义用例至少在 memory + 一个持久介质上跑。
// 这里注册三个后端：
//   - memory：进程内 map，基线
//   - leveldb：嵌入式持久介质，无外部服务、纯 Go、CI 默认可跑
//   - redis：网络型持久介质，需要 STORAGE_LOCK_REDIS_URI（未配置时跳过）
//
// 之所以选 leveldb + redis：一个走嵌入式 LSM 的读-校验-写 CAS 语义，
// 一个走 Lua 脚本的 CAS 语义，两者与 memory 的差异足够代表"真实后端"的两类实现。
//
// 候选里也考虑过 go-filesystem-storage（同为文件型持久介质），但它要求 lockId
// 不含路径分隔符，而 coordination 的 Semaphore slot（"<ns>/permit/0"）、
// LeaderElector owner（"<owner>/<seq>/<session>"）本身就含 "/"——这组用例会直接把
// "文件系统存储 + 部分原语不可用"这个真实缺口暴露出来。该冲突需要单独的兼容性
// 修复（文件系统侧对 lockId 做转义编码），不塞进本轮语义测试任务里。
// （sqlite3 曾作为候选，但 go-sqlite3-storage 需要外部注册驱动——CGO mattn 或
// modernc.org/sqlite——测试包不能自带，会让这组语义用例在所有机器上直接红，
// 因此换成同样持久、但零依赖的文件系统存储。）
func init() {
	t5SemanticsBackends = append(t5SemanticsBackends,
		t5Backend{
			name: "memory",
			store: func(t *testing.T) storage.Storage {
				return memory_storage.NewMemoryStorage()
			},
		},
		t5Backend{
			name: "leveldb",
			store: func(t *testing.T) storage.Storage {
				t.Helper()
				ctx := context.Background()
				options := leveldb_storage.NewLevelDBStorageOptionsWithPath(t.TempDir() + "/db")
				s, err := leveldb_storage.NewLevelDBStorage(ctx, options)
				if err != nil {
					t.Fatalf("open leveldb: %v", err)
				}
				if err := s.Init(ctx); err != nil {
					t.Fatalf("leveldb init: %v", err)
				}
				return s
			},
		},
		t5Backend{
			name: "redis",
			store: func(t *testing.T) storage.Storage {
				t.Helper()
				uri := os.Getenv("STORAGE_LOCK_REDIS_URI")
				if uri == "" {
					uri = "redis://localhost:16379"
				}
				// 每次运行用独立 key 前缀：Redis 上的记录会跨进程残留，
				// 若前缀只由 t.Name() 决定，上一轮跑完的 once-task done 标记和
				// atomic 计数会让下一轮一上来就拿到 ErrTaskAlreadyRan / 计数翻倍
				// （T5 首轮实测：AtomicLong 期望 80 得到 160、240）。
				prefix := fmt.Sprintf("t5-semantics-%d-%s", time.Now().UnixNano(), t.Name())
				s, err := redis_storage.NewRedisStorage(context.Background(),
					redis_storage.NewRedisStorageOptionsWithURI(uri).SetKeyPrefix(prefix))
				if err != nil {
					t.Skipf("redis unavailable (%s): %v", uri, err)
				}
				return s
			},
		},
	)
}

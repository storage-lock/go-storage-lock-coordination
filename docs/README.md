# 文档索引

## audits

- [2027-01-02 协调层异常路径审计：队列/信号量/限流在存储故障下的语义](audits/2027-01-02-coordination-failure-paths.md)
  —— 13 条场景逐条给出复现命令、修复前现状与判定；修复了可过期许可不续租（互斥失效）、CAS 重试不尊重 ctx 且无退避（100ms 重试 660 万次）、版本号耗尽回绕三项；含 3 条遗留。

## 长期文档约定

- 过程性产物（report/retro/review/handoff）留在 `.vibe-anchor/goal/sessions/<sid>/`，不进仓库。
- 要进仓库的长期文档放 `docs/<类别>/YYYY-MM-DD-<slug>.md`，类别为
  `plans/audits/design/ops/guides/notes/archive`；`docs/` 根只放本索引，禁止平铺。

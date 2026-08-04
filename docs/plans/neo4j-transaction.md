# Neo4j Storage 未实现事务特性继续实现计划

> 基线（2026-07-29）：`docs/plans/neo4j-transactions.md` 中阶段 1-5 已完成。
> Rust RAII transaction API、自动提交、跨语句 read-your-writes、rollback-only、Drop
> rollback、journal v3、明确的 durable commit outcome、崩溃恢复、两种 record format 的
> Neo4j 互操作，以及交互式 console 的 `:begin`/`:commit`/`:rollback` 均已实现。
> 本文只安排代码中仍未实现的事务能力，不重复已有工作。
>
> 实现进度（2026-07-29）：阶段 A-D 已实现。ID generator 现在一次生成 reuse/free
> 合并 patch，并允许本事务新增的 high ID 在同一事务释放；node、relationship、property、dynamic
> string/array/label 的 create-then-delete 和 grow-then-shrink 已有自动化测试。stdin script 已支持
> 显式事务边界、失败/EOF 回滚和带行号的状态错误。Rust transaction API 已支持显式 savepoint、
> 失败恢复、release 与跨事务 token 校验。transaction options 支持 timeout/deadline、跨线程
> cancellation token、直接 cancel，以及按 mutation/query/savepoint/commit 边界检查的 workspace
> bytes/records 预算；writable transaction 在 clone 前预检并计入 base snapshot，savepoint 预算包含
> 两种 storage mode 的 handle entry，以及 writable checkpoint fixed state、current graph view 与
> copied base snapshot 的保守估算。ID generator header 与 lifecycle 检查只读取 metadata、state
> header 和选中的 8 KiB root page，不再把整个（可能很大或 sparse 的）`.id` 文件载入内存。
> writable open、recovery reload 与 post-commit cache refresh 都同时校验 range layout identifier 和
> selected root，因此纯 append allocation 也不能绕过 range key/high-ID bitset 完整性检查；选中
> header 的 `numUnusedIds` 还必须与 root 中的 COMMIT bit 数量一致，REUSE/RESERVED bit 只决定
> unused ID 当前是否可领取；state 的 `rootId` 不能超过 `lastId`。
> counts/degree GB+Tree 的 lookup、校验与 update preparation 同样只读取 metadata、state 和选中的
> 8 KiB root page；root ID 不得超过 `last_id`，leaf key 必须按 Neo4j signed byte/long/int comparator
> 唯一且严格递增，update 仍通过文件 metadata 严格校验 `last_id` 对应的逻辑长度。
> clean-shutdown checkpoint 校验先检查逻辑文件长度的 record alignment，再定点读取和校验最后一个
> 232-byte record，不再按 checkpoint history 大小分配内存；同时拒绝非目标 Neo4j 5.x kernel
> version，以及落在 128-byte transaction log header 内的 checkpoint offset。
> `aligned-1.1` 与 `standard-1.1` 真实 Neo4j fixture 的全部 ignored interop
> tests、Neo4j reopen query、dense relationship group，以及启用 property-owner 检查的 full
> consistency checker 验收均已通过。
>
> Update (2026-07-31): in-process MVCC is implemented. Writable `Graph`
> sessions share one coordinator per canonical database path, retain stable
> transaction snapshots, and validate immutable fixed-record before images
> before rebasing disjoint stale writes. Shared storage dependencies retain
> database-version first-committer-wins validation.

## 1. 当前缺口

### 1.1 已处理的高优先级正确性缺口

`TransactionWorkspace` 已能跨语句累积最终 record image，但 allocation/free 仍分别用计数、
`reused_*` 和 `freed_*` 集合表达。这使下列合法的事务内生命周期无法归一化：

- 创建 node 后在同一事务删除或 `DETACH DELETE`；
- 创建 relationship 后在同一事务删除；
- 使用 free ID 创建 entity 后，在同一事务再次删除；
- 创建带 property/dynamic string/dynamic array/dynamic label chain 的 entity 后删除；
- dynamic string、array 或 label chain 在同一事务先扩展再缩短或替换；
- 同一 store 在一个事务内既领取 free ID 又释放 ID。

这些路径此前在 `src/neo4j_storage/writable.rs` 中返回 `UnsupportedWriteQuery`，commit 也会全局
拒绝任一 store 同时出现 reuse 和 free。阶段 A 已移除这些事务范围限制；跨属性类型替换等通用
writable-storage 限制仍不属于事务生命周期问题。

### 1.2 已处理的 CLI/script 缺口

交互式 REPL 和 stdin script 现在共用事务命令解析。script 中独立成行的
`:begin`/`:commit`/`:rollback` 可以声明事务边界；事务外语句仍逐条自动提交，事务内 query 失败或
带 active transaction 到达 EOF 时会回滚并返回失败。

### 1.3 API 能力与剩余缺口

- statement savepoint 已支持显式创建、回滚、释放和失败恢复；未创建 savepoint 时仍保持
  rollback-only 语义；
- timeout 与 cancellation 是 cooperative control；executor 在 entity access、scan/expansion、
  unwind、expression/projection、DISTINCT materialization、UNION deduplication、aggregate grouping/row scan、
  `WITH` row projection/filtering、ordering comparison、path cycle detection、read/write-side label/type matching、MERGE scan、
  membership scan、有界 collection generation（含 SKIP/LIMIT expression）、path assembly、
  subquery row merge 与 write-result projection 中检查；
- workspace 预算计量 staged payload、writable transaction base snapshot 和 savepoint copies，
  包含 tree-backed collection 的保守 per-entry overhead，但不包含 spare capacity 或 allocator
  bookkeeping；
- staged record map 支持可配置 threshold 的 checksum-protected workspace spill；working graph
  view、生命周期集合、count delta 与有序 spill index 仍驻留内存；
- commit journal 使用固定大小 buffer 增量编码并计算 checksum，不再额外物化完整 journal byte vector；
- commit 按 key 顺序消费 record map，将 before/after image 写入同目录匿名 ChangeSet backing，并随
  遍历释放 resident value 与 spill index；journal 发布并完成目录 sync 后，ChangeSet 重绑定到
  durable journal offset，apply/verify 每次只读取一个 record/page image；
- 不生成 Neo4j 原生 transaction log，不支持 replication、CDC、online backup；
- In-process writable graphs now share an MVCC coordinator. Transactions use
  stable snapshots and record before-image validation; fixed records and
  in-place dynamic string/array chains can rebase, while counts, relationship
  group degree deltas, and pure ID reclamation merge from their latest roots
  after entity validation. High-water allocation and dynamic resize may rebase
  through their physical record dependencies; ID reuse may rebase after exact
  free-list selection validation, and token changes validate both token/name
  records and reusable-token selection.
  Cross-process writable coordination remains unsupported.

## 2. 范围与优先级

继续实现按以下顺序推进：

1. **P0（已完成）：工作集生命周期归一化。** 实际 Neo4j fixture 上的 dense group、upstream
   reopen 与 consistency checker 验收均已通过。
2. **P0（已完成）：stdin script 事务边界。** 复用现有公开 API，不改变存储协议。
3. **P1（已完成）：statement savepoint 与失败恢复。** 保留当前默认 rollback-only 语义，只在调用方明确
   创建 savepoint 后允许恢复。
4. **P1（已完成）：deadline、取消和资源预算。** 先做确定性的内存上限，再评估 spill。
5. **P2（已实现，保持 opt-in）：workspace spill。** record image 支持有序临时文件冷层、独立大小
   上限、savepoint 和崩溃遗留清理，并提供独立进程的 RSS/spill-size benchmark harness。200 个
   4 KiB dynamic-chain 更新的 aligned fixture 数据表明 256 KiB threshold 以约 27.9% 总耗时换取
   约 7.8% RSS delta 降幅，因此不默认启用；生产 workload 仍需单独测量。
6. **Research: native Neo4j logs and cross-process concurrency.** In-process
   Fixed-record MVCC is implemented; native logs, online Neo4j sharing, and
   finer-grained shared-structure merging still require separate design
   reviews.

真正的嵌套事务不实现。需要组合调用时，用 savepoint 表达内层回滚边界。transaction 仍不跨
`Graph`、线程或进程传递。

## 3. 阶段 A：工作集生命周期归一化

### A1. 引入 per-store allocation ledger

实现时采用了兼容现有 workspace 字段的较小改动：保留 `allocated_*`、`reused_*`、`freed_*`，在
commit 前通过单个 ID generator transaction update 归一化三者，而没有立即引入下面的 per-ID
enum。该实现已经覆盖当前语义；只有后续需要取消尾部 high-water allocation 或 savepoint 增量
undo log 时，再按下面的数据结构继续重构。

在 `src/neo4j_storage/writable.rs` 中把相互独立的 `allocated_*`、`reused_*`、`freed_*` 状态收敛
为每个 store 一份 allocation ledger。每个 ID 至少记录：

```rust,ignore
enum AllocationOrigin {
    ExistingLive,
    ReusedFree,
    Appended,
}

enum AllocationState {
    Live,
    Freed,
    Cancelled,
}

struct AllocationEntry {
    origin: AllocationOrigin,
    state: AllocationState,
}
```

ledger 必须覆盖 node、relationship、relationship group、property、dynamic string、dynamic
array 和 dynamic label store。token/name store 首期保持只创建不删除；如果一次 create-then-delete
首次引入 token，entity 和 counts 的净变化为零，但 token 可以随事务提交并保留。这与当前 token
不可回收的模型一致，也避免把 token 生命周期错误地绑定到单个 entity。

### A2. 定义归一化规则

在生成 `ChangeSet` 前统一调用 `normalize_workspace()`，不要让各 mutation helper 各自猜测最终
ID generator 操作：

- `ExistingLive -> Freed`：写 unused record，并向 ID generator 发布 free；
- `ReusedFree -> Live`：写最终 record，并从 free set 领取 ID；
- `ReusedFree -> Cancelled`：丢弃 record patch，ID generator 保持事务前状态；
- `Appended -> Live`：保留连续 append 和 high ID 更新；
- `Appended -> Cancelled`：优先回退连续尾部 high-water mark；中间空洞编码为 unused record，并
  在同一个 ID generator 更新中登记为 free；
- 同一 record 多次修改只保留最终 after-image；最终与 before-image 相同的 overwrite 被删除；
- counts/degree delta 为零时删除；所有引用检查在取消记录和尾部压缩后执行；
- dynamic chain 缩短时，base record 正常 free，新领取的 free ID 取消领取，新 append 的尾部取消
  append；保留的 chain 重新编码 next 指针。

将 ID generator 的“take free”和“mark free”准备函数扩展为一次接受最终领取集与释放集，并生成
一个不重叠的 root-page/header patch。删除 commit 中笼统的“reuse 与 free 不能共存”校验，改为
验证 ledger 中同一 ID 只有一个最终状态。

### A3. 调整 mutation helper

修改 property/dynamic/label deletion、`delete_node`、`delete_relationship` 和
`detach_delete_node`：

- 从 working view 与 ledger 读取 record provenance，不再用 `id >= high_id` 推断并拒绝；
- 删除 entity 时递归取消或释放其 property/dynamic records；
- create-then-delete relationship 必须还原两端 sparse chain 或 dense group/degree 的净变化；
- create-then-detach-delete 必须先消除本事务创建的 relationships，再消除 node；
- 每次状态转换先校验，失败不能留下半更新的 workspace。复杂 helper 应先构造 mutation plan，
  校验通过后再一次应用到 working view 和 ledger。

### A4. 测试与验收

在 `src/neo4j_storage/writable.rs` 单元测试和 `tests/neo4j_storage_interop.rs` 增加矩阵：

- append-ID 与 reused-ID 两种来源分别执行 node/relationship create -> update -> delete；
- 带 inline property、dynamic string、dynamic array、inline label、dynamic label 的 create -> delete；
- dynamic chain grow -> shrink、grow -> inline、grow -> replace、grow -> entity delete；
- sparse relationship、self-relationship、dense group 的 create -> delete 与 detach delete；
- 同一 store 同时出现有效 reuse、有效 free、cancelled reuse 和 cancelled append；
- commit、explicit rollback、Drop rollback 和 commit 后 reopen；
- `standard-1.1`、`aligned-1.1` 均由 Neo4j query 和 full consistency checker 验证。

验收标准：上述组合不再返回事务范围的 `UnsupportedWriteQuery`；最终 journal patch 无重叠且顺序
确定；ID header/free set、counts、degree、chain 和 working view 与 reopen 后结果一致。事务 journal
格式保持 v3；现有故障恢复注入测试必须全部通过。

## 4. 阶段 B：stdin script 显式事务

状态：已完成。console 与 script 共用 `ShellCommand`；script parser 生成带 source line 的 query 与
directive item，执行器覆盖自动提交、显式 commit/rollback、错误/EOF 回滚及非法状态转换。unit 与
真实 binary stdin 集成测试已覆盖这些路径，`examples/user-friends/graph.cyp` 提供原子导入示例。

### B1. 共享命令模型与解析器

把 `ShellCommand` 和事务命令识别从 `src/console.rs` 提取为 console/script 共用的内部模块。
stdin script 初期支持与 REPL 一致的行级命令：

```text
:begin
CREATE (:Person {name: 'Alice'});
MATCH (n:Person) SET n.active = true;
:commit
```

事务控制是 shell/script directive，不交给 openCypher parser。暂不接受裸
`BEGIN;`/`COMMIT;`/`ROLLBACK;`，避免伪装成已支持的 openCypher 语法。directive 仅在引号、反引号
和注释之外，且当前 query buffer 为空时识别。

### B2. 用状态机执行 script

将 `split_cypher_statements` 改为产生带 source location 的 `ScriptItem::{Query, Command}`，并让
`execute_cypher_script` 维护 `AutoCommit`/`InTransaction(Transaction)` 状态：

- transaction 外 query 保持逐语句自动提交；
- `:begin` 后的 query 全部走 `Transaction::query`；
- transaction 内 query 失败时立即终止脚本，Drop transaction 完成 rollback；
- EOF 时仍有 active transaction：rollback，并返回包含 `source` 与起始行的明确错误；
- transaction 外 `:commit`/`:rollback`、transaction 内重复 `:begin` 返回结构化状态错误；
- commit 成功后才继续执行后续 auto-commit item；commit outcome 不做 CLI 层二次推断。

### B3. 测试与验收

在 `src/main.rs` 增加 commit、rollback、失败自动 rollback、EOF rollback、非法命令顺序、directive
出现在字符串/注释中、多行 query 和准确 source line 的测试。增加一次真实 binary stdin 集成
测试，验证进程退出码和 reopen 后状态。

验收标准：同一带事务边界的 script 在 pipe 和 REPL 中得到相同结果；没有 directive 的现有脚本
行为不变；文档和 `examples/user-friends` 增加 script 示例。

## 5. 阶段 C：statement savepoint

状态：已完成。`Transaction` 持有 opaque `Savepoint` token 和 backend checkpoint；writable checkpoint
完整复制 working `Neo4jStorage` 与 `TransactionWorkspace`，不产生磁盘 I/O。`rollback_to` 可将失败
状态恢复为 active，并丢弃更新的 checkpoint；release、跨事务、已释放与已丢弃 token 均有测试。
默认未创建 savepoint 时的 rollback-only 语义保持不变。

### C1. 内部 checkpoint

先实现 transaction-owned `StatementCheckpoint`，包含 working `Neo4jStorage` view、allocation
ledger、record maps、counts/degree delta 和 token allocation 状态。创建 checkpoint 时不接触磁盘，
回滚 checkpoint 后不能遗留 ID、record 或引用。

每次 `Transaction::query` 仍不自动保留可恢复副本。只有存在用户 savepoint 时，失败事务才允许
通过 `rollback_to` 恢复；没有 savepoint 时继续保持当前 rollback-only 行为。

### C2. 公开 API

建议增加不携带 graph 引用的 opaque ID：

```rust,ignore
let mut tx = graph.transaction()?;
let savepoint = tx.savepoint()?;
if tx.query(query, params).is_err() {
    tx.rollback_to(savepoint)?;
}
tx.commit()?;
```

`rollback_to` 丢弃该 savepoint 之后创建的 savepoint，并把 handle/backend 状态从 `Failed` 恢复为
`Active`；`release_savepoint` 只释放 checkpoint，不改变数据。savepoint ID 必须绑定创建它的
transaction，禁止跨 transaction、释放后复用和 rollback 到未来 savepoint。真正的 nested
transaction API 不增加。

### C3. 测试与验收

覆盖 parse、plan、execute 和 storage mutation 中途失败后的 `rollback_to`，以及多层 savepoint、
release、无效 ID、rollback 后继续读写、最终 commit/rollback/Drop。对每类 record 和 allocation
至少覆盖一次 checkpoint 后创建、修改、删除。

验收标准：rollback 到 savepoint 后的 working view 和最终磁盘状态等于从未执行被撤销语句；默认
无 savepoint 的错误语义不变。

## 6. 阶段 D：deadline、取消与资源预算

状态：已完成。`TransactionOptions` 支持 timeout、deadline、workspace bytes/records、独立 spill/journal
上限与可跨线程触发的
`CancellationToken`，handle 也支持直接 `cancel`。控制在 query 前后、executor 有界批次和 commit
进入 durable path 前检查；workspace 在每个 writable mutation、query、savepoint copy 与 commit 前
检查。超过限制保持明确错误类型并进入 rollback-only，resource failure 可通过更早的 savepoint
恢复。savepoint 在 clone 前计入 staged workspace、current graph view 与 copied base snapshot，精确边界
与差一边界均有测试。commit durable path 开始后不再检查控制条件。

### D1. 配置与错误

增加 `Graph::transaction_with_options(TransactionOptions)`，至少支持：

- `deadline` 或 `timeout`；
- `max_workspace_bytes`；
- `max_records`/`max_patches`。
- `max_spill_bytes` 与 `max_journal_bytes`。

增加明确的 `TransactionErrorKind::{TimedOut, Cancelled, ResourceLimit}`。达到任一条件后 transaction
进入 rollback-only；检查必须发生在 query 开始、executor 的有界批次、mutation helper 分配前和
commit normalization 前。durable commit point 之后不再报告 timeout/cancelled，仍按实际
`DurableCommitOutcome` 返回。

transaction 当前不是 `Send`，第一版主动取消只需同线程 `Transaction::cancel()` 和可注入的
`CancellationToken` 检查接口；若未来需要跨线程取消，应只让 token 可跨线程，不能因此让
`Transaction` 自动变成 `Send`。

### D2. 工作集计量

实现在每个 mutation、query、savepoint 和 commit 边界重新计算 record image、chain ID、
lifecycle entry、count delta、base snapshot 和 checkpoint 的估算大小，因而会在 journal 编码前
确定性拒绝超限操作，而不维护另一份可能失配的增量缓存。计量使用 checked arithmetic，
并把 read-only/writable savepoint 的 handle entry 及 writable checkpoint 复制成本算入预算。
现有 journal 1 GiB/1,000,000 patch 限制继续作为最终安全边界。

验收标准：每个检查点都能确定性触发并完整 rollback；边界值无 off-by-one；timeout/cancel 与
commit marker 竞态不会产生模糊结果。

## 7. 阶段 E：可选的大事务 spill

状态：已实现并保持 opt-in。workspace record map spill 与 journal-backed ChangeSet 分别限制 mutation
阶段和 commit 阶段的 resident record image；working graph view、lifecycle/count 集合及有序 spill
index 仍驻留内存。

- record map 使用有序、校验和保护的临时 workspace file 保存冷数据，热 working view 仍能提供
  read-your-writes；
- spill file 必须位于数据库私有 transaction 目录，以 transaction ID 命名并用 `create_new` 创建；
- spill 不是 commit journal，不能在 store patch 前被解释为已提交状态；
- commit 将内存与 spill 内容流式归一化为一个 journal，before/after image 先进入同目录匿名 backing，
  journal 发布并完成目录 sync 后重绑定到 journal offset，仍只有一个 durable commit marker；
- rollback/Drop 尽力删除 spill；进程崩溃遗留的 spill 在拿到 database lock 后按严格命名和 header
  校验清理，不能跟随 symlink 或删除未知文件；
- 为 spill 大小、总 workspace 大小和 journal 大小分别设置上限。

验收标准：强制极小 spill threshold 时，阶段 A-C 的全部语义和故障恢复矩阵不变；内存峰值有
可重复 benchmark；任何 spill 故障都发生在 store I/O 前并导致确定 rollback。

## 8. 长期研究门槛

### 8.1 Neo4j 原生 transaction log

先对 `vendors/neo4j` 中当前目标 Neo4j 版本的 command serialization、kernel version、append index、
transaction ID/checksum、checkpoint、metadata store 和 recovery protocol 做独立原型。只有原型能被
Neo4j recovery、query、full consistency checker 和 transaction-log tooling 一致接受后，才决定
是替换 littlegraph journal 还是做双写；不能在现有 journal 上简单追加“兼容日志”。

### 8.2 MVCC and concurrent writers

In-process MVCC is implemented with one coordinator per canonical database
path. Writable sessions share the OS database lock, retain cloned committed
snapshots, serialize durable commits, and reject a stale write transaction with
`TransactionErrorKind::Conflict` when a fixed-record before image changed or a
reusable-ID selection no longer matches. Disjoint stale record patches,
including in-place dynamic string and array chains, are validated under the
commit lock, journaled against the current store, and followed by a complete
session reload. High-water allocation, dynamic resize, pure ID reclamation,
tokens, counts, and dense relationship degree deltas may rebase after their
fixed records validate. ID and token reuse additionally validate that the latest
free list selects the same IDs.

Cross-process writable coordination, shared-structure conflict merging, and
sharing with a running Neo4j process remain out of scope. Those require a
durable version source plus validation that covers ID reuse, counts trees,
schema locks, and crash recovery.

## 9. 统一验证与完成定义

每个交付阶段至少运行：

```bash
cargo test --all-targets
cargo fmt --check
cargo clippy --all-targets -- -D warnings
git diff --check
```

涉及 record lifecycle、ID generator 或 journal 的阶段还必须运行两种 format 的 Neo4j fixture
互操作测试与 full consistency checker；涉及 commit 路径的改动必须重跑 marker 前后全部故障注入
和进程退出恢复测试。

本继续计划的近期交付在以下条件满足后完成：

- 阶段 A 中所有 create/update/delete、reuse/free 和 dynamic chain 组合均可原子 commit/rollback；
- stdin script 可以声明并可靠执行显式事务边界；
- savepoint 能从失败语句恢复，且默认 rollback-only 兼容性不变；
- timeout、取消、workspace 预算均在 durable commit point 前产生确定 rollback；
- documentation distinguishes supported in-process MVCC and optional spill
  from native logs and cross-process concurrency that still require research;
- Rust tests、故障恢复测试、Neo4j query 与 consistency checker 全部通过。

Native Neo4j transaction logs, cross-process concurrency, and fine-grained
conflict merging are not near-term completion requirements. They remain gated
on workload evidence and independent design review.

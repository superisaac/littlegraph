# Neo4j Storage 事务管理计划

> 实现状态（2026-07-29）：首期阶段 1-5 已完成。公开 API、跨语句
> read-your-writes、rollback-only/Drop rollback、journal v3、崩溃恢复故障注入和两种
> record format 的 Neo4j 互操作验收均已落地。console/script 事务命令仍属于后续演进范围。

## 1. 背景

littlegraph 当前只使用 Neo4j record storage，并以离线、独占 writer 的方式修改数据库。
现有实现已经具备事务机制的两个基础层：

- `Graph::query` 对每条写语句自动调用 `begin_statement`、`commit_statement` 或
  `rollback_statement`；
- `Neo4jWritableStorage` 使用 `PendingStatement` 暂存 record、ID generator、counts 和
  degree 变更，并在提交时生成一个 `ChangeSet`；
- `neo4j_storage::transaction` 使用 before/after-image journal 原子写入多个 store file，
  writable open 时恢复未完成提交；
- writable graph 生命周期内持有 Neo4j `database_lock`，并要求数据库 checkpoint 位于
  transaction log 尾部。

当前能力只提供 statement 级自动提交。调用方不能把多次 `query` 放在同一个事务中，也不能
显式提交或回滚。`PendingStatement` 同时承担事务工作集、内存快照和磁盘提交输入，命名和生命
周期已经不适合扩展。

本文计划在不改变离线 record-store writer 定位的前提下，增加多语句显式事务，并强化已有
journal 的提交结果和故障恢复语义。

## 2. 目标

首期事务管理需要满足：

1. 保留现有 `Graph::query` 的单语句自动提交行为和兼容性。
2. 提供 Rust API 显式事务，一次事务可执行多条读写 query。
3. 事务内读取可以看到本事务之前语句产生的变更，即 read-your-writes。
4. 其他进程不能在 writable graph 存活期间访问该数据库；首期仍为单进程、单 writer。
5. 显式 `commit` 只生成并持久化一个 `ChangeSet`，所有 record、token、counts、degree 和 ID
   generator 变更一起提交。
6. 显式 `rollback`、事务对象未提交即销毁、语句执行失败都不能在磁盘留下变更。
7. 进程在提交任意阶段崩溃后，下一次 writable open 只能恢复到事务提交前或提交后状态。
8. 提交函数返回后，调用方可以明确判断事务是否提交，不能因为 journal 清理失败得到模糊结果。
9. 只读打开、现有 Cypher 执行和 Neo4j interoperability 不发生回归。

## 3. 首期非目标

- 不与运行中的 Neo4j 共享数据库，不实现跨进程 MVCC 或多个 writer。
- 不生成或回放 Neo4j 原生 transaction log，不承诺 cluster replication、CDC 或在线 backup。
- 不实现事务隔离级别选择；独占 writer 下固定提供单写者的 snapshot/read-your-writes 语义。
- 不实现嵌套事务、savepoint、部分回滚或失败后继续执行。
- 不解析 Cypher `BEGIN`、`COMMIT`、`ROLLBACK`。首期先提供 Rust API；console/script 支持单独排期。
- 不让事务跨 `Graph` 实例、线程或进程传递。
- 不在本计划中扩大 writable storage 支持的 record format、schema/index 或属性类型范围。

## 4. 事务语义

### 4.1 自动提交

`Graph::query` 保持现有语义：

- 只读语句直接读取当前已提交视图；
- 写语句隐式开始事务；
- 语句成功后提交，语句失败后回滚；
- 返回成功前，提交必须已经达到 durable commit point；
- 空写入事务不创建 journal。

自动提交和显式事务必须复用同一个内部事务执行路径，不能继续维护两套 begin/commit 逻辑。

### 4.2 显式事务

建议公开借用 `Graph` 的 RAII handle：

```rust,no_run
use littlegraph::{Graph, Params};

# fn run(mut graph: Graph) -> littlegraph::Result<()> {
let mut tx = graph.transaction()?;
tx.query("CREATE (n:Person {name: 'Alice'})", Params::new())?;
tx.query("MATCH (n:Person) SET n.active = true", Params::new())?;
tx.commit()?;
# Ok(())
# }
```

接口草案：

```rust,ignore
impl Graph {
    pub fn transaction(&mut self) -> Result<Transaction<'_>>;
}

impl Transaction<'_> {
    pub fn query(&mut self, query: &str, params: Params) -> Result<QueryResult>;
    pub fn commit(self) -> Result<()>;
    pub fn rollback(self) -> Result<()>;
}
```

`Transaction<'_>` 独占借用 `Graph`，通过 Rust 借用规则阻止事务活动期间绕过 handle 调用
`Graph::query`，也阻止同一个 graph 上开启第二个事务。`Transaction` 不实现 `Clone`，首期不声明
`Send`；如果自动 trait 推导得到 `Send`，需要根据底层文件锁和 graph 状态显式审查后再决定是否
允许。

只读 `Graph` 首期也允许创建事务，但只能执行只读 query；这样调用方无需根据 open mode 改变
控制流。只读事务的 commit/rollback 不触碰磁盘。

### 4.3 失败与关闭

事务状态定义为：

```text
Active -> Committing -> Committed
   |          |
   |          +-> RolledBack 或 Committed（由 durable marker 决定）
   +-> Failed -> RolledBack
   +-> RollingBack -> RolledBack
```

规则如下：

- parse、plan、execute 或 storage staging 任一步失败，将显式事务标记为 `Failed`；
- `Failed` 是 rollback-only，后续 `query` 和 `commit` 返回明确的 transaction-state 错误；
- `rollback` 在 `Active` 和 `Failed` 状态都可调用，并恢复事务开始时的内存视图；
- `Transaction` 在未 commit 时 `Drop`，执行内存回滚。由于正常执行阶段不写 store file，Drop
  不需要 I/O；若检测到残留 journal，只记录不可忽略的内部状态并让下一次 writable open 恢复；
- `commit` 和 `rollback` 消费 handle，结束后不能继续执行 query；
- 不支持在一次显式事务内从错误语句恢复。需要该能力时再引入 statement savepoint。

### 4.4 可见性与隔离

- 事务开始时保存已提交 `Neo4jStorage` 快照。
- 写操作继续更新 transaction-owned working view，因此同一事务后续 query 能看到新增、修改和
  删除的实体。
- 回滚用 base snapshot 恢复 view。
- writable graph 已持有数据库独占锁，不存在外部 writer，因此首期无需冲突检测或版本校验。
- 自动提交后的后续 query 看到新状态；未提交状态不能通过 `Graph` 的其他入口观察。

## 5. 内部设计

### 5.1 分离事务生命周期与变更工作集

将 `PendingStatement` 重命名并拆分为职责明确的结构：

```rust,ignore
struct TransactionWorkspace {
    base_snapshot: Neo4jStorage,
    changes: RecordChanges,
    allocations: AllocationChanges,
    counts: CountChanges,
    state: TransactionState,
}
```

其中：

- `RecordChanges` 保存当前 `PendingStatement` 中各 store 的 record map 和 dynamic chain IDs；
- `AllocationChanges` 保存 allocated/reused/freed IDs；
- `CountChanges` 保存 label、relationship count 和 relationship-group degree delta；
- `TransactionState` 至少包含 `Active`、`Failed` 和提交/回滚终态；
- `Neo4jWritableStorage` 的 `pending: Option<PendingStatement>` 改为
  `transaction: Option<TransactionWorkspace>`。

所有 staging helper 只允许在 `Active` workspace 上运行。需要统一一个 `active_transaction_mut()`
入口，替换当前散落的“no Neo4j statement transaction is active”检查。

### 5.2 Storage trait 边界

将 `WritableStorage` 的 statement 生命周期改成真正的 transaction 生命周期：

```rust,ignore
trait TransactionalStorage: StorageInterface {
    fn begin_transaction(&mut self) -> Result<()>;
    fn commit_transaction(&mut self) -> Result<()>;
    fn rollback_transaction(&mut self) -> Result<()>;
    fn mark_transaction_failed(&mut self, cause: &Error);
    fn transaction_state(&self) -> TransactionState;
}
```

具体 mutation 方法仍保留在 `WritableStorage`。可以让 `WritableStorage: TransactionalStorage`，
避免 API 层依赖 Neo4j 具体类型。只读事务由 `Graph`/backend 的轻量状态处理，不伪装成
`WritableStorage`。

`Graph` 内部新增统一的 `execute_in_transaction`：

- 自动提交 query：begin -> execute -> commit/rollback；
- 显式事务 query：只 execute，失败时 mark failed；
- query 的 parser/planner 错误也必须进入失败状态，不能只处理 storage error；
- `Transaction::commit`/`rollback` 调用 backend transaction 生命周期接口。

### 5.3 多语句工作集累积

显式事务内每条成功语句继续修改同一个 workspace：

- 同一 record 被多次修改时，map 中只保留最终 after-image；
- `base_snapshot` 和磁盘内容保持事务开始时状态，最终构造 `ChangeSet` 时读取一次 before-image；
- counts/degree 使用 checked addition 累积 delta，净变化为零时不生成 patch；
- append allocation 必须按 store 合并为单一连续 append patch，不能为同一个原始文件长度产生
  重叠 append patch；
- ID 分配必须基于 workspace 中已经领取和释放的集合，不能在后续语句重新选择同一个 free ID；
- 同一事务内“先创建后修改/删除”“先释放后再分配”需要显式定义并测试。首期可以继续拒绝同一
  事务内 reuse 与 free 同时发生，但错误文案和校验范围必须从 statement 改为 transaction；
- token、dynamic chain、relationship chain 和 dense group helper 必须从 working view 获取最新值，
  不能重新读取事务开始时的 record model。

提交前新增 workspace validation，集中检查 record patch 冲突、ID 集合互斥、append 连续性、
chain 引用、counts overflow 和空变更。验证失败时尚未发生磁盘 I/O。

### 5.4 磁盘提交

保留一个事务对应一个 littlegraph journal 的模型，提交顺序固定为：

1. 将 workspace 归一化为确定顺序的 `ChangeSet`。
2. 校验所有 patch，并验证 store identity 与事务开始时一致。
3. 以 `create_new` 创建 journal，写入 header、事务 ID、所有 before/after-images 和 checksum。
4. `fsync` journal，并 `fsync` database directory，保证 journal 文件名持久化。
5. 按稳定的 store/path/offset 顺序应用 patch；每个受影响文件完成后 `fsync`。
6. 在 journal 追加 commit marker 并 `fsync`。该 marker 是唯一 durable commit point。
7. 删除 journal，并 `fsync` database directory。
8. 将 transaction 状态置为 committed，保留 working view 作为新的已提交 view，并刷新发生变化的
   ID generator header/capacity cache。

需要将当前逐 patch 打开和 `fsync` 文件的实现优化为按文件分组，但正确性优先于性能。分组后仍
必须验证每个 offset 的当前内容匹配 before 或 after image，保证恢复幂等。

### 5.5 提交结果不能模糊

当前 `commit` 在 marker 落盘后若 journal 删除失败，可能返回错误，但磁盘事务已经提交。重构时
让低层返回结构化结果，例如：

```rust,ignore
enum DurableCommitOutcome {
    Committed,
    RolledBack(Error),
}
```

约束：

- commit marker 之前失败：应用 before-image 回滚，刷新内存 view，返回失败；
- commit marker 已持久化：事务已经成功，即使清理 journal 首次失败，也先执行/验证 committed
  recovery；验证成功后向上返回成功，不能报告“可能提交”；
- committed recovery 也失败：返回专门的 fatal storage/recovery error，并阻止当前
  `Neo4jWritableStorage` 继续接受事务；调用方必须关闭并重新打开；
- 不能用原始 commit error 覆盖 recovery error，两者需要保留 cause/context；
- recovery 返回发现的事务结果和是否清理 journal，而不只返回 `bool`。

### 5.6 恢复与打开顺序

writable open 继续遵循：获取 `database_lock` -> 恢复 littlegraph journal -> 验证 Neo4j clean
checkpoint -> 加载 storage 和 writable metadata。

恢复要求：

- 无 commit marker：应用 before-images 并恢复 append 前文件长度；
- 有 commit marker：验证 after-images，完成 journal 清理；
- journal header 校验 version、checksum、store identity、事务 ID、相对路径和 patch 数量/总大小；
- 对重复 patch、重叠区间、非连续 append、路径逃逸和异常文件长度拒绝恢复；
- 恢复在重复执行时结果相同；
- journal 创建和删除都同步父目录；
- recovery failure 不能继续打开 writable storage，也不能静默删除 journal。

本地 journal 仍不修改 Neo4j checkpoint/transaction log。数据库必须在 littlegraph 正常关闭，或
littlegraph journal 恢复完成后，才能交给 Neo4j 打开。

## 6. API 与错误类型

新增公开 `Transaction<'g>` 并从 `lib.rs` 导出。建议补充明确错误，而不是依赖字符串匹配：

- transaction already active；
- no active transaction；
- transaction is rollback-only；
- transaction already completed；
- commit recovery failed / storage poisoned。

可以先在 `Error` 增加带 `TransactionErrorKind` 的 variant；不要让公开 API 暴露内部
`PendingStatement` 或 journal 类型。

`Drop` 不能返回错误，因此事务正常执行期间必须坚持“提交前无磁盘写入”。如果未来引入 spill
file，需要单独设计 Drop 失败的观测与清理机制。

## 7. 实施阶段

### 阶段 1：状态机与现有自动提交重构

- 引入 `TransactionState`、`TransactionWorkspace` 和统一生命周期接口。
- 将 `PendingStatement` 字段按 record/allocation/counts 分组，不改变写入能力。
- 把 `Graph::query` 迁移到新的内部 begin/execute/commit/rollback 流程。
- 保持全部现有测试通过，磁盘格式和 journal version 暂不改变。

验收标准：现有单语句写入行为 byte-for-byte 不变；成功、执行失败和空写入分别覆盖 commit、
rollback 和 no-op 路径。

### 阶段 2：显式事务 API

- 增加 `Graph::transaction` 和 RAII `Transaction<'_>`。
- 支持显式事务内多条只读/写入 query 和 read-your-writes。
- 实现 rollback-only、显式 rollback 和 Drop rollback。
- 用借用关系阻止同一 graph 的嵌套事务和旁路 query。

验收标准：两个以上写语句只能一起提交或一起回滚；事务内可匹配前一语句创建的 node、
relationship 和 token；Drop 后 graph 恢复事务前视图并可继续使用。

### 阶段 3：工作集跨语句正确性

- 审计所有 writable operation 对 pending map、allocation counter 和 working view 的依赖。
- 合并同 record 多次更新及同 store append。
- 覆盖 create-then-update、create-then-delete、同属性多次 SET/REMOVE、dynamic chain 多次变化、
  sparse/dense relationship chain 连续变化、counts 净 delta 和 free-ID 边界。
- 将当前“same statement”限制和错误更新为事务范围。

验收标准：跨语句组合生成无重叠、确定顺序的单个 `ChangeSet`，重新打开 littlegraph 后结果与
事务内最终视图一致。

### 阶段 4：durable commit 与 recovery 强化

- journal 增加事务 ID，并视需要升级 version，保留旧 journal recovery 兼容。
- 创建 journal 后同步目录，按文件分组应用和同步 patch。
- 引入结构化 durable commit outcome 和 poisoned storage 状态。
- �� commit marker 前后所有 I/O 边界增加故障注入。

验收标准：每个注入点恢复后只有 before 或 after 状态；marker 后清理失败不会向调用方报告模糊
提交；无法确定/完成恢复时 storage 拒绝后续事务。

### 阶段 5：Neo4j 互操作验收与文档

- 在真实 `standard-1.1`、`aligned-1.1` fixture 上执行多语句 commit 和 rollback。
- littlegraph 关闭后由 Neo4j 重启查询最终状态并运行完整 consistency checker。
- 更新 `docs/neo4j-storage.md`，记录显式事务 API、失败状态、Drop 行为和离线限制。
- console/script 的 `BEGIN`/`COMMIT`/`ROLLBACK` 另建计划，不阻塞 Rust API 交付。

验收标准：真实 fixture 对 commit 可见、rollback 不可见，journal 已清理，Neo4j consistency
checker 通过。

## 8. 测试矩阵

### 8.1 API 与状态机

- 自动提交读、自动提交写、空写入。
- 显式只读事务、单写语句事务、多写语句事务、读写交错。
- 显式 commit、显式 rollback、Drop rollback。
- parse/plan/execute/storage 错误进入 rollback-only。
- failed transaction 拒绝 query/commit，仍允许 rollback。
- commit/rollback 后 handle 不能复用；借用约束用 compile-fail doctest 或 `trybuild` 验证。
- read-only graph 的事务拒绝写入且不创建 journal。

### 8.2 工作集组合

- 同 record 多次更新只产生一个最终 patch。
- 同一 store 多次 append 合并且 offset 连续。
- create -> match -> set，create -> relationship -> delete/detach delete。
- 新 token 在后续语句可见，rollback 后 token 和 ID header 均不存在。
- property/dynamic/label chain 扩展与缩短组合。
- sparse 与 dense relationship group、degree、counts 的净变化。
- ID allocate/reuse/free 组合及当前明确拒绝的边界。

### 8.3 故障恢复

至少在以下位置注入失败或模拟进程退出：

1. journal create 后、内容写完前；
2. journal 内容写完但首次 `fsync` 前后；
3. database directory sync 前后；
4. 每个 store file 首个、中间和最后 patch 前后；
5. store file `fsync` 前后；
6. commit marker 部分写入、完整写入和 `fsync` 前后；
7. journal remove 前后；
8. 最后一次 directory `fsync` 前后。

每个用例都验证恢复幂等、store identity、文件长度、所有 record/ID/counts 一致，以及错误 journal
不会被静默删除。

### 8.4 互操作

- littlegraph commit -> littlegraph reopen -> Neo4j query/checker。
- littlegraph rollback/Drop -> littlegraph reopen -> Neo4j query/checker。
- crash before marker -> recover before-image -> Neo4j checker。
- crash after marker -> recover after-image -> Neo4j checker。
- 两种 record format 和包含 dynamic property、dynamic label、sparse/dense relationship 的 fixture。

## 9. 完成定义

以下条件全部满足后，首期事务管理才算完成：

- `Graph::query` 自动提交无行为回归；
- 公共 RAII transaction API 可稳定执行多语句 commit/rollback；
- read-your-writes、rollback-only 和 Drop rollback 有自动化测试；
- 一个显式事务只产生一个 journal/`ChangeSet`，所有派生 store 更新原子提交；
- 所有提交故障点均证明恢复结果为完整 before 或完整 after 状态；
- durable marker 之后不存在对调用方可见的模糊提交结果；
- library、API、CLI 和 interoperability tests 通过；
- `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings` 和 `git diff --check` 通过；
- 真实 Neo4j fixture 重启读取和完整 consistency checker 通过；
- 用户文档准确说明离线单 writer、非 Neo4j 原生日志及不支持 savepoint 等边界。

## 10. 后续演进

首期完成后再分别评估：

1. statement savepoint，以及错误语句回滚后继续事务；
2. console/script 的显式事务命令；
3. transaction timeout、取消和资源限制；
4. 大事务 workspace spill 与 journal size 上限；
5. 生成 Neo4j 原生 transaction log/metadata 的可行性；
6. 多 reader、在线共享或多个 writer 所需的锁、MVCC 和冲突检测。

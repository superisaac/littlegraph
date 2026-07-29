# Neo4j 存储写操作实施计划

> 历史设计文档：本文早期内容包含内存 storage 后端。当前实现已移除该模式，所有图均
> 通过 Neo4j storage 打开；本文仅用于记录 writable Neo4j 的演进过程。

## 1. 背景

littlegraph 已经能够以只读方式打开 Neo4j Record Storage Engine 的
`standard-1.1` 和 `aligned-1.1` 数据库，并将节点、关系、token 和属性加载为查询执行器
使用的内存视图。

计划制定时，Cypher 层已经支持 `CREATE`、`SET`、`REMOVE`、`DELETE`、`DETACH DELETE` 和
`MERGE`，但这些写操作直接依赖内存 `Storage`。Neo4j 后端则在 API 层被明确拒绝写入，
磁盘访问层也只有 `RecordReader`，没有 record 编码、ID 分配、事务提交或恢复能力。

本计划的目标是在保留现有只读行为的前提下，分阶段实现与 Neo4j record store 兼容的原生
Rust 写入能力。

## 2. 总体原则

首期实现采用“离线、独占、受限、可恢复”的写入模型，不尝试一次性复刻 Neo4j 完整的在线
事务引擎。

- `Graph::open_neo4j` 保持只读语义。
- 新增显式的 `Graph::open_neo4j_writable` 或等价入口。
- 仅支持正常关闭并完成 checkpoint 的数据库。
- 仅支持 Record Storage Engine 的 `standard-1.1` 和 `aligned-1.1`。
- writable storage 必须独占数据库，不允许 Neo4j 和 littlegraph 并发打开。
- 一条 Cypher 写语句是一个事务，要么完整提交，要么恢复到写入前状态。
- 首期使用 littlegraph 自己的 before-image journal 提供崩溃恢复。
- 首期不承诺生成 Neo4j 原生 transaction log。
- 遇到不能安全维护的 schema、index、counts、dense relationship 或其他派生数据时必须拒绝
  写入，不能静默留下不一致数据。
- 每个功能阶段都必须通过真实 Neo4j 重启读取和 consistency checker 验证。

### 2.1 实现进度（2026-07-28）

当前实现已经越过第一轮建议范围，完成了从 Cypher 写语句、storage backend、record codec、
ID 分配、counts 更新到 journal 提交的主要纵向链路。阶段状态如下：

| 阶段 | 状态 | 当前结果 |
| --- | --- | --- |
| 阶段 0 | 部分完成 | fresh Neo4j 2026.06 aligned fixture 已通过 littlegraph 写入/重开、Neo4j 重启查询和完整 consistency checker；standard fixture 仍含 active schema record，按安全边界拒绝 writable open。 |
| 阶段 1 | 已完成 | 已引入 `StorageBackend`、`StorageInterface`、`WritableStorage` 和显式 `Graph::open_neo4j_writable`；只读入口保持拒绝写入。 |
| 阶段 2 | 基本完成 | 已实现 standard/aligned page 定位与写入，以及 node、relationship、relationship-group、property、dynamic 和 token codec；loader 已保留 sparse relationship chain 的 prev/next、degree/first-chain 和 dense flags，并加载、校验 relationship-group catalog；group writer、group high-ID/free-ID 提交已接入。 |
| 阶段 3 | 基本完成 | 已实现独占 `database_lock`、shutdown checkpoint/log-tail 校验、before-image journal、append/overwrite 原子提交、commit marker 和幂等恢复；尚未覆盖计划中每一个 I/O 故障注入点。 |
| 阶段 4 | 已实现，待外部验收 | 已支持节点和关系的固定大小属性更新，并保持语句内查询视图同步。 |
| 阶段 5 | 部分完成 | 已实现 append-only `.id` high ID 更新、三类 token 创建与 free-ID 复用、property record 分配/重排，以及 string/array dynamic chain 新建、原位重写、扩展、缩短、跨类型替换回收和释放；property 与 dynamic record 空洞已复用。 |
| 阶段 6 | 部分完成 | 已支持节点 `CREATE`、label token/name 创建、inline/dynamic labels、label 添加/删除和 total/per-label counts 的 journaled in-place 更新；支持 dynamic label chain 缩短、dynamic-to-inline 转换和清空标签，以及无关系节点的 `DELETE`（含各类动态记录回收）。 |
| 阶段 7 | 已完成 | 已支持 sparse relationship 创建、普通方向、自环、多重关系、新 type token、初始属性、两端 chain/degree 和 relationship counts；支持 property/dynamic chain 回收、head/middle/tail、自环、批量 `DELETE` 及 `DETACH DELETE`，并通过 littlegraph 重开和 Neo4j 完整 consistency checker。dense 节点由阶段 8 单独处理。 |
| 阶段 8 | 部分完成 | 已支持 dense 节点已有/新 relationship group 的有序插入、out/in/loop 链创建及 head/middle/tail 删除、空 group 回收和 group free-ID 复用；已支持 external degree store、threshold 切换及 degree delta journal。schema/index 仍不维护，复杂 group 并发语义尚未覆盖。 |
| 阶段 9 | 部分完成 | node 与 sparse relationship `MERGE`、`ON CREATE SET` 和 `ON MATCH SET` 已复用 writable create/property 路径，并通过 Neo4j 重启查询；Neo4j backend 的完整参数化写语句覆盖尚未完成。 |
| 阶段 10 | 已开始 | 已有 journal 损坏/部分提交恢复、真实 store codec/counts/ID 测试；随机状态机、磁盘错误和 model-based testing 尚未实现。 |

当前 writable 能力边界：

- 支持正常关闭、无 active schema rule 的 `standard-1.1` 和 `aligned-1.1` 数据库；
- 支持受限的节点/关系属性 `SET`、map merge/replace 和 `REMOVE`；
- 支持创建 property-key token、label token 及其 append-only UTF-8 dynamic name chain；
- 支持在 sparse 节点上创建 relationship，包括新 relationship-type token、普通方向、自环、
  多重关系和初始 inline/dynamic 属性；
- 支持创建节点，包括 inline labels、append-only dynamic labels 和初始 inline/dynamic 属性；
- 支持已有或新 label 的添加/删除、inline 到 dynamic 转换、dynamic chain 原位重写、扩展、缩短及 dynamic-to-inline 转换；dynamic label 新建、inline-to-dynamic 和已有 chain 扩容均可复用 free records；
- 支持 dynamic string/array 属性的原位重写、缩短、跨类型替换、dynamic-to-inline 替换及 dynamic record 回收；
- 支持 node-only `MERGE` 及其 `ON CREATE SET`/`ON MATCH SET`；
- 支持 sparse relationship `MERGE` 及其 `ON CREATE SET`/`ON MATCH SET`；
- 支持受限 dense relationship 创建和删除：已有或新 relationship group、普通方向、自环、group 链维护、external degree threshold、空 group 回收及 group ID 复用；非 head 删除、另一端 sparse chain 和 dense consistency checker 已验收；
- 支持 sparse relationship 删除，包括 property/dynamic chain 回收、head/middle/tail、自环、
  同语句批量删除、chain/degree/counts 更新和 relationship ID free-bit 更新；
- 支持无关系节点的 `DELETE`（包括 property、dynamic string/array 和 dynamic label chain 回收），
  以及 sparse 节点的 `DETACH DELETE`；
- 支持 Indexed ID Generator 单叶 range tree 的 journaled in-place deleted/free bit 和
  `num_unused_ids` 更新；已实现领取 free ID、清除 range bits 和递减 unused count 的写入原语，
  node、sparse relationship、property、dynamic string、dynamic array、dynamic node-label 和三类 token allocator 已接入；
  token free-ID 的真实稀疏 fixture 覆盖仍待补充；
- 支持 counts 单叶 GB+Tree 的 journaled in-place value 更新，以及新 node/relationship count key
  插入；不再追加不维护 free-list 的泄漏 root page；
- 不支持 dense group 的并发事务语义、同一 statement 新扩展链的再次缩短、
  多层 ID range tree 写入和 schema/index 维护。

最新常规本地回归结果为 124 个 library tests 通过、7 个 ignored，CLI 2 个、API 19 个和
openCypher compatibility 测试通过。2026-07-28 使用 Neo4j 2026.06.0 重新生成无 active
schema record 的 aligned fixture 后，真实 store library tests 和 sparse relationship public API
interop test 通过；relationship head/middle/tail、自环、批量删除、带 inline/dynamic 属性和
dynamic labels 的 node DELETE 及 `DETACH DELETE` 通过 littlegraph 重开，并通过 Neo4j 完整
consistency checker；dynamic string/array 属性替换为 inline 值、旧 dynamic record 回收和
SET/REMOVE 关系变量的数字 external-ID 类型消歧也已通过真实 fixture 重开及完整 checker；node
CREATE 和 inline-to-dynamic label 更新的 dynamic node-label free-ID 复用也已通过真实 fixture
重开及完整 checker；创建写后数据库
由 Neo4j 重启查询到普通关系、自环以及 `MERGE` 创建并再次命中的 relationship；
`cargo clippy --all-targets -- -D warnings` 与 `git diff --check` 通过。在完成 Neo4j 重启读取和
consistency checker 前，上述“已实现”仍不等于完成跨实现验收。

## 3. 初始架构约束

本节记录立项时的约束；其中 storage backend 边界已在阶段 1 解决，其余约束按上方进度表逐步
消除。

### 3.1 后端选择

立项时 `Graph` 同时保存内存 `Storage` 和可选的 `Neo4jStorage`。读取通过
`StorageInterface` 动态分派，而所有写执行路径直接操作内存 `Storage`。Neo4j 后端存在时，
API 层会在执行写语句前返回只读错误。

在实现磁盘 writer 前，必须先把后端选择改成明确的 backend abstraction，避免同一条语句从
Neo4j 读取匹配结果、却错误地写入空的内存 `Storage`。

### 3.2 内部 ID 与 Neo4j record ID

`Neo4jStorage` 加载完成后会把有空洞的 Neo4j record ID 映射为紧凑的 littlegraph ID。
写操作必须同时持有：

- littlegraph ID 到 Neo4j record ID 的映射；
- Neo4j record ID 到 littlegraph ID 的映射；
- 新 record ID 的分配状态；
- 删除后不再可见但尚未复用的 record ID 状态。

对外 `elementId()` 继续返回 Neo4j record ID 的十进制字符串。

### 3.3 初始 decoder 信息不足

读取实现只保留查询所需的信息。可写实现还需要保存并校验：

- relationship 两端的 prev/next chain；
- first-in-chain 和 dense 标志；
- relationship group 和 degree 信息；
- label token ID 与原始 label field；
- property block 的布局、占用 block 数和 dynamic record 引用；
- store high ID、空闲 ID 和各 `.id` 文件状态。

这些信息不能依靠查询视图反推，必须扩展底层 record model。

## 4. 首期兼容边界

### 4.1 支持范围

- 离线、独占打开数据库。
- 单进程、单 writer。
- statement 级提交和回滚。
- littlegraph 异常退出后的 journal 恢复。
- 逐步支持节点、标签、关系、token、property 和 dynamic records。
- 写入完成后可由 littlegraph 重新打开。
- 写入完成后可由 vendored Neo4j 打开并读取。

### 4.2 首期暂不支持

- 与运行中的 Neo4j 共享数据库。
- 多 writer 或跨进程事务。
- Neo4j 原生 transaction log 生成和 transaction log replication。
- Enterprise `high_limit` 和 `block` storage engine。
- temporal、duration 和 point 属性。
- schema index、constraint、fulltext index 等需要独立索引维护的数据库。
- 未经 consistency check 验证的 dense relationship 写入。

如果数据库包含首期不支持的 schema rule 或派生结构，writable open 应返回明确错误；只读打开
不受影响。

## 5. 目标架构

### 5.1 Storage backend

将 `Graph` 的存储字段改为语义明确的枚举，例如：

```rust
enum StorageBackend {
    Memory(Storage),
    Neo4j(Neo4jStorage),
}
```

保留 `StorageInterface` 作为查询执行器需要的读取接口，新增可写接口覆盖：

- 创建节点和关系；
- 设置、替换和删除属性；
- 添加和删除标签；
- 删除关系；
- 删除节点和 detach delete；
- 开始、提交和回滚 statement transaction。

写接口返回 backend 自己的实体 ID，API 层不直接访问内存 `Storage`。

### 5.2 Change set

一条写语句先在内存中生成经过验证的 `ChangeSet`，其中包含：

- 新建、修改、删除的 logical records；
- 分配和释放的 record IDs；
- 需要修改的 store files 和 offsets；
- token、property、relationship chain 和 label chain 更新；
- 查询内存视图的增量更新。

只有完整构造并验证 `ChangeSet` 后才能进入磁盘提交阶段。磁盘提交成功前不能让新的查询视图
对外可见。

### 5.3 Journal 与提交顺序

littlegraph 使用独立的 before-image journal 记录每个被修改区域的原始内容和文件原始长度。
建议提交顺序为：

1. 创建 journal，写入事务头和所有 before-images。
2. `fsync` journal。
3. 按确定顺序写入各 store files。
4. `fsync` 所有修改过的 store files 及必要目录。
5. 在 journal 写入 commit marker 并 `fsync`。
6. 更新内存查询视图。
7. 删除 journal 并 `fsync` 所在目录。

打开 writable storage 时，如果发现没有 commit marker 的 journal，则使用 before-images 回滚；
如果已有 commit marker，则验证 store 状态后完成清理。恢复过程必须幂等。

该 journal 只供 littlegraph 恢复使用。数据库发生异常中断后，在恢复完成前不能直接交给 Neo4j
打开。

## 6. 实施阶段

### 阶段 0：Neo4j 离线写入可行性验证

在开始大规模实现前，先用真实 fixture 验证最小离线修改：

- 修改一个已有、固定长度、inline scalar property value；
- 不改变 property key、property block 数、dynamic chain、counts 或实体数量；
- littlegraph 关闭并重新打开后读取修改结果；
- vendored Neo4j 启动后读取修改结果；
- 运行 Neo4j consistency checker；
- 检查 metadata、checkpoint、transaction log 和 `.id` 文件是否需要同步更新。

如果 Neo4j 拒绝这种离线修改或 consistency checker 认为 store 不一致，应先决定采用以下哪种
方案，再继续实现：

1. 补齐 Neo4j transaction log 和 metadata 更新；
2. 将写入定位为离线 batch import，并实现对应的日志重置和派生数据重建流程；
3. 通过 vendored Neo4j kernel bridge 执行提交，Rust 只负责调用和查询视图刷新。

验收标准：形成自动化 interoperability test，并明确后续采用的提交模型。

### 阶段 1：重构 storage 边界

- 引入 `StorageBackend`。
- 新增 `WritableStorage` 或等价接口。
- 将 `api.rs` 中所有直接调用 `self.storage` 的写路径迁移到 backend。
- 保持内存后端现有行为不变。
- `open_neo4j` 继续拒绝写入。
- 新增 writable open，但在 writer 完成前返回明确的未实现错误。
- 为 backend dispatch、只读拒绝和写事务生命周期增加测试。

验收标准：现有内存写入测试全部通过，Neo4j 只读 API 无回归，写执行器不再依赖具体
`Storage` 类型。

### 阶段 2：可写 page 与 record codec

- 新增 `RecordWriter`，支持按 record ID 定位、覆盖、追加和恢复文件长度。
- 正确处理 `standard` record-aligned page 和 `aligned` page padding。
- 实现 node、relationship、property、dynamic、token 和 relationship group record encoder。
- encoder 和 decoder 共用 record size、位域 mask、modifier 和 sentinel 常量。
- 扩展底层 record model，保留写回所需的全部字段。
- 对非法 ID、offset overflow、截断和 record size 不匹配返回上下文化错误。

验收标准：每种 record 都覆盖 `decode(encode(record)) == record`，并用 Neo4j 生成的原始
record bytes 做 byte-for-byte 测试。

### 阶段 3：独占锁、journal 与故障恢复

- writable open 获取数据库独占锁。
- 检查数据库正常关闭和 checkpoint 状态。
- 实现 `ChangeSet`、before-image journal、commit 和 rollback。
- 对 journal 写入、store 写入、`fsync` 和清理过程增加故障注入点。
- 恢复过程验证路径、offset、长度、校验和与 store identity，不能把 journal 应用到其他数据库。

验收标准：在每个故障注入点中断后重新打开，数据库只能处于提交前或提交后状态，不能出现
部分提交；重复执行恢复结果不变。

### 阶段 4：第一个垂直切片——固定大小属性更新

首个可交付功能只支持：

- 已存在节点或关系；
- 已存在 property key token；
- 已存在 property；
- 新值可以使用与旧值相同数量的 property blocks；
- 不新增或调整 dynamic record chain；
- 数据库没有 schema index 或 constraint。

接通 `MATCH ... SET n.key = value` 和关系属性 `SET`，提交成功后同步更新底层 record model、
查询视图和返回结果。超出范围的值必须在写盘前返回明确错误。

验收标准：Cypher 写入、语句内返回、littlegraph 重开、Neo4j 重开、consistency checker 和
故障恢复全部通过。

### 阶段 5：ID 分配、token、property 和 dynamic store

- 解析并更新 Neo4j `.id` 文件和 high ID。
- 初期采用 append-only ID 分配，不立即复用删除空洞。
- 实现 property key token 和 token name dynamic chain 创建。
- 实现 property record 分配、拆分、链接、重排和删除。
- 实现 dynamic string 和 dynamic array 分配、扩展、缩短和释放。
- 完成 node/relationship 的属性新增、替换、merge 和 remove。
- 支持当前 littlegraph `Value` 能映射的属性类型。

验收标准：`SET`、`SET +=`、property map replace 和 `REMOVE` 覆盖 inline/dynamic 边界值，
每种操作均通过真实 Neo4j 互操作检查。

### 阶段 6：节点与标签

- 实现 node record ID 分配和 `CREATE` 节点。
- 创建 label token 和 token name dynamic records。
- 编码 inline labels 和 dynamic label chains。
- 实现添加、删除标签。
- 实现无关系节点的 `DELETE`。
- 更新实体 counts 或执行经过验证的派生数据重建流程。

验收标准：无标签、多 inline 标签、dynamic 标签、长 UTF-8 token、节点删除和 ID 空洞均能被
Neo4j 正确读取且通过 consistency checker。

### 阶段 7：稀疏关系

- 实现 relationship type token 创建。
- 创建 relationship record 并维护两端 relationship chains。
- 正确编码 first-in-chain、prev/next 和 degree 字段。
- 正确处理自环、多重关系和方向。
- 删除关系时解除两端链并释放 property records。
- 实现 `DETACH DELETE` 所需的批量关系删除。

验收标准：稀疏节点上的关系 `CREATE`、`DELETE` 和 `DETACH DELETE` 在 littlegraph 与 Neo4j
中返回一致结果，所有 chain 都通过 consistency checker。

### 阶段 8：Dense 节点与 relationship groups

- 完整读取和保存 relationship group records。
- 写入 outgoing、incoming 和 loop group heads。
- 维护 group chain 和 degree 信息。
- 支持已有 dense 节点上创建和删除关系，包括新 type group、三方向、链内删除、空 group 回收和 ID 复用；稀疏节点达到阈值时会拒绝继续创建并回滚，自动 dense 转换仍待实现。
- 支持 external degree store 和 threshold 切换；复杂并发事务语义仍不在首期范围。

验收标准：dense fixture 上的新增、删除、自环、多类型关系和阈值转换均通过 Neo4j 查询与
consistency checker。

### 阶段 9：MERGE 与完整写语句接入

- 在 CREATE 和 SET 能力完整后允许 Neo4j 后端执行 `MERGE`。
- 保证 match 判断和 change set 构造发生在同一 statement transaction 中。
- 接入 `ON CREATE SET` 和 `ON MATCH SET`。
- 接入 `FOREACH` 中已经支持的写子句。
- 明确一条语句中重复命中同一实体时的去重和写入顺序。

验收标准：现有内存后端写语句测试对 Neo4j writable backend 参数化运行，并补充关闭重开与
Neo4j 互操作断言。

### 阶段 10：生产化与扩大兼容范围

- 增加随机写操作序列和 model-based testing。
- 增加损坏 journal、磁盘空间不足、short write 和 I/O error 测试。
- 评估空闲 ID 安全复用。
- 评估 schema index、constraint、counts store 和 index statistics 的维护或重建。
- 评估 Neo4j 原生 transaction log、在线共享和多 writer。
- 建立 format/version compatibility matrix。

这些能力必须独立设计和验收，不能作为现有 codec 的附带分支加入。

## 7. 测试策略

### 7.1 单元测试

- 每种 record encoder/decoder 的 round trip。
- ID modifier、sentinel、符号扩展和最大 ID。
- standard/aligned 页面边界和 padding。
- property block 重排和跨 record chain。
- dynamic chain 分配、缩短、释放和循环检测。
- inline/dynamic labels。
- sparse/dense relationship chain。
- journal 编码、校验和、重复恢复。

### 7.2 状态机与故障注入

为提交过程的每个持久化步骤设置故障点：

- journal 创建前后；
- 每个 before-image 写入后；
- 每个 store record 写入后；
- store `fsync` 前后；
- commit marker 前后；
- journal 删除前后。

每次模拟异常退出后重新打开数据库，验证恢复结果、查询结果和文件字节状态。

### 7.3 Neo4j 互操作

使用 `tools/neo4j-fixture-generator` 为 `standard` 和 `aligned` 生成真实数据库。每个写能力的
集成测试执行：

1. Neo4j 创建并正常关闭 fixture。
2. littlegraph writable backend 执行 Cypher 写语句。
3. littlegraph 关闭并重新打开，验证查询结果。
4. Neo4j 打开同一数据库，执行等价查询并导出结果。
5. 运行 Neo4j consistency checker。

手工构造的 record fixture 只用于 codec 单元测试，不能替代真实互操作测试。

### 7.4 回归检查

每个阶段至少执行：

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets -- -D warnings
```

## 8. 完成标准

Neo4j storage 写入首期只有在以下条件全部满足时才算完成：

- 只读 `open_neo4j` 的行为和兼容范围无回归。
- writable API 只能独占打开正常关闭的受支持数据库。
- 支持当前 littlegraph 已实现的 CREATE、SET、REMOVE、DELETE、DETACH DELETE 和 MERGE
  子集。
- statement transaction 不会暴露部分写入。
- 任意提交阶段异常退出后可以幂等恢复。
- littlegraph 关闭重开后结果正确。
- Neo4j 关闭重开后结果正确。
- standard 和 aligned fixture 均通过 consistency checker。
- 未支持的格式、schema、属性和关系布局在写盘前返回明确错误。
- 内存 Storage 的现有写入行为无回归。
- 格式、测试和 lint 检查全部通过。

## 9. 风险与决策点

### 9.1 Neo4j transaction log 与 metadata

直接修改 record stores 不等于完成一个 Neo4j 原生事务。Neo4j 可能要求同步 metadata、
checkpoint、transaction logs 或 recovery 状态。阶段 0 的真实验证是后续实现的前置条件；如果
验证失败，必须调整提交架构，不能仅通过跳过 consistency checker 继续。

### 9.2 Schema 和派生存储

节点、关系和属性发生变化后，counts、schema indexes、index statistics 和 degree store 可能
失效。首期应拒绝无法维护的数据库，而不是让 Neo4j 在陈旧索引上返回错误结果。

### 9.3 Dense relationship

当前只读实现通过扫描全部 relationship records 构建邻接表，不依赖 relationship group store；
写入则必须维护 Neo4j 实际使用的链和 group。关系写入必须先完成稀疏链，再单独实现和验证
dense group，不能沿用只读扫描策略规避磁盘一致性要求。

### 9.4 ID 文件

仅根据 store 文件长度推导新 ID 不足以保证 Neo4j 兼容。必须理解和更新 `.id` 文件、高水位、
保留低 ID 和删除状态。append-only 可以降低首期复杂度，但仍要保证 Neo4j 看到正确 high ID。

### 9.5 许可证

vendored Neo4j Community 源码采用 GPL。Rust 实现应依据格式行为重新编写，避免逐段复制 Java
实现；正式发布前仍需确认 littlegraph 的许可证和分发方式。

## 10. 推荐的第一轮实现范围

第一轮实现建议只完成阶段 0 到阶段 4：

1. 用真实 Neo4j 验证离线固定长度 property 修改是否可行。
2. 抽象可写 storage backend。
3. 实现可写 page 和 property record encoder。
4. 实现独占锁、before-image journal 和恢复。
5. 支持已有 inline property 的固定大小 `SET`。

该范围足以建立从 Cypher、storage abstraction、record codec、磁盘事务到真实 Neo4j 互操作的
完整链路，同时避免在提交模型尚未验证时过早实现 token、ID allocator 和 relationship chains。

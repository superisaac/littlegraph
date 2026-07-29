# Neo4j 只读存储兼容实施计划

> 历史设计文档：内存 storage 后端和 JSONL 加载模式已移除。当前实现只通过
> `Graph::open_neo4j` 或 `Graph::open_neo4j_writable` 使用 Neo4j storage；本文保留
> 作为实现演进记录，不代表当前 API 或架构。

## 1. 背景与目标

littlegraph 当前使用内存存储，节点和关系可以从 JSONL 文件加载。查询执行器通过
`StorageInterface` 读取节点、关系、标签索引和邻接关系。

本项目计划新增一个 Neo4j 只读存储后端，直接读取 Neo4j 数据库目录中的 store files，
将其转换为 littlegraph 查询执行器可消费的只读内存视图，并实现现有
`StorageInterface`。

首期目标是：由 Neo4j 创建并正常关闭的数据库，可以被 littlegraph 打开，并通过现有
openCypher 查询路径读取节点、标签、属性、关系及路径。

本阶段只制定计划，不实现代码。

## 2. 参考版本

实现以仓库中的 `vendors/neo4j` 为格式定义依据：

- Neo4j 版本：`2026.06.0`
- Git commit：`eccd584a64d468af3daeab421478fe78567c518f`
- Record Storage Engine：
  `community/record-storage-engine`
- 文件布局：
  `community/layout/src/main/java/org/neo4j/io/layout/recordstorage`

重点参考以下 Neo4j 类，但 Rust 实现不直接复制 Java 源码：

- `RecordDatabaseFile`
- `CommonAbstractStore`
- `NodeRecordFormat`
- `RelationshipRecordFormat`
- `PropertyRecordFormat`
- `DynamicRecordFormat`
- `TokenRecordFormat`
- `NodeLabelsField`、`InlineNodeLabels`、`DynamicNodeLabels`
- `PropertyType`、`LongerShortString`、`ShortArray`

## 3. 首期兼容范围

### 3.1 支持范围

- Neo4j Record Storage Engine。
- `standard` V5.0，store version `1.1`。
- `aligned` V5.0，store version `1.1`。
- 读取正常关闭并完成 checkpoint 的数据库目录。
- 节点、标签、关系类型和属性键 token。
- inline labels 和 dynamic labels。
- 节点与关系 property chains。
- dynamic string 和 dynamic array record chains。
- sparse 和 dense 节点。首期通过扫描全部 relationship records 构建邻接表，
  不依赖 relationship chain 或 relationship group store 完成查询。
- littlegraph 当前 `Value` 能表达的 Neo4j 属性类型。

Neo4j Community 2026.06 默认使用 `aligned`。`standard` 与 `aligned` 使用相同的
record 编码，主要区别是页面内 record 排布，因此首期同时支持这两种格式。

### 3.2 暂不支持

- Enterprise `high_limit` 格式。
- `block` Storage Engine。
- Neo4j 4.3 及更早的迁移格式。
- transaction log 回放和崩溃恢复。
- 打开仍在运行或正在写入的 Neo4j 数据库。
- schema、counts、index statistics 和 Lucene/GBPTree 索引读取。
- 写入、迁移或修复 Neo4j store files。
- 增量刷新已打开的数据库。
- Neo4j temporal、duration 和 point 属性，除非先扩展 littlegraph `Value`。

遇到未知或未支持的 storage engine、format、版本或属性类型时，必须返回明确错误，
不能按相近格式猜测解析，也不能静默丢弃数据。

## 4. 总体设计

### 4.1 加载模型

现有 `StorageInterface` 返回 `&Node`、`&Relationship` 和 `&[RelationshipId]`。这些返回值
要求数据在查询期间拥有稳定内存地址，不适合直接实现按需磁盘读取。

首期采用以下模型：

1. `Neo4jStorage::open(database_directory)` 以只读方式打开 store files。
2. 检测 storage engine、format 和版本。
3. 顺序解析 token、node、relationship 和 property stores。
4. 构建 littlegraph `Node`、`Relationship`、标签索引及邻接表。
5. 加载完成后关闭文件或保留只读句柄，查询仅访问不可变内存视图。

该模型的优点是可以直接实现现有接口，并保持查询执行器不感知文件格式。代价是启动时间
和内存占用与图规模线性相关。磁盘 cursor、mmap 或 page cache 后端属于后续接口演进，
不纳入首期。

### 4.2 模块划分

计划新增以下模块：

```text
src/neo4j_storage/
  mod.rs             对外的 Neo4jStorage 和加载流程
  layout.rs          数据库文件名、必要文件和格式检测
  page.rs            只读分页访问、reserved bytes 和 record 定位
  record.rs          node、relationship、property、token、dynamic record 解码
  token.rs           token name dynamic chains 和 ID 到名称映射
  label.rs           inline/dynamic label 解码
  property.rs        property chain 与各属性编码解码
  error.rs           文件、record ID 和 chain 上下文
```

具体文件可以在实现时按复杂度合并，但 page、record codec 与图装配逻辑必须保持分层，
以便以后增加其他 record format。

### 4.3 ID 映射

- Rust 内部 `NodeId` 和 `RelationshipId` 当前为 `usize`。
- 首期要求 Neo4j record ID 能无损转换为当前平台的 `usize`，否则打开失败。
- littlegraph 内部 ID 可以直接使用 Neo4j record ID，保留空洞；也可以在装配时建立紧凑
  ID 映射。实现前通过内存占用测试确定方案。
- 对外 `external_id` 使用 Neo4j record ID 的十进制字符串。
- relationship 的 start/end 必须在已加载的 in-use 节点中存在，否则认为 store 不一致。

推荐首期使用紧凑 ID 映射，避免删除记录和大 ID 空洞造成巨型 `Vec`；同时保存
Neo4j ID 与 littlegraph ID 的双向映射，保证 `external_id` 稳定。

## 5. 实施阶段

### 阶段 1：格式检测与错误模型

- 新增 `Error::Neo4jStore` 或具有等价语义的错误类型。
- 检查数据库目录和必要文件。
- 从 metadata/store header 中读取 storage engine、format、major/minor version。
- 仅接受 `standard-1.1` 和 `aligned-1.1`。
- 错误信息包含文件路径、record 类型、record ID、偏移和 chain 上下文。

验收标准：缺文件、截断 header、未知版本、`block` 和 `high_limit` 均被稳定拒绝。

### 阶段 2：只读 page 与 record reader

- 使用显式大端读取函数，禁止依赖宿主机字节序。
- 实现 Neo4j page reserved bytes 处理。
- 实现 `standard` record 跨页定位。
- 实现 `aligned` 页面末尾 padding 跳过。
- 实现 record size、records-per-page 和文件边界校验。
- 为所有位域和 ID modifier 编写字节级测试。

验收标准：同一批逻辑 records 在 `standard` 与 `aligned` fixture 中得到一致结果。

### 阶段 3：token 与 dynamic stores

- 解码 label、relationship type 和 property key token records。
- 读取 token name dynamic records。
- 支持 dynamic record 链拼接。
- 检测链循环、越界引用、未使用 record、非法长度和截断数据。
- 严格执行 UTF-8 校验。

验收标准：短名称、跨 record 长名称和多字节 UTF-8 名称均能读取；损坏链返回上下文化错误。

### 阶段 4：节点与标签

- 扫描 node store 的全部 in-use records。
- 解码 next property、next relationship、dense 标志和 label field。
- 实现 inline label 解码。
- 实现 dynamic label array 解码和 node ID 校验。
- 将 label token ID 转换为名称。
- 构建节点集合及 label index。

验收标准：无标签、单标签、多 inline 标签、dynamic 标签和已删除 node record 均有测试。

### 阶段 5：属性

- 遍历 node/relationship property chains。
- 检测 property chain 循环、prev/next 不一致、重复 key 和非法 block 数量。
- 支持以下标量：boolean、byte、short、int、long、float、double、char、string。
- 支持 inline long、short string、dynamic string。
- 支持可映射到 `Value::List` 的 boolean、整数、浮点、字符和字符串数组。
- 支持 short array 和 dynamic array。
- temporal、duration、point 暂时返回明确的不支持错误。

验收标准：每种支持类型同时覆盖 inline 与 dynamic 边界值；非法编码不能 panic。

### 阶段 6：关系与邻接索引

- 扫描 relationship store 的全部 in-use records。
- 解码 start/end node、type token 和 property reference。
- 校验关系端点和 type token。
- 构建 outgoing/incoming 邻接表。
- 自环在 outgoing 和 incoming 中各出现一次，执行器的双向遍历去重语义保持现状。
- dense 节点仍通过全 relationship scan 建立索引，不依赖 relationship group store。

验收标准：正向、反向、自环、多重关系、dense 节点和删除 record 均能正确查询。

### 阶段 7：`StorageInterface` 与公开 API

- 为 `Neo4jStorage` 实现 `StorageInterface`。
- 保持现有 JSONL `Storage` 实现不变。
- 新增 `Graph::open_neo4j(database_directory)` 或等价入口。
- Graph 内部区分可写内存后端和只读 Neo4j 后端。
- MATCH/RETURN 等读取语句继续使用现有 executor。
- Neo4j 后端收到 CREATE、SET、REMOVE、DELETE、MERGE 等写语句时返回只读错误。

验收标准：现有 JSONL API 测试全部通过；同一查询在 JSONL fixture 和 Neo4j fixture 上
返回等价结果。

## 6. 测试方案

### 6.1 单元测试

- 大端整数读取与符号扩展。
- node/relationship 高位 ID modifier。
- property block 类型和 block 数量。
- `standard` 跨页及 `aligned` padding。
- inline/dynamic labels。
- short string、short array、dynamic string/array。
- token 与 dynamic record chains。

### 6.2 损坏输入测试

所有解析入口应对任意文件内容返回 `Result`，不能 panic、无限循环或越界读取。至少覆盖：

- 截断文件和截断 record。
- 不支持的 store version。
- 非法 record size 或 page layout。
- next ID 越界。
- dynamic/property chain 循环。
- 引用已删除 record。
- 未知 token ID。
- relationship 引用不存在的 node。
- 非法 UTF-8 和非法 property encoding。

### 6.3 Neo4j 互操作 fixture

使用 vendored Neo4j `2026.06.0` 分别创建 `standard` 和 `aligned` 数据库 fixture。fixture
应包含：

- 空数据库和有 ID 空洞的数据库。
- 多标签节点与足以触发 dynamic labels 的节点。
- sparse 和 dense 节点。
- 自环、多重关系和多种 relationship type。
- 所有首期支持的属性类型。
- 跨多个 dynamic records 的长 token、长字符串和数组。
- 删除后重新创建的节点和关系。

fixture 的期望结果由 Neo4j 查询导出为稳定 JSON，再由 Rust 集成测试比较。测试不能仅使用
手工构造的二进制文件，否则无法证明真实格式互操作性。

### 6.4 回归检查

实现完成后执行：

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets -- -D warnings
```

## 7. 完成标准

首期只有在以下条件全部满足时才算完成：

- 能自动识别并打开 Neo4j 2026.06 创建的 `standard-1.1` 和 `aligned-1.1` fixture。
- `Neo4jStorage` 完整实现当前只读 `StorageInterface`。
- 节点、标签、关系、关系类型和支持范围内的属性读取正确。
- 现有只读 Cypher 查询可以直接运行在 Neo4j 后端。
- 所有写查询在 Neo4j 后端稳定返回只读错误，且不会修改任何文件。
- 未支持格式和属性返回明确错误。
- 损坏输入不会导致 panic、死循环或越界访问。
- 现有 JSONL 加载和查询行为无回归。
- 格式、测试和 lint 检查全部通过。

## 8. 后续方向

首期完成后再独立评估：

1. 扩展 `Value`，支持 Neo4j temporal、duration 和 point。
2. 将 `StorageInterface` 改为 owned value、iterator 或 cursor API，实现真正按需磁盘读取。
3. mmap/page cache 和有界缓存，降低启动内存开销。
4. relationship group store 优化 dense node 遍历。
5. transaction log recovery 或明确的 checkpoint 快照工具。
6. `high_limit` 和 `block` 格式。
7. Neo4j store 写入和 crash-safe transaction 设计。

这些方向不能通过扩大首期 codec 的分支顺带实现，应分别设计和验收。

## 9. 风险与实施前确认项

### 9.1 许可证

vendored Neo4j Community 源码采用 GPL 许可证。开始实现前必须确认 littlegraph 的发布方式和
许可证兼容性。实现应依据文件格式行为重新编写 Rust codec，避免逐段翻译或复制 Java 源码；
但这种做法并不能替代正式的许可证判断。

### 9.2 一致性边界

首期不持有 Neo4j 数据库锁，也不回放 transaction logs。因此输入必须来自正常关闭的数据库
或由 Neo4j 提供的一致性备份。复制运行中数据库的单个 store files 不在支持范围内。

### 9.3 内存规模

加载后内存视图至少保存全部实体、属性、token、标签索引和双向邻接表。大型数据库可能需要
显著高于 store file 大小的内存。首期在文档和错误处理中说明该限制，不能将其描述为通用的
零拷贝 Neo4j reader。

### 9.4 待确认决策

正式实施前确认以下范围：

1. 首期仅支持 `standard-1.1` 与 `aligned-1.1`。
2. 仅支持正常关闭/checkpoint 后的数据库，不回放 transaction logs。
3. temporal、duration、point 首期遇到即报错。
4. Neo4j store 在打开后始终只读，写查询不回退到内存副本执行。
5. littlegraph 的许可证与参考 Neo4j GPL 源码的方式已经过确认。

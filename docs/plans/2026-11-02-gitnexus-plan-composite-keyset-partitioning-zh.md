# JDBC 联合主键动态稀疏分片实施计划（中文版本）

> 任务：在现有 JDBC `dynamic-keyset` 稀疏扫描能力上，从单个分片字段扩展为有序联合键分片，同时保证单字段作业不发生行为回归。
>
> 英文原版：[2026-11-02-gitnexus-plan-composite-keyset-partitioning.md](./2026-11-02-gitnexus-plan-composite-keyset-partitioning.md)
>
> 原始证据固定于提交 `10849fb3cd9fc096288c9c4ea1a613cf67a792f3`。完整证据哈希及路径清单以英文原版为准。本中文版本用于设计评审和实施，不重新生成第二套证据快照。
>
> 状态更新：英文计划生成时尚未提交的 `BigInteger` 参数绑定修复，现已提交为 `29c0e70`。

## 1. 目标

为 JDBC 有界扫描增加有序联合键稀疏分片能力，例如 `(tenant_id, order_id)`。扩展后仍应保留：

- 按真实数据位置发现边界，而不是按数值跨度均分；
- 下推过滤条件参与边界探查；
- 边界探查重试、断线重连、单次查询超时和总超时；
- 单字段 `dynamic-keyset` 的兼容性；
- 现有基于可序列化参数数组的 Split 传输模型。

### 验收标准

- 现有 `'scan.partition.column' = 'id'` 作业的行为及参数顺序保持不变。
- 新的多字段配置能够生成完整、互不重叠的 `[lower, upper)` 联合键范围。
- 联合分片字段数量固定为 2 个；单字段继续使用现有 `scan.partition.column`。
- 任意联合键字段数值稀疏时，不会因数值跨度产生大量空分片。
- 每个分片字段都必须存在于物理 Schema 中，并声明为 `NOT NULL`。
- 边界探查 SQL 和数据扫描 SQL 使用完全一致的数据库字典序。
- MySQL 集成测试覆盖稀疏联合主键、混合类型及过滤条件。
- 文档明确索引、一致性、失败恢复以及 MySQL 兼容数据库的能力边界。

## 2. 当前实现

- `[已验证]` `JdbcConnectorOptions` 只提供单字段配置 `scan.partition.column`；`JdbcReadOptions` 也只保存一个 `String partitionColumnName`。
- `[已验证]` `JdbcDynamicTableFactory` 在 `dynamic-keyset` 模式下只校验一个字段是否存在、是否非空，并限制为 MySQL 方言。
- `[已验证]` `JdbcDynamicTableSource` 当前生成的范围条件为：

  ```sql
  key >= ? AND (? IS NULL OR key < ?)
  ```

  分片范围参数位于下推过滤参数之前。

- `[已验证]` `JdbcDynamicKeysetParametersProvider`：
  - 查询一个标量最小值；
  - 使用 `ORDER BY key LIMIT chunkSize, 1` 查找下一边界；
  - 边界不推进时查询下一个不同值；
  - 最终输出 `[start, end, end, filter...]` 参数数组。
- `[已验证]` 边界探查复用一个连接和三个 PreparedStatement；瞬时异常会重试，连接异常会重连，并受单次查询超时和总探查超时控制。
- `[已验证]` 每一行分片参数会转换成 `JdbcParameterValuesInputSplit`，任务失败重试时会重新执行整个 Split 查询。
- `[已验证]` `BIGINT UNSIGNED` 对应的 `BigInteger -> BigDecimal` 参数绑定已经通过提交 `29c0e70` 落地，联合键实现必须保留该能力。

## 3. 相关架构与执行链路

当前执行链路如下：

1. `JdbcDynamicTableFactory` 校验表参数，并构造 `JdbcReadOptions`。
2. `JdbcDynamicTableSource.getScanRuntimeProvider()` 生成通用数据查询 SQL，并设置 `JdbcParameterValuesProvider`。
3. `JdbcRowDataInputFormat.createInputSplits()` 调用 Provider，一次性生成全部分片参数。
4. `JdbcDynamicKeysetParametersProvider` 在扫描任务启动前，按照数据库真实有序键值生成边界。
5. 每个任务绑定自己 Split 中的扁平参数数组，执行相同的 SQL 模板。

### 最关键的正确性约束

`JdbcDynamicTableSource` 生成的 SQL 占位符顺序，与 `JdbcDynamicKeysetParametersProvider` 生成的参数顺序存在隐式契约。

联合分片不能分别修改这两处逻辑，否则非常容易出现：

- 参数错位；
- 上下界字段顺序不一致；
- 过滤参数覆盖边界参数；
- SQL 可以执行，但读取范围错误。

因此应引入统一的“联合键 SQL 与参数布局生成器”，由同一个组件负责 SQL 和参数顺序。

## 4. 源码影响范围

本次设计阶段未使用可用的 GitNexus 索引，因此以下影响范围来自源码检索、精确代码阅读、Git Diff 和 Maven 基线测试。

### 核心符号

- `JdbcDynamicKeysetParametersProvider`
  - 负责边界发现和分片参数生成；
  - 直接调用方为 `JdbcDynamicTableSource`；
  - 是此次修改的主要正确性和性能风险点。
- `JdbcDynamicTableSource.getScanRuntimeProvider()`
  - 负责数据 SQL 模板、范围谓词、过滤参数顺序和 Provider 创建。
- `JdbcDynamicTableFactory`
  - 负责配置兼容性、字段解析、空值校验及 MySQL 方言限制。

### 直接依赖

- `JdbcReadOptions`：需要携带有序字段列表。
- `JdbcParameterValuesInputSplit`：继续传输扁平标量数组，不需要感知联合键对象。
- `JdbcRowDataInputFormat.open()`：联合键的每个字段值都必须是当前参数绑定器支持的标量类型。
- 核心 Provider/Factory 单元测试与 MySQL Source 集成测试。

## 5. 语句级约束与性能观察

### `JdbcDynamicKeysetParametersProvider.discoverParameterValues`

- `[已验证]` 当前游标只有在边界查询成功后才会推进；连接重建后会从当前游标继续，而不是重新开始。
- `[已验证]` 当 `end == start` 时会查询下一个不同值，避免重复值导致死循环。
- `[推断]` 联合键实现仍需保留这一兜底，因为配置者可能选择非唯一联合字段。
- `[已验证]` 最后一个 Split 使用空上界表示无界结尾；联合键应继续使用“整个上界元组为空”作为唯一的无界标志。

### `JdbcDynamicTableSource.getScanRuntimeProvider`

- `[已验证]` 全局 Limit 下推会关闭动态并行分片，只生成一个参数集合；联合键实现必须保留该分支。
- `[已验证]` 数据 SQL 中范围参数位于过滤参数之前，因此 Provider 必须按“范围参数 → 过滤参数”的顺序输出。

### `DiscoveryQueryExecutor.query`

- `[已验证]` PreparedStatement 会复用，每次执行前清理参数，并使用从 1 开始的 JDBC 参数下标。
- `[推断]` 从单值结果扩展为元组结果时，不应改变异常分类、重试次数、超时、Statement 复用和连接失效顺序。

### 性能判断

- 边界探查每生成一个 Chunk，约沿联合索引向后读取 `chunkSize` 条键记录。
- 使用行构造器比较时，每个 Split 的边界参数数量约为 `2N+1`，随联合键字段数线性增长。
- 如果展开成多层 `OR` 字典序条件，需要重复绑定前缀字段，参数数和 SQL 长度增长更快。
- 第一版优先采用行构造器。MySQL 与正式支持的 OceanBase 3.1+（MySQL 模式）必须分别执行 `EXPLAIN` 和正确性验证；TiDB 在确定正式版本范围前仅作为兼容性验证目标。

MySQL 官方说明：行构造器字段覆盖联合索引前缀时更容易使用完整索引；没有覆盖前缀时，展开条件可能得到更好的执行计划：

<https://dev.mysql.com/doc/refman/8.0/en/row-constructor-optimization.html>

## 6. 建议修改方案

### 6.1 配置与统一数据模型

#### 1. `JdbcConnectorOptions`：新增 `SCAN_PARTITION_COLUMNS`

新增配置：

```sql
'scan.partition.columns' = 'tenant_id,order_id'
```

约束：

- `scan.partition.column` 保持现有含义，用于 fixed-range 和兼容单字段 dynamic-keyset。
- `scan.partition.columns` 表示有序联合分片字段。
- `scan.partition.columns` 必须且只能包含 2 个字段；少于或超过 2 个字段均在 Factory 阶段拒绝。
- 两个参数不能同时配置。
- 不要把现有单字段参数偷偷解释成逗号分隔列表，否则会改变已有 API 语义。

#### 2. `JdbcReadOptions`：保存不可变有序字段列表

- 新增 `List<String> partitionColumnNames`。
- 新增 `getPartitionColumnNames()`。
- 保留 `setPartitionColumnName()` 和 `getPartitionColumnName()` 兼容现有代码。
- 单字段 Setter 内部转换成单元素列表。
- 新增 `setPartitionColumnNames(List<String>)`，必须防御性复制。
- 构造函数、`equals` 和后续 `hashCode` 必须包含字段顺序。

#### 3. `JdbcDynamicTableFactory`：统一解析和校验

新增统一解析方法，例如：

```java
resolvePartitionColumns(config, strategy)
```

校验规则：

- dynamic-keyset 必须且只能配置单字段或多字段参数之一；
- fixed-range 禁止使用多字段参数；
- 去除多字段配置两端空格；
- 拒绝空字段、重复字段和空列表；
- 联合配置必须恰好包含 2 个字段；
- 每个字段必须存在于物理 Schema；
- 每个字段必须声明为 `NOT NULL`；
- 保留现有 MySQL 方言、Chunk、重试和超时校验。

第一版默认允许非唯一联合元组，不强制要求配置字段与 Flink DDL 主键完全一致，因为现有单字段能力同样允许非唯一键。生产文档应明确推荐使用顺序完全匹配的主键或唯一索引。

允许非唯一元组时必须遵守以下实现约束：

- 边界探查发现 `end == start` 时，必须执行“严格大于当前元组”的下一不同元组查询，不能直接失败或生成零进展 Split；
- 相同元组的全部记录必须落入同一个 `[lower, upper)` Split，确保静态数据集不遗漏、不跨 Split 重复；
- `scan.partition.chunk-size` 仅表示目标行数，不是硬上限；单个重复值组可能令某个 Split 显著大于 Chunk Size；
- 如果整张表的联合字段值完全相同，允许退化成一个 Split；
- 日志应能区分正常 Offset 边界和非唯一元组触发的 next-distinct 兜底，便于识别索引或数据倾斜问题。
- `CHAR`/`VARCHAR` 纳入正式支持，但边界是否严格前进必须由数据库使用同一 Collation 判断，禁止使用 Java `String.compareTo()` 或元组 `Comparable` 定义数据库顺序。

本次不新增强制主键配置。后续如有治理需求，可独立增加默认关闭的严格模式，例如 `scan.partition.require-primary-key=true`，要求配置字段与 Flink DDL 主键在数量、名称和顺序上完全一致。需要注意，Flink 的 `PRIMARY KEY ... NOT ENFORCED` 只是规划元数据，不能证明数据库物理主键或唯一索引真实存在；物理索引校验应作为另一项独立能力。

### 6.2 统一联合键 SQL 和参数布局

#### 4. 新增 `JdbcDynamicKeysetSqlBuilder`

该类保持 package-private，职责包括：

- 使用 `JdbcDialect` 对所有字段名统一转义；
- 生成联合键表达式 `(k1, k2, ...)`；
- 生成对应占位符 `(?, ?, ...)`；
- 生成首条记录查询、边界查询、下一个不同值查询和数据范围谓词；
- 同时生成参数展开顺序，禁止调用方自行拼装。

需要生成的 SQL：

```sql
-- 首个联合键
SELECT k1, k2
FROM table
WHERE <filters>
ORDER BY k1, k2
LIMIT 1

-- 下一边界
SELECT k1, k2
FROM table
WHERE <filters>
  AND (k1, k2) >= (?, ?)
ORDER BY k1, k2
LIMIT chunkSize, 1

-- 下一个不同联合键
SELECT k1, k2
FROM table
WHERE <filters>
  AND (k1, k2) > (?, ?)
ORDER BY k1, k2
LIMIT 1

-- 数据范围
(k1, k2) >= (?, ?)
AND (? IS NULL OR (k1, k2) < (?, ?))
```

单字段时必须继续生成当前 SQL 形式，以保持 `[start,end,end]` 参数布局兼容。

SQL Builder 内部应保留谓词 Renderer 扩展点。如果某个 MySQL 兼容数据库无法优化行构造器，可以后续增加展开式字典序谓词，但没有验证证据前不要增加新的公共配置项。

#### 5. 新增不可变 `JdbcKeyTuple`

- 保存非空、有序的 `Serializable[]`。
- 构造时进行防御性复制。
- 实现元组级 `equals` 和 `hashCode`。
- 校验字段数量。
- 发现空字段值或不可序列化 JDBC 对象时，错误信息必须包含对应配置字段。
- 该对象只在边界探查阶段使用，不进入最终 Split。

### 6.3 边界探查与数据扫描

#### 6. `JdbcDynamicKeysetParametersProvider`：从标量游标扩展为联合游标

- 将单个 `quotedPartitionColumn` 替换成有序字段列表或统一 SQL Builder。
- 将 `MIN(key)` 改为 `ORDER BY keys LIMIT 1`，支持混合类型联合键，并以数据库排序规则为准。
- 从 ResultSet 读取全部联合键字段，生成 `JdbcKeyTuple`。
- 无返回行表示空表或已到尾部。
- 按 Builder 定义的顺序绑定游标字段。
- 如果 Offset 边界等于当前游标，则查询严格大于当前元组的下一条记录。
- 如果下一不同值仍未推进，立即抛出明确异常，防止死循环。
- 最终参数展开形式为：

  ```text
  [lower字段..., upper首字段哨兵, upper字段..., filter参数...]
  ```

- 单字段时保持：

  ```text
  [start, end, end, filter参数...]
  ```

- 保留最大分片数、进度日志、Statement 复用、异常分类、重连、退避和超时能力。
- 达到 `scan.partition.max-splits` 时保持现有失败语义，并提示增大 Chunk Size 或 Max Splits；不得静默合并剩余范围。

#### 7. `JdbcDynamicTableSource`：使用统一 Builder

- 从 `JdbcReadOptions` 读取有序字段列表。
- Provider 和数据范围谓词必须由相同的 `JdbcDynamicKeysetSqlBuilder` 生成。
- 保持全局 Limit 降级、Projection、Filter 参数顺序、Fetch Size 和 fixed-range 逻辑不变。

#### 8. `JdbcRowDataInputFormat`：继续只处理标量参数

- 不要让 InputFormat 感知联合键对象。
- Provider 在创建 Split 前将联合边界展平成标量数组。
- 保留提交 `29c0e70` 中的 `BigInteger -> BigDecimal` 绑定和测试。
- 只有真实 JDBC Driver 返回了当前不支持的标量 Java 类型时，才扩展绑定器。

### 6.4 文档和运行约束

中英文 JDBC 文档需要补充：

- 单字段兼容说明；
- 多字段配置样例；
- 联合主键/唯一索引必须与配置顺序完全一致；
- 字符串键要求完整字段联合索引，不把前缀索引视为正式支持条件；
- `CHAR`/`VARCHAR` 的严格前进、等值和排序全部由数据库 Collation 决定；
- 默认允许非唯一联合元组，不要求与 Flink DDL 主键完全一致；
- 所有键字段必须非空；
- 探查和扫描必须使用相同排序规则；
- `WHERE` 条件同时参与边界探查和数据查询；
- Chunk Size 是目标值，对非唯一联合键不是硬上限；
- JDBC 多连接扫描不提供全局一致性快照；
- 并发修改分片键可能导致遗漏或重复；
- Split 重试可能重复输出数据；
- MySQL 由自动化测试保障；OceanBase 3.1+ 的 MySQL 模式列为正式支持范围，但发布前必须通过最低版本 3.1 和实际部署版本的正确性、`EXPLAIN`、超时及负载验证；TiDB 必须确定版本并验证后再声明支持。

推荐配置：

```sql
WITH (
  'connector' = 'jdbc',
  'scan.partition.strategy' = 'dynamic-keyset',
  'scan.partition.columns' = 'tenant_id,order_id',
  'scan.partition.chunk-size' = '50000'
)
```

推荐索引：

```sql
PRIMARY KEY (tenant_id, order_id)
-- 或字段顺序完全一致的 UNIQUE NOT NULL INDEX
```

## 7. 实施顺序

1. 增加多字段配置解析和有序列表模型，并先完成 Factory 单元测试。
2. 新增 `JdbcKeyTuple` 与 `JdbcDynamicKeysetSqlBuilder`，覆盖单字段和双字段 SQL、数据库级严格前进判断及参数布局测试。
3. 将 Provider 从标量结果改造成联合元组结果，同时保持单字段测试结果不变。
4. 增加稀疏键、过滤、混合类型、重复元组、空表、尾部分片、最大分片数、重试及重连测试。
5. 将 Builder 接入 `JdbcDynamicTableSource`，不修改 fixed-range 和 Limit 降级逻辑。
6. 使用真实联合主键增加 MySQL Testcontainers 端到端测试，验证结果无遗漏、无重复。
7. 对 MySQL 增加 `EXPLAIN` 验证；对 OceanBase MySQL 模式至少覆盖 3.1 基线版本和实际部署版本的正确性、`EXPLAIN`、超时及负载测试；TiDB 暂执行兼容性探查。
8. 行为和参数最终确定后更新中英文文档。
9. 运行格式化、核心单测、MySQL 测试和受影响模块构建，确认 `BigInteger` 修复仍然存在。

## 8. 测试方案

### 8.1 Factory 测试

- 单字段动态分片仍可创建相同 Source；
- 双字段配置可以创建 Source；
- 单字段或三个及以上字段出现在 `scan.partition.columns` 时拒绝；
- 同时配置 singular/plural 时拒绝；
- 空字段、重复字段、字段不存在和 Nullable 字段时拒绝；
- fixed-range 使用多字段配置时拒绝；
- Chunk、重试和超时校验保持不变。

### 8.2 SQL Builder 测试

- 单字段 SQL 和参数顺序与当前实现一致；
- 双字段的首条、边界、下一不同值、数据范围 SQL 正确；
- 边界严格前进由 SQL/数据库判断，不调用 Java 字符串或元组字典序比较；
- 所有标识符都经过 Dialect 转义；
- 有界上界、无界上界和过滤参数顺序与占位符完全匹配；
- 表名、字段名不得以未转义字符串直接拼入 SQL。

### 8.3 Provider 测试

- 稀疏 `(tenant_id BIGINT, order_id BIGINT)` 生成预期联合范围；
- 字符串与无符号数值联合键保持数据库排序和 `BigInteger` 精度；
- 下推过滤影响首条记录和每一个后续边界；
- 重复完整元组不会死循环，允许生成大于目标值的 Chunk；
- 无匹配数据返回零个 Split；
- 最后一个不完整 Chunk 使用空上界；
- 瞬时异常重试和连接重建从当前元组继续；
- 最大分片数和总超时返回明确错误。

### 8.4 MySQL 集成测试

- 创建 `PRIMARY KEY (tenant_id, order_id)` 且 ID 高度稀疏的表；
- 使用大于 1 的并行度和较小 Chunk Size；
- 验证完整结果集、无重复结果和过滤后的精确结果；
- 包含大量相同 `tenant_id`，证明单字段分片会倾斜而联合键可以继续拆分；
- 包含最大尾部元组和最后一个不完整 Chunk；
- 使用 `EXPLAIN` 确认联合索引被选中，目标 SQL 不产生全表扫描或额外排序。

### 8.5 验证命令

```bash
mvn -q -pl flink-connector-jdbc-core -DskipITs -Dcheckstyle.skip -Drat.skip \
  -Dtest=JdbcDynamicKeysetParametersProviderTest,JdbcDynamicKeysetSqlBuilderTest,JdbcDynamicTableFactoryTest,JdbcRowDataInputFormatTest test

mvn -q -pl flink-connector-jdbc-mysql -am \
  -Dtest=MySqlDynamicKeysetTableFactoryTest,MySqlDynamicTableSourceITCase test

mvn -q -pl flink-connector-jdbc-core,flink-connector-jdbc-mysql -am \
  spotless:check checkstyle:check test
```

现有 `JdbcDynamicKeysetParametersProviderTest` 与 `JdbcRowDataInputFormatTest` 基线已通过。MySQL 集成测试依赖 Docker/Testcontainers。

## 9. 风险与影响分析

### 高风险

- **范围正确性**：联合比较、`ORDER BY`、配置字段顺序和索引顺序必须完全一致。
- **优化器差异**：MySQL 兼容语法不代表执行计划相同。OceanBase 3.1+ 是正式支持目标，必须将版本化 `EXPLAIN` 和负载验证纳入发布门禁；TiDB 仍需单独验证。
- **并发一致性**：JDBC 并行读取不是跨连接全局快照；边界发现和读取期间的 INSERT/UPDATE/DELETE 可能造成不一致。

### 中风险

- **内存**：全部 Split 参数在执行前一次性物化；联合键越宽、Split 越多，JobManager/客户端内存越高。
- **数据库压力**：缺少正确联合索引时，每个边界探查都可能退化为扫描或排序。
- **失败重试**：任务失败会重新执行整个 Split，下游必须支持幂等、主键覆盖或事务提交。
- **类型绑定**：JDBC 返回类型必须可序列化并能被 InputFormat 绑定，无符号 `BIGINT` 继续依赖 `BigInteger` 修复。
- **API 兼容**：不能改变现有 `scan.partition.column` 的解析方式。

### 低风险

- **Projection/Filter**：分片字段可以不出现在最终投影中，但必须属于物理 Source Schema。
- **Limit Pushdown**：继续使用现有单 Split 降级策略。

### 可观测性

建议日志包含：

- 有序分片字段列表；
- Chunk Size；
- 已发现 Split 数量；
- 探查总耗时和周期进度；
- 查询类型与异常分类。

默认日志不得输出密码、连接凭证或完整边界值。

## 10. 预计修改文件

| 文件 | 主要符号 | 修改原因 |
|---|---|---|
| `JdbcConnectorOptions.java` | `SCAN_PARTITION_COLUMNS` | 新增有序多字段配置 |
| `JdbcReadOptions.java` | Builder、`partitionColumnNames` | 携带不可变有序字段列表 |
| `JdbcDynamicTableFactory.java` | 参数解析与校验 | 统一解析并校验所有键字段 |
| `JdbcDynamicKeysetSqlBuilder.java` | 新类 | 统一联合键 SQL 和参数顺序 |
| `JdbcKeyTuple.java` | 新类 | 表示探查阶段的联合边界 |
| `JdbcDynamicKeysetParametersProvider.java` | 探查循环、QueryExecutor | 发现联合键边界 |
| `JdbcDynamicTableSource.java` | `getScanRuntimeProvider()` | 使用统一联合范围 SQL |
| `JdbcDynamicKeysetSqlBuilderTest.java` | 新测试 | 验证 SQL 和参数契约 |
| `JdbcDynamicKeysetParametersProviderTest.java` | Provider 测试 | 验证联合键正确性和容错 |
| `JdbcDynamicTableFactoryTest.java` | Factory 测试 | 验证配置兼容性 |
| `MySqlDynamicKeysetTableFactoryTest.java` | MySQL Factory 测试 | 多字段及 Nullable 校验 |
| `MySqlDynamicTableSourceITCase.java` | 集成场景 | 真实联合索引端到端验证 |
| 中英文 JDBC 文档 | 参数表与使用说明 | 补充能力边界和示例 |

`JdbcRowDataInputFormat.java` 与 `JdbcRowDataInputFormatTest.java` 不应新增联合键逻辑；只需保护已提交的 `BigInteger` 修复。

## 11. 可复用实施上下文

```yaml
implementation_context:
  task_summary: "将 dynamic-keyset 从单值扩展为有序联合键稀疏分片，并保持单字段兼容。"
  acceptance_criteria:
    - "现有 scan.partition.column 作业行为和参数布局不变。"
    - "联合范围完整、互斥，并使用数据库字典序。"
    - "scan.partition.columns 必须恰好包含 2 个字段。"
    - "过滤条件参与探查和扫描。"
    - "所有键字段存在且 NOT NULL，MySQL 端到端测试通过。"
    - "OceanBase 3.1+ MySQL 模式为正式支持范围，最低版本 3.1 和实际部署版本通过正确性、EXPLAIN、超时及负载验证。"
  evidence:
    authoritative_plan: "docs/plans/2026-11-02-gitnexus-plan-composite-keyset-partitioning.md"
    evidence_commit: "10849fb3cd9fc096288c9c4ea1a613cf67a792f3"
    bigint_fix_commit: "29c0e70"
  primary_symbols:
    - "JdbcDynamicKeysetParametersProvider.discoverParameterValues"
    - "JdbcDynamicTableSource.getScanRuntimeProvider"
    - "JdbcDynamicTableFactory"
  execution_path:
    - "Factory 解析一份有序键列表并校验所有字段。"
    - "Source 与 Provider 共用同一个 SQL/参数布局 Builder。"
    - "Provider 按数据库顺序发现首键与后续边界。"
    - "Provider 将上下界和过滤参数展平成可序列化数组。"
    - "InputFormat 为每行参数创建 Split，并由任务绑定标量执行 SQL。"
  verification_commands:
    - "mvn -q -pl flink-connector-jdbc-core -DskipITs -Dcheckstyle.skip -Drat.skip -Dtest=JdbcDynamicKeysetParametersProviderTest,JdbcDynamicKeysetSqlBuilderTest,JdbcDynamicTableFactoryTest,JdbcRowDataInputFormatTest test"
    - "mvn -q -pl flink-connector-jdbc-mysql -am -Dtest=MySqlDynamicKeysetTableFactoryTest,MySqlDynamicTableSourceITCase test"
    - "mvn -q -pl flink-connector-jdbc-core,flink-connector-jdbc-mysql -am spotless:check checkstyle:check test"
  avoid:
    - "不要把 scan.partition.column 改成逗号列表。"
    - "不要为联合键生成彼此独立的逐字段 BETWEEN。"
    - "不要使用 Java 比较结果定义数据库排序。"
    - "不要覆盖 BigInteger 参数绑定修复。"
    - "不要宣称 JDBC 并行快照具备 CDC 级一致性。"
```

## 12. 假设、待确认项与暂缓事项

### 实施时必须验证的假设

1. 目标 MySQL 版本能对覆盖完整联合索引前缀的行构造器范围使用预期索引。
2. OceanBase 3.1+ MySQL 模式支持与当前实现一致的行比较、排序、参数类型和查询超时语义；必须用 3.1 基线版本和实际部署版本验证。
3. 目标 TiDB MySQL 模式版本支持相同的比较语义和参数类型。
4. 支持范围内 Driver 返回的联合键标量类型均可序列化且可被 InputFormat 绑定。
5. 目标最大 Split 数和联合键宽度下，一次性物化参数的内存可接受。

### 已确认决策

1. 默认允许非唯一联合元组，不强制与 Flink DDL 主键完全一致。
2. 以 next-distinct 查询保证边界严格前进；相同元组不得被拆分到两个 Split。
3. Chunk Size 对非唯一元组是目标值而非硬上限，极端重复数据允许退化为超大 Split 或单 Split。
4. 第一版不校验数据库物理主键/唯一索引，也不新增严格主键模式；如后续增加，必须采用独立、默认关闭的配置，避免破坏兼容性。
5. OceanBase 正式支持范围为 3.1 及以上版本的 MySQL 模式；非 MySQL 模式不在本能力范围内。
6. 联合配置固定为 2 个字段；`CHAR`/`VARCHAR` 正式支持，但边界比较完全由数据库 Collation 决定。
7. `scan.partition.max-splits` 达到上限时任务失败，不自动合并尾部范围。
8. 正式支持要求完整联合索引，不接受字符串前缀索引作为上线验收依据。
9. TiDB 第一版不列入正式支持范围，后续确定精确版本并完成验证后再加入。

### 后续版本问题（不阻塞第一版）

1. 需要正式支持的 TiDB 精确版本。
2. 如果目标数据库不能优化行构造器，是否需要增加展开式字典序 Renderer。

### 本次明确暂缓

- 从旧 `InputFormatSourceFunction` 迁移到 FLIP-27 Source/SplitEnumerator；
- 增量发现 Split 和 Enumerator 状态 Checkpoint；
- 使用 CDC/Binlog 修正快照期间并发变化；
- 自动查询或创建远端联合索引；
- 在现有日志之外增加新的探查 Metrics。

## 13. 完成定义

- 单字段和多字段 dynamic-keyset 配置均有明确文档和校验。
- `scan.partition.columns` 只接受恰好 2 个字段，并具有少于/超过上限的失败测试。
- 单字段 Provider 测试继续保持当前预期参数矩阵。
- 联合 Provider 测试覆盖稀疏、过滤、重复、空表、尾部、重试、重连、超时和最大分片数。
- `CHAR`/`VARCHAR` 测试覆盖大小写敏感/不敏感 Collation、Unicode、空字符串和 `CHAR` 尾部空格，且不依赖 Java 字典序。
- MySQL Testcontainers 能并行读取稀疏联合主键表，并验证结果无遗漏、无重复。
- 首条、边界、下一不同值和数据查询的 `EXPLAIN` 均确认使用预期联合索引。
- 核心/MySQL 定向测试、格式化、Checkstyle 和受影响模块测试通过。
- `BigInteger` 参数绑定修复继续存在并通过回归测试。
- 中英文文档明确索引要求、非 CDC 一致性限制和重试语义。
- OceanBase 3.1+ MySQL 模式的最低版本 3.1 与实际部署版本必须完成语法、正确性、`EXPLAIN`、超时和负载验证，验证结果作为正式发布门禁。
- TiDB 在目标版本完成同类验证前，不声明为正式支持。

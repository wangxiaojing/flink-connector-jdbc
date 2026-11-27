# ADR-0001：基于官方 JDBC 3.4.0 迁移现有定制能力

## 状态与基线

已接受，2026-11-27。用户确认先冻结当前版本，再在独立目录迁移到官方 3.4。

- 原仓库：`/Users/wangxj/work/flink-connector-jdbc`，分支 `jdbc-composite-oceanbase-keyset`。
- 冻结 tag：`jdbc-3.3-custom-baseline-20261127`，提交 `d4ca083`。
- 新目录：`/Users/wangxj/work/flink-connector-jdbc-3.4`，分支 `jdbc-3.4-upgrade`。
- 官方 tag：`v3.4.0`，剥离后的提交 `72282c57a64edd474cc9d724ef585ab05ff3ebcd`。
- 目标运行时仍为 Flink 1.20；本地针对用户的 1.20.3 依赖验证。

## 决策

逐项 cherry-pick 自定义提交，保留来源提交号；不把原分支整体 merge 到新版，不仅修改 POM 版本。

普通扫描及 `fixed-range` 使用官方 3.4 的 `JdbcSource` / `DataStreamScanProvider`，保留官方连接恢复、类型支持、连接属性透传及 SQL Source API 实现。`JdbcDynamicTableSource` 保留官方表标识、流命名和 UID 处理，并提供六参数构造器兼容既有本地调用。

`dynamic-keyset` 显式配置的定制入口保留现有行为：

| 配置 | 运行入口 | 发现方式 |
| --- | --- | --- |
| 单列，`discovery.mode=all`（默认） | 原 `JdbcRowDataInputFormat` | 先发现全部分片 |
| 最多两列联合字段，或 `aware=oceanbase` | 原 `JdbcRowDataInputFormat` | 联合元组／OB 物理分区内分片 |
| 单列，`aware=none`，`discovery.mode=incremental` | `JdbcIncrementalSource` | 异步分批发现、按需分配 |

不扩大增量模式适用范围，原有配置校验、查询超时、累计发现超时、可恢复异常、BigInteger 绑定、谓词及投影能力继续保留。非唯一联合元组仍允许，联合字段上限为 2。

官方已经包含固定范围最后一片上界修复，以及 BigInteger 到 DECIMAL、任意 JDBC 对象到字符串转换，不再重复旧转换代码。原旧提交中 `precision > 38` 时把 DECIMAL 分支返回值改成 StringData 的不可达分支不迁移；Flink DECIMAL 精度上限仍是 38，大精度原始数值应在建表时声明 STRING。通过字段读取回归验证完整数值字符串，不能把溢出后 NULL 当作正常结果。

保留 Composite 参数缓存优化，避免每片重新生成所有参数造成 O(N²)。保留原 Lookup 谓词下推实现：不重新引入曾撤回的 Connector 过滤修补，回归测试验证 ALWAYS / NEVER 的真实行为。

## 备选方案

- 直接合并旧分支：会混入旧版本实现并掩盖官方修复，拒绝。
- 所有模式继续旧 InputFormat：会撤回官方 3.4 的 SQL Source API 升级，拒绝。
- 本轮将全部联合／OB 分区模式重写到新枚举器：扩大升级范围与恢复风险，留待独立改造。

## 限制与后果

普通／固定范围运行入口升级可能改变算子结构。未验证跨 3.3/3.4 的 checkpoint/savepoint 二进制兼容性，不能据此承诺原作业状态直接恢复。用户已有血缘定制仍需新制品的远端联调验证；本次本地升级不替代 JDBC、data_intg、SR/Kafka 链路验收。

增量路径保留原有整片重读语义，没有行级 offset 续读；端到端去重和覆盖写取决于 Sink。BATCH 下 JM 在首个有效批快照之前失败可能重新发现；队列容量不是 JM 所有分片状态内存的硬上界。不因本轮版本迁移提高一致性承诺。

不修改第三个集成业务 JAR，不构建／推送镜像，不提交远端任务，不回写 Issue。原目录及基线完整保留。

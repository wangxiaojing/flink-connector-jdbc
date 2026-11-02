# OceanBase Keyset 联合测试清单

目标表：`mall_order.sales_order_product_discount_detail`，主键 `(id, sales_order_id)`，按 `KEY(sales_order_id)` 分为 `p0`～`p15`。

## 1. 记录环境和固定测试范围

- 保存 OceanBase 完整版本、MySQL 模式、JDBC Driver 版本、Flink 版本和 Connector JAR SHA-256。
- 分别保留 OB 3.1 基线与实际部署版本的验收记录；没有实测的版本不能标记验收通过。
- 保留 `SHOW CREATE TABLE sales_order_product_discount_detail` 与实际索引定义。
- 在静默窗口或固定数据副本执行正确性对账；测试期间冻结分区 DDL。
- 明确是否包含 `deleted=1`；下列 Flink 示例仅读取 `deleted=0`，所有对账 SQL 必须使用相同条件。
- 首先确认账号可查询 `SELECT VERSION(), @@version_comment` 和目标表的 `information_schema.PARTITIONS`。

```sql
SELECT VERSION(), @@version_comment;
SELECT PARTITION_NAME, SUBPARTITION_NAME
FROM information_schema.PARTITIONS
WHERE TABLE_SCHEMA = 'mall_order'
  AND TABLE_NAME = 'sales_order_product_discount_detail'
ORDER BY PARTITION_ORDINAL_POSITION, SUBPARTITION_ORDINAL_POSITION;
```

期望存在 `p0`～`p15`，`SUBPARTITION_NAME` 全部为 NULL。测试账号权限不足、二级分区及版本不满足时必须明确失败，不能静默回退到全表扫描。

## 2. 对四类查询检查执行计划

先在 `p0` 查询一个真实首键，再选择真实的后续键作为上下界。以下数值仅是可替换的计划探查样例，不能视为实际生产边界。

```sql
-- 首键（同时保存结果作为后续查询的真实游标）
EXPLAIN SELECT id, sales_order_id
FROM sales_order_product_discount_detail PARTITION (`p0`)
WHERE deleted = 0
ORDER BY id, sales_order_id LIMIT 1;

-- 候选边界：替换两处 (0, '') 为相同的真实下界
EXPLAIN SELECT id, sales_order_id, (id, sales_order_id) > (0, '')
FROM sales_order_product_discount_detail PARTITION (`p0`)
WHERE (deleted = 0) AND (id, sales_order_id) >= (0, '')
ORDER BY id, sales_order_id LIMIT 8096, 1;

-- 下一不同元组
EXPLAIN SELECT id, sales_order_id
FROM sales_order_product_discount_detail PARTITION (`p0`)
WHERE (deleted = 0) AND (id, sales_order_id) > (0, '')
ORDER BY id, sales_order_id LIMIT 1;

-- 有界数据读取：替换上下界为前面探查得到的真实元组
EXPLAIN SELECT id, sales_order_id, discount_amount, deleted
FROM sales_order_product_discount_detail PARTITION (`p0`)
WHERE ((id, sales_order_id) >= (0, '')
  AND (1000000 IS NULL OR (id, sales_order_id) < (1000000, 'sample')))
  AND (deleted = 0);

-- 最后一个无界 Split，NULL 哨兵保持与连接器一致
EXPLAIN SELECT id, sales_order_id, discount_amount, deleted
FROM sales_order_product_discount_detail PARTITION (`p0`)
WHERE ((id, sales_order_id) >= (0, '')
  AND (NULL IS NULL OR (id, sales_order_id) < (NULL, NULL)))
  AND (deleted = 0);
```

验收记录包含：实际访问分区、主键/索引范围、排序/分布式归并、估算行数和真实执行耗时。不能仅凭 `TABLE SCAN` 算子名称判定全表扫描。抽查其他分区和不同位置的边界，包括大分区与过滤后很稀疏的范围。必要时使用与实际 Driver 一致的 PreparedStatement 重复检查绑定参数的执行效果。

## 3. Flink 测试配置

在测试环境配置账号和网络，不把真实密码写入验收材料。以下是最小字段投影；实际业务需要的其他字段按源表类型补充。

```sql
CREATE TEMPORARY TABLE ob_discount_source (
  id DECIMAL(20, 0) NOT NULL,
  sales_order_id VARCHAR(32) NOT NULL,
  discount_amount DECIMAL(20, 0),
  deleted INT NOT NULL
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://HOST:PORT/mall_order',
  'username' = 'TEST_USER',
  'password' = 'TEST_PASSWORD',
  'table-name' = 'sales_order_product_discount_detail',
  'scan.partition.strategy' = 'dynamic-keyset',
  'scan.partition.columns' = 'id,sales_order_id',
  'scan.partition.aware' = 'oceanbase',
  'scan.partition.chunk-size' = '8096',
  'scan.partition.max-splits' = '100000',
  'scan.partition.discovery.max-retries' = '3',
  'scan.partition.discovery.retry-backoff' = '1 s',
  'scan.partition.discovery.query-timeout' = '60 s',
  'scan.partition.discovery.total-timeout' = '30 min'
);

-- 将结果写入已准备的测试 Sink；不使用 print Sink 承接大表全部数据。
INSERT INTO prepared_test_sink
SELECT id, sales_order_id, discount_amount, deleted
FROM ob_discount_source WHERE deleted = 0;
```

全量测试不要加 LIMIT；LIMIT 下推会沿用单查询降级，不验证分区感知切片。`scan.fetch-size` 和 Driver 游标参数另做对比试验，不能把 fetch size 等同于 Split 大小。

## 4. 正确性与恢复

- 静态数据下对比全表与逐分区过滤后行数、联合主键集合、金额汇总及抽样字段值。总数相同不能替代主键集合核对。
- 覆盖空分区、小于一个 Chunk、最后不足一个 Chunk、极大 unsigned id、字符串大小写/Unicode/空字符串与重复元组测试表。
- 检查探查中途断线时重试当前游标；检查 TaskManager 重启后任务完成且最终状态 Sink 对账正确。
- 对 append Sink 单独记录重复输出，按现有 Split 重读语义解释，不能宣称端到端 Exactly Once。
- 对新路径测试全局 LIMIT、投影不包含分片键、多个下推过滤条件与未下推条件。
- 非恢复性 SQL 错误立即失败；单查询超时、重试耗尽、总预算不足和 max-splits 达到上限时均有明确结束原因。

## 5. 性能和日志

以并行度 4、8、16 逐级测试，逐次记录 Source 吞吐、首条数据等待时间、探查耗时、分片耗时分布、OB CPU/IO、活跃连接、RPC 和慢查询。达到资源或业务延迟阈值时停止提高并发。另对比不同 Chunk Size 的查询数量、规划内存和吞吐，保留相同数据集与 Filter。

日志期望：

- `Starting JDBC keyset discovery`：字段、模式、Chunk Size 与上限。
- `partition-start` / `Finished JDBC keyset partition`：分区序号、耗时、分区 Split/查询数。
- `JDBC keyset discovery progress`：每新增 1000 个 Split 或 30 秒检查点的累计进度。
- `discovery summary: status=completed/failed`：最终分片、查询、next-distinct、重试/重连次数与异常类型。

进度日志按查询/分片检查点触发，不是阻塞查询期间的后台心跳。读取完成仍以 Flink 作业/Source 状态和下游对账为准，不能仅凭“探查 completed”判断数据已全部写完。

## 6. 验收记录

| 环境/版本 | 数据规模/Filter | 并行度/Chunk Size | 正确性 | EXPLAIN | 恢复 | 负载 | 结论 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| OB 3.1 基线 | 待填写 | 待填写 | 未验证 | 未验证 | 未验证 | 未验证 | 待验收 |
| 实际部署版本 | 待填写 | 待填写 | 未验证 | 未验证 | 未验证 | 未验证 | 待验收 |

本地 H2/模拟分区测试证明代码路径和参数布局；MySQL/OceanBase 实例测试与生产负载结论需单独记录，不混为一项通过状态。

# JDBC 双字段 Keyset 与 OceanBase 分区感知扫描

## 启用方式

新能力必须显式配置；原有 `scan.partition.column`、fixed-range、普通扫描和 Lookup Join 保持原执行路径。

```sql
CREATE TABLE discount_source (
  id DECIMAL(20, 0) NOT NULL,
  sales_order_id VARCHAR(32) NOT NULL,
  discount_amount DECIMAL(20, 0)
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://HOST:PORT/mall_order',
  'table-name' = 'sales_order_product_discount_detail',
  'username' = 'USER',
  'password' = 'PASSWORD',
  'scan.partition.strategy' = 'dynamic-keyset',
  'scan.partition.columns' = 'id,sales_order_id',
  'scan.partition.aware' = 'oceanbase',
  'scan.partition.chunk-size' = '8096',
  'scan.partition.max-splits' = '100000',
  'scan.partition.discovery.query-timeout' = '60 s',
  'scan.partition.discovery.total-timeout' = '30 min'
);
```

`BIGINT UNSIGNED` 必须映射为 Flink `DECIMAL(20,0)`，不能缩窄为有符号 BIGINT。

| 配置 | 语义 |
| --- | --- |
| `scan.partition.columns` | 恰好两个有序、不同、非空的物理字段，与 `scan.partition.column` 互斥 |
| `scan.partition.aware` | 默认 `none`；`oceanbase` 表示先枚举物理分区，再在每个分区内部切片 |
| `scan.partition.chunk-size` | 分片目标行数，重复元组可能令分片超过该值 |
| `scan.partition.max-splits` | 全任务上限，所有物理分区共用；超过时失败，不自动合并尾部 |

仅联合分片时省略 `aware`，在整个逻辑表上生成联合范围。物理分区感知也支持与单字段 `scan.partition.column` 配合使用。

新路径支持整数、DECIMAL、CHAR、VARCHAR、DATE、TIME 和无时区 TIMESTAMP；所有分片字段必须声明为 NOT NULL。默认允许非唯一元组，不强制匹配 Flink DDL 主键。浮点、二进制和复杂类型被拒绝。旧单字段路径的类型处理保持原样。

## 执行过程

OceanBase 模式查询 `SELECT VERSION()`，要求能识别 OceanBase 3.1+，随后读取 `information_schema.PARTITIONS`。账号需要访问目标表及其分区元数据。

第一版支持单级分区表；二级分区明确报错，避免遗漏。非分区表使用单个逻辑表范围。`table-name` 使用不带库名前缀、不带引号的表名，数据库通过 JDBC URL 指定。

对 `p0` 的边界查询类似：

```sql
SELECT id, sales_order_id, (id, sales_order_id) > (?, ?)
FROM sales_order_product_discount_detail PARTITION (`p0`)
WHERE (id, sales_order_id) >= (?, ?)
ORDER BY id, sales_order_id
LIMIT 8096, 1;
```

额外的布尔列由数据库判断边界是否严格前进。如果候选元组与当前游标在数据库 Collation 下相等，则查询下一不同元组。Java 不参与字典序比较。相同元组不会跨 Split 拆开；整表同值允许退化为一个 Split。

最终 Split 携带分区名、查询 SQL 和扁平 JDBC 参数：

```sql
SELECT id, sales_order_id, discount_amount
FROM sales_order_product_discount_detail PARTITION (`p0`)
WHERE ((id, sales_order_id) >= (?, ?)
  AND (? IS NULL OR (id, sales_order_id) < (?, ?)));
```

末尾 Split 的上界为 NULL。下推的业务 Filter 同时参与首键、候选边界、下一不同元组和数据读取。未能下推的条件仍由 Flink 处理，因此不能保证按所有 SQL WHERE 条件切片。

探查串行执行，共用一个连接，单个分区内复用 PreparedStatement；分区结束后释放 Statement。瞬态失败退避重试，连接异常重建连接并重试当前游标；总超时覆盖版本检查、分区枚举、全部分区探查与退避。读取并行度由 Flink Source 并行度控制。

日志包含每个分区的开始/完成、分区耗时及 Split/查询数量；每新增 1000 个 Split 或经过 30 秒，在查询/分片检查点输出进度。最终成功/失败汇总含 `splits`、`queries`（包含重试的执行尝试）、`nextDistinct`、`retries`、`reconnects`、`elapsedMs` 和 `failureType`。重试附带 SQLState/错误码。日志不输出边界值和绑定参数；重复元组超过目标行数时每个分区首次输出告警。没有后台心跳线程，因此单次阻塞查询仍受 Driver 超时控制。

全局 LIMIT 下推时沿用现有单查询降级语义，避免给每个分区分别施加 LIMIT。

## 上线条件与限制

- OceanBase 3.1+ MySQL 模式是验收目标，当前仍需在真实 3.1 基线和实际部署版本完成验收；本地模拟路由测试不代表数据库兼容性验收已完成。
- 对示例表优先使用主键 `(id, sales_order_id)` 顺序，无需先创建额外索引。
- Connector 不自动检查物理索引；上线前对首键、候选边界、下一不同元组、有界/无界数据读取及实际 Filter 执行 EXPLAIN。
- 查看 `partitions` 是否只含目标分区，并检查 `range_cond`/扫描范围、排序及实际耗时。OceanBase 的 TABLE SCAN 算子名本身不代表全表扫描。
- 字符串索引必须覆盖完整字段，不能把前缀索引作为正式支持条件；所有连接的字符集与 Collation 必须一致。
- 本次任务使用探查时获得的分区列表；探查和读取期间禁止新增、删除、重分区等分区 DDL。分区缺失时失败，禁止静默跳过。
- JDBC 多连接没有全局一致快照；并发增删改可能导致不一致，Split 重试可能重复输出，下游需要幂等或事务能力。
- Split 在执行前一次性物化，内存随 Split 数量、字段宽度及查询长度增长；在生产规模压测中评估上限。
- TiDB 暂不属于正式支持范围。未启用新参数的单字段字符串排序行为不在本次修改范围。

## English operational contract

The new path is opt-in: configure exactly two ordered `scan.partition.columns`, and optionally `scan.partition.aware=oceanbase`. Existing scalar, fixed-range, ordinary scan, lookup, and global-limit fallback paths retain their previous behavior. Awareness also accepts the existing singular column option.

OceanBase awareness enumerates single-level physical partitions and executes every discovery/data query within its explicit `PARTITION` scope. Subpartitioned tables fail explicitly. Use an unqualified table name and select the database in the JDBC URL. The global split limit and total discovery timeout span all partitions. Transient failures retry; connection failures reconnect at the current cursor. Database collation determines progress, including CHAR/VARCHAR equality.

OceanBase 3.1+ MySQL mode is the release target, pending real baseline/deployed-version acceptance. Validate partition scope, index ranges, sorting, timeouts and load with actual EXPLAIN and runtime evidence. No physical-index introspection or global snapshot is provided. Freeze partition DDL during a scan; retries may repeat rows. Splits are eagerly materialized. TiDB is not a formal first-release target.

---
title: JDBC
weight: 6
type: docs
aliases:
  - /zh/dev/table/connectors/jdbc.html
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

<a name="jdbc-sql-connector"></a>

# JDBC SQL 连接器

{{< label "Scan Source: Bounded" >}}
{{< label "Lookup Source: Sync Mode" >}}
{{< label "Sink: Batch" >}}
{{< label "Sink: Streaming Append & Upsert Mode" >}}

JDBC 连接器允许使用 JDBC 驱动向任意类型的关系型数据库读取或者写入数据。本文档描述了针对关系型数据库如何通过建立 JDBC 连接器来执行 SQL 查询。

如果在 DDL 中定义了主键，JDBC sink 将以 upsert 模式与外部系统交换 UPDATE/DELETE 消息；否则，它将以 append 模式与外部系统交换消息且不支持消费 UPDATE/DELETE 消息。


依赖
------------

{{< sql_connector_download_table "jdbc" >}}

JDBC 连接器不是二进制发行版的一部分，请查阅[这里]({{< ref "docs/dev/configuration/overview" >}})了解如何在集群运行中引用 JDBC 连接器。

在连接到具体数据库时，也需要对应的驱动依赖，目前支持的驱动如下：

| Driver     | Group Id                   | Artifact Id            | JAR                                                                                                                         |
|:-----------|:---------------------------|:-----------------------|:----------------------------------------------------------------------------------------------------------------------------|
| MySQL      | `mysql`                    | `mysql-connector-java` | [下载](https://repo.maven.apache.org/maven2/mysql/mysql-connector-java/)                                                      |
| Oracle     | `com.oracle.database.jdbc` | `ojdbc8`               | [下载](https://mvnrepository.com/artifact/com.oracle.database.jdbc/ojdbc8)                                                    | 
| PostgreSQL | `org.postgresql`           | `postgresql`           | [下载](https://jdbc.postgresql.org/download/)                                                                                 |
| Derby      | `org.apache.derby`         | `derby`                | [下载](http://db.apache.org/derby/derby_downloads.html)                                                                       |
| SQL Server | `com.microsoft.sqlserver`  | `mssql-jdbc`           | [下载](https://docs.microsoft.com/en-us/sql/connect/jdbc/download-microsoft-jdbc-driver-for-sql-server?view=sql-server-ver16) |
| CrateDB    | `io.crate`                 | `crate-jdbc`           | [下载](https://repo1.maven.org/maven2/io/crate/crate-jdbc/)                                                                   |
| Db2        | `com.ibm.db2.jcc`          | `db2jcc`               | [下载](https://www.ibm.com/support/pages/download-db2-fix-packs-version-db2-linux-unix-and-windows)                           |
| Trino      | `io.trino`                 | `trino-jdbc`           | [下载](https://repo1.maven.org/maven2/io/trino/trino-jdbc/)                                                                   |
| OceanBase  | `com.oceanbase`            | `oceanbase-client`     | [下载](https://repo1.maven.org/maven2/com/oceanbase/oceanbase-client/)                                                        |

当前，JDBC 连接器和驱动不在 Flink 二进制发布包中，请参阅[这里]({{< ref "docs/dev/configuration/overview" >}})了解在集群上执行时如何连接它们。


<a name="how-to-create-a-jdbc-table"></a>

如何创建 JDBC 表
----------------

JDBC table 可以按如下定义：

```sql
-- 在 Flink SQL 中注册一张 MySQL 表 'users'
CREATE TABLE MyUserTable (
  id BIGINT,
  name STRING,
  age INT,
  status BOOLEAN,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
   'connector' = 'jdbc',
   'url' = 'jdbc:mysql://localhost:3306/mydatabase',
   'table-name' = 'users'
);

-- 从另一张表 "T" 将数据写入到 JDBC 表中
INSERT INTO MyUserTable
SELECT id, name, age, status FROM T;

-- 查看 JDBC 表中的数据
SELECT id, name, age, status FROM MyUserTable;

-- JDBC 表在时态表关联中作为维表
SELECT * FROM myTopic
LEFT JOIN MyUserTable FOR SYSTEM_TIME AS OF myTopic.proctime
ON myTopic.key = MyUserTable.id;
```

<a name="connector-options"></a>

连接器参数
----------------

<table class="table table-bordered">
    <thead>
      <tr>
        <th class="text-left" style="width: 25%">参数</th>
        <th class="text-left" style="width: 8%">是否必填</th>
        <th class="text-left" style="width: 7%">默认值</th>
        <th class="text-left" style="width: 10%">类型</th>
        <th class="text-left" style="width: 50%">描述</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td><h5>connector</h5></td>
      <td>必填</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>指定使用什么类型的连接器，这里应该是<code>'jdbc'</code>。</td>
    </tr>
    <tr>
      <td><h5>url</h5></td>
      <td>必填</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>JDBC 数据库 url。</td>
    </tr>
    <tr>
      <td><h5>table-name</h5></td>
      <td>必填</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>连接到 JDBC 表的名称。</td>
    </tr>
    <tr>
      <td><h5>driver</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>用于连接到此 URL 的 JDBC 驱动类名，如果不设置，将自动从 URL 中推导。</td>
    </tr>
    <tr>
      <td><h5>compatible-mode</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>数据库的兼容模式。</td>
    </tr>
    <tr>
      <td><h5>username</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>JDBC 用户名。如果指定了 <code>'username'</code> 和 <code>'password'</code> 中的任一参数，则两者必须都被指定。</td>
    </tr>
    <tr>
      <td><h5>password</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>JDBC 密码。</td>
    </tr>
    <tr>
      <td><h5>connection.max-retry-timeout</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">60s</td>
      <td>Duration</td>
      <td>最大重试超时时间，以秒为单位且不应该小于 1 秒。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.strategy</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">fixed-range</td>
      <td>String</td>
      <td>有界读取的分片策略。支持 <code>fixed-range</code> 和 <code>dynamic-keyset</code>。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.column</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>用于将输入进行分区的列名。请参阅下面的<a href="#分区扫描">分区扫描</a>部分了解更多详情。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.columns</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>dynamic-keyset 的两个有序、不同、NOT NULL 物理分片字段，例如 <code>id,sales_order_id</code>。必须恰好两个，与 <code>scan.partition.column</code> 互斥。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.aware</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">none</td>
      <td>String</td>
      <td>物理分区感知模式：<code>none</code> 或 <code>oceanbase</code>，仅用于 dynamic-keyset。OceanBase 模式先枚举单级物理分区，再在每个分区内探查和读取；可搭配单字段或双字段。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.num</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>分区数。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.lower-bound</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>第一个分区的最小值。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.upper-bound</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>最后一个分区的最大值。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.chunk-size</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td><code>dynamic-keyset</code> 发现每个分片边界时使用的目标行数，必须大于 0。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.max-splits</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">100000</td>
      <td>Integer</td>
      <td><code>dynamic-keyset</code> 最多允许发现的分片数；超过前会终止探查。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.discovery.max-retries</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>每条 <code>dynamic-keyset</code> 探查查询失败后的最大重试次数。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.discovery.retry-backoff</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">1s</td>
      <td>Duration</td>
      <td><code>dynamic-keyset</code> 探查查询重试之间的等待时间。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.discovery.query-timeout</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">5min</td>
      <td>Duration</td>
      <td>应用于每条 <code>dynamic-keyset</code> 探查查询的 JDBC 超时时间。</td>
    </tr>
    <tr>
      <td><h5>scan.partition.discovery.total-timeout</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">30min</td>
      <td>Duration</td>
      <td><code>dynamic-keyset</code> 整个边界探查阶段的最长时间，包括查询、重试和重试退避。</td>
    </tr>
    <tr>
      <td><h5>scan.fetch-size</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">0</td>
      <td>Integer</td>
      <td>每次循环读取时应该从数据库中获取的行数。如果指定的值为 <code>'0'</code>，则该配置项会被忽略。</td>
    </tr>
    <tr>
      <td><h5>scan.auto-commit</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">true</td>
      <td>Boolean</td>
      <td>在 JDBC 驱动程序上设置 <a href="https://docs.oracle.com/javase/tutorial/jdbc/basics/transactions.html#commit_transactions">auto-commit</a> 标志，
      它决定了每个语句是否在事务中自动提交。有些 JDBC 驱动程序，特别是
      <a href="https://jdbc.postgresql.org/documentation/head/query.html#query-with-cursor">Postgres</a>，可能需要将此设置为 false 以便流化结果。</td>
    </tr>
    <tr>
      <td><h5>lookup.cache</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">NONE</td>
      <td><p>枚举类型</p>可选值: NONE, PARTIAL</td>
      <td>维表的缓存策略。 目前支持 NONE（不缓存）和 PARTIAL（只在外部数据库中查找数据时缓存）。</td>
    </tr>
    <tr>
      <td><h5>lookup.partial-cache.max-rows</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>维表缓存的最大行数，若超过该值，则最老的行记录将会过期。
      使用该配置时 "lookup.cache" 必须设置为 "PARTIAL”。请参阅下面的 <a href="#lookup-cache">Lookup Cache</a> 部分了解更多详情。</td>
    </tr>
    <tr>
      <td><h5>lookup.partial-cache.expire-after-write</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Duration</td>
      <td>在记录写入缓存后该记录的最大保留时间。
      使用该配置时 "lookup.cache" 必须设置为 "PARTIAL”。请参阅下面的 <a href="#lookup-cache">Lookup Cache</a> 部分了解更多详情。</td>
    </tr>
    <tr>
      <td><h5>lookup.partial-cache.expire-after-access</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Duration</td>
      <td>在缓存中的记录被访问后该记录的最大保留时间。
      使用该配置时 "lookup.cache" 必须设置为 "PARTIAL”。请参阅下面的 <a href="#lookup-cache">Lookup Cache</a> 部分了解更多详情。</td>
    </tr>
    <tr>
      <td><h5>lookup.partial-cache.cache-missing-key</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">true</td>
      <td>Boolean</td>
      <td>是否缓存维表中不存在的键，默认为true。
        使用该配置时 "lookup.cache" 必须设置为 "PARTIAL”。</td>
    </tr>
    <tr>
      <td><h5>lookup.max-retries</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>查询数据库失败的最大重试次数。</td>
    </tr>
    <tr>
      <td><h5>filter.handling.policy</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">always</td>
      <td>枚举值，可选项: always, never</td>
      <td>过滤器下推策略，支持的策略有:
          <ul>
            <li><code>always</code>: 始终将支持的过滤器下推到数据库.</li>
            <li><code>never</code>: 不将任何过滤器下推到数据库.</li>
          </ul>
      </td>
    </tr>
    <tr>
      <td><h5>sink.buffer-flush.max-rows</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">100</td>
      <td>Integer</td>
      <td>flush 前缓存记录的最大值，可以设置为 <code>'0'</code> 来禁用它。</td>
    </tr>
    <tr>
      <td><h5>sink.buffer-flush.interval</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">1s</td>
      <td>Duration</td>
      <td>flush 间隔时间，超过该时间后异步线程将 flush 数据。可以设置为 <code>'0'</code> 来禁用它。注意, 为了完全异步地处理缓存的 flush 事件，可以将 <code>'sink.buffer-flush.max-rows'</code> 设置为 <code>'0'</code> 并配置适当的 flush 时间间隔。</td>
    </tr>
    <tr>
      <td><h5>sink.max-retries</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>写入记录到数据库失败后的最大重试次数。</td>
    </tr>
    <tr>
      <td><h5>sink.parallelism</h5></td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>用于定义 JDBC sink 算子的并行度。默认情况下，并行度是由框架决定：使用与上游链式算子相同的并行度。</td>
    </tr>          
    </tbody>
</table>

### 已弃用的配置
这些弃用配置已经被上述的新配置代替，而且最终会被弃用。请优先考虑使用新配置。
<table>
    <thead>
      <tr>
        <th class="text-left" style="width: 25%">Option</th>
        <th class="text-left" style="width: 8%">Required</th>
        <th class="text-left" style="width: 8%">Forwarded</th>
        <th class="text-left" style="width: 7%">Default</th>
        <th class="text-left" style="width: 10%">Type</th>
        <th class="text-left" style="width: 42%">Description</th>
      </tr>
    </thead>
    <tbody>
        <tr>
          <td><h5>lookup.cache.max-rows</h5></td>
          <td>optional</td>
          <td>yes</td>
          <td style="word-wrap: break-word;">(none)</td>
          <td>Integer</td>
          <td>请配置 "lookup.cache" = "PARTIAL" 并使用 "lookup.partial-cache.max-rows" 代替</td>
        </tr>
        <tr>
          <td><h5>lookup.cache.ttl</h5></td>
          <td>optional</td>
          <td>yes</td>
          <td style="word-wrap: break-word;">(none)</td>
          <td>Duration</td>
          <td>请配置 "lookup.cache" = "PARTIAL" 并使用 "lookup.partial-cache.expire-after-write" 代替</td>
        </tr>
        <tr>
          <td><h5>lookup.cache.caching-missing-key</h5></td>
          <td>optional</td>
          <td>yes</td>
          <td style="word-wrap: break-word;">true</td>
          <td>Boolean</td>
          <td>请配置 "lookup.cache" = "PARTIAL" 并使用 "lookup.partial-cache.cache-missing-key" 代替</td>
        </tr>
    </tbody>
<table>

<a name="features"></a>

特性
--------

<a name="key-handling"></a>

### 键处理

当写入数据到外部数据库时，Flink 会使用 DDL 中定义的主键。如果定义了主键，则连接器将以 upsert 模式工作，否则连接器将以 append 模式工作。

在 upsert 模式下，Flink 将根据主键判断插入新行或者更新已存在的行，这种方式可以确保幂等性。为了确保输出结果是符合预期的，推荐为表定义主键并且确保主键是底层数据库中表的唯一键或主键。在 append 模式下，Flink 会把所有记录解释为 INSERT 消息，如果违反了底层数据库中主键或者唯一约束，INSERT 插入可能会失败。

有关 PRIMARY KEY 语法的更多详细信息，请参见 [CREATE TABLE DDL]({{< ref "docs/dev/table/sql/create" >}}#create-table)。

<a name="partitioned-scan"></a>

### 分区扫描

为了在并行 `Source` task 实例中加速读取数据，Flink 为 JDBC table 提供了分区扫描的特性。

在默认 `fixed-range` 策略下，如果下述分区扫描参数中的任一项被指定，则下述所有的分区扫描参数必须都被指定。这些参数描述了在多个 task 并行读取数据时如何对表进行分区。
`scan.partition.column` 必须是相关表中的数字、日期或时间戳列。注意，`scan.partition.lower-bound` 和 `scan.partition.upper-bound` 用于决定分区的起始位置和过滤表中的数据。如果是批处理作业，也可以在提交 flink 作业之前获取最大值和最小值。

- `scan.partition.column`：输入用于进行分区的列名。
- `scan.partition.num`：分区数。
- `scan.partition.lower-bound`：第一个分区的最小值。
- `scan.partition.upper-bound`：最后一个分区的最大值。

当 MySQL 分片键非常稀疏，或下推的过滤条件使键空间出现大量空洞时，可以使用 `dynamic-keyset`。它按照过滤后真实存在的数据发现边界，不再按 lower/upper 的数值距离均分。该模式不能再配置 `scan.partition.num`、`scan.partition.lower-bound` 和 `scan.partition.upper-bound`。

```sql
CREATE TABLE orders_snapshot (
  id BIGINT NOT NULL,
  status STRING,
  ...
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://mysql-host:3306/app',
  'table-name' = 'orders',
  'scan.partition.strategy' = 'dynamic-keyset',
  'scan.partition.column' = 'id',
  'scan.partition.chunk-size' = '8096',
  'scan.partition.max-splits' = '100000',
  'scan.partition.discovery.max-retries' = '3',
  'scan.partition.discovery.retry-backoff' = '1s',
  'scan.partition.discovery.query-timeout' = '5min',
  'scan.partition.discovery.total-timeout' = '30min'
);
```

该策略只执行有界历史快照，不读取 binlog，也不会持续捕获某个分片读取完成之后发生的变更。数据任务启动前，Source 会先执行 `MIN(key)`，然后重复执行带排序和 LIMIT 的边界查询。数据分片使用 `key >= start AND key < end` 的左闭右开范围，最后一个分片没有上界。连接器已经接受并下推的过滤条件会同时用于边界探查和数据查询。

要求与限制：

- 原单字段且未开启物理分区感知的路径仍只支持 MySQL 方言。
- Flink DDL 中的分片列必须声明为 `NOT NULL`，物理表中也不能存在空键；空键不属于任何生成的范围。
- 分片列应稳定、可排序并建立索引，推荐使用主键或唯一键。没有合适索引时，重复的边界查询可能反复扫描和排序表。
- `scan.partition.chunk-size` 控制边界探查的目标行数，不直接等于 Flink 并行度。最终发现的范围数决定输入分片数；大量重复键可能使单个分片超过目标行数。
- SQL 存在可下推的全局 `LIMIT` 时会退化为一个输入分片，以保证 LIMIT 仍然是全局且精确的。
- 所有边界在数据分片开始读取前发现。chunk size 越小，数据库探查查询和 Flink 分片越多。
- 最小值、边界和下一个不同值三类探查查询分别复用一个 PreparedStatement。瞬时语句异常在当前连接重试；可恢复连接异常、JDBC 连接异常以及 SQLState 为 `08` 类的异常会关闭失效连接、重新建连，并从当前边界继续，不会从头重新探查。其他 SQL 异常立即失败。重试次数按每条探查查询计算。
- `scan.partition.discovery.query-timeout` 限制单条 JDBC 查询，`scan.partition.discovery.total-timeout` 限制包含重试退避在内的整个探查阶段。JDBC 查询超时以秒为粒度，运行中查询能否及时取消取决于具体驱动。
- 每发现 1000 个分片记录一次进度日志。
- `scan.partition.max-splits` 限制规划阶段保存在内存中的分片数量。触发限制时应优先增大 chunk size；直接提高上限也会增加 JobManager 内存和调度压力。
- 并发插入、更新或删除可能使记录跨越已经发现的边界。本实现无法在多个 JDBC 连接之间建立全局一致的 repeatable-read 快照。应在静默窗口执行、读取数据库快照/只读副本，或接受尽力而为的快照一致性。
- 故障恢复时，有界分片可能被重新读取。下游 append sink 需要容忍重复；幂等/upsert sink 应使用稳定主键。

### 双字段 Keyset 与 OceanBase 分区感知

以下配置显式启用新扫描路径，原单字段与 fixed-range 执行路径保持原行为：

```sql
'scan.partition.strategy' = 'dynamic-keyset',
'scan.partition.columns' = 'id,sales_order_id',
'scan.partition.aware' = 'oceanbase',
'scan.partition.chunk-size' = '8096'
```

省略 `aware`（默认 `none`）时在整个逻辑表上探查联合范围。设置 `oceanbase` 后读取 `information_schema.PARTITIONS`，每条探查和数据 SQL 显式使用 `PARTITION(pN)`。该模式也可配合单字段 `scan.partition.column`。第一版拒绝二级分区。新路径的 `table-name` 必须是不带库名前缀、未加引号的表名，数据库由 JDBC URL 指定；不符合时提前报错。

两个分片字段必须是不同的非空物理字段。支持整数、DECIMAL、CHAR、VARCHAR、DATE、TIME、无时区 TIMESTAMP；拒绝浮点、二进制和复杂类型。MySQL `BIGINT UNSIGNED` 在 Flink 中映射为 `DECIMAL(20,0)`。允许非唯一元组，不强制声明 Flink 主键。数据库通过自己的 Collation 决定字典序和边界严格前进，候选元组等值时查询下一不同元组。相同元组始终落在一个 Split 内，因此单个重复值组可能超过 chunk size。

已接受的过滤条件参与所有探查和数据查询；未下推条件仍由 Flink 过滤，不能减少边界探查工作量。全局 LIMIT 下推时沿用单查询降级，不枚举物理分区。

OceanBase 3.1+ MySQL 模式为正式支持验收目标，仍须在最低基线和实际部署版本完成验收。`jdbc:mysql:` 使用 MySQL Connector/J；`jdbc:oceanbase:` 需要 OceanBase 模块及驱动，并使用 MySQL 兼容模式。连接器不自动检查或创建索引。上线前对首键、边界、下一不同元组、有界/无界数据查询加上真实 Filter 执行 EXPLAIN 和负载测试，优先利用与分片顺序一致、覆盖完整字符串字段的索引；前缀索引不能作为验收依据。指定单个分区不等于保证高效索引范围扫描。

探查串行执行，分区内复用 Statement；总超时和最大 Split 数覆盖全部分区。日志包含分区开始/完成、查询尝试数、next-distinct 次数、重试/重连次数及耗时。每新增 1000 个 Split 或经过 30 秒，在查询/分片检查点输出进度（不是后台心跳）。失败汇总记录异常类型，重试记录 SQLState 和数据库错误码，不输出游标值和查询参数。运行中 SQL 取消仍取决于驱动。

一次探查固化物理分区列表；整个探查和读取期间应冻结分区 DDL。Split 及查询 SQL 一次性物化，需要按生产规模评估规划内存。多连接扫描不提供全局一致快照；探查断线后重试当前游标，数据读取失败则依赖 Flink 恢复，可能重读整个 Split。TiDB 暂不列入第一版正式支持范围。本地自动化测试不能代替真实数据库执行计划、性能和作业重启验收。

<a name="lookup-cache"></a>

### Lookup Cache

JDBC 连接器可以用在时态表关联中作为一个可 lookup 的 source (又称为维表)，当前只支持同步的查找模式。

默认情况下，lookup cache 是未启用的，你可以将 `lookup.cache` 设置为 `PARTIAL` 参数来启用。

lookup cache 的主要目的是用于提高时态表关联 JDBC 连接器的性能。默认情况下，lookup cache 不开启，所以所有请求都会发送到外部数据库。
当 lookup cache 被启用时，每个进程（即 TaskManager）将维护一个缓存。Flink 将优先查找缓存，只有当缓存未查找到时才向外部数据库发送请求，并使用返回的数据更新缓存。
当缓存命中最大缓存行 `lookup.partial-cache.max-rows` 或当行超过 `lookup.partial-cache.expire-after-write` 或 `lookup.partial-cache.expire-after-access` 指定的最大存活时间时，缓存中的行将被设置为已过期。
缓存中的记录可能不是最新的，用户可以将缓存记录超时设置为一个更小的值以获得更好的刷新数据，但这可能会增加发送到数据库的请求数。所以要做好吞吐量和正确性之间的平衡。

默认情况下，flink 会缓存主键的空查询结果，你可以通过将 `lookup.partial-cache.cache-missing-key` 设置为 false 来切换行为。

<a name="idempotent-writes"></a>

### 幂等写入

如果在 DDL 中定义了主键，JDBC sink 将使用 upsert 语义而不是普通的 INSERT 语句。upsert 语义指的是如果底层数据库中存在违反唯一性约束，则原子地添加新行或更新现有行，这种方式确保了幂等性。

如果出现故障，Flink 作业会从上次成功的 checkpoint 恢复并重新处理，这可能导致在恢复过程中重复处理消息。强烈推荐使用 upsert 模式，因为如果需要重复处理记录，它有助于避免违反数据库主键约束和产生重复数据。

除了故障恢复场景外，数据源（kafka topic）也可能随着时间的推移自然地包含多个具有相同主键的记录，这使得 upsert 模式是用户期待的。

由于 upsert 没有标准的语法，因此下表描述了不同数据库的 DML 语法：

<table class="table table-bordered" style="width: 60%">
    <thead>
      <tr>
        <th class="text-left">Database</th>
        <th class="text-left">Upsert Grammar</th>
       </tr>
    </thead>
    <tbody>
        <tr>
            <td>MySQL</td>
            <td>INSERT .. ON DUPLICATE KEY UPDATE ..</td>
        </tr>
        <tr>
            <td>Oracle</td>
            <td>MERGE INTO .. USING (..) ON (..) <br>
                WHEN MATCHED THEN UPDATE SET (..) <br>
                WHEN NOT MATCHED THEN INSERT (..) <br>
                VALUES (..)</td>
        <tr>
            <td>PostgreSQL</td>
            <td>INSERT .. ON CONFLICT .. DO UPDATE SET ..</td>
        </tr>
        <tr>
            <td>MS SQL Server</td>
            <td>MERGE INTO .. USING (..) ON (..) <br>
                WHEN MATCHED THEN UPDATE SET (..) <br>
                WHEN NOT MATCHED THEN INSERT (..) <br>
                VALUES (..)</td>
        </tr>
        <tr>
            <td>Db2</td>
            <td>MERGE INTO .. AS TARGET USING TABLE (VALUES (..)) AS SOURCE (..) ON (..) <br>
                WHEN MATCHED THEN UPDATE SET .. <br>
                WHEN NOT MATCHED THEN INSERT (..) <br>
                VALUES (..)</td>
        </tr>
    </tbody>
</table>

<a name="jdbc-catalog"></a>

JDBC Catalog
------------

`JdbcCatalog` 允许用户通过 JDBC 协议将 Flink 连接到关系数据库。

目前，JDBC Catalog 有以下实现：Postgres Catalog、MySQL Catalog、CrateDB Catalog 和 OceanBase Catalog。目前支持如下 catalog 方法。其他方法目前尚不支持。

```java
databaseExists(String databaseName);
listDatabases();
getDatabase(String databaseName);
listTables(String databaseName);
getTable(ObjectPath tablePath);
tableExists(ObjectPath tablePath);
```

其他的 `Catalog` 方法现在尚不支持。

<a name="usage-of-jdbc-catalog"></a>

### JDBC Catalog 的使用

本小节主要描述如何创建并使用 JDBC Catalog。
请参阅 [依赖](#依赖) 部分了解如何配置 JDBC 连接器和相应的驱动。

JDBC catalog 支持以下参数:
- `name`：必填，catalog 的名称。
- `default-database`：必填，默认要连接的数据库。
- `username`：必填，数据库账户的用户名。
- `password`：必填，账户的密码。
- `base-url`：必填，（不应该包含数据库名）
  - 对于 Postgres Catalog `base-url` 应为 `"jdbc:postgresql://<ip>:<port>"` 的格式。
  - 对于 MySQL Catalog `base-url` 应为 `"jdbc:mysql://<ip>:<port>"` 的格式。
  - 对于 OceanBase Catalog `base-url` 应为 `"jdbc:oceanbase://<ip>:<port>"` 的格式。
- `compatible-mode`: 选填，数据库的兼容模式。

{{< tabs "10bd8bfb-674c-46aa-8a36-385537df5791" >}}
{{< tab "SQL" >}}
```sql
CREATE CATALOG my_catalog WITH(
    'type' = 'jdbc',
    'default-database' = '...',
    'username' = '...',
    'password' = '...',
    'base-url' = '...'
);

USE CATALOG my_catalog;
```
{{< /tab >}}
{{< tab "Java" >}}
```java

EnvironmentSettings settings = EnvironmentSettings.inStreamingMode();
TableEnvironment tableEnv = TableEnvironment.create(settings);

String name            = "my_catalog";
String defaultDatabase = "mydb";
String username        = "...";
String password        = "...";
String baseUrl         = "..."

JdbcCatalog catalog = new JdbcCatalog(name, defaultDatabase, username, password, baseUrl);
tableEnv.registerCatalog("my_catalog", catalog);

// 设置 JdbcCatalog 为会话的当前 catalog
tableEnv.useCatalog("my_catalog");
```
{{< /tab >}}
{{< tab "Scala" >}}
```scala

val settings = EnvironmentSettings.inStreamingMode()
val tableEnv = TableEnvironment.create(settings)

val name            = "my_catalog"
val defaultDatabase = "mydb"
val username        = "..."
val password        = "..."
val baseUrl         = "..."

val catalog = new JdbcCatalog(name, defaultDatabase, username, password, baseUrl)
tableEnv.registerCatalog("my_catalog", catalog)

// 设置 JdbcCatalog 为会话的当前 catalog
tableEnv.useCatalog("my_catalog")
```
{{< /tab >}}
{{< tab "Python" >}}
```python
from pyflink.table.catalog import JdbcCatalog

environment_settings = EnvironmentSettings.in_streaming_mode()
t_env = TableEnvironment.create(environment_settings)

name = "my_catalog"
default_database = "mydb"
username = "..."
password = "..."
base_url = "..."

catalog = JdbcCatalog(name, default_database, username, password, base_url)
t_env.register_catalog("my_catalog", catalog)

# 设置 JdbcCatalog 为会话的当前 catalog
t_env.use_catalog("my_catalog")
```
{{< /tab >}}
{{< tab "YAML" >}}
```yaml

execution:
    ...
    current-catalog: my_catalog  # 设置目标 JdbcCatalog 为会话的当前 catalog
    current-database: mydb

catalogs:
   - name: my_catalog
     type: jdbc
     default-database: mydb
     username: ...
     password: ...
     base-url: ...
```
{{< /tab >}}
{{< /tabs >}}

<a name="jdbc-catalog-for-postgresql"></a>

### JDBC Catalog for PostgreSQL

<a name="postgresql-metaspace-mapping"></a>

#### PostgreSQL 元空间映射

除了数据库之外，postgreSQL 还有一个额外的命名空间 `schema`。一个 Postgres 实例可以拥有多个数据库，每个数据库可以拥有多个 schema，其中一个 schema 默认名为 “public”，每个 schema 可以包含多张表。
在 Flink 中，当查询由 Postgres catalog 注册的表时，用户可以使用 `schema_name.table_name` 或只有 `table_name`，其中 `schema_name` 是可选的，默认值为 “public”。

因此，Flink Catalog 和 Postgres 之间的元空间映射如下：

| Flink Catalog Metaspace Structure    | Postgres Metaspace Structure |
|:-------------------------------------|:-----------------------------|
| catalog name (defined in Flink only) | N/A                          |
| database name                        | database name                |
| table name                           | [schema_name.]table_name     |

Flink 中的 Postgres 表的完整路径应该是 ``"<catalog>.<db>.`<schema.table>`"``。如果指定了 schema，请注意需要转义 `<schema.table>`。

这里提供了一些访问 Postgres 表的例子：

```sql
-- 扫描 'public' schema（即默认 schema）中的 'test_table' 表，schema 名称可以省略
SELECT * FROM mypg.mydb.test_table;
SELECT * FROM mydb.test_table;
SELECT * FROM test_table;

-- 扫描 'custom_schema' schema 中的 'test_table2' 表，
-- 自定义 schema 不能省略，并且必须与表一起转义。
SELECT * FROM mypg.mydb.`custom_schema.test_table2`
SELECT * FROM mydb.`custom_schema.test_table2`;
SELECT * FROM `custom_schema.test_table2`;
```
<a name="jdbc-catalog-for-mysql"></a>

### JDBC Catalog for MySQL

<a name="mysql-metaspace-mapping"></a>

#### MySQL 元空间映射

MySQL 实例中的数据库与 MySQL Catalog 注册的 catalog 下的数据库处于同一个映射层级。一个 MySQL 实例可以拥有多个数据库，每个数据库可以包含多张表。
在 Flink 中，当查询由 MySQL catalog 注册的表时，用户可以使用 `database.table_name` 或只使用 `table_name`，其中 `database` 是可选的，默认值为创建 MySQL Catalog 时指定的默认数据库。

因此，Flink Catalog 和 MySQL catalog 之间的元空间映射如下：

| Flink Catalog Metaspace Structure    | MySQL Metaspace Structure |
|:-------------------------------------|:--------------------------|
| catalog name (defined in Flink only) | N/A                       |
| database name                        | database name             |
| table name                           | table_name                |

Flink 中的 MySQL 表的完整路径应该是 ``"`<catalog>`.`<db>`.`<table>`"``。

这里提供了一些访问 MySQL 表的例子：

```sql
-- 扫描 默认数据库中的 'test_table' 表
SELECT * FROM mysql_catalog.mydb.test_table;
SELECT * FROM mydb.test_table;
SELECT * FROM test_table;

-- 扫描 'given_database' 数据库中的 'test_table2' 表，
SELECT * FROM mysql_catalog.given_database.test_table2;
SELECT * FROM given_database.test_table2;
```
<a name="jdbc-catalog-for-cratedb"></a>

### JDBC Catalog for CrateDB

<a name="cratedb-metaspace-mapping"></a>

#### CrateDB 元空间映射

CrateDB 和 PostgreSQL 类似，但它只有一个默认名为 `crate` 的数据库。 此外它有一个额外的命名空间 `schema`，一个 CrateDB 实例可以有多个 schema，其中一个 schema 默认名为"doc"，每个 schema 可以包含多张表。 在 Flink 中，当查询由 CrateDB catalog 注册的表时，用户可以使用 `schema_name.table_name` 或者只有 `table_name`。其中 `schema_name` 是可选的，默认值为 "doc"。

因此，Flink Catalog 和 CrateDB catalog 之间的元空间映射如下：
  
| Flink Catalog Metaspace Structure    | CrateDB Metaspace Structure    |
| :------------------------------------|:-------------------------------|
| catalog name (defined in Flink only) | N/A                            |
| database name                        | database name (一直是 `crate`)  |
| table name                           | [schema_name.]table_name       |

Flink 中的 CrateDB 表的完整路径应该是 ``"<catalog>.<db>.`<schema.table>`"``。如果指定了 schema，请注意转义 `<schema.table>`。

这里提供了一些访问 CrateDB 表的例子：

```sql
-- 扫描 'doc' schema (即默认 schema)中的 'test_table' 表，schema 名称可以省略
SELECT * FROM mycatalog.crate.doc.test_table;
SELECT * FROM crate.doc.test_table;
SELECT * FROM doc.test_table;
SELECT * FROM test_table;
  
-- 扫描 'custom_schema' schema 中的 'test_table2' 表
-- 自定义 schema 不能省略，并且必须与表一起转义
SELECT * FROM mycatalog.crate.`custom_schema.test_table2`
SELECT * FROM crate.`custom_schema.test_table2`;
SELECT * FROM `custom_schema.test_table2`;
```

<a name="jdbc-catalog-for-oceanbase"></a>

### JDBC Catalog for OceanBase

<a name="oceanbase-metaspace-mapping"></a>

#### OceanBase 元空间映射

OceanBase 数据库支持多租户管理，每个租户可以工作在 MySQL 兼容模式或 Oracle 兼容模式。在 OceanBase 的 MySQL 模式上，一个租户中有数据库和表，就像 MySQL 数据库中的数据库和表一样，但没有 schema。在 OceanBase 的 Oracle 模式下，一个租户中有 schema 和表，就像 Oracle 数据库中的 schema 和表一样，但没有数据库。

在 Flink 中，查询 OceanBase Catalog 注册的表时，OceanBase MySQL 模式下可以使用 `database.table_name` 或只使用 `table_name`，OceanBase Oracle 模式下可以使用 `schema.table_name` 或只使用 `table_name`。

因此，Flink Catalog 和 OceanBase catalog 之间的元空间映射如下：

| Flink Catalog Metaspace Structure    | OceanBase Metaspace Structure (MySQL Mode) | OceanBase Metaspace Structure (Oracle Mode) |
|:-------------------------------------|:-------------------------------------------|---------------------------------------------|
| catalog name (defined in Flink only) | N/A                                        | N/A                                         |
| database name                        | database name                              | schema name                                 |
| table name                           | table name                                 | table name                                  |

Flink 中的 OceanBase 表的完整路径应该是 ``"`<catalog>`.`<db or schema>`.`<table>`"``。

这里提供了一些访问 OceanBase 表的例子：

```sql
-- 扫描 默认数据库 'mydb' 中的 'test_table' 表
SELECT * FROM oceanbase_catalog.mydb.test_table;
SELECT * FROM mydb.test_table;
SELECT * FROM test_table;

-- 扫描 'given_database' 数据库中的 'test_table2' 表，
SELECT * FROM oceanbase_catalog.given_database.test_table2;
SELECT * FROM given_database.test_table2;
```

<a name="data-type-mapping"></a>

数据类型映射
----------------
Flink 支持连接到多个使用方言（dialect）的数据库，如 MySQL、Oracle、PostgreSQL、CrateDB, Derby、Db2、 SQL Server、OceanBase 等。其中，Derby 通常是用于测试目的。下表列出了从关系数据库数据类型到 Flink SQL 数据类型的类型映射，映射表可以使得在 Flink 中定义 JDBC 表更加简单。

<table class="table table-bordered">
    <thead>
      <tr>
        <th class="text-left"><a href="https://dev.mysql.com/doc/refman/8.0/en/data-types.html">MySQL type</a></th>
        <th class="text-left"><a href="https://docs.oracle.com/database/121/SQLRF/sql_elements001.htm#SQLRF30020">Oracle type</a></th>
        <th class="text-left"><a href="https://www.postgresql.org/docs/12/datatype.html">PostgreSQL type</a></th>
        <th class="text-left"><a href="https://crate.io/docs/crate/reference/en/master/general/ddl/data-types.html">CrateDB type</a></th>
        <th class="text-left"><a href="https://docs.microsoft.com/en-us/sql/t-sql/data-types/data-types-transact-sql?view=sql-server-ver16">SQL Server type</a></th>
        <th class="text-left"><a href="https://www.ibm.com/docs/en/db2-for-zos/12?topic=columns-data-types">Db2</a></th>
        <th class="text-left"><a href="https://trino.io/docs/current/language/types.html">Trino type</a></th>
        <th class="text-left"><a href="https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000000222199">OceanBase MySQL mode type</a></th>
        <th class="text-left"><a href="https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000000222012">OceanBase Oracle mode type</a></th>
        <th class="text-left"><a href="{{< ref "docs/dev/table/types" >}}">Flink SQL type</a></th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td><code>TINYINT</code></td>
      <td></td>
      <td></td>
      <td></td>
      <td><code>TINYINT</code></td>
      <td></td>
      <td><code>TINYINT</code></td>
      <td><code>TINYINT</code></td>
      <td></td>
      <td><code>TINYINT</code></td>
    </tr>
    <tr>
      <td>
        <code>SMALLINT</code><br>
        <code>TINYINT UNSIGNED</code></td>
      <td></td>
      <td>
        <code>SMALLINT</code><br>
        <code>INT2</code><br>
        <code>SMALLSERIAL</code><br>
        <code>SERIAL2</code></td>
      <td>
        <code>SMALLINT</code>
        <code>SHORT</code></td>
      <td><code>SMALLINT</code></td>
      <td><code>SMALLINT</code></td>
      <td><code>SMALLINT</code></td>
      <td>
        <code>SMALLINT</code><br>
        <code>TINYINT UNSIGNED</code></td>
      <td></td>
      <td><code>SMALLINT</code></td>
    </tr>
    <tr>
      <td>
        <code>INT</code><br>
        <code>MEDIUMINT</code><br>
        <code>SMALLINT UNSIGNED</code></td>
      <td></td>
      <td>
        <code>INTEGER</code><br>
        <code>SERIAL</code></td>
      <td>
        <code>INTEGER</code><br>
        <code>INT</code></td>
      <td><code>INT</code></td>
      <td><code>INTEGER</code></td>
      <td><code>INTEGER</code></td>
      <td>
        <code>INT</code><br>
        <code>MEDIUMINT</code><br>
        <code>SMALLINT UNSIGNED</code></td>
      <td></td>
      <td><code>INT</code></td>
    </tr>
    <tr>
      <td>
        <code>BIGINT</code><br>
        <code>INT UNSIGNED</code></td>
      <td></td>
      <td>
        <code>BIGINT</code><br>
        <code>BIGSERIAL</code></td>
      <td>
        <code>BIGINT</code><br>
        <code>LONG</code></td>
      <td><code>BIGINT</code></td>
      <td></td>
      <td><code>BIGINT</code></td>
      <td>
        <code>BIGINT</code><br>
        <code>INT UNSIGNED</code></td>
      <td></td>
      <td><code>BIGINT</code></td>
    </tr>
   <tr>
      <td><code>BIGINT UNSIGNED</code></td>
      <td></td>
      <td></td>
      <td></td>
      <td></td> 
      <td></td>
      <td></td>
      <td><code>BIGINT UNSIGNED</code></td>
      <td></td>
      <td><code>DECIMAL(20, 0)</code></td>
    </tr>
    <tr>
      <td><code>FLOAT</code></td>
      <td>
        <code>BINARY_FLOAT</code></td>
      <td>
        <code>REAL</code><br>
        <code>FLOAT4</code></td>
      <td>
        <code>REAL</code><br>
        <code>FLOAT</code></td>
      <td><code>REAL</code></td>
      <td><code>REAL</code></td>
      <td><code>FLOAT</code></td>
      <td><code>FLOAT</code></td>
      <td>
        <code>BINARY_FLOAT</code></td>
      <td><code>FLOAT</code></td>
    </tr>
    <tr>
      <td>
        <code>DOUBLE</code><br>
        <code>DOUBLE PRECISION</code></td>
      <td><code>BINARY_DOUBLE</code></td>
      <td>
        <code>FLOAT8</code><br>
        <code>DOUBLE PRECISION</code></td>
      <td>
        <code>DOUBLE</code><br>
        <code>DOUBLE PRECISION</code></td>
      <td><code>FLOAT</code></td>
      <td><code>DOUBLE</code></td>
      <td><code>DOUBLE</code></td>
      <td><code>DOUBLE</code></td>
      <td><code>BINARY_DOUBLE</code></td>
      <td><code>DOUBLE</code></td>
    </tr>
    <tr>
      <td>
        <code>NUMERIC(p, s)</code><br>
        <code>DECIMAL(p, s)</code></td>
      <td>
        <code>SMALLINT</code><br> 
        <code>FLOAT(s)</code><br> 
        <code>DOUBLE PRECISION</code><br> 
        <code>REAL</code><br>
        <code>NUMBER(p, s)</code></td>
      <td>
        <code>NUMERIC(p, s)</code><br>
        <code>DECIMAL(p, s)</code></td>
      <td><code>NUMERIC(p, s)</code></td>
      <td><code>DECIMAL(p, s)</code></td>
      <td>
        <code>NUMERIC(p, s)</code>
        <code>DECIMAL(p, s)</code>
      </td>
      <td><code>DECIMAL(p, s)</code></td>
      <td>
        <code>NUMERIC(p, s)</code><br>
        <code>DECIMAL(p, s)</code></td>
      <td>
        <code>FLOAT(s)</code><br>
        <code>NUMBER(p, s)</code></td>
      <td><code>DECIMAL(p, s)</code></td>
    </tr>
    <tr>
      <td>
        <code>BOOLEAN</code><br>
        <code>TINYINT(1)</code></td>
      <td></td>
      <td><code>BOOLEAN</code></td>
      <td><code>BOOLEAN</code></td>
      <td><code>BIT</code></td>
      <td><code>BOOLEAN</code></td>
      <td></td>
      <td>
        <code>BOOLEAN</code><br>
        <code>TINYINT(1)</code></td>
      <td></td>
      <td><code>BOOLEAN</code></td>
    </tr>
    <tr>
      <td><code>DATE</code></td>
      <td><code>DATE</code></td>
      <td><code>DATE</code></td>
      <td><code>DATE</code> (only in expressions - not stored type)</td>
      <td><code>DATE</code></td>
      <td><code>DATE</code></td>
      <td><code>DATE</code></td>
      <td><code>DATE</code></td>
      <td><code>DATE</code></td>
      <td><code>DATE</code></td>
    </tr>
    <tr>
      <td><code>TIME [(p)]</code></td>
      <td><code>DATE</code></td>
      <td><code>TIME [(p)] [WITHOUT TIMEZONE]</code></td>
      <td><code>TIME</code> (only in expressions - not stored type)</td>
      <td><code>TIME(0)</code></td>
      <td><code>TIME</code></td>
      <td><code>TIME_WITHOUT_TIME_ZONE</code></td>
      <td><code>TIME [(p)]</code></td>
      <td><code>DATE</code></td>
      <td><code>TIME [(p)] [WITHOUT TIMEZONE]</code></td>
    </tr>
    <tr>
      <td>
        <code>DATETIME [(p)]</code><br>
        <code>TIMESTAMP [(p)]</code>
      </td>
      <td><code>TIMESTAMP [(p)] [WITHOUT TIMEZONE]</code></td>
      <td><code>TIMESTAMP [(p)] [WITHOUT TIMEZONE]</code></td>
      <td><code>TIMESTAMP [(p)] [WITHOUT TIMEZONE]</code></td>
      <td>
        <code>DATETIME</code>
        <code>DATETIME2</code>
      </td>
      <td><code>TIMESTAMP [(p)]</code></td>
      <td><code>TIMESTAMP_WITHOUT_TIME_ZONE</code></td>
      <td><code>DATETIME [(p)]</code></td>
      <td><code>TIMESTAMP [(p)] [WITHOUT TIMEZONE]</code></td>
      <td><code>TIMESTAMP [(p)] [WITHOUT TIMEZONE]</code></td>
    </tr>
    <tr>
      <td></td>
      <td><code>TIMESTAMP [(p)] [WITH TIMEZONE]</code></td>
      <td><code>TIMESTAMP [(p)] [WITH TIMEZONE]</code></td>
      <td><code>TIMESTAMP [(p)] [WITH TIMEZONE]</code></td>
      <td><code>DATETIMEOFFSET</code></td>
      <td><code>TIMESTAMP [(p)]</code></td>
      <td><code>TIMESTAMP_WITH_TIME_ZONE</code></td>
      <td><code>TIMESTAMP [(p)]</code></td>
      <td><code>TIMESTAMP [(p)] [WITH TIMEZONE]</code></td>
      <td><code>TIMESTAMP [(p)] [WITH TIMEZONE]</code></td>
    </tr>
    <tr>
      <td>
        <code>CHAR(n)</code><br>
        <code>VARCHAR(n)</code><br>
        <code>TEXT</code></td>
      <td>
        <code>CHAR(n)</code><br>
        <code>VARCHAR(n)</code><br>
        <code>CLOB</code></td>
      <td>
        <code>CHAR(n)</code><br>
        <code>CHARACTER(n)</code><br>
        <code>VARCHAR(n)</code><br>
        <code>CHARACTER VARYING(n)</code><br>
        <code>TEXT</code></td>
      <td>
        <code>CHAR(n)</code><br>
        <code>CHARACTER(n)</code><br>
        <code>VARCHAR(n)</code><br>
        <code>CHARACTER VARYING(n)</code><br>
        <code>TEXT</code>
        <code>STRING</code></td>
      <td>
        <code>CHAR(n)</code><br>
        <code>NCHAR(n)</code><br>
        <code>VARCHAR(n)</code><br>
        <code>NVARCHAR(n)</code><br>
        <code>TEXT</code><br>
        <code>NTEXT</code></td>
      <td>
        <code>VARCHAR(n)</code><br>
        <code>CHAR [(p)]</code>
      </td>
      <td>
        <code>CHAR</code>
        <code>VARCHAR</code>
      </td>
      <td>
        <code>CHAR(n)</code><br>
        <code>VARCHAR(n)</code><br>
        <code>TEXT</code></td>
      <td>
        <code>CHAR(n)</code><br>
        <code>NCHAR(n)</code><br>
        <code>VARCHAR2(n)</code><br>
        <code>CLOB</code></td>
      <td><code>STRING</code></td>
    </tr>
    <tr>
      <td>
        <code>BINARY</code><br>
        <code>VARBINARY</code><br>
        <code>BLOB</code></td>
      <td>
        <code>RAW(s)</code><br>
        <code>BLOB</code></td>
      <td><code>BYTEA</code></td>
      <td></td> 
      <td>
        <code>BINARY(n)</code><br>
        <code>VARBINARY(n)</code><br>
      </td>
      <td></td>
      <td><code>VARBINARY</code></td>
      <td>
        <code>BINARY</code><br>
        <code>VARBINARY</code><br>
        <code>BLOB</code></td>
      <td>
        <code>RAW(s)</code><br>
        <code>BLOB</code></td>
      <td><code>BYTES</code></td>
    </tr>
    <tr>
      <td></td>
      <td></td>
      <td><code>ARRAY</code></td>
      <td><code>ARRAY</code></td> 
      <td></td>
      <td></td>
      <td><code>ARRAY</code></td>
      <td></td>
      <td></td>
      <td><code>ARRAY</code></td>
    </tr>
    </tbody>
</table>

{{< top >}}


## 单列动态分片的增量发现（可选，Flink 1.20.3）

默认 `scan.partition.discovery.mode='all'` 保留现有 InputFormat 执行路径。
设置 `incremental` 后使用有界 Source API，后台分批探查边界，Reader 按需领取分片；无需先探查整张表才能开始读取。
首版仅支持 `dynamic-keyset` + 单列 `scan.partition.column` + `scan.partition.aware='none'`。
与 `scan.partition.columns`、`aware='oceanbase'`、`fixed-range` 组合会明确失败；这些能力在默认 `all` 模式下保持原样。

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `scan.partition.discovery.mode` | `all` | `all` 或 `incremental`，显式选择新执行路径。 |
| `scan.partition.discovery.batch-size` | `32` | 每次后台探查最多生成的分片数，必须大于 0 且不超过 queue-capacity。 |
| `scan.partition.discovery.queue-capacity` | `128` | 新发现分片的待分配队列容量，必须大于 0。故障退回片可临时使队列超限，此时暂停新探查。 |

```sql
'scan.partition.strategy' = 'dynamic-keyset',
'scan.partition.column' = 'id',
'scan.partition.chunk-size' = '8096',
'scan.partition.discovery.mode' = 'incremental',
'scan.partition.discovery.batch-size' = '32',
'scan.partition.discovery.queue-capacity' = '128'
```

同一游标最多一个探查请求在途。探查线程不修改协调状态，回调一起提交分片和下一游标。
队列暂时为空不代表结束；只有探查完成且队列为空才通知 Reader 不再有新分片。
下推 LIMIT 时保留单查询语义，不对每片单独应用 LIMIT，不启动增量边界探查。
每批重建并关闭探查连接，既有异常分类、重连、查询超时仍生效。
`scan.partition.max-splits` 按整个作业累计，恢复后不清零；增量模式的 total-timeout 累计实际探查时间（含重试和退避），不包括等待队列消费的时间。
因此首批可更早读取，但连接开销、数据库负载和下游提交可能使总耗时没有改善。

### 批恢复与一致性边界

- BATCH 没有常规周期性 Checkpoint。新 Enumerator 支持 `snapshotState(-1)` 和 `SupportsBatchSnapshot`，保存探查游标和待分配分片。
- Flink 1.20.3 的 BATCH 协调器快照由 execution-finished 事件驱动，不会随每个 discovery batch 保存，也不是由 `min-pause` 独立周期触发。首份 Source 协调器快照之前发生 JobMaster 故障，会从头探查和读取；开启 HA 与批作业恢复本身不等于续跑最新的在途游标或 pending 队列。后续精确进度恢复仍依赖可用的框架快照，需要单独验证。
- TaskManager 失败但协调器存活时，按框架 `addSplitsBack` 退回的分片重分配，允许整片从头重读，不依赖不稳定的 JDBC 行号续读。
- JobMaster 故障后保留批进度还需要 Flink 1.20.3 的 AdaptiveBatch、HA、`execution.batch.job-recovery.enabled=true` 及相应持久存储和中间结果保留条件。实现接口不等于部署已具备这些条件。
- 重新提交一个新 Job 不自动继承旧游标。STREAMING 有界运行也只有分片级 at-least-once，不承诺行级精确恢复。
- 普通 JDBC 的多连接探查/读取不是一致数据库快照；并发更新、删除或分片键移动仍可能影响结果。静态源数据是逐行恢复验证基线。
- Source 重读不等于下游最终重复；最终提交、撤销或幂等依赖具体 Sink，不能承诺任意 Sink 端到端 exactly-once。

恢复状态使用独立版本，不能与旧 InputFormat 状态互换。回滚时停止任务，移除新模式配置或设为 `all`，再重新提交全量任务。
日志 `Incremental JDBC discovery committed` 记录累计分片数、pending、finished 与探查耗时；`Incremental JDBC assigned split` 记录分配事件。
本功能的本地工程验证与远端 TM/JM 故障注入、真实 Sink 对账应分别记录，不以本地测试替代生产验证。

queue-capacity 只限制新发现且尚未分配的分片；Flink 为失败回退保存的已分配分片跟踪仍可能随累计分片数增长，并不保证整个作业的协调状态为常量内存。

### 有界读取的 Reader 与连接复用

`scan.reader-reuse.enabled` 默认 `true`。有界原生 Source 和 incremental
动态分片在分片分配间隙保留 Reader 与其独占连接，每片仍关闭 ResultSet 和 Statement。
没有更多分片、取消、LIMIT 提前结束或异常时释放。设置 `false` 恢复空闲 Reader 回收。
动态 all、联合和 OceanBase 感知的 InputFormat 路径已复用连接，保持不变；
Lookup 与连续无界 DataStream 保持不变。有界 DataStream 提供
`setReaderReuseEnabled(boolean)`。

不改变分片格式、恢复保证或事务参数。关闭 auto-commit 时会话和事务可能保留更久。
共享 Simple Provider 会先释放失效连接再替换，此清理修正不受复用开关控制；
需要一并回退时替换回原 JAR。

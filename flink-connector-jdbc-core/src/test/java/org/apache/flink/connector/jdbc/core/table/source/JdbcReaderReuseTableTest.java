/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.jdbc.core.table.source;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.jdbc.core.table.FilterHandlingPolicy;
import org.apache.flink.connector.jdbc.derby.database.dialect.DerbyDialect;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcScanPartitionStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.apache.flink.table.factories.utils.FactoryMocks.createTableSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/** SQL option propagation and normal batch completion with real JDBC conversion. */
@Timeout(120)
class JdbcReaderReuseTableTest {
    private static final DataType TYPE =
            DataTypes.ROW(
                    DataTypes.FIELD("ID", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("AMOUNT", DataTypes.DECIMAL(20, 0)),
                    DataTypes.FIELD("NOTE", DataTypes.STRING()));

    @Test
    void factoryDefaultsTrueAndRejectsBadBooleanAndCopyPreservesFalse() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "jdbc");
        options.put("url", "jdbc:derby:memory:unused");
        options.put("table-name", "ORDERS");
        ResolvedSchema schema = ResolvedSchema.of(Column.physical("ID", DataTypes.BIGINT()));
        JdbcDynamicTableSource table = (JdbcDynamicTableSource) createTableSource(schema, options);
        Field f = JdbcDynamicTableSource.class.getDeclaredField("readOptions");
        f.setAccessible(true);
        assertThat(((JdbcReadOptions) f.get(table)).isReaderReuseEnabled()).isTrue();
        options.put("scan.reader-reuse.enabled", "false");
        table = (JdbcDynamicTableSource) createTableSource(schema, options);
        table.applyLimit(3);
        JdbcDynamicTableSource copied = (JdbcDynamicTableSource) table.copy();
        assertThat(((JdbcReadOptions) f.get(copied)).isReaderReuseEnabled()).isFalse();
        Field limit = JdbcDynamicTableSource.class.getDeclaredField("limit");
        limit.setAccessible(true);
        assertThat(limit.get(copied)).isEqualTo(3L);
        options.put("scan.reader-reuse.enabled", "garbage");
        assertThatThrownBy(() -> createTableSource(schema, options))
                .hasStackTraceContaining("scan.reader-reuse.enabled");
    }

    @ParameterizedTest
    @CsvSource({
        "fixed,true",
        "fixed,false",
        "incremental,true",
        "incremental,false",
        "plain,true",
        "plain,false"
    })
    void boundedBatchReadsEveryFieldAndFinishes(String mode, boolean reuse) throws Exception {
        String url = "jdbc:h2:mem:reuse_" + UUID.randomUUID() + ";MODE=MySQL";
        try (Connection keeper = DriverManager.getConnection(url);
                Statement st = keeper.createStatement()) {
            st.execute(
                    "CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, AMOUNT DECIMAL(20,0), NOTE VARCHAR(32))");
            st.execute(
                    "INSERT INTO ORDERS VALUES (1,18446744073709551615,NULL),(10,NULL,'same'),(1000,9223372036854775808,'same')");
            JdbcDynamicTableSource table = table(url, mode, reuse);
            ScanTableSource.ScanContext context = mock(ScanTableSource.ScanContext.class);
            doReturn(InternalTypeInfo.of((RowType) TYPE.getLogicalType()))
                    .when(context)
                    .createTypeInformation(any(DataType.class));
            ScanTableSource.ScanRuntimeProvider provider = table.getScanRuntimeProvider(context);
            StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(4);
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
            DataStream<RowData> stream;
            if (mode.equals("incremental")) {
                stream =
                        env.fromSource(
                                ((SourceProvider) provider).createSource(),
                                WatermarkStrategy.noWatermarks(),
                                "jdbc-reuse",
                                InternalTypeInfo.of((RowType) TYPE.getLogicalType()));
            } else {
                stream =
                        ((DataStreamScanProvider) provider)
                                .produceDataStream(name -> Optional.empty(), env);
            }
            List<String> rows = new ArrayList<>();
            try (CloseableIterator<String> it =
                    stream.map(
                                    row ->
                                            row.getLong(0)
                                                    + "|"
                                                    + (row.isNullAt(1)
                                                            ? "null"
                                                            : row.getDecimal(1, 20, 0)
                                                                    .toBigDecimal()
                                                                    .toPlainString())
                                                    + "|"
                                                    + (row.isNullAt(2)
                                                            ? "null"
                                                            : row.getString(2).toString()))
                            .returns(org.apache.flink.api.common.typeinfo.Types.STRING)
                            .executeAndCollect("jdbc-reuse-batch-" + mode + "-" + reuse)) {
                while (it.hasNext()) {
                    rows.add(it.next());
                }
            }
            assertThat(rows)
                    .containsExactlyInAnyOrder(
                            "1|18446744073709551615|null",
                            "10|null|same",
                            "1000|9223372036854775808|same");
        }
    }

    @Test
    void allRemainsInputFormatRegardlessOfReuse() {
        ScanTableSource.ScanContext context = mock(ScanTableSource.ScanContext.class);
        doReturn(InternalTypeInfo.of((RowType) TYPE.getLogicalType()))
                .when(context)
                .createTypeInformation(any(DataType.class));
        for (boolean reuse : new boolean[] {true, false}) {
            assertThat(
                            table("jdbc:h2:mem:not_opened", "all", reuse)
                                    .getScanRuntimeProvider(context))
                    .isInstanceOf(InputFormatProvider.class);
        }
    }

    @ParameterizedTest
    @CsvSource({"fixed,true", "fixed,false", "incremental,true", "incremental,false"})
    @Timeout(1800)
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(
            named = "jdbc.reuse.sqlStress",
            matches = "true")
    void highSplitBatchWithActualEnumerator(String mode, boolean reuse) throws Exception {
        String modeFilter = System.getProperties().getProperty("jdbc.reuse.sqlStress.mode", "all");
        String reuseFilter =
                System.getProperties().getProperty("jdbc.reuse.sqlStress.reuse", "all");
        org.junit.jupiter.api.Assumptions.assumeTrue(
                modeFilter.equals("all") || modeFilter.equals(mode));
        org.junit.jupiter.api.Assumptions.assumeTrue(
                reuseFilter.equals("all") || reuseFilter.equals(Boolean.toString(reuse)));
        int count =
                Integer.parseInt(
                        System.getProperties()
                                .getProperty("jdbc.reuse.sqlStress.splits", "100000"));
        int parallelism =
                Integer.parseInt(
                        System.getProperties()
                                .getProperty("jdbc.reuse.sqlStress.parallelism", "4"));
        int rounds =
                Integer.parseInt(
                        System.getProperties().getProperty("jdbc.reuse.sqlStress.rounds", "1"));
        boolean sparse =
                Boolean.parseBoolean(
                        System.getProperties().getProperty("jdbc.reuse.sqlStress.sparse", "false"));
        long stride = 10000000L;
        long maxId = (count - 1) * stride + 1;
        for (int round = 0; round < rounds; round++) {
            String url = "jdbc:h2:mem:sqlstress_" + UUID.randomUUID() + ";MODE=MySQL";
            long started = System.nanoTime();
            try (Connection keeper = DriverManager.getConnection(url);
                    Statement st = keeper.createStatement()) {
                st.execute(
                        "CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY, AMOUNT DECIMAL(20,0), NOTE VARCHAR(32))");
                st.execute(
                        "INSERT INTO ORDERS SELECT (X-1)*10000000+1, CAST(18446744073709551615 AS DECIMAL(20,0)), CASE WHEN MOD(X,20)=0 THEN NULL ELSE 'duplicate' END FROM SYSTEM_RANGE(1,"
                                + count
                                + ")"
                                + (sparse ? " WHERE MOD(X,20)=0" : ""));
                JdbcReadOptions.Builder read =
                        JdbcReadOptions.builder()
                                .setReaderReuseEnabled(reuse)
                                .setPartitionColumnName("ID")
                                .setFetchSize(10);
                if (mode.equals("fixed")) {
                    read.setPartitionLowerBound(1)
                            .setPartitionUpperBound(maxId)
                            .setNumPartitions(count);
                } else {
                    read.setPartitionStrategy(JdbcScanPartitionStrategy.DYNAMIC_KEYSET)
                            .setPartitionChunkSize(1)
                            .setPartitionMaxSplits(count + 10)
                            .setPartitionDiscoveryMode("incremental")
                            .setPartitionDiscoveryBatchSize(32)
                            .setPartitionDiscoveryQueueCapacity(128);
                }
                JdbcDynamicTableSource table =
                        new JdbcDynamicTableSource(
                                InternalJdbcConnectionOptions.builder()
                                        .setDBUrl(url)
                                        .setDriverName("org.h2.Driver")
                                        .setTableName("ORDERS")
                                        .setDialect(new DerbyDialect())
                                        .build(),
                                read.build(),
                                0,
                                null,
                                FilterHandlingPolicy.ALWAYS,
                                TYPE);
                ScanTableSource.ScanContext context = mock(ScanTableSource.ScanContext.class);
                doReturn(InternalTypeInfo.of((RowType) TYPE.getLogicalType()))
                        .when(context)
                        .createTypeInformation(any(DataType.class));
                ScanTableSource.ScanRuntimeProvider provider =
                        table.getScanRuntimeProvider(context);
                StreamExecutionEnvironment env =
                        StreamExecutionEnvironment.createLocalEnvironment(parallelism);
                env.setRuntimeMode(RuntimeExecutionMode.BATCH);
                DataStream<RowData> stream =
                        mode.equals("fixed")
                                ? ((DataStreamScanProvider) provider)
                                        .produceDataStream(name -> Optional.empty(), env)
                                : env.fromSource(
                                        ((SourceProvider) provider).createSource(),
                                        WatermarkStrategy.noWatermarks(),
                                        "incremental-stress",
                                        InternalTypeInfo.of((RowType) TYPE.getLogicalType()));
                java.util.BitSet seen = new java.util.BitSet(count + 1);
                long rows = 0;
                try (CloseableIterator<String> it =
                        stream.map(
                                        row ->
                                                row.getLong(0)
                                                        + "|"
                                                        + row.getDecimal(1, 20, 0)
                                                                .toBigDecimal()
                                                                .toPlainString()
                                                        + "|"
                                                        + (row.isNullAt(2)
                                                                ? "null"
                                                                : row.getString(2).toString()))
                                .returns(org.apache.flink.api.common.typeinfo.Types.STRING)
                                .executeAndCollect("jdbc-high-split-" + mode + "-" + reuse)) {
                    while (it.hasNext()) {
                        String actual = it.next();
                        long physicalId = Long.parseLong(actual.substring(0, actual.indexOf('|')));
                        assertThat((physicalId - 1) % stride).isZero();
                        int id = (int) ((physicalId - 1) / stride + 1);
                        assertThat(id).isBetween(1, count);
                        assertThat(seen.get(id)).isFalse();
                        assertThat(actual)
                                .isEqualTo(
                                        physicalId
                                                + "|18446744073709551615|"
                                                + (id % 20 == 0 ? "null" : "duplicate"));
                        seen.set(id);
                        rows++;
                    }
                }
                int expectedCount = sparse ? count / 20 : count;
                assertThat(rows).isEqualTo(expectedCount);
                assertThat(seen.cardinality()).isEqualTo(expectedCount);
                for (int i = 1; i <= count; i++) {
                    assertThat(seen.get(i)).isEqualTo(!sparse || i % 20 == 0);
                }
                System.out.printf(
                        "JDBC_REUSE_SQL_STRESS mode=%s reuse=%s splitsRequested=%d parallelism=%d round=%d rows=%d sparse=%s elapsedMs=%d fullRowReconcile=ok terminal=normal-end%n",
                        mode,
                        reuse,
                        count,
                        parallelism,
                        round,
                        rows,
                        sparse,
                        java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(
                                System.nanoTime() - started));
            }
        }
    }

    private static JdbcDynamicTableSource table(String url, String mode, boolean reuse) {
        JdbcReadOptions.Builder read =
                JdbcReadOptions.builder().setReaderReuseEnabled(reuse).setFetchSize(1);
        if (mode.equals("fixed")) {
            read.setPartitionColumnName("ID")
                    .setPartitionLowerBound(1)
                    .setPartitionUpperBound(1000)
                    .setNumPartitions(128);
        }
        if (mode.equals("incremental") || mode.equals("all")) {
            read.setPartitionColumnName("ID")
                    .setPartitionStrategy(JdbcScanPartitionStrategy.DYNAMIC_KEYSET)
                    .setPartitionChunkSize(1)
                    .setPartitionDiscoveryMode(mode)
                    .setPartitionDiscoveryBatchSize(1)
                    .setPartitionDiscoveryQueueCapacity(2);
        }
        return new JdbcDynamicTableSource(
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl(url)
                        .setDriverName("org.h2.Driver")
                        .setTableName("ORDERS")
                        .setDialect(new DerbyDialect())
                        .build(),
                read.build(),
                0,
                null,
                FilterHandlingPolicy.ALWAYS,
                TYPE);
    }
}

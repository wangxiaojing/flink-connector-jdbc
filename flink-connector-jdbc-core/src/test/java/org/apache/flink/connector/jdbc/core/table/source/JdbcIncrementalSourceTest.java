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

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.connector.jdbc.core.datastream.source.split.CheckpointedOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.core.table.FilterHandlingPolicy;
import org.apache.flink.connector.jdbc.derby.database.dialect.DerbyDialect;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcScanPartitionStrategy;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.InstantiationUtil;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/** SQL bridge, serialization and actual SourceReader JDBC conversion tests. */
class JdbcIncrementalSourceTest {
    @Test
    void incrementalIsOptInAndLimitKeepsSingleQuerySemantics() {
        DataType type = DataTypes.ROW(DataTypes.FIELD("ID", DataTypes.BIGINT().notNull()));
        JdbcDynamicTableSource old = table("all", "jdbc:h2:mem:not_opened", type);
        assertThat(old.getScanRuntimeProvider(context(type)))
                .isInstanceOf(InputFormatProvider.class);
        JdbcDynamicTableSource incremental = table("incremental", "jdbc:h2:mem:not_opened", type);
        assertThat(incremental.getScanRuntimeProvider(context(type)))
                .isInstanceOf(SourceProvider.class);
        incremental.applyLimit(2);
        assertThat(incremental.getScanRuntimeProvider(context(type)))
                .isInstanceOf(InputFormatProvider.class);
        assertThat(readOptions("all").build()).isNotEqualTo(readOptions("incremental").build());
    }

    @Test
    void serializesSourceAndReadsProjectedLargeDecimalsAndNullsWithoutSkippingOnRestore()
            throws Exception {
        String url = "jdbc:h2:mem:inc_" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1";
        DataType type =
                DataTypes.ROW(
                        DataTypes.FIELD("ID", DataTypes.DECIMAL(20, 0).notNull()),
                        DataTypes.FIELD("PAYLOAD", DataTypes.STRING()),
                        DataTypes.FIELD("AMOUNT", DataTypes.DECIMAL(20, 2)));
        try (Connection connection = DriverManager.getConnection(url);
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE ORDERS (ID DECIMAL(20,0) NOT NULL, PAYLOAD VARCHAR(32), AMOUNT DECIMAL(20,2))");
            statement.execute(
                    "INSERT INTO ORDERS VALUES (9223372036854775808,NULL,10.25), (18446744073709551615,'tail',NULL)");
            JdbcDynamicTableSource table = table("incremental", url, type);
            int[][] projection = {{1}, {0}, {2}};
            DataType projected = Projection.of(projection).project(type);
            table.applyProjection(projection, projected);
            JdbcIncrementalSource source =
                    (JdbcIncrementalSource)
                            ((SourceProvider) table.getScanRuntimeProvider(context(projected)))
                                    .createSource();
            source =
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(source), getClass().getClassLoader());
            assertThat(source.getBoundedness()).isEqualTo(Boundedness.BOUNDED);
            // A returned split must re-read all rows even with a nonzero old reader offset.
            JdbcSourceSplit split =
                    new JdbcSourceSplit(
                            "restored",
                            "SELECT PAYLOAD, ID, AMOUNT FROM ORDERS ORDER BY ID",
                            new Serializable[0],
                            new CheckpointedOffset(1, 0));
            TestingReaderOutput<RowData> output = new TestingReaderOutput<>();
            try (SourceReader<RowData, JdbcSourceSplit> reader =
                    source.createReader(new TestingReaderContext())) {
                reader.addSplits(Collections.singletonList(split));
                reader.notifyNoMoreSplits();
                reader.start();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (true) {
                    InputStatus status = reader.pollNext(output);
                    if (status == InputStatus.END_OF_INPUT) {
                        break;
                    }
                    assertThat(System.nanoTime()).isLessThan(deadline);
                    if (status == InputStatus.NOTHING_AVAILABLE) {
                        reader.isAvailable().get(5, TimeUnit.SECONDS);
                    }
                }
            }
            List<String> rows =
                    output.getEmittedRecords().stream()
                            .map(
                                    row ->
                                            (row.isNullAt(0) ? "NULL" : row.getString(0).toString())
                                                    + "|"
                                                    + row.getDecimal(1, 20, 0)
                                                            .toBigDecimal()
                                                            .toPlainString()
                                                    + "|"
                                                    + (row.isNullAt(2)
                                                            ? "NULL"
                                                            : row.getDecimal(2, 20, 2)
                                                                    .toBigDecimal()
                                                                    .toPlainString()))
                            .collect(Collectors.toList());
            assertThat(rows)
                    .containsExactly(
                            "NULL|9223372036854775808|10.25", "tail|18446744073709551615|NULL");
            statement.execute("DROP TABLE ORDERS");
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void boundedSourceFinishesInLocalBatchRuntimeWithFourReaders() throws Exception {
        String url = "jdbc:h2:mem:batch_" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1";
        DataType type = DataTypes.ROW(DataTypes.FIELD("ID", DataTypes.BIGINT().notNull()));
        try (Connection connection = DriverManager.getConnection(url);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE ORDERS (ID BIGINT PRIMARY KEY)");
            for (long i = 1; i <= 48; i++) {
                statement.execute("INSERT INTO ORDERS VALUES (" + i * 1000000000L + ")");
            }
            JdbcIncrementalSource source =
                    (JdbcIncrementalSource)
                            ((SourceProvider)
                                            table("incremental", url, type)
                                                    .getScanRuntimeProvider(context(type)))
                                    .createSource();
            org.apache.flink.streaming.api.environment.StreamExecutionEnvironment env =
                    org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
                            .createLocalEnvironment(4);
            env.setRuntimeMode(org.apache.flink.api.common.RuntimeExecutionMode.BATCH);
            java.util.List<Long> rows = new java.util.ArrayList<>();
            try (org.apache.flink.util.CloseableIterator<Long> iterator =
                    env.fromSource(
                                    source,
                                    org.apache.flink.api.common.eventtime.WatermarkStrategy
                                            .noWatermarks(),
                                    "incremental-jdbc",
                                    InternalTypeInfo.of((RowType) type.getLogicalType()))
                            .map(row -> row.getLong(0))
                            .returns(org.apache.flink.api.common.typeinfo.Types.LONG)
                            .executeAndCollect("incremental-jdbc-batch-unit")) {
                while (iterator.hasNext()) {
                    rows.add(iterator.next());
                }
            }
            java.util.Collections.sort(rows);
            assertThat(rows)
                    .containsExactlyElementsOf(
                            java.util.stream.LongStream.rangeClosed(1, 48)
                                    .map(i -> i * 1000000000L)
                                    .boxed()
                                    .collect(Collectors.toList()));
            statement.execute("DROP TABLE ORDERS");
        }
    }

    private static JdbcReadOptions.Builder readOptions(String mode) {
        return JdbcReadOptions.builder()
                .setPartitionColumnName("ID")
                .setPartitionStrategy(JdbcScanPartitionStrategy.DYNAMIC_KEYSET)
                .setPartitionChunkSize(1)
                .setPartitionDiscoveryMode(mode)
                .setPartitionDiscoveryBatchSize(1)
                .setPartitionDiscoveryQueueCapacity(2)
                .setFetchSize(10);
    }

    private static JdbcDynamicTableSource table(String mode, String url, DataType type) {
        return new JdbcDynamicTableSource(
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl(url)
                        .setDriverName("org.h2.Driver")
                        .setTableName("ORDERS")
                        .setDialect(new DerbyDialect())
                        .build(),
                readOptions(mode).build(),
                0,
                null,
                FilterHandlingPolicy.ALWAYS,
                type);
    }

    private static ScanTableSource.ScanContext context(DataType type) {
        ScanTableSource.ScanContext context = mock(ScanTableSource.ScanContext.class);
        doReturn(InternalTypeInfo.of((RowType) type.getLogicalType()))
                .when(context)
                .createTypeInformation(any(DataType.class));
        return context;
    }
}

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
import org.apache.flink.connector.jdbc.core.table.FilterHandlingPolicy;
import org.apache.flink.connector.jdbc.derby.database.dialect.DerbyDialect;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcScanPartitionStrategy;
import org.apache.flink.core.io.InputSplit;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Verifies SELECT projection and ResultSet positions across JDBC scan strategies. */
class JdbcScanColumnMappingTest {
    private static final DataType SCHEMA =
            DataTypes.ROW(
                    DataTypes.FIELD("ID", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("TASK_ID", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("NULL_FIELD", DataTypes.BIGINT()),
                    DataTypes.FIELD("CODE", DataTypes.STRING().notNull()),
                    DataTypes.FIELD("LABEL", DataTypes.STRING()));

    private static String describeRow(RowData row, RowType rowType, List<String> names) {
        assertThat(row.getArity()).isEqualTo(names.size());
        List<String> values = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            Object value = RowData.createFieldGetter(rowType.getTypeAt(i), i).getFieldOrNull(row);
            values.add(names.get(i) + "=" + value);
            if (names.get(i).equals("ID")) {
                assertThat(value).isNotNull();
            }
        }
        return String.join(",", values);
    }

    @ParameterizedTest(name = "strategy={0}, projection={1}")
    @CsvSource({
        "plain, original", "plain, reordered", "plain, pruned",
        "fixed, original", "fixed, reordered", "fixed, pruned",
        "scalar, original", "scalar, reordered", "scalar, pruned",
        "composite, original", "composite, reordered", "composite, pruned"
    })
    void preservesColumnsThroughSourceProjectionAndInputFormat(String strategy, String projection)
            throws Exception {
        String url =
                "jdbc:h2:mem:mapping_"
                        + UUID.randomUUID().toString().replace("-", "")
                        + ";MODE=MySQL;DB_CLOSE_DELAY=-1";
        try (Connection connection = DriverManager.getConnection(url);
                Statement statement = connection.createStatement()) {
            // Deliberately different from the Flink DDL: a nullable column is physically first.
            statement.execute(
                    "CREATE TABLE ORDERS (NULL_FIELD BIGINT, TASK_ID BIGINT NOT NULL, "
                            + "CODE VARCHAR(32) NOT NULL, ID BIGINT NOT NULL, LABEL VARCHAR(32), "
                            + "PRIMARY KEY (ID, CODE))");
            statement.execute(
                    "INSERT INTO ORDERS VALUES "
                            + "(NULL,11832226992640,'a',1,'first'),"
                            + "(NULL,11831984447296,'b',1000000000000,'second'),"
                            + "(NULL,11832226992641,'c',9000000000000,'third')");
            try {
                JdbcReadOptions.Builder options = JdbcReadOptions.builder();
                if (strategy.equals("fixed")) {
                    options.setPartitionColumnName("ID")
                            .setPartitionLowerBound(1)
                            .setPartitionUpperBound(9000000000000L)
                            .setNumPartitions(3);
                } else if (strategy.equals("scalar")) {
                    options.setPartitionColumnName("ID")
                            .setPartitionStrategy(JdbcScanPartitionStrategy.DYNAMIC_KEYSET)
                            .setPartitionChunkSize(1);
                } else if (strategy.equals("composite")) {
                    options.setPartitionColumnNames(Arrays.asList("ID", "CODE"))
                            .setPartitionStrategy(JdbcScanPartitionStrategy.DYNAMIC_KEYSET)
                            .setPartitionChunkSize(1);
                }
                JdbcDynamicTableSource source =
                        new JdbcDynamicTableSource(
                                InternalJdbcConnectionOptions.builder()
                                        .setDBUrl(url)
                                        .setDriverName("org.h2.Driver")
                                        .setTableName("ORDERS")
                                        .setDialect(new DerbyDialect())
                                        .build(),
                                options.build(),
                                0,
                                null,
                                FilterHandlingPolicy.ALWAYS,
                                SCHEMA);
                int[][] projected =
                        projection.equals("reordered")
                                ? new int[][] {{2}, {0}, {1}, {4}, {3}}
                                : projection.equals("pruned")
                                        ? new int[][] {{0}, {2}, {1}}
                                        : new int[][] {{0}, {1}, {2}, {3}, {4}};
                DataType outputType = Projection.of(projected).project(SCHEMA);
                source.applyProjection(projected, outputType);
                RowType rowType = (RowType) outputType.getLogicalType();
                List<String> names = DataType.getFieldNames(outputType);
                ScanTableSource.ScanContext context = mock(ScanTableSource.ScanContext.class);
                when(context.<RowData>createTypeInformation(outputType))
                        .thenReturn(InternalTypeInfo.of(rowType));
                ScanTableSource.ScanRuntimeProvider runtime =
                        source.getScanRuntimeProvider(context);
                List<String> actual = new ArrayList<>();
                if (strategy.equals("plain") || strategy.equals("fixed")) {
                    assertThat(runtime).isInstanceOf(DataStreamScanProvider.class);
                    StreamExecutionEnvironment env =
                            StreamExecutionEnvironment.getExecutionEnvironment();
                    env.setRuntimeMode(RuntimeExecutionMode.BATCH);
                    env.setParallelism(3);
                    ProviderContext providerContext = name -> Optional.empty();
                    try (CloseableIterator<RowData> iterator =
                            ((DataStreamScanProvider) runtime)
                                    .produceDataStream(providerContext, env)
                                    .executeAndCollect()) {
                        while (iterator.hasNext()) {
                            actual.add(describeRow(iterator.next(), rowType, names));
                        }
                    }
                } else {
                    assertThat(runtime).isInstanceOf(InputFormatProvider.class);
                    JdbcRowDataInputFormat input =
                            (JdbcRowDataInputFormat)
                                    ((InputFormatProvider) runtime).createInputFormat();
                    InputSplit[] splits = input.createInputSplits(3);
                    input.openInputFormat();
                    try {
                        for (InputSplit split : splits) {
                            if (split instanceof JdbcKeysetInputSplit) {
                                assertThat(((JdbcKeysetInputSplit) split).getQuery())
                                        .startsWith("SELECT " + String.join(", ", names) + " FROM");
                            }
                            input.open(split);
                            try {
                                while (!input.reachedEnd()) {
                                    actual.add(describeRow(input.nextRecord(null), rowType, names));
                                }
                            } finally {
                                input.close();
                            }
                        }
                    } finally {
                        input.closeInputFormat();
                    }
                }
                List<List<String>> rows =
                        Arrays.asList(
                                Arrays.asList("1", "11832226992640", "null", "a", "first"),
                                Arrays.asList(
                                        "1000000000000", "11831984447296", "null", "b", "second"),
                                Arrays.asList(
                                        "9000000000000", "11832226992641", "null", "c", "third"));
                List<String> expected =
                        rows.stream()
                                .map(
                                        row ->
                                                names.stream()
                                                        .map(
                                                                name ->
                                                                        name
                                                                                + "="
                                                                                + row.get(
                                                                                        DataType
                                                                                                .getFieldNames(
                                                                                                        SCHEMA)
                                                                                                .indexOf(
                                                                                                        name)))
                                                        .collect(Collectors.joining(",")))
                                .collect(Collectors.toList());
                assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            } finally {
                statement.execute("DROP TABLE ORDERS");
                statement.execute("SHUTDOWN");
            }
        }
    }

    @ParameterizedTest(name = "decimal input type={0}")
    @ValueSource(strings = {"BigInteger", "BigDecimal"})
    void preservesReportedIdThroughDecimalConversionAndBinaryRow(String inputType)
            throws Exception {
        String id = "11832227284609";
        long code = 11832226992640L;
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1))
                .thenReturn(
                        inputType.equals("BigInteger") ? new BigInteger(id) : new BigDecimal(id));
        when(rs.getObject(2)).thenReturn(code);
        when(rs.getObject(3)).thenReturn(null);
        when(rs.getObject(4)).thenReturn("test_timeout_alarm");
        RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("id", DataTypes.DECIMAL(20, 0)),
                                        DataTypes.FIELD("code", DataTypes.BIGINT()),
                                        DataTypes.FIELD("description", DataTypes.STRING()),
                                        DataTypes.FIELD("name", DataTypes.STRING()))
                                .getLogicalType();
        RowData row = new DerbyDialect().getRowConverter(rowType).toInternal(rs);
        RowData binary = new RowDataSerializer(rowType).toBinaryRow(row);
        for (RowData output : Arrays.asList(row, binary)) {
            assertThat(output.isNullAt(0)).isFalse();
            DecimalData decimal = output.getDecimal(0, 20, 0);
            assertThat(decimal).isNotNull();
            assertThat(decimal.toString()).isEqualTo(id);
            assertThat(output.getLong(1)).isEqualTo(code);
            assertThat(output.isNullAt(2)).isTrue();
            assertThat(output.getString(3).toString()).isEqualTo("test_timeout_alarm");
        }
    }

    @ParameterizedTest(name = "oversized number as string: {0}")
    @ValueSource(strings = {"BigInteger", "BigDecimal"})
    void readsOversizedNumericValuesAsCompleteStrings(String inputType) throws Exception {
        Object value =
                inputType.equals("BigInteger")
                        ? new BigInteger("123456789012345678901234567890123456789")
                        : new BigDecimal(
                                "12345678901234567890123456789012345.123456789012345678901234567890");
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(value);
        when(rs.getObject(2)).thenReturn(null);
        RowType rowType =
                (RowType)
                        DataTypes.ROW(
                                        DataTypes.FIELD("amount", DataTypes.STRING()),
                                        DataTypes.FIELD("nullable_amount", DataTypes.STRING()))
                                .getLogicalType();
        RowData row = new DerbyDialect().getRowConverter(rowType).toInternal(rs);
        RowData binary = new RowDataSerializer(rowType).toBinaryRow(row);
        for (RowData output : Arrays.asList(row, binary)) {
            assertThat(output.isNullAt(0)).isFalse();
            assertThat(output.getString(0).toString()).isEqualTo(value.toString());
            assertThat(output.isNullAt(1)).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"ID", "ID,CODE"})
    void partitionQualifierDoesNotAddOrReorderOutputColumns(String keys) {
        JdbcDynamicKeysetSqlBuilder sql =
                new JdbcDynamicKeysetSqlBuilder(
                        new DerbyDialect(),
                        "ORDERS",
                        Arrays.asList(keys.split(",")),
                        Collections.emptyList());
        List<String> projection = Arrays.asList("NULL_FIELD", "ID", "TASK_ID");
        String query = sql.data("p0", projection);
        assertThat(query)
                .startsWith("SELECT NULL_FIELD, ID, TASK_ID FROM ORDERS PARTITION (`p0`) WHERE");
        assertThat(query.substring(0, query.indexOf(" FROM")))
                .isEqualTo(
                        sql.data(null, projection)
                                .substring(0, sql.data(null, projection).indexOf(" FROM")));
    }
}

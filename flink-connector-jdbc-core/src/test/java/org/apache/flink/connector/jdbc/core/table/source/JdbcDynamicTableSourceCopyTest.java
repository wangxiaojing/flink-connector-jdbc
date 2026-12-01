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

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSqlSplitEnumeratorBase;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.SqlTemplateSplitEnumerator;
import org.apache.flink.connector.jdbc.core.table.FilterHandlingPolicy;
import org.apache.flink.connector.jdbc.derby.database.dialect.DerbyDialect;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcScanPartitionStrategy;
import org.apache.flink.core.io.InputSplit;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Copy-contract regressions, with real JDBC SQL and bounded runtime checks. */
@Timeout(120)
public class JdbcDynamicTableSourceCopyTest {
    private static final DataType SCHEMA =
            DataTypes.ROW(
                    DataTypes.FIELD("ID", DataTypes.BIGINT().notNull()),
                    DataTypes.FIELD("CODE", DataTypes.STRING().notNull()),
                    DataTypes.FIELD("AMOUNT", DataTypes.DECIMAL(20, 0)),
                    DataTypes.FIELD("FLAG", DataTypes.INT().notNull()),
                    DataTypes.FIELD("NOTE", DataTypes.STRING()));
    private static final String[] STRATEGIES = {
        "plain", "fixed", "single", "composite", "aware", "incremental"
    };
    private static final List<String> EXPECTED =
            Arrays.asList(
                    "1|a|10|1|null",
                    "10|b|20|0|r2",
                    "1000|c|30|1|r3",
                    "1000000|d|40|1|null",
                    "1000000000|e|50|0|r5",
                    "1000000000000|f|60|1|r6",
                    "2000000000000|g|70|1|r7",
                    "9000000000000|h|80|1|r8");

    static Stream<Object[]> limits() {
        return Arrays.stream(STRATEGIES)
                .flatMap(
                        strategy ->
                                Stream.of(0L, 1L, 5L, 100L, Long.MAX_VALUE)
                                        .map(limit -> new Object[] {strategy, limit}));
    }

    @ParameterizedTest(name = "copy retains limit: {0}, {1}")
    @MethodSource("limits")
    void copyRetainsAppliedLimit(String strategy, long limit) throws Exception {
        JdbcDynamicTableSource original = source("jdbc:h2:mem:unopened", strategy);
        original.applyLimit(limit);
        JdbcDynamicTableSource copied = (JdbcDynamicTableSource) original.copy();
        assertThat(field(copied, "limit")).as("copied limit").isEqualTo(limit);
        assertThat(sql(copied))
                .isEqualTo(sql(original))
                .endsWith(new DerbyDialect().getLimitClause(limit));
    }

    @ParameterizedTest
    @ValueSource(strings = {"plain", "fixed", "single", "composite", "aware", "incremental"})
    void copyWithoutLimitKeepsOriginalRuntime(String strategy) throws Exception {
        JdbcDynamicTableSource original = source("jdbc:h2:mem:unopened", strategy);
        JdbcDynamicTableSource copied = (JdbcDynamicTableSource) original.copy();
        assertThat(field(copied, "limit")).isEqualTo(-1L);
        assertThat(sql(copied)).isEqualTo(sql(original)).doesNotContain("FETCH FIRST");
        if (strategy.equals("incremental")) {
            assertThat(runtime(copied)).isInstanceOf(SourceProvider.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"plain", "fixed", "single", "composite", "aware", "incremental"})
    void repeatedCopiesKeepIndependentLimits(String strategy) throws Exception {
        JdbcDynamicTableSource original = source("jdbc:h2:mem:unopened", strategy);
        original.applyLimit(5);
        JdbcDynamicTableSource first = (JdbcDynamicTableSource) original.copy();
        JdbcDynamicTableSource second = (JdbcDynamicTableSource) first.copy();
        original.applyLimit(1);
        first.applyLimit(3);
        assertThat(sql(original)).endsWith("FETCH FIRST 1 ROWS ONLY");
        assertThat(sql(first)).endsWith("FETCH FIRST 3 ROWS ONLY");
        assertThat(sql(second)).endsWith("FETCH FIRST 5 ROWS ONLY");
    }

    @ParameterizedTest
    @ValueSource(strings = {"plain", "single"})
    void copiedLimitExecutesRealJdbcWithFullRows(String strategy) throws Exception {
        try (Fixture fixture = new Fixture(false, false)) {
            JdbcDynamicTableSource original = source(fixture.url, strategy);
            original.applyLimit(5);
            JdbcDynamicTableSource copied = (JdbcDynamicTableSource) original.copy();
            assertThat(sql(copied)).isEqualTo(sql(original)).endsWith("FETCH FIRST 5 ROWS ONLY");
            List<String> rows = read(copied);
            assertThat(rows)
                    .hasSize(5)
                    .doesNotHaveDuplicates()
                    .allSatisfy(row -> assertThat(EXPECTED).contains(row));
            assertOnlyLimitedRead(fixture.url, 5);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"single", "composite", "aware", "incremental"})
    void copiedDynamicLimitAvoidsDiscovery(String strategy) throws Exception {
        try (Fixture fixture = new Fixture(false, false)) {
            JdbcDynamicTableSource original = source(fixture.url, strategy);
            original.applyLimit(5);
            JdbcDynamicTableSource copied = (JdbcDynamicTableSource) original.copy();
            assertThat(runtime(copied)).isInstanceOf(InputFormatProvider.class);
            JdbcRowDataInputFormat input =
                    (JdbcRowDataInputFormat)
                            ((InputFormatProvider) runtime(copied)).createInputFormat();
            assertThat(input.createInputSplits(4)).hasSize(1);
            assertThat(read(copied))
                    .hasSize(5)
                    .allSatisfy(row -> assertThat(EXPECTED).contains(row));
            assertOnlyLimitedRead(fixture.url, 5);
        }
    }

    @Test
    void copyingWithoutLimitStillDiscoversKeysetSplits() throws Exception {
        try (Fixture fixture = new Fixture(false, false)) {
            JdbcDynamicTableSource copied =
                    (JdbcDynamicTableSource) source(fixture.url, "single").copy();
            JdbcRowDataInputFormat input =
                    (JdbcRowDataInputFormat)
                            ((InputFormatProvider) runtime(copied)).createInputFormat();
            assertThat(input.createInputSplits(4).length).isGreaterThan(1);
            assertThat(read(copied)).containsExactlyInAnyOrderElementsOf(EXPECTED);
            assertThat(RecordingDriver.calls(fixture.url))
                    .anySatisfy(call -> assertThat(call.sql.toUpperCase()).contains("MIN("));
        }
    }

    @Test
    void copiedFilterProjectionAndBindingsReachRealJdbc() throws Exception {
        try (Fixture fixture = new Fixture(false, false)) {
            JdbcDynamicTableSource original = source(fixture.url, "single");
            original.applyFilters(
                    Collections.singletonList(
                            CallExpression.permanent(
                                    BuiltInFunctionDefinitions.EQUALS,
                                    Arrays.asList(
                                            new FieldReferenceExpression(
                                                    "FLAG", DataTypes.INT().notNull(), 0, 3),
                                            new ValueLiteralExpression(1)),
                                    DataTypes.BOOLEAN())));
            int[][] projection = {{1}, {0}, {4}};
            original.applyProjection(projection, Projection.of(projection).project(SCHEMA));
            original.applyLimit(5);
            JdbcDynamicTableSource copied = (JdbcDynamicTableSource) original.copy();
            assertThat(sql(copied))
                    .isEqualTo(sql(original))
                    .startsWith("SELECT CODE, ID, NOTE FROM");
            List<String> expected = new ArrayList<>();
            for (String row : EXPECTED) {
                String[] values = row.split("\\|");
                if (values[3].equals("1")) {
                    expected.add(values[1] + "|" + values[0] + "|" + values[4]);
                }
            }
            assertThat(read(copied))
                    .hasSize(5)
                    .doesNotHaveDuplicates()
                    .allSatisfy(row -> assertThat(expected).contains(row));
            assertOnlyLimitedRead(fixture.url, 5);
            assertThat(RecordingDriver.calls(fixture.url))
                    .allSatisfy(call -> assertThat(call.parameters).containsEntry(1, 1));
            // Mutating abilities on a copy must not mutate the original parameter list or
            // projection.
            copied.applyFilters(
                    Collections.singletonList(
                            CallExpression.permanent(
                                    BuiltInFunctionDefinitions.EQUALS,
                                    Arrays.asList(
                                            new FieldReferenceExpression(
                                                    "CODE", DataTypes.STRING().notNull(), 0, 0),
                                            new ValueLiteralExpression("a")),
                                    DataTypes.BOOLEAN())));
            assertThat(sql(original)).doesNotContain("CODE = ?");
        }
    }

    @ParameterizedTest
    @CsvSource({"false,0", "true,5"})
    void zeroLimitOrEmptyInputProducesNoRows(boolean empty, long limit) throws Exception {
        try (Fixture fixture = new Fixture(false, empty)) {
            JdbcDynamicTableSource original = source(fixture.url, "plain");
            original.applyLimit(limit);
            JdbcDynamicTableSource copied = (JdbcDynamicTableSource) original.copy();
            assertThat(field(copied, "limit")).isEqualTo(limit);
            assertThat(read(copied)).isEmpty();
            assertOnlyLimitedRead(fixture.url, limit);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void actualPlannerPreservesGlobalLimitAndOrdering(boolean ordered) throws Exception {
        try (Fixture fixture = new Fixture(true, false)) {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
            env.setParallelism(4);
            StreamTableEnvironment tables = StreamTableEnvironment.create(env);
            tables.executeSql(
                    "CREATE TABLE INPUT43 (ID BIGINT, CODE STRING, AMOUNT DECIMAL(20,0), FLAG INT, NOTE STRING) WITH ("
                            + "'connector'='jdbc','url'='"
                            + fixture.url
                            + "','driver'='"
                            + RecordingDriver.class.getName()
                            + "','table-name'='ORDERS','scan.partition.column'='ID','scan.partition.lower-bound'='1',"
                            + "'scan.partition.upper-bound'='9000000000000','scan.partition.num'='2')");
            String query =
                    "SELECT ID,CODE,AMOUNT,FLAG,NOTE FROM INPUT43"
                            + (ordered ? " ORDER BY ID" : "")
                            + " LIMIT 5";
            System.out.println(
                    "ISSUE43_EXPLAIN ordered=" + ordered + " " + tables.explainSql(query));
            TableResult result = tables.executeSql(query);
            List<String> rows = new ArrayList<>();
            try (CloseableIterator<Row> iterator = result.collect()) {
                while (iterator.hasNext()) {
                    Row row = iterator.next();
                    List<String> values = new ArrayList<>();
                    for (int i = 0; i < row.getArity(); i++) {
                        values.add(String.valueOf(row.getField(i)));
                    }
                    rows.add(String.join("|", values));
                }
            }
            // The per-job MiniCluster shuts down on completion. Its successful execution
            // result is durable; a later RPC to getJobStatus may already be unavailable.
            JobExecutionResult execution =
                    result.getJobClient().get().getJobExecutionResult().get(120, TimeUnit.SECONDS);
            assertThat(execution.getJobID()).isEqualTo(result.getJobClient().get().getJobID());
            assertThat(execution.getNetRuntime()).isGreaterThanOrEqualTo(0);
            System.out.println(
                    "ISSUE43_TERMINAL successful normal JobExecutionResult: "
                            + execution.getJobID());
            assertThat(rows)
                    .hasSize(5)
                    .doesNotHaveDuplicates()
                    .allSatisfy(row -> assertThat(EXPECTED).contains(row));
            if (ordered) {
                assertThat(rows).containsExactlyElementsOf(EXPECTED.subList(0, 5));
            }
            assertThat(RecordingDriver.calls(fixture.url)).isNotEmpty();
            System.out.println(
                    "ISSUE43_PLANNER direct post-limit-copy trigger is proven separately by API regressions; SQL/EXPLAIN alone does not prove copy order.");
        }
    }

    @Test
    void missingJdbcDatabaseIsNotSwallowedByCopy() throws Exception {
        String url =
                "jdbc:h2:mem:ISSUE43_MISSING_"
                        + UUID.randomUUID().toString().replace("-", "")
                        + ";IFEXISTS=TRUE";
        JdbcDynamicTableSource original = source(url, "single");
        original.applyLimit(5);
        JdbcDynamicTableSource copied = (JdbcDynamicTableSource) original.copy();
        JdbcRowDataInputFormat input =
                (JdbcRowDataInputFormat)
                        ((InputFormatProvider) runtime(copied)).createInputFormat();
        try {
            assertThatThrownBy(input::openInputFormat)
                    .isInstanceOf(Exception.class)
                    .hasStackTraceContaining("not found");
        } finally {
            input.closeInputFormat();
            assertThat(RecordingDriver.openCount(url)).isZero();
            RecordingDriver.clear(url);
        }
    }

    private static JdbcDynamicTableSource source(String url, String strategy) {
        JdbcReadOptions.Builder read = JdbcReadOptions.builder();
        if (strategy.equals("fixed")) {
            read.setPartitionColumnName("ID")
                    .setPartitionLowerBound(1)
                    .setPartitionUpperBound(9000000000000L)
                    .setNumPartitions(2);
        } else if (!strategy.equals("plain")) {
            read.setPartitionStrategy(JdbcScanPartitionStrategy.DYNAMIC_KEYSET)
                    .setPartitionChunkSize(2);
            if (strategy.equals("composite")) {
                read.setPartitionColumnNames(Arrays.asList("ID", "CODE"));
            } else {
                read.setPartitionColumnName("ID");
            }
            if (strategy.equals("aware")) {
                read.setPartitionAware("oceanbase");
            }
            if (strategy.equals("incremental")) {
                read.setPartitionDiscoveryMode("incremental");
            }
        }
        return new JdbcDynamicTableSource(
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl(url)
                        .setDriverName(RecordingDriver.class.getName())
                        .setTableName("ORDERS")
                        .setDialect(new DerbyDialect())
                        .build(),
                read.build(),
                0,
                null,
                FilterHandlingPolicy.ALWAYS,
                SCHEMA);
    }

    private static ScanTableSource.ScanRuntimeProvider runtime(JdbcDynamicTableSource source)
            throws Exception {
        DataType type = (DataType) field(source, "physicalRowDataType");
        ScanTableSource.ScanContext context = mock(ScanTableSource.ScanContext.class);
        when(context.<RowData>createTypeInformation(type))
                .thenReturn(InternalTypeInfo.of((RowType) type.getLogicalType()));
        return source.getScanRuntimeProvider(context);
    }

    private static String sql(JdbcDynamicTableSource source) throws Exception {
        ScanTableSource.ScanRuntimeProvider runtime = runtime(source);
        if (runtime instanceof InputFormatProvider) {
            return (String)
                    field(((InputFormatProvider) runtime).createInputFormat(), "queryTemplate");
        }
        if (runtime instanceof SourceProvider) {
            return (String) field(((SourceProvider) runtime).createSource(), "query");
        }
        Object jdbcSource = field(runtime, "source");
        JdbcSqlSplitEnumeratorBase.Provider<?> provider =
                (JdbcSqlSplitEnumeratorBase.Provider<?>)
                        field(jdbcSource, "sqlSplitEnumeratorProvider");
        try (JdbcSqlSplitEnumeratorBase<?> enumerator = provider.create()) {
            return ((SqlTemplateSplitEnumerator) enumerator).getSqlTemplate();
        }
    }

    private static Object field(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static List<String> read(JdbcDynamicTableSource source) throws Exception {
        RowType type = (RowType) ((DataType) field(source, "physicalRowDataType")).getLogicalType();
        List<String> rows = new ArrayList<>();
        ScanTableSource.ScanRuntimeProvider runtime = runtime(source);
        if (runtime instanceof InputFormatProvider) {
            JdbcRowDataInputFormat input =
                    (JdbcRowDataInputFormat) ((InputFormatProvider) runtime).createInputFormat();
            InputSplit[] splits = input.createInputSplits(4);
            try {
                input.openInputFormat();
                for (InputSplit split : splits) {
                    input.open(split);
                    try {
                        while (!input.reachedEnd()) {
                            rows.add(describe(input.nextRecord(null), type));
                        }
                    } finally {
                        input.close();
                    }
                }
            } finally {
                input.closeInputFormat();
            }
        } else {
            assertThat(runtime).isInstanceOf(DataStreamScanProvider.class);
            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
            env.setRuntimeMode(RuntimeExecutionMode.BATCH);
            env.setParallelism(4);
            try (CloseableIterator<RowData> iterator =
                    ((DataStreamScanProvider) runtime)
                            .produceDataStream(name -> Optional.empty(), env)
                            .executeAndCollect()) {
                while (iterator.hasNext()) {
                    rows.add(describe(iterator.next(), type));
                }
            }
        }
        return rows;
    }

    private static String describe(RowData row, RowType type) {
        List<String> values = new ArrayList<>();
        for (int i = 0; i < type.getFieldCount(); i++) {
            Object value = RowData.createFieldGetter(type.getTypeAt(i), i).getFieldOrNull(row);
            values.add(
                    value instanceof DecimalData
                            ? ((DecimalData) value).toBigDecimal().toPlainString()
                            : String.valueOf(value));
        }
        return String.join("|", values);
    }

    private static void assertOnlyLimitedRead(String url, long limit) {
        assertThat(RecordingDriver.calls(url))
                .hasSize(1)
                .allSatisfy(
                        call -> {
                            assertThat(call.sql)
                                    .startsWith("SELECT ")
                                    .endsWith(new DerbyDialect().getLimitClause(limit));
                            assertThat(call.sql.toUpperCase())
                                    .doesNotContain(
                                            "MIN(", "MAX(", "INFORMATION_SCHEMA.PARTITIONS");
                        });
    }

    private static final class Fixture implements AutoCloseable {
        private final String url;
        private final Connection connection;

        private Fixture(boolean derby, boolean empty) throws Exception {
            String id = "issue43_" + UUID.randomUUID().toString().replace("-", "");
            url =
                    derby
                            ? "jdbc:derby:memory:" + id
                            : "jdbc:h2:mem:" + id + ";MODE=MySQL;DB_CLOSE_DELAY=-1";
            Class.forName(derby ? "org.apache.derby.jdbc.EmbeddedDriver" : "org.h2.Driver");
            connection = DriverManager.getConnection(url + (derby ? ";create=true" : ""));
            try (Statement statement = connection.createStatement()) {
                statement.execute(
                        "CREATE TABLE ORDERS (ID BIGINT NOT NULL PRIMARY KEY, CODE VARCHAR(8) NOT NULL, AMOUNT DECIMAL(20,0), FLAG INT NOT NULL, NOTE VARCHAR(32))");
                if (!empty) {
                    statement.execute(
                            "INSERT INTO ORDERS VALUES (1,'a',10,1,NULL),(10,'b',20,0,'r2'),(1000,'c',30,1,'r3'),"
                                    + "(1000000,'d',40,1,NULL),(1000000000,'e',50,0,'r5'),(1000000000000,'f',60,1,'r6'),"
                                    + "(2000000000000,'g',70,1,'r7'),(9000000000000,'h',80,1,'r8')");
                }
            }
        }

        @Override
        public void close() throws Exception {
            try {
                assertThat(RecordingDriver.openCount(url))
                        .as("all runtime JDBC connections closed")
                        .isZero();
            } finally {
                try (Statement statement = connection.createStatement()) {
                    statement.execute("DROP TABLE ORDERS");
                    if (url.startsWith("jdbc:h2:")) {
                        statement.execute("SHUTDOWN");
                    }
                } finally {
                    connection.close();
                    if (url.startsWith("jdbc:derby:")) {
                        try {
                            DriverManager.getConnection(url + ";drop=true");
                            throw new AssertionError("Derby drop should report database dropped");
                        } catch (SQLException expected) {
                            assertThat(expected.getSQLState()).isEqualTo("08006");
                        }
                    }
                    RecordingDriver.clear(url);
                }
            }
        }
    }

    private static final class SqlCall {
        private final String sql;
        private final Map<Integer, Object> parameters;

        private SqlCall(String sql, Map<Integer, Object> parameters) {
            this.sql = sql;
            this.parameters = new LinkedHashMap<>(parameters);
        }
    }

    /** Records real statements while delegating every JDBC operation to H2 or Derby. */
    public static final class RecordingDriver implements Driver {
        private static final Map<String, List<SqlCall>> CALLS = new ConcurrentHashMap<>();
        private static final Map<String, AtomicInteger> OPEN = new ConcurrentHashMap<>();

        public RecordingDriver() {}

        static List<SqlCall> calls(String url) {
            return CALLS.getOrDefault(url, Collections.emptyList());
        }

        static int openCount(String url) {
            return OPEN.getOrDefault(url, new AtomicInteger()).get();
        }

        static void clear(String url) {
            CALLS.remove(url);
            OPEN.remove(url);
        }

        @Override
        public Connection connect(String url, Properties info) throws SQLException {
            Driver delegate =
                    url.startsWith("jdbc:h2:")
                            ? new org.h2.Driver()
                            : new org.apache.derby.jdbc.EmbeddedDriver();
            Connection actual = delegate.connect(url, info);
            if (actual == null) {
                return null;
            }
            OPEN.computeIfAbsent(url, key -> new AtomicInteger()).incrementAndGet();
            AtomicBoolean closed = new AtomicBoolean();
            return (Connection)
                    Proxy.newProxyInstance(
                            Connection.class.getClassLoader(),
                            new Class<?>[] {Connection.class},
                            (proxy, method, args) -> {
                                try {
                                    Object result = method.invoke(actual, args);
                                    if (method.getName().equals("close")
                                            && closed.compareAndSet(false, true)) {
                                        OPEN.get(url).decrementAndGet();
                                    }
                                    if (result instanceof Statement
                                            && (method.getName().equals("prepareStatement")
                                                    || method.getName()
                                                            .equals("createStatement"))) {
                                        String template =
                                                method.getName().equals("prepareStatement")
                                                        ? (String) args[0]
                                                        : null;
                                        Map<Integer, Object> params = new LinkedHashMap<>();
                                        Class<?> api =
                                                template == null
                                                        ? Statement.class
                                                        : java.sql.PreparedStatement.class;
                                        return Proxy.newProxyInstance(
                                                api.getClassLoader(),
                                                new Class<?>[] {api},
                                                (statementProxy,
                                                        statementMethod,
                                                        statementArgs) -> {
                                                    try {
                                                        String name = statementMethod.getName();
                                                        if (name.startsWith("set")
                                                                && statementArgs != null
                                                                && statementArgs.length >= 2
                                                                && statementArgs[0]
                                                                        instanceof Integer) {
                                                            params.put(
                                                                    (Integer) statementArgs[0],
                                                                    name.equals("setNull")
                                                                            ? null
                                                                            : statementArgs[1]);
                                                        }
                                                        if (name.equals("clearParameters")) {
                                                            params.clear();
                                                        }
                                                        if (name.equals("executeQuery")
                                                                || name.equals("execute")) {
                                                            String query =
                                                                    template == null
                                                                            ? (String)
                                                                                    statementArgs[0]
                                                                            : template;
                                                            CALLS.computeIfAbsent(
                                                                            url,
                                                                            key ->
                                                                                    new CopyOnWriteArrayList<>())
                                                                    .add(
                                                                            new SqlCall(
                                                                                    query, params));
                                                            System.out.println(
                                                                    "ISSUE43_SQL query="
                                                                            + query
                                                                            + " params="
                                                                            + params);
                                                        }
                                                        return statementMethod.invoke(
                                                                result, statementArgs);
                                                    } catch (InvocationTargetException exception) {
                                                        throw exception.getCause();
                                                    }
                                                });
                                    }
                                    return result;
                                } catch (InvocationTargetException exception) {
                                    throw exception.getCause();
                                }
                            });
        }

        @Override
        public boolean acceptsURL(String url) {
            return url.startsWith("jdbc:h2:") || url.startsWith("jdbc:derby:");
        }

        @Override
        public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
            return new DriverPropertyInfo[0];
        }

        @Override
        public int getMajorVersion() {
            return 1;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public boolean jdbcCompliant() {
            return false;
        }

        @Override
        public Logger getParentLogger() {
            return Logger.getLogger("issue43");
        }
    }
}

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

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.jdbc.core.table.FilterHandlingPolicy;
import org.apache.flink.connector.jdbc.derby.database.dialect.DerbyDialect;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.expressions.CallExpression;
import org.apache.flink.table.expressions.FieldReferenceExpression;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.expressions.ValueLiteralExpression;
import org.apache.flink.table.functions.BuiltInFunctionDefinitions;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests documenting JDBC lookup behavior with filter pushdown.
 *
 * <p>Fully pushed constant filters can leave no lookup keys (FLINK-36930). NEVER preserves constant
 * keys; left-side filtering also preserves the field-to-field lookup keys.
 */
class JdbcLookupFilterPushdownTest {

    @ParameterizedTest
    @ValueSource(strings = {"d.id = 1", "1 = d.id", "d.id = 1 AND d.description <> 'ignored'"})
    void rejectsConstantOnlyLookupWhenFilterPushdownConsumesAllKeys(String condition) {
        StreamTableEnvironment tableEnv =
                StreamTableEnvironment.create(StreamExecutionEnvironment.getExecutionEnvironment());
        tableEnv.executeSql("CREATE TEMPORARY VIEW fact AS SELECT 1 AS seq, PROCTIME() AS pt");
        tableEnv.executeSql(
                "CREATE TABLE dim (id BIGINT, description STRING) WITH ("
                        + "'connector' = 'jdbc',"
                        + "'url' = 'jdbc:derby:memory:lookup_filter',"
                        + "'table-name' = 'DIM',"
                        + "'filter.handling.policy' = 'ALWAYS')");

        assertThatThrownBy(
                        () ->
                                tableEnv.explainSql(
                                        "SELECT f.seq, d.description FROM fact f "
                                                + "LEFT JOIN dim FOR SYSTEM_TIME AS OF f.pt AS d ON "
                                                + condition,
                                        ExplainDetail.JSON_EXECUTION_PLAN))
                .isInstanceOf(TableException.class)
                .hasMessageContaining("Temporal table join requires an equality condition");
    }

    @Test
    void fullyConsumesSupportedEqualityAndRangeFilters() {
        JdbcDynamicTableSource source = source(FilterHandlingPolicy.ALWAYS);
        ResolvedExpression field = new FieldReferenceExpression("id", DataTypes.BIGINT(), 0, 0);
        ResolvedExpression value = new ValueLiteralExpression(1L);
        ResolvedExpression equality =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        Arrays.asList(field, value),
                        DataTypes.BOOLEAN());
        ResolvedExpression range =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.GREATER_THAN,
                        Arrays.asList(field, value),
                        DataTypes.BOOLEAN());

        SupportsFilterPushDown.Result result = source.applyFilters(Arrays.asList(equality, range));

        assertThat(result.getAcceptedFilters()).containsExactly(equality, range);
        assertThat(result.getRemainingFilters()).isEmpty();
        assertThat(source)
                .hasFieldOrPropertyWithValue(
                        "resolvedPredicates", Arrays.asList("(id = ?)", "(id > ?)"))
                .hasFieldOrPropertyWithValue("pushdownParams", new Serializable[] {1L, 1L});
    }

    @Test
    void fullyConsumesSupportedCompoundFilter() {
        JdbcDynamicTableSource source = source(FilterHandlingPolicy.ALWAYS);
        ResolvedExpression field = new FieldReferenceExpression("id", DataTypes.BIGINT(), 0, 0);
        ResolvedExpression equality =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        Arrays.asList(field, new ValueLiteralExpression(1L)),
                        DataTypes.BOOLEAN());
        ResolvedExpression range =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.GREATER_THAN,
                        Arrays.asList(field, new ValueLiteralExpression(0L)),
                        DataTypes.BOOLEAN());
        ResolvedExpression conjunction =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.AND,
                        Arrays.asList(equality, range),
                        DataTypes.BOOLEAN());

        SupportsFilterPushDown.Result result =
                source.applyFilters(Collections.singletonList(conjunction));

        assertThat(result.getAcceptedFilters()).containsExactly(conjunction);
        assertThat(result.getRemainingFilters()).isEmpty();
    }

    @Test
    void neverPolicyLeavesAllFiltersForPlanner() {
        JdbcDynamicTableSource source = source(FilterHandlingPolicy.NEVER);
        ResolvedExpression equality =
                CallExpression.permanent(
                        BuiltInFunctionDefinitions.EQUALS,
                        Arrays.asList(
                                new FieldReferenceExpression("id", DataTypes.BIGINT(), 0, 0),
                                new ValueLiteralExpression(1L)),
                        DataTypes.BOOLEAN());

        SupportsFilterPushDown.Result result =
                source.applyFilters(Collections.singletonList(equality));

        assertThat(result.getAcceptedFilters()).isEmpty();
        assertThat(result.getRemainingFilters()).containsExactly(equality);
        assertThat(source)
                .hasFieldOrPropertyWithValue("resolvedPredicates", Collections.emptyList())
                .hasFieldOrPropertyWithValue("pushdownParams", new Serializable[0]);
    }

    @ParameterizedTest(name = "work calendar: policy={0}, cache={1}")
    @CsvSource({"ALWAYS, false", "ALWAYS, true", "NEVER, false", "NEVER, true"})
    @Timeout(90)
    void matchesWorkCalendarIntervals(String policy, boolean cache) throws Exception {
        String dbUrl =
                "jdbc:derby:memory:work_cal_" + UUID.randomUUID().toString().replace("-", "");
        Class.forName("org.apache.derby.jdbc.EmbeddedDriver");
        try (Connection connection = DriverManager.getConnection(dbUrl + ";create=true");
                Statement statement = connection.createStatement()) {
            statement.executeUpdate(
                    "CREATE TABLE WORK_CAL (shift_id INT PRIMARY KEY, factory_code VARCHAR(8), "
                            + "workshop_code VARCHAR(8), is_del VARCHAR(1), "
                            + "shift_actual_start_time TIMESTAMP, shift_actual_end_time TIMESTAMP)");
            try {
                try (PreparedStatement insert =
                        connection.prepareStatement(
                                "INSERT INTO WORK_CAL VALUES (?, ?, ?, ?, ?, ?)")) {
                    insertShift(insert, 101, "1119", "AS2", "0", "08:00:00", "12:00:00");
                    insertShift(insert, 102, "1119", "AS2", "0", "12:00:00", "16:00:00");
                    insertShift(insert, 103, "1119", "AS2", "0", "10:00:00", "11:00:00");
                    // These rows cover the same interval but fail one constant predicate each.
                    insertShift(insert, 201, "1119", "AS2", "1", "16:00:00", "18:00:00");
                    insertShift(insert, 202, "2222", "AS2", "0", "16:00:00", "18:00:00");
                    insertShift(insert, 203, "1119", "AS3", "0", "16:00:00", "18:00:00");
                }
                StreamExecutionEnvironment env =
                        StreamExecutionEnvironment.getExecutionEnvironment();
                env.setParallelism(1);
                StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
                tableEnv.createTemporaryView(
                        "probe_input",
                        tableEnv.fromValues(
                                DataTypes.ROW(
                                        DataTypes.FIELD("seq", DataTypes.INT()),
                                        DataTypes.FIELD("data008", DataTypes.TIMESTAMP(6))),
                                Row.of(1, time("07:59:59.999999")),
                                Row.of(2, time("08:00:00")),
                                Row.of(3, time("09:00:00")),
                                Row.of(4, time("10:00:00")),
                                Row.of(5, time("10:30:00")),
                                Row.of(6, time("11:00:00")),
                                Row.of(7, time("11:59:59.999999")),
                                Row.of(8, time("12:00:00")),
                                Row.of(9, time("15:59:59.999999")),
                                Row.of(10, time("16:00:00")),
                                Row.of(11, time("17:00:00")),
                                Row.of(12, null)));
                tableEnv.executeSql(
                        "CREATE TEMPORARY VIEW fact AS SELECT *, PROCTIME() AS proc FROM probe_input");
                tableEnv.executeSql(
                        "CREATE TABLE work_cal (shift_id INT, factory_code STRING, "
                                + "workshop_code STRING, is_del STRING, "
                                + "shift_actual_start_time TIMESTAMP(6), shift_actual_end_time TIMESTAMP(6)) "
                                + "WITH ('connector'='jdbc', 'url'='"
                                + dbUrl
                                + "', "
                                + "'table-name'='WORK_CAL', 'filter.handling.policy'='"
                                + policy
                                + "', "
                                + "'lookup.max-retries'='0'"
                                + (cache
                                        ? ", 'lookup.cache'='PARTIAL', "
                                                + "'lookup.partial-cache.max-rows'='100', "
                                                + "'lookup.partial-cache.expire-after-write'='1 h'"
                                        : "")
                                + ")");
                String query =
                        "SELECT t1.seq, t6.shift_id FROM fact AS t1 LEFT JOIN work_cal "
                                + "FOR SYSTEM_TIME AS OF t1.proc AS t6 "
                                + "ON t6.factory_code='1119' AND t6.workshop_code='AS2' "
                                + "AND t1.data008>=t6.shift_actual_start_time "
                                + "AND t1.data008<t6.shift_actual_end_time AND t6.is_del='0'";
                if (policy.equals("ALWAYS")) {
                    // All equality predicates concern only the dimension table and are consumed.
                    assertThatThrownBy(() -> tableEnv.explainSql(query))
                            .isInstanceOf(TableException.class)
                            .hasMessageContaining(
                                    "Temporal table join requires an equality condition");
                    return;
                }
                String plan = tableEnv.explainSql(query);
                assertThat(plan).contains("LookupJoin");
                int lookupStart = plan.indexOf("lookup=[");
                assertThat(lookupStart).isGreaterThanOrEqualTo(0);
                String lookupKeys = plan.substring(lookupStart, plan.indexOf("]", lookupStart) + 1);
                assertThat(lookupKeys)
                        .contains(
                                "factory_code=",
                                "'1119'",
                                "workshop_code=",
                                "'AS2'",
                                "is_del=",
                                "'0'");
                List<Row> actual = new ArrayList<>();
                try (CloseableIterator<Row> rows = tableEnv.executeSql(query).collect()) {
                    rows.forEachRemaining(actual::add);
                }
                // Compare the complete multiset, including duplicates from overlapping shifts.
                assertThat(actual)
                        .containsExactlyInAnyOrder(
                                Row.of(1, null),
                                Row.of(2, 101),
                                Row.of(3, 101),
                                Row.of(4, 101),
                                Row.of(4, 103),
                                Row.of(5, 101),
                                Row.of(5, 103),
                                Row.of(6, 101),
                                Row.of(7, 101),
                                Row.of(8, 102),
                                Row.of(9, 102),
                                Row.of(10, null),
                                Row.of(11, null),
                                Row.of(12, null));
            } finally {
                statement.executeUpdate("DROP TABLE WORK_CAL");
            }
        }
    }

    @ParameterizedTest(name = "rewrite={0}, policy={1}, cache={2}")
    @CsvSource({
        "RIGHT_WHERE, ALWAYS, false", "RIGHT_WHERE, ALWAYS, true",
        "RIGHT_WHERE, NEVER, false", "RIGHT_WHERE, NEVER, true",
        "LEFT_PREFILTER, ALWAYS, false", "LEFT_PREFILTER, ALWAYS, true",
        "LEFT_PREFILTER, NEVER, false", "LEFT_PREFILTER, NEVER, true"
    })
    @Timeout(90)
    void comparesWorkCalendarRewrites(String rewrite, String policy, boolean cache)
            throws Exception {
        String dbUrl = "jdbc:derby:memory:rewrite_" + UUID.randomUUID().toString().replace("-", "");
        Class.forName("org.apache.derby.jdbc.EmbeddedDriver");
        try (Connection connection = DriverManager.getConnection(dbUrl + ";create=true");
                Statement statement = connection.createStatement()) {
            statement.executeUpdate(
                    "CREATE TABLE WORK_CAL (shift_id INT PRIMARY KEY, factory_code VARCHAR(8), "
                            + "workshop_code VARCHAR(8), is_del VARCHAR(1), "
                            + "shift_actual_start_time TIMESTAMP, shift_actual_end_time TIMESTAMP)");
            try {
                try (PreparedStatement insert =
                        connection.prepareStatement(
                                "INSERT INTO WORK_CAL VALUES (?, ?, ?, ?, ?, ?)")) {
                    insertShift(insert, 101, "1119", "AS2", "0", "08:00:00", "12:00:00");
                    insertShift(insert, 102, "1119", "AS2", "0", "12:00:00", "16:00:00");
                    insertShift(insert, 103, "1119", "AS2", "0", "10:00:00", "11:00:00");
                    insertShift(insert, 201, "1119", "AS2", "1", "16:00:00", "18:00:00");
                    insertShift(insert, 202, "2222", "AS2", "0", "08:00:00", "12:00:00");
                    insertShift(insert, 203, "1119", "AS3", "0", "08:00:00", "12:00:00");
                }
                StreamExecutionEnvironment env =
                        StreamExecutionEnvironment.getExecutionEnvironment();
                env.setParallelism(1);
                StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
                // Use an opaque stream source: VALUES could let the optimizer inspect input
                // constants.
                tableEnv.createTemporaryView(
                        "probe_input",
                        tableEnv.fromDataStream(
                                env.fromCollection(
                                        Arrays.asList(
                                                Row.of(1, "1119", "AS2", time("09:00:00")),
                                                Row.of(2, "1119", "AS2", time("12:00:00")),
                                                Row.of(3, "1119", "AS2", time("16:00:00")),
                                                Row.of(4, "2222", "AS2", time("09:00:00")),
                                                Row.of(5, "1119", "AS3", time("09:00:00")),
                                                Row.of(6, "1119", "AS2", time("10:30:00")),
                                                Row.of(7, "1119", "AS2", null),
                                                Row.of(8, null, "AS2", time("09:00:00")),
                                                Row.of(9, "1119", "AS2", time("07:59:59.999999"))),
                                        Types.ROW_NAMED(
                                                new String[] {
                                                    "seq",
                                                    "factory_code",
                                                    "workshop_code",
                                                    "data008"
                                                },
                                                Types.INT,
                                                Types.STRING,
                                                Types.STRING,
                                                Types.LOCAL_DATE_TIME))));
                tableEnv.executeSql(
                        "CREATE TEMPORARY VIEW fact AS SELECT *, PROCTIME() AS proc FROM probe_input");
                tableEnv.executeSql(
                        "CREATE TABLE work_cal (shift_id INT, factory_code STRING, "
                                + "workshop_code STRING, is_del STRING, "
                                + "shift_actual_start_time TIMESTAMP(6), shift_actual_end_time TIMESTAMP(6)) "
                                + "WITH ('connector'='jdbc', 'url'='"
                                + dbUrl
                                + "', "
                                + "'table-name'='WORK_CAL', 'filter.handling.policy'='"
                                + policy
                                + "', "
                                + "'lookup.max-retries'='0'"
                                + (cache
                                        ? ", 'lookup.cache'='PARTIAL', "
                                                + "'lookup.partial-cache.max-rows'='100', "
                                                + "'lookup.partial-cache.expire-after-write'='1 h'"
                                        : "")
                                + ")");
                String from =
                        rewrite.equals("RIGHT_WHERE")
                                ? "fact"
                                : "(SELECT * FROM fact WHERE factory_code='1119' AND workshop_code='AS2')";
                String query =
                        "SELECT t1.seq, t6.shift_id FROM "
                                + from
                                + " AS t1 "
                                + "LEFT JOIN work_cal FOR SYSTEM_TIME AS OF t1.proc AS t6 "
                                + "ON t6.factory_code=t1.factory_code AND t6.workshop_code=t1.workshop_code "
                                + "AND t1.data008>=t6.shift_actual_start_time "
                                + "AND t1.data008<t6.shift_actual_end_time AND t6.is_del='0'"
                                + (rewrite.equals("RIGHT_WHERE")
                                        ? " WHERE t6.factory_code='1119' AND t6.workshop_code='AS2'"
                                        : "");
                if (rewrite.equals("RIGHT_WHERE") && policy.equals("ALWAYS")) {
                    // Constant propagation turns the field joins into fully pushed filters.
                    assertThatThrownBy(() -> tableEnv.explainSql(query))
                            .isInstanceOf(TableException.class)
                            .hasMessageContaining(
                                    "Temporal table join requires an equality condition");
                    return;
                }
                String plan = tableEnv.explainSql(query);
                System.out.println(
                        "REWRITE_PLAN "
                                + rewrite
                                + " "
                                + policy
                                + " cache="
                                + cache
                                + "\n"
                                + plan.substring(
                                        plan.lastIndexOf("== Optimized Execution Plan ==")));
                assertThat(plan).contains("LookupJoin");
                int lookupStart = plan.indexOf("lookup=[");
                assertThat(lookupStart).isGreaterThanOrEqualTo(0);
                String lookupKeys = plan.substring(lookupStart, plan.indexOf("]", lookupStart) + 1);
                if (rewrite.equals("RIGHT_WHERE")) {
                    assertThat(plan).contains("joinType=[InnerJoin]");
                    assertThat(lookupKeys)
                            .contains("factory_code=", "'1119'", "workshop_code=", "'AS2'")
                            .doesNotContain(
                                    "factory_code=factory_code", "workshop_code=workshop_code");
                } else {
                    assertThat(plan).contains("joinType=[LeftOuterJoin]");
                    assertThat(lookupKeys)
                            .contains("factory_code=factory_code", "workshop_code=workshop_code");
                }
                List<Row> actual = new ArrayList<>();
                try (CloseableIterator<Row> rows = tableEnv.executeSql(query).collect()) {
                    rows.forEachRemaining(actual::add);
                }
                List<Row> expected =
                        new ArrayList<>(
                                Arrays.asList(
                                        Row.of(1, 101),
                                        Row.of(2, 102),
                                        Row.of(6, 101),
                                        Row.of(6, 103)));
                if (rewrite.equals("LEFT_PREFILTER")) {
                    expected.addAll(
                            Arrays.asList(Row.of(3, null), Row.of(7, null), Row.of(9, null)));
                }
                assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
                System.out.println(
                        "REWRITE_RESULT "
                                + rewrite
                                + " "
                                + policy
                                + " cache="
                                + cache
                                + " "
                                + actual);
            } finally {
                statement.executeUpdate("DROP TABLE WORK_CAL");
            }
        }
    }

    private static LocalDateTime time(String value) {
        return LocalDateTime.parse("2026-11-09T" + value);
    }

    private static void insertShift(
            PreparedStatement insert,
            int id,
            String factory,
            String workshop,
            String deleted,
            String start,
            String end)
            throws Exception {
        insert.setInt(1, id);
        insert.setString(2, factory);
        insert.setString(3, workshop);
        insert.setString(4, deleted);
        insert.setTimestamp(5, Timestamp.valueOf(time(start)));
        insert.setTimestamp(6, Timestamp.valueOf(time(end)));
        insert.executeUpdate();
    }

    private JdbcDynamicTableSource source(FilterHandlingPolicy policy) {
        return new JdbcDynamicTableSource(
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl("jdbc:derby:memory:lookup_filter")
                        .setTableName("DIM")
                        .setDialect(new DerbyDialect())
                        .build(),
                JdbcReadOptions.builder().build(),
                0,
                null,
                policy,
                DataTypes.ROW(
                        DataTypes.FIELD("id", DataTypes.BIGINT()),
                        DataTypes.FIELD("description", DataTypes.STRING())));
    }
}

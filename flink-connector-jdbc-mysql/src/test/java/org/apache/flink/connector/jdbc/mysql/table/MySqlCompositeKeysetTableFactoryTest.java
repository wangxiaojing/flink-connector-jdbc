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

package org.apache.flink.connector.jdbc.mysql.table;

import org.apache.flink.connector.jdbc.core.table.source.JdbcDynamicTableSource;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.factories.utils.FactoryMocks;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Configuration boundaries of the new opt-in scan path. */
class MySqlCompositeKeysetTableFactoryTest {
    @Test
    void rejectsQualifiedOrQuotedNamesOnlyOnNewPath() {
        for (String table : Arrays.asList("app.orders", "`orders`", "\"orders\"", " ")) {
            Map<String, String> composite = options();
            composite.put("table-name", table);
            assertThatThrownBy(() -> FactoryMocks.createTableSource(schema(), composite))
                    .hasStackTraceContaining("unqualified, unquoted table-name");
        }
        Map<String, String> legacy = options();
        legacy.remove("scan.partition.columns");
        legacy.put("scan.partition.column", "id");
        legacy.put("table-name", "app.orders");
        assertThat(FactoryMocks.createTableSource(schema(), legacy))
                .isInstanceOf(JdbcDynamicTableSource.class);
        legacy.put("scan.partition.aware", "oceanbase");
        assertThatThrownBy(() -> FactoryMocks.createTableSource(schema(), legacy))
                .hasStackTraceContaining("unqualified, unquoted table-name");
    }

    @Test
    void acceptsTwoNonUniqueColumnsWithoutDeclaredPrimaryKey() {
        assertThat(FactoryMocks.createTableSource(schema(), options()))
                .isInstanceOf(JdbcDynamicTableSource.class);
        Map<String, String> aware = options();
        aware.put("scan.partition.aware", "oceanbase");
        assertThat(FactoryMocks.createTableSource(schema(), aware))
                .isInstanceOf(JdbcDynamicTableSource.class);
    }

    @Test
    void rejectsInvalidColumnListsAndOptionCombinations() {
        for (String columns :
                Arrays.asList("id", "id,code,id", "id,id", "id,", ",code", "id,missing")) {
            Map<String, String> options = options();
            options.put("scan.partition.columns", columns);
            assertThatThrownBy(() -> FactoryMocks.createTableSource(schema(), options))
                    .isInstanceOf(Exception.class);
        }
        Map<String, String> exclusive = options();
        exclusive.put("scan.partition.column", "id");
        assertThatThrownBy(() -> FactoryMocks.createTableSource(schema(), exclusive))
                .hasStackTraceContaining("mutually exclusive");
        Map<String, String> fixed = options();
        fixed.put("scan.partition.strategy", "fixed-range");
        assertThatThrownBy(() -> FactoryMocks.createTableSource(schema(), fixed))
                .hasStackTraceContaining("require dynamic-keyset");
        Map<String, String> invalidAware = options();
        invalidAware.put("scan.partition.aware", "auto");
        assertThatThrownBy(() -> FactoryMocks.createTableSource(schema(), invalidAware))
                .hasStackTraceContaining("none or oceanbase");
    }

    @Test
    void rejectsNullableAndFloatingPointCompositeColumns() {
        ResolvedSchema nullable =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("id", DataTypes.BIGINT().notNull()),
                                Column.physical("code", DataTypes.STRING())),
                        Collections.emptyList(),
                        null);
        assertThatThrownBy(() -> FactoryMocks.createTableSource(nullable, options()))
                .hasStackTraceContaining("NOT NULL");
        ResolvedSchema floating =
                new ResolvedSchema(
                        Arrays.asList(
                                Column.physical("id", DataTypes.DOUBLE().notNull()),
                                Column.physical("code", DataTypes.STRING().notNull())),
                        Collections.emptyList(),
                        null);
        assertThatThrownBy(() -> FactoryMocks.createTableSource(floating, options()))
                .hasStackTraceContaining("Unsupported keyset partition type");
    }

    private ResolvedSchema schema() {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("id", DataTypes.DECIMAL(20, 0).notNull()),
                        Column.physical("code", DataTypes.VARCHAR(32).notNull())),
                Collections.emptyList(),
                null);
    }

    private Map<String, String> options() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "jdbc");
        options.put("url", "jdbc:mysql://localhost:3306/app");
        options.put("table-name", "orders");
        options.put("scan.partition.strategy", "dynamic-keyset");
        options.put("scan.partition.columns", "id,code");
        options.put("scan.partition.chunk-size", "8096");
        return options;
    }
}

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
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.utils.FactoryMocks;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Factory tests for MySQL dynamic keyset scans. */
class MySqlDynamicKeysetTableFactoryTest {

    @Test
    void createsMySqlDynamicKeysetSource() {
        DynamicTableSource source =
                createTableSource(schema(DataTypes.BIGINT().notNull()), dynamicKeysetOptions());

        assertThat(source).isInstanceOf(JdbcDynamicTableSource.class);
    }

    @Test
    void rejectsNullableDynamicPartitionColumn() {
        assertThatThrownBy(
                        () -> createTableSource(schema(DataTypes.BIGINT()), dynamicKeysetOptions()))
                .hasStackTraceContaining("Dynamic partition column 'id' must be declared NOT NULL");
    }

    @Test
    void incrementalDiscoveryConfigurationIsOptInAndValidated() {
        Map<String, String> options = dynamicKeysetOptions();
        options.put("scan.partition.discovery.mode", "incremental");
        assertThat(createTableSource(schema(DataTypes.BIGINT().notNull()), options))
                .isInstanceOf(JdbcDynamicTableSource.class);
        String[][] invalid = {
            {"scan.partition.discovery.mode", "bad", "discovery.mode"},
            {"scan.partition.discovery.queue-capacity", "0", "queue-capacity"},
            {"scan.partition.discovery.queue-capacity", "-1", "queue-capacity"},
            {"scan.partition.discovery.batch-size", "0", "batch-size"},
            {"scan.partition.discovery.batch-size", "-1", "batch-size"},
            {"scan.partition.discovery.batch-size", "129", "batch-size"},
            {
                "scan.partition.strategy",
                "fixed-range",
                "incremental discovery requires dynamic-keyset"
            },
            {
                "scan.partition.aware",
                "oceanbase",
                "incremental discovery requires scan.partition.aware=none"
            }
        };
        for (String[] value : invalid) {
            Map<String, String> bad = new HashMap<>(options);
            bad.put(value[0], value[1]);
            assertThatThrownBy(() -> createTableSource(schema(DataTypes.BIGINT().notNull()), bad))
                    .hasStackTraceContaining(value[2]);
        }
        Map<String, String> columns = new HashMap<>(options);
        columns.remove("scan.partition.column");
        columns.put("scan.partition.columns", "id,other");
        assertThatThrownBy(() -> createTableSource(schema(DataTypes.BIGINT().notNull()), columns))
                .hasStackTraceContaining("single scan.partition.column");
        Map<String, String> missing = new HashMap<>(options);
        missing.remove("scan.partition.column");
        assertThatThrownBy(() -> createTableSource(schema(DataTypes.BIGINT().notNull()), missing))
                .hasStackTraceContaining("requires scan.partition.column");
    }

    private static DynamicTableSource createTableSource(
            ResolvedSchema schema, Map<String, String> options) {
        // Exercise the real JDBC factory without loading unrelated planner test SPI providers.
        return new org.apache.flink.connector.jdbc.core.table.JdbcDynamicTableFactory()
                .createDynamicTableSource(FactoryMocks.createTableContext(schema, options));
    }

    private static ResolvedSchema schema(org.apache.flink.table.types.DataType idType) {
        return new ResolvedSchema(
                Collections.singletonList(Column.physical("id", idType)),
                Collections.emptyList(),
                null);
    }

    private static Map<String, String> dynamicKeysetOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("connector", "jdbc");
        options.put("url", "jdbc:mysql://localhost:3306/app");
        options.put("table-name", "orders");
        options.put("scan.partition.strategy", "dynamic-keyset");
        options.put("scan.partition.column", "id");
        options.put("scan.partition.chunk-size", "8096");
        return options;
    }
}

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

import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.jdbc.mysql.MySqlTestBase;
import org.apache.flink.connector.jdbc.mysql.database.dialect.MySqlDialect;
import org.apache.flink.core.io.InputSplit;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Real MySQL driver, collation and unsigned composite-range coverage. */
class JdbcCompositeKeysetITCase implements MySqlTestBase {
    @Test
    void readsAllSparseUnsignedKeysWithCaseInsensitiveStrings() throws Exception {
        try (Connection connection =
                DriverManager.getConnection(
                        getMetadata().getJdbcUrl(),
                        getMetadata().getUsername(),
                        getMetadata().getPassword())) {
            connection
                    .createStatement()
                    .execute(
                            "CREATE TABLE composite_keyset (id BIGINT UNSIGNED NOT NULL, code VARCHAR(32) COLLATE utf8mb4_general_ci NOT NULL, status INT, PRIMARY KEY(id, code)) CHARACTER SET utf8mb4 PARTITION BY KEY(code) PARTITIONS 16");
            try {
                connection
                        .createStatement()
                        .execute(
                                "INSERT INTO composite_keyset VALUES (1,'A',1),(1,'b',1),(9223372036854775808,'中文',1),(18446744073709551615,'z',1),(2,'ignored',0)");
                InternalJdbcConnectionOptions conn =
                        InternalJdbcConnectionOptions.builder()
                                .setDBUrl(getMetadata().getJdbcUrl())
                                .setUsername(getMetadata().getUsername())
                                .setPassword(getMetadata().getPassword())
                                .setDriverName(getMetadata().getDriverClass())
                                .setTableName("composite_keyset")
                                .setDialect(new MySqlDialect())
                                .build();
                JdbcReadOptions options =
                        JdbcReadOptions.builder()
                                .setPartitionColumnNames(Arrays.asList("id", "code"))
                                .setPartitionChunkSize(1)
                                .build();
                JdbcPartitionedKeysetProvider provider =
                        new JdbcPartitionedKeysetProvider(
                                conn,
                                options,
                                Arrays.asList("id", "code"),
                                Collections.singletonList("status = ?"),
                                new Serializable[] {1});
                InputSplit[] splits = provider.createInputSplits();
                List<String> actual = new ArrayList<>();
                for (InputSplit input : splits) {
                    JdbcKeysetInputSplit split = (JdbcKeysetInputSplit) input;
                    try (PreparedStatement statement =
                            connection.prepareStatement(split.getQuery())) {
                        Serializable[] params = split.getParameters();
                        for (int i = 0; i < params.length; i++) {
                            statement.setObject(i + 1, params[i]);
                        }
                        try (ResultSet rs = statement.executeQuery()) {
                            while (rs.next()) {
                                actual.add(
                                        rs.getBigDecimal(1).toPlainString()
                                                + ":"
                                                + rs.getString(2));
                            }
                        }
                    }
                }
                assertThat(actual)
                        .containsExactlyInAnyOrder(
                                "1:A", "1:b", "9223372036854775808:中文", "18446744073709551615:z");
            } finally {
                connection.createStatement().execute("DROP TABLE composite_keyset");
            }
        }
    }
}

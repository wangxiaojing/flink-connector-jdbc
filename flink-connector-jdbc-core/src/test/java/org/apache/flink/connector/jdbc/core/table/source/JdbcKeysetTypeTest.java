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

import org.apache.flink.connector.jdbc.datasource.connections.JdbcConnectionProvider;
import org.apache.flink.connector.jdbc.derby.database.dialect.DerbyDialect;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.core.io.InputSplit;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** H2 type and collation coverage; real MySQL/OceanBase collation acceptance remains separate. */
class JdbcKeysetTypeTest {
    static Stream<Arguments> types() {
        return Stream.of(
                Arguments.of("BIGINT", "BIGINT", "(1,1),(1,999999999999),(999999999999,1)"),
                Arguments.of(
                        "DECIMAL(20,0)",
                        "VARCHAR(32)",
                        "(1,''),(9223372036854775808,'a'),(18446744073709551615,'z')"),
                Arguments.of(
                        "VARCHAR(32)",
                        "VARCHAR(32)",
                        "('',''),('','a'),('A','z'),('a','z'),('é','x'),('中文','🚙')"),
                Arguments.of(
                        "VARCHAR_IGNORECASE(32)",
                        "VARCHAR_IGNORECASE(32)",
                        "('A','x'),('a','X'),('a','x'),('b','y')"),
                Arguments.of("CHAR(4)", "VARCHAR(32)", "('a',''),('a ','x'),('b','中文')"),
                Arguments.of(
                        "DATE", "BIGINT", "('2020-01-01',1),('2020-01-01',2),('2025-12-31',1)"),
                Arguments.of(
                        "TIMESTAMP(6)",
                        "VARCHAR(32)",
                        "('2020-01-01 01:02:03.000001','a'),('2020-01-01 01:02:03.000002','a'),('2025-01-01 00:00:00','b')"),
                Arguments.of("TIME", "BIGINT", "('00:00:00',1),('12:30:01',2),('23:59:59',1)"));
    }

    @ParameterizedTest
    @MethodSource("types")
    void matchesDatabaseRowsWithoutJavaKeyComparison(String first, String second, String values)
            throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:types;MODE=MySQL")) {
            connection
                    .createStatement()
                    .execute(
                            "CREATE TABLE ORDERS(K1 "
                                    + first
                                    + " NOT NULL, K2 "
                                    + second
                                    + " NOT NULL)");
            connection.createStatement().execute("INSERT INTO ORDERS VALUES " + values);
            InternalJdbcConnectionOptions conn =
                    InternalJdbcConnectionOptions.builder()
                            .setDBUrl("jdbc:h2:mem:types")
                            .setTableName("ORDERS")
                            .setDialect(new DerbyDialect())
                            .build();
            JdbcReadOptions options =
                    JdbcReadOptions.builder()
                            .setPartitionColumnNames(Arrays.asList("K1", "K2"))
                            .setPartitionChunkSize(1)
                            .build();
            JdbcPartitionedKeysetProvider provider =
                    new JdbcPartitionedKeysetProvider(
                            conn,
                            options,
                            Arrays.asList("K1", "K2"),
                            Collections.emptyList(),
                            new Serializable[0]);
            JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
            when(connections.getOrEstablishConnection()).thenReturn(connection);
            List<String> expected;
            try (ResultSet rs =
                    connection.createStatement().executeQuery("SELECT K1,K2 FROM ORDERS")) {
                expected = rows(rs);
            }
            List<String> actual = new ArrayList<>();
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                for (InputSplit input : provider.discover(session)) {
                    JdbcKeysetInputSplit split = (JdbcKeysetInputSplit) input;
                    try (PreparedStatement statement =
                            connection.prepareStatement(split.getQuery())) {
                        Serializable[] params = split.getParameters();
                        for (int i = 0; i < params.length; i++) {
                            statement.setObject(i + 1, params[i]);
                        }
                        try (ResultSet rs = statement.executeQuery()) {
                            actual.addAll(rows(rs));
                        }
                    }
                }
            }
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private List<String> rows(ResultSet rs) throws Exception {
        List<String> result = new ArrayList<>();
        while (rs.next()) {
            result.add(rs.getString(1) + "|" + rs.getString(2));
        }
        return result;
    }
}

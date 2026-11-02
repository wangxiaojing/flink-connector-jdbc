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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Metadata failure tests must reject unsupported cases without silently scanning the full table.
 */
class JdbcOceanBaseKeysetMetadataTest {
    @ParameterizedTest
    @ValueSource(
            strings = {"5.7.25-OceanBase-v3.1.4", "5.7.25-OceanBase_CE-v4.2.1", "3.1.2", "4.2.1.0"})
    void acceptsSupportedVersionFormatsAndExplicitPartitionScope(String version) throws Exception {
        List<String> queries = run(version, "OceanBase", "partitioned");
        assertThat(queries).anyMatch(query -> query.contains("FROM ORDERS PARTITION (`p0`)"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "5.7.25-OceanBase-v2.2.77",
                "5.7.25-OceanBase_CE-v3.0.0",
                "2.2.77",
                "invalid"
            })
    void rejectsOldOrUnknownVersions(String version) {
        assertThatThrownBy(() -> run(version, "OceanBase", "partitioned"))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("requires OceanBase 3.1+");
    }

    @Test
    void rejectsMySqlEvenIfAwareWasConfigured() {
        assertThatThrownBy(() -> run("8.0.29", "MySQL Community Server", "partitioned"))
                .hasMessageContaining("requires OceanBase 3.1+");
    }

    @Test
    void rejectsMissingMetadataPermissionAndSubpartitions() {
        assertThatThrownBy(() -> run("3.1.2", "OceanBase", "missing"))
                .hasMessageContaining("No table partition metadata");
        assertThatThrownBy(() -> run("3.1.2", "OceanBase", "denied"))
                .hasMessageContaining("metadata permission denied");
        assertThatThrownBy(() -> run("3.1.2", "OceanBase", "subpartitioned"))
                .hasMessageContaining("subpartitioned tables are not supported");
    }

    @Test
    void handlesNonPartitionedTableWithoutPartitionClause() throws Exception {
        List<String> queries = run("3.1.2", "OceanBase", "plain");
        assertThat(queries)
                .anyMatch(query -> query.startsWith("SELECT ID, CODE FROM ORDERS ORDER BY"));
        assertThat(queries).noneMatch(query -> query.contains("PARTITION (`"));
    }

    private List<String> run(String version, String comment, String mode) throws Exception {
        JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
        Connection connection = mock(Connection.class);
        when(connections.getOrEstablishConnection()).thenReturn(connection);
        List<String> queries = new ArrayList<>();
        when(connection.prepareStatement(anyString()))
                .thenAnswer(
                        invocation -> {
                            String query = invocation.getArgument(0);
                            queries.add(query);
                            PreparedStatement statement = mock(PreparedStatement.class);
                            ResultSet rs = mock(ResultSet.class);
                            when(statement.executeQuery()).thenReturn(rs);
                            if (query.startsWith("SELECT VERSION()")) {
                                when(rs.next()).thenReturn(true, false);
                                when(rs.getString(1)).thenReturn(version);
                                when(rs.getString(2)).thenReturn(comment);
                            } else if (query.contains("information_schema.PARTITIONS")) {
                                if (mode.equals("denied")) {
                                    throw new SQLException("metadata permission denied", "42000");
                                }
                                when(rs.next()).thenReturn(!mode.equals("missing"), false);
                                when(rs.getString(1))
                                        .thenReturn(mode.equals("plain") ? null : "p0");
                                when(rs.getString(2))
                                        .thenReturn(mode.equals("subpartitioned") ? "sp0" : null);
                            }
                            return statement;
                        });
        InternalJdbcConnectionOptions conn =
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl("jdbc:h2:mem:unused")
                        .setTableName("ORDERS")
                        .setDialect(new DerbyDialect())
                        .build();
        JdbcReadOptions options =
                JdbcReadOptions.builder()
                        .setPartitionColumnNames(Arrays.asList("ID", "CODE"))
                        .setPartitionChunkSize(2)
                        .setPartitionAware("oceanbase")
                        .build();
        JdbcPartitionedKeysetProvider provider =
                new JdbcPartitionedKeysetProvider(
                        conn,
                        options,
                        Arrays.asList("ID", "CODE"),
                        Collections.emptyList(),
                        new Serializable[0]);
        try (JdbcPartitionedKeysetProvider.Session session = provider.new Session(connections)) {
            assertThat(provider.discover(session)).isEmpty();
        }
        return queries;
    }
}

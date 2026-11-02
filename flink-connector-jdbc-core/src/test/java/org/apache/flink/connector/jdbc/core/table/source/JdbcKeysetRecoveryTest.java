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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Failure injection exercises the new provider rather than relying on legacy provider tests. */
class JdbcKeysetRecoveryTest {
    @ParameterizedTest
    @ValueSource(strings = {"08006", "40001"})
    void resumesCurrentCursorAfterAnAlreadyDiscoveredSplit(String state) throws Exception {
        try (Connection real =
                DriverManager.getConnection("jdbc:h2:mem:recover_" + state + ";MODE=MySQL")) {
            real.createStatement()
                    .execute("CREATE TABLE ORDERS(ID BIGINT NOT NULL, CODE VARCHAR(32) NOT NULL)");
            real.createStatement()
                    .execute(
                            "INSERT INTO ORDERS VALUES (1,'a'),(10,'b'),(99,'c'),(1000,'d'),(100000,'e')");
            Connection routed = mock(Connection.class);
            AtomicInteger boundaries = new AtomicInteger();
            List<Object> starts = new ArrayList<>();
            when(routed.prepareStatement(anyString()))
                    .thenAnswer(
                            invocation -> {
                                String query = invocation.getArgument(0);
                                PreparedStatement delegate = real.prepareStatement(query);
                                PreparedStatement statement =
                                        mock(PreparedStatement.class, delegatesTo(delegate));
                                AtomicReference<Object> cursor = new AtomicReference<>();
                                doAnswer(
                                                bind -> {
                                                    cursor.set(bind.getArgument(1));
                                                    delegate.setObject(1, bind.getArgument(1));
                                                    return null;
                                                })
                                        .when(statement)
                                        .setObject(eq(1), any());
                                doAnswer(
                                                execution -> {
                                                    if (query.contains("LIMIT 2, 1")) {
                                                        starts.add(cursor.get());
                                                        if (boundaries.incrementAndGet() == 2) {
                                                            throw new SQLException(
                                                                    "injected failure", state);
                                                        }
                                                    }
                                                    return delegate.executeQuery();
                                                })
                                        .when(statement)
                                        .executeQuery();
                                return statement;
                            });
            JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
            when(connections.getOrEstablishConnection()).thenReturn(routed);
            JdbcPartitionedKeysetProvider provider = provider(Duration.ZERO, Duration.ofMinutes(1));
            InputSplit[] splits;
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                splits = provider.discover(session);
                verify(connections, times(state.startsWith("08") ? 1 : 0)).closeConnection();
            }
            assertThat(starts).containsExactly(1L, 99L, 99L, 100000L);
            List<Long> actual = new ArrayList<>();
            for (InputSplit input : splits) {
                JdbcKeysetInputSplit split = (JdbcKeysetInputSplit) input;
                try (PreparedStatement statement = real.prepareStatement(split.getQuery())) {
                    Serializable[] params = split.getParameters();
                    for (int i = 0; i < params.length; i++) {
                        statement.setObject(i + 1, params[i]);
                    }
                    try (ResultSet rs = statement.executeQuery()) {
                        while (rs.next()) {
                            actual.add(rs.getLong(1));
                        }
                    }
                }
            }
            assertThat(actual).containsExactlyInAnyOrder(1L, 10L, 99L, 1000L, 100000L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"42000", "40001", "08006"})
    void failsImmediatelyForPermanentErrorsAndBoundsRetries(String state) throws Exception {
        JdbcPartitionedKeysetProvider provider = provider(Duration.ZERO, Duration.ofMinutes(1));
        JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connections.getOrEstablishConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenThrow(new SQLException("injected", state));
        try (JdbcPartitionedKeysetProvider.Session session = provider.new Session(connections)) {
            assertThatThrownBy(() -> session.query("query", new Serializable[0], rs -> null))
                    .isInstanceOf(SQLException.class)
                    .hasMessage("injected");
            verify(statement, times("42000".equals(state) ? 1 : 4)).executeQuery();
            verify(connections, times("08006".equals(state) ? 3 : 0)).closeConnection();
        }
    }

    @Test
    void retryBackoffCannotExceedTotalBudget() throws Exception {
        JdbcPartitionedKeysetProvider provider =
                provider(Duration.ofSeconds(10), Duration.ofSeconds(1));
        JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        when(connections.getOrEstablishConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenThrow(new SQLException("retry", "40001"));
        try (JdbcPartitionedKeysetProvider.Session session = provider.new Session(connections)) {
            assertThatThrownBy(() -> session.query("query", new Serializable[0], rs -> null))
                    .isInstanceOf(SQLTimeoutException.class)
                    .hasMessageContaining("Retry exceeds");
            verify(statement).executeQuery();
        }
    }

    @Test
    void driverQueryTimeoutIsAppliedAndRetriedWithinBudget() throws Exception {
        JdbcPartitionedKeysetProvider provider = provider(Duration.ZERO, Duration.ofSeconds(10));
        JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
        Connection connection = mock(Connection.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSet result = mock(ResultSet.class);
        when(connections.getOrEstablishConnection()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery())
                .thenThrow(new SQLTimeoutException("driver timeout", "HYT00"))
                .thenReturn(result);
        try (JdbcPartitionedKeysetProvider.Session session = provider.new Session(connections)) {
            int value = session.query("query", new Serializable[0], rs -> 42);
            assertThat(value).isEqualTo(42);
            verify(statement, times(2)).setQueryTimeout(2);
            verify(connections, never()).closeConnection();
        }
    }

    private JdbcPartitionedKeysetProvider provider(Duration backoff, Duration total) {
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
                        .setPartitionDiscoveryRetryBackoff(backoff)
                        .setPartitionDiscoveryQueryTimeout(Duration.ofSeconds(2))
                        .setPartitionDiscoveryTotalTimeout(total)
                        .build();
        return new JdbcPartitionedKeysetProvider(
                conn,
                options,
                Arrays.asList("ID", "CODE"),
                Collections.emptyList(),
                new Serializable[0]);
    }
}

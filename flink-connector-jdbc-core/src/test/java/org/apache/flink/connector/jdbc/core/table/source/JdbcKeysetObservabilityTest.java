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
import org.apache.flink.testutils.logging.LoggerAuditingExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.event.Level;

import java.io.Serializable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Pins useful production log counters and keeps key values out of progress logs. */
class JdbcKeysetObservabilityTest {
    @RegisterExtension
    final LoggerAuditingExtension logs =
            new LoggerAuditingExtension(JdbcPartitionedKeysetProvider.class, Level.INFO);

    @Test
    void logsPeriodicProgressAndSuccessCountersWithoutBoundaryValues() throws Exception {
        try (Connection connection =
                DriverManager.getConnection("jdbc:h2:mem:progress;MODE=MySQL")) {
            connection
                    .createStatement()
                    .execute("CREATE TABLE ORDERS(ID BIGINT NOT NULL, CODE VARCHAR(32) NOT NULL)");
            connection
                    .createStatement()
                    .execute(
                            "INSERT INTO ORDERS SELECT X, 'secret_marker' FROM SYSTEM_RANGE(1, 1002)");
            JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
            when(connections.getOrEstablishConnection()).thenReturn(connection);
            JdbcPartitionedKeysetProvider provider = provider(Duration.ofMinutes(1));
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                assertThat(provider.discover(session)).hasSize(1002);
            }
            assertThat(logs.getMessages())
                    .anySatisfy(
                            message ->
                                    assertThat(message)
                                            .contains("discovery progress:", "splits=1000"));
            assertThat(logs.getMessages())
                    .anySatisfy(
                            message ->
                                    assertThat(message)
                                            .contains("partition-start", "position=1/1"));
            assertThat(logs.getMessages())
                    .anySatisfy(
                            message ->
                                    assertThat(message)
                                            .contains(
                                                    "discovery summary:",
                                                    "status=completed",
                                                    "splits=1002",
                                                    "queries=1003",
                                                    "failureType=none"));
            assertThat(logs.getMessages()).noneMatch(message -> message.contains("secret_marker"));
        }
    }

    @Test
    void logsFailureSummaryBeforeAnyQueryStarts() throws Exception {
        JdbcPartitionedKeysetProvider provider = provider(Duration.ofNanos(1));
        try (JdbcPartitionedKeysetProvider.Session session =
                provider.new Session(mock(JdbcConnectionProvider.class))) {
            assertThatThrownBy(() -> provider.discover(session))
                    .isInstanceOf(SQLTimeoutException.class);
        }
        assertThat(logs.getMessages())
                .anySatisfy(
                        message ->
                                assertThat(message)
                                        .contains(
                                                "status=failed",
                                                "queries=0",
                                                "failureType=SQLTimeoutException"));
    }

    private JdbcPartitionedKeysetProvider provider(Duration timeout) {
        InternalJdbcConnectionOptions conn =
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl("jdbc:h2:mem:unused")
                        .setTableName("ORDERS")
                        .setDialect(new DerbyDialect())
                        .build();
        JdbcReadOptions options =
                JdbcReadOptions.builder()
                        .setPartitionColumnNames(Arrays.asList("ID", "CODE"))
                        .setPartitionChunkSize(1)
                        .setPartitionDiscoveryTotalTimeout(timeout)
                        .build();
        return new JdbcPartitionedKeysetProvider(
                conn,
                options,
                Arrays.asList("ID", "CODE"),
                Collections.emptyList(),
                new Serializable[0]);
    }
}

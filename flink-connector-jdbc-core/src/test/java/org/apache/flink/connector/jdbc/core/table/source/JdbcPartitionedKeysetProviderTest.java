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
import org.apache.flink.util.InstantiationUtil;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLRecoverableException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Executes generated range queries against real H2 data; OB metadata/routing is simulated. */
class JdbcPartitionedKeysetProviderTest {
    @Test
    void keepsOneFinalSplitForAllEqualCharTuples() throws Exception {
        try (Connection connection =
                DriverManager.getConnection("jdbc:h2:mem:char_keys;MODE=MySQL")) {
            connection
                    .createStatement()
                    .execute(
                            "CREATE TABLE ORDERS (ID BIGINT NOT NULL, CODE CHAR(4) NOT NULL, STATUS INT)");
            connection
                    .createStatement()
                    .execute("INSERT INTO ORDERS VALUES (1,'a',1),(1,'a ',1),(1,'a',1)");
            JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
            when(connections.getOrEstablishConnection()).thenReturn(connection);
            JdbcPartitionedKeysetProvider provider = provider(false, 10);
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                InputSplit[] splits = provider.discover(session);
                assertThat(splits).hasSize(1);
                assertThat(read(connection, splits)).hasSize(3);
            }
        }
    }

    @Test
    void enforcesTotalTimeoutBeforeOpeningConnection() throws Exception {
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
                        .setPartitionDiscoveryTotalTimeout(Duration.ofNanos(1))
                        .build();
        JdbcPartitionedKeysetProvider provider =
                new JdbcPartitionedKeysetProvider(
                        conn,
                        options,
                        Arrays.asList("ID", "CODE"),
                        Collections.emptyList(),
                        new Serializable[0]);
        try (JdbcPartitionedKeysetProvider.Session session =
                provider.new Session(mock(JdbcConnectionProvider.class))) {
            assertThatThrownBy(() -> provider.discover(session))
                    .isInstanceOf(java.sql.SQLTimeoutException.class)
                    .hasMessageContaining("total-timeout");
        }
    }

    @Test
    void inputFormatCreatesAndReadsQueryBearingSplitsWithUnsignedBoundaries() throws Exception {
        String url = "jdbc:h2:mem:format_keyset;MODE=MySQL;DB_CLOSE_DELAY=-1";
        try (Connection connection = DriverManager.getConnection(url)) {
            connection
                    .createStatement()
                    .execute(
                            "CREATE TABLE ORDERS (ID DECIMAL(20,0) NOT NULL, CODE VARCHAR(32) NOT NULL)");
            connection
                    .createStatement()
                    .execute(
                            "INSERT INTO ORDERS VALUES (9223372036854775808,'a'),(18446744073709551615,'b'),(1,'c')");
        }
        DerbyDialect dialect = new DerbyDialect();
        InternalJdbcConnectionOptions connectionOptions =
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl(url)
                        .setDriverName("org.h2.Driver")
                        .setTableName("ORDERS")
                        .setDialect(dialect)
                        .build();
        JdbcReadOptions options =
                JdbcReadOptions.builder()
                        .setPartitionColumnNames(Arrays.asList("ID", "CODE"))
                        .setPartitionChunkSize(1)
                        .build();
        JdbcPartitionedKeysetProvider provider =
                new JdbcPartitionedKeysetProvider(
                        connectionOptions,
                        options,
                        Arrays.asList("ID", "CODE"),
                        Collections.emptyList(),
                        new Serializable[0]);
        org.apache.flink.table.types.logical.RowType rowType =
                (org.apache.flink.table.types.logical.RowType)
                        org.apache.flink.table.api.DataTypes.ROW(
                                        org.apache.flink.table.api.DataTypes.FIELD(
                                                "ID",
                                                org.apache.flink.table.api.DataTypes.DECIMAL(
                                                        20, 0)),
                                        org.apache.flink.table.api.DataTypes.FIELD(
                                                "CODE",
                                                org.apache.flink.table.api.DataTypes.STRING()))
                                .getLogicalType();
        JdbcRowDataInputFormat input =
                JdbcRowDataInputFormat.builder()
                        .setDBUrl(url)
                        .setDrivername("org.h2.Driver")
                        .setQuery("SELECT ID, CODE FROM ORDERS")
                        .setParametersProvider(provider)
                        .setRowConverter(dialect.getRowConverter(rowType))
                        .setFetchSize(10)
                        .build();
        InputSplit[] splits = input.createInputSplits(1);
        assertThat(splits).hasSize(3);
        List<String> ids = new ArrayList<>();
        input.openInputFormat();
        try {
            for (InputSplit split : splits) {
                input.open(InstantiationUtil.clone((JdbcKeysetInputSplit) split));
                while (!input.reachedEnd()) {
                    ids.add(
                            input.nextRecord(null)
                                    .getDecimal(0, 20, 0)
                                    .toBigDecimal()
                                    .toPlainString());
                }
                input.close();
            }
        } finally {
            input.closeInputFormat();
        }
        assertThat(ids)
                .containsExactlyInAnyOrder("1", "9223372036854775808", "18446744073709551615");
    }

    @Test
    void preservesEveryFilteredRowAcrossSparseDuplicateAndCollationEqualTuples() throws Exception {
        try (Connection connection =
                DriverManager.getConnection("jdbc:h2:mem:composite;MODE=MySQL")) {
            connection
                    .createStatement()
                    .execute(
                            "CREATE TABLE ORDERS (ID BIGINT NOT NULL, CODE VARCHAR_IGNORECASE(32) NOT NULL, STATUS INT)");
            connection
                    .createStatement()
                    .execute(
                            "INSERT INTO ORDERS VALUES (1,'a',1),(1,'A',1),(1,'a',1),(1,'b',1),(1000000000000,'中文',1),(2,'ignored',0)");
            JdbcPartitionedKeysetProvider provider = provider(false, 20);
            JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
            when(connections.getOrEstablishConnection()).thenReturn(connection);
            InputSplit[] splits;
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                splits = provider.discover(session);
            }
            List<String> rows = read(connection, splits);
            assertThat(rows).hasSize(5);
            assertThat(
                            rows.stream()
                                    .filter(row -> row.startsWith("1:a") || row.startsWith("1:A"))
                                    .count())
                    .isEqualTo(3);
            assertThat(rows).contains("1:b", "1000000000000:中文");
            assertThat(splits).hasSize(2);
            JdbcKeysetInputSplit restored =
                    InstantiationUtil.clone((JdbcKeysetInputSplit) splits[0]);
            assertThat(restored.getQuery())
                    .isEqualTo(((JdbcKeysetInputSplit) splits[0]).getQuery());
            assertThat(restored.getParameters())
                    .containsExactly(((JdbcKeysetInputSplit) splits[0]).getParameters());
        }
    }

    @Test
    void scopesEveryDiscoveryAndDataQueryToOnePhysicalPartitionAndReconnects() throws Exception {
        try (Connection real = DriverManager.getConnection("jdbc:h2:mem:partitioned;MODE=MySQL")) {
            real.createStatement()
                    .execute(
                            "CREATE TABLE P0 (ID BIGINT NOT NULL, CODE VARCHAR(32) NOT NULL, STATUS INT)");
            real.createStatement()
                    .execute(
                            "CREATE TABLE P1 (ID BIGINT NOT NULL, CODE VARCHAR(32) NOT NULL, STATUS INT)");
            real.createStatement()
                    .execute("INSERT INTO P0 VALUES (1,'a',1),(99,'b',1),(1000,'c',1)");
            real.createStatement().execute("INSERT INTO P1 VALUES (1,'a',1),(1000000000000,'b',1)");
            List<String> queries = new ArrayList<>();
            AtomicInteger failures = new AtomicInteger();
            Connection routed =
                    (Connection)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {Connection.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("prepareStatement")) {
                                            String query = (String) args[0];
                                            queries.add(query);
                                            if (query.startsWith("SELECT VERSION()")) {
                                                return real.prepareStatement(
                                                        "SELECT '5.7.25-OceanBase_CE-v3.1.4', 'OceanBase'");
                                            }
                                            if (query.contains("information_schema.PARTITIONS")) {
                                                return real.prepareStatement(
                                                        "SELECT 'p0', CAST(NULL AS VARCHAR) WHERE ? IS NOT NULL UNION ALL SELECT 'p1', NULL");
                                            }
                                            assertThat(query).contains("PARTITION (`p");
                                            if (query.contains("PARTITION (`p1`)")
                                                    && failures.getAndIncrement() == 0) {
                                                throw new SQLRecoverableException("lost", "08006");
                                            }
                                            query =
                                                    query.replace("ORDERS PARTITION (`p0`)", "P0")
                                                            .replace(
                                                                    "ORDERS PARTITION (`p1`)",
                                                                    "P1");
                                            return real.prepareStatement(query);
                                        }
                                        try {
                                            return method.invoke(real, args);
                                        } catch (InvocationTargetException e) {
                                            throw e.getCause();
                                        }
                                    });
            JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
            when(connections.getOrEstablishConnection()).thenReturn(routed);
            JdbcPartitionedKeysetProvider provider = provider(true, 20);
            InputSplit[] splits;
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                splits = provider.discover(session);
            }
            assertThat(Arrays.stream(splits).map(s -> ((JdbcKeysetInputSplit) s).getPartition()))
                    .contains("p0", "p1");
            assertThat(read(routed, splits)).hasSize(5);
            assertThat(queries.stream().filter(q -> q.contains("PARTITION (`p1`)")))
                    .hasSizeGreaterThan(1);
        }
    }

    @Test
    void handlesEmptyTableAndFailsAtGlobalSplitLimit() throws Exception {
        try (Connection connection = DriverManager.getConnection("jdbc:h2:mem:empty;MODE=MySQL")) {
            connection
                    .createStatement()
                    .execute(
                            "CREATE TABLE ORDERS (ID BIGINT NOT NULL, CODE VARCHAR(32) NOT NULL, STATUS INT)");
            JdbcConnectionProvider connections = mock(JdbcConnectionProvider.class);
            when(connections.getOrEstablishConnection()).thenReturn(connection);
            JdbcPartitionedKeysetProvider provider = provider(false, 1);
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                assertThat(provider.discover(session)).isEmpty();
            }
            connection
                    .createStatement()
                    .execute("INSERT INTO ORDERS VALUES (1,'a',1),(99,'b',1),(1000,'c',1)");
            try (JdbcPartitionedKeysetProvider.Session session =
                    provider.new Session(connections)) {
                assertThatThrownBy(() -> provider.discover(session))
                        .hasMessageContaining("scan.partition.max-splits");
            }
        }
    }

    private JdbcPartitionedKeysetProvider provider(boolean aware, int maxSplits) {
        InternalJdbcConnectionOptions connection =
                InternalJdbcConnectionOptions.builder()
                        .setDBUrl("jdbc:h2:mem:unused")
                        .setTableName("ORDERS")
                        .setDialect(new DerbyDialect())
                        .build();
        JdbcReadOptions options =
                JdbcReadOptions.builder()
                        .setPartitionColumnNames(Arrays.asList("ID", "CODE"))
                        .setPartitionAware(aware ? "oceanbase" : "none")
                        .setPartitionChunkSize(2)
                        .setPartitionMaxSplits(maxSplits)
                        .setPartitionDiscoveryRetryBackoff(Duration.ZERO)
                        .build();
        return new JdbcPartitionedKeysetProvider(
                connection,
                options,
                Arrays.asList("ID", "CODE"),
                Collections.singletonList("STATUS = ?"),
                new Serializable[] {1});
    }

    private List<String> read(Connection connection, InputSplit[] splits) throws Exception {
        List<String> result = new ArrayList<>();
        for (InputSplit input : splits) {
            JdbcKeysetInputSplit split = (JdbcKeysetInputSplit) input;
            try (PreparedStatement statement = connection.prepareStatement(split.getQuery())) {
                Serializable[] params = split.getParameters();
                for (int i = 0; i < params.length; i++) {
                    statement.setObject(i + 1, params[i]);
                }
                try (ResultSet rs = statement.executeQuery()) {
                    while (rs.next()) {
                        result.add(rs.getLong(1) + ":" + rs.getString(2));
                    }
                }
            }
        }
        return result;
    }
}

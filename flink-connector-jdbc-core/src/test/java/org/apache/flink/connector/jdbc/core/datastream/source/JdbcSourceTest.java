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

package org.apache.flink.connector.jdbc.core.datastream.source;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitReader;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcDataTestBase;
import org.apache.flink.connector.jdbc.core.datastream.source.reader.JdbcSourceSplitReader;
import org.apache.flink.connector.jdbc.core.datastream.source.reader.RecordAndOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.split.JdbcGenericParameterValuesProvider;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.apache.flink.util.IOUtils;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.NotSerializableException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.apache.flink.connector.jdbc.JdbcTestFixture.INPUT_TABLE;
import static org.apache.flink.connector.jdbc.JdbcTestFixture.TEST_DATA;
import static org.apache.flink.connector.jdbc.JdbcTestFixture.TestEntry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** FLINK-39206 backport: real split readers must own their connections independently. */
@Timeout(120)
class JdbcSourceTest extends JdbcDataTestBase {
    private static final String SQL = "SELECT id, title, author, price, qty FROM " + INPUT_TABLE;

    @ParameterizedTest(name = "closeRight={0}, drainClosingReader={1}")
    @CsvSource({"false,false", "false,true", "true,false"})
    void testSplitReadersDoNotShareAConnection(boolean closeRight, boolean drainClosingReader)
            throws Exception {
        JdbcSource<TestEntry> source = builder().build();
        try (ReaderHarness harness = new ReaderHarness(source)) {
            JdbcSourceSplitReader<TestEntry> left = harness.reader("left");
            JdbcSourceSplitReader<TestEntry> right = harness.reader("right");
            List<TestEntry> leftRows = drain(left.fetch());
            List<TestEntry> rightRows = drain(right.fetch());
            assertThat(left.getResultSet().isClosed()).isFalse();
            assertThat(right.getResultSet().isClosed()).isFalse();
            harness.rememberConnections();
            JdbcSourceSplitReader<TestEntry> closing = closeRight ? right : left;
            JdbcSourceSplitReader<TestEntry> running = closeRight ? left : right;
            List<TestEntry> runningRows = closeRight ? leftRows : rightRows;
            Connection closedConnection = closing.getConnection();
            if (drainClosingReader) {
                readRemaining(closing, closeRight ? rightRows : leftRows);
            }
            closing.close();
            System.out.println(
                    "FLINK39206_PHASE closed old reader; other reader continues fetching");
            // On the old implementation, the failure must occur here, on the real ResultSet,
            // rather than on an identity assertion or a test-only production seam.
            readRemaining(running, runningRows);
            assertThat(runningRows).containsExactlyInAnyOrder(TEST_DATA);
            assertThat(running.getConnection()).isNotSameAs(closedConnection);
            assertThat(running.getConnection().isClosed()).isFalse();
            assertThat(closedConnection.isClosed()).isTrue();
            assertThat(source.connectionProvider.getConnection()).isNull();
        }
    }

    @Test
    void repeatedReaderLifecyclesKeepCompleteRows() throws Exception {
        try (ReaderHarness harness = new ReaderHarness(builder().build())) {
            for (int i = 0; i < 32; i++) {
                JdbcSourceSplitReader<TestEntry> old = harness.reader("old-" + i);
                JdbcSourceSplitReader<TestEntry> active = harness.reader("active-" + i);
                drain(old.fetch());
                List<TestEntry> records = drain(active.fetch());
                harness.rememberConnections();
                old.close();
                readRemaining(active, records);
                assertThat(records).containsExactlyInAnyOrder(TEST_DATA);
                active.close();
            }
        }
    }

    @Test
    void customSerializableProviderIsCopiedAndTornDown() throws Exception {
        String key = UUID.randomUUID().toString();
        TrackingProvider prototype = new TrackingProvider(options(), key, false);
        JdbcSource<TestEntry> source = builder().setConnectionProvider(prototype).build();
        try (ReaderHarness harness = new ReaderHarness(source)) {
            JdbcSourceSplitReader<TestEntry> first = harness.reader("1");
            JdbcSourceSplitReader<TestEntry> second = harness.reader("2");
            List<TestEntry> firstRows = drain(first.fetch());
            List<TestEntry> secondRows = drain(second.fetch());
            harness.rememberConnections();
            first.close();
            readRemaining(second, secondRows);
            assertThat(secondRows).containsExactlyInAnyOrder(TEST_DATA);
            assertThat(firstRows).hasSize(1);
            second.close();
            assertThat(prototype.getConnection()).isNull();
            assertThat(TrackingProvider.closedOwners(key))
                    .hasSize(2)
                    .doesNotContain(System.identityHashCode(prototype));
        } finally {
            TrackingProvider.assertClosedAndClear(key);
        }
    }

    @Test
    void emptyReaderClosesProviderWithoutOpeningAConnection() throws Exception {
        String key = UUID.randomUUID().toString();
        TrackingProvider prototype = new TrackingProvider(options(), key, false);
        try (ReaderHarness harness =
                new ReaderHarness(builder().setConnectionProvider(prototype).build())) {
            JdbcSourceSplitReader<TestEntry> empty = harness.readerWithoutSplit();
            empty.close();
            assertThat(TrackingProvider.closedOwners(key)).hasSize(1);
            assertThat(prototype.getConnection()).isNull();
            assertThat(TrackingProvider.connections(key)).isEmpty();
        } finally {
            TrackingProvider.assertClosedAndClear(key);
        }
    }

    @Test
    void closeFailureStillTearsDownProviderAndClearsConnection() throws Exception {
        String key = UUID.randomUUID().toString();
        TrackingProvider prototype = new TrackingProvider(options(), key, true);
        try (ReaderHarness harness =
                new ReaderHarness(builder().setConnectionProvider(prototype).build())) {
            JdbcSourceSplitReader<TestEntry> reader = harness.reader("fault");
            assertThat(drain(reader.fetch())).hasSize(1);
            harness.rememberConnections();
            assertThatThrownBy(reader::close)
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("close-fault-injected");
            assertThat(reader.getConnection()).isNull();
            assertThat(TrackingProvider.closedOwners(key)).hasSize(1);
            assertThat(TrackingProvider.connections(key))
                    .allSatisfy(c -> assertThat(c.isClosed()).isTrue());
        } finally {
            TrackingProvider.assertClosedAndClear(key);
        }
    }

    @Test
    void nonSerializableProviderFailsInsteadOfSharing() throws Exception {
        String key = UUID.randomUUID().toString();
        try (ReaderHarness harness =
                new ReaderHarness(
                        builder()
                                .setConnectionProvider(new BrokenProvider(options(), key))
                                .build())) {
            assertThatThrownBy(harness::readerWithoutSplit)
                    .isInstanceOf(RuntimeException.class)
                    .hasRootCauseInstanceOf(NotSerializableException.class);
            assertThat(TrackingProvider.connections(key)).isEmpty();
        } finally {
            TrackingProvider.assertClosedAndClear(key);
        }
    }

    @Test
    void unavailableDatabaseStillFailsOnFetch() throws Exception {
        JdbcSource<TestEntry> source =
                builder()
                        .setDBUrl(
                                "jdbc:derby:memory:flink39206_missing_"
                                        + UUID.randomUUID().toString().replace("-", ""))
                        .build();
        try (ReaderHarness harness = new ReaderHarness(source)) {
            JdbcSourceSplitReader<TestEntry> reader = harness.reader("missing");
            assertThatThrownBy(reader::fetch)
                    .isInstanceOf(RuntimeException.class)
                    .hasStackTraceContaining("XJ004");
        }
    }

    @Test
    void singleReaderControlKeepsCompleteRows() throws Exception {
        try (ReaderHarness harness = new ReaderHarness(builder().build())) {
            JdbcSourceSplitReader<TestEntry> reader = harness.reader("control");
            List<TestEntry> records = new ArrayList<>();
            readRemaining(reader, records);
            assertThat(records).containsExactlyInAnyOrder(TEST_DATA);
        }
    }

    @Test
    void boundedMultiSplitSourcePreservesMultiplicity() throws Exception {
        Serializable[][] parameters = new Serializable[128][];
        List<TestEntry> expected = new ArrayList<>();
        for (int i = 0; i < parameters.length; i++) {
            parameters[i] = new Serializable[] {1001, 1010};
            Collections.addAll(expected, TEST_DATA);
        }
        JdbcSource<TestEntry> source =
                builder()
                        .setSql(SQL + " WHERE id>=? AND id<=?")
                        .setJdbcParameterValuesProvider(
                                new JdbcGenericParameterValuesProvider(parameters))
                        .build();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(4);
        List<TestEntry> actual = new ArrayList<>();
        try (CloseableIterator<TestEntry> iterator =
                env.fromSource(
                                source,
                                WatermarkStrategy.noWatermarks(),
                                "FLINK39206 ownership control")
                        .collectAsync()) {
            JobClient job = env.executeAsync("FLINK39206 bounded 128-split control");
            while (iterator.hasNext()) {
                actual.add(iterator.next());
            }
            JobExecutionResult result = job.getJobExecutionResult().get(120, TimeUnit.SECONDS);
            assertThat(result.getJobID()).isEqualTo(job.getJobID());
            System.out.println(
                    "FLINK39206_TERMINAL successful bounded result " + result.getJobID());
        }
        assertThat(actual).hasSize(1280).containsExactlyInAnyOrderElementsOf(expected);
    }

    private JdbcSourceBuilder<TestEntry> builder() {
        return JdbcSource.<TestEntry>builder()
                .setTypeInformation(TypeInformation.of(TestEntry.class))
                .setSql(SQL)
                .setDBUrl(getMetadata().getJdbcUrl())
                .setDriverName(getMetadata().getDriverClass())
                .setResultExtractor(extractor)
                .setSplitReaderFetchBatchSize(1);
    }

    private JdbcConnectionOptions options() {
        return new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                .withUrl(getMetadata().getJdbcUrl())
                .withDriverName(getMetadata().getDriverClass())
                .build();
    }

    private static void readRemaining(
            JdbcSourceSplitReader<TestEntry> reader, List<TestEntry> records) throws Exception {
        for (int i = 0; records.size() < TEST_DATA.length && i <= TEST_DATA.length; i++) {
            records.addAll(drain(reader.fetch()));
        }
        assertThat(records).hasSize(TEST_DATA.length);
    }

    private static List<TestEntry> drain(RecordsWithSplitIds<RecordAndOffset<TestEntry>> fetched) {
        List<TestEntry> result = new ArrayList<>();
        while (fetched.nextSplit() != null) {
            RecordAndOffset<TestEntry> row;
            while ((row = fetched.nextRecordFromSplit()) != null) {
                result.add(row.getRecord());
            }
        }
        return result;
    }

    private static Object field(Object object, String name) throws Exception {
        Class<?> type = object.getClass();
        while (type != null) {
            try {
                Field field = type.getDeclaredField(name);
                field.setAccessible(true);
                return field.get(object);
            } catch (NoSuchFieldException ignored) {
                type = type.getSuperclass();
            }
        }
        throw new NoSuchFieldException(name);
    }

    /** Probe the real factory so the identical regression compiles on the unfixed 3.4 source. */
    private static final class ReaderHarness implements AutoCloseable {
        private final SourceReader<TestEntry, JdbcSourceSplit> owner;
        private final Supplier<SplitReader<RecordAndOffset<TestEntry>, JdbcSourceSplit>> factory;
        private final List<JdbcSourceSplitReader<TestEntry>> readers = new ArrayList<>();
        private final List<Connection> connections = new ArrayList<>();

        @SuppressWarnings("unchecked")
        private ReaderHarness(JdbcSource<TestEntry> source) throws Exception {
            owner = source.createReader(new TestingReaderContext());
            factory =
                    (Supplier<SplitReader<RecordAndOffset<TestEntry>, JdbcSourceSplit>>)
                            field(field(owner, "splitFetcherManager"), "splitReaderFactory");
        }

        @SuppressWarnings("unchecked")
        private JdbcSourceSplitReader<TestEntry> readerWithoutSplit() {
            JdbcSourceSplitReader<TestEntry> reader =
                    (JdbcSourceSplitReader<TestEntry>) factory.get();
            readers.add(reader);
            return reader;
        }

        private JdbcSourceSplitReader<TestEntry> reader(String id) {
            JdbcSourceSplitReader<TestEntry> reader = readerWithoutSplit();
            reader.handleSplitsChanges(
                    new SplitsAddition<>(
                            Collections.singletonList(new JdbcSourceSplit(id, SQL, null, null))));
            return reader;
        }

        private void rememberConnections() {
            for (JdbcSourceSplitReader<TestEntry> reader : readers) {
                if (reader.getConnection() != null) {
                    connections.add(reader.getConnection());
                }
            }
        }

        @Override
        public void close() throws Exception {
            rememberConnections();
            List<AutoCloseable> resources = new ArrayList<>(readers);
            resources.add(owner);
            try {
                IOUtils.closeAll(resources);
            } finally {
                for (Connection connection : connections) {
                    assertThat(connection.isClosed())
                            .as("test-owned JDBC connection closed")
                            .isTrue();
                }
            }
        }
    }

    private static class TrackingProvider extends SimpleJdbcConnectionProvider {
        private static final long serialVersionUID = 1L;
        private static final Map<String, Set<Integer>> CLOSED = new ConcurrentHashMap<>();
        private static final Map<String, List<Connection>> CONNECTIONS = new ConcurrentHashMap<>();
        private final String key;
        private final boolean injectCloseFailure;
        private transient boolean closeFaultThrown;

        private TrackingProvider(
                JdbcConnectionOptions options, String key, boolean injectCloseFailure) {
            super(options);
            this.key = key;
            this.injectCloseFailure = injectCloseFailure;
        }

        @Override
        public Connection getOrEstablishConnection() throws SQLException, ClassNotFoundException {
            Connection actual = super.getOrEstablishConnection();
            CONNECTIONS.computeIfAbsent(key, ignored -> new ArrayList<>()).add(actual);
            if (!injectCloseFailure) {
                return actual;
            }
            return (Connection)
                    Proxy.newProxyInstance(
                            Connection.class.getClassLoader(),
                            new Class<?>[] {Connection.class},
                            (proxy, method, args) -> {
                                if (method.getName().equals("close") && !closeFaultThrown) {
                                    closeFaultThrown = true;
                                    throw new SQLException("close-fault-injected");
                                }
                                try {
                                    return method.invoke(actual, args);
                                } catch (InvocationTargetException error) {
                                    throw error.getCause();
                                }
                            });
        }

        @Override
        public void close() {
            CLOSED.computeIfAbsent(key, ignored -> ConcurrentHashMap.newKeySet())
                    .add(System.identityHashCode(this));
            closeConnection();
        }

        private static Set<Integer> closedOwners(String key) {
            return CLOSED.getOrDefault(key, Collections.emptySet());
        }

        private static List<Connection> connections(String key) {
            return CONNECTIONS.getOrDefault(key, Collections.emptyList());
        }

        private static void assertClosedAndClear(String key) throws Exception {
            try {
                for (Connection connection : connections(key)) {
                    assertThat(connection.isClosed()).isTrue();
                }
            } finally {
                CONNECTIONS.remove(key);
                CLOSED.remove(key);
            }
        }
    }

    private static final class BrokenProvider extends TrackingProvider {
        private static final long serialVersionUID = 1L;

        @SuppressWarnings("unused")
        private final Object notSerializable = new Object();

        private BrokenProvider(JdbcConnectionOptions options, String key) {
            super(options, key, false);
        }
    }
}

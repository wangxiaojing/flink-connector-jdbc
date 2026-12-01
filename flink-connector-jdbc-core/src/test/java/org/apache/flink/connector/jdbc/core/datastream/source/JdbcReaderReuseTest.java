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

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.connector.base.source.reader.SourceReaderBase;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.core.datastream.source.split.CheckpointedOffset;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.testutils.source.reader.TestingReaderContext;
import org.apache.flink.connector.testutils.source.reader.TestingReaderOutput;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.util.InstantiationUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual JDBC and framework fetcher lifecycle regressions, plus opt-in high-split stress tests. */
@Timeout(120)
public class JdbcReaderReuseTest {
    private static final Map<String, Ledger> LEDGERS = new ConcurrentHashMap<>();
    private static final String OLD_OPTIONS =
            "rO0ABXNyAEBvcmcuYXBhY2hlLmZsaW5rLmNvbm5lY3Rvci5qZGJjLmludGVybmFsLm9wdGlvbnMuSmRiY1JlYWRPcHRpb25zZMYjd2tac1wCABNaAAphdXRvQ29tbWl0SQAJZmV0Y2hTaXplSQAbcGFydGl0aW9uRGlzY292ZXJ5QmF0Y2hTaXplSQAccGFydGl0aW9uRGlzY292ZXJ5TWF4UmV0cmllc0kAH3BhcnRpdGlvbkRpc2NvdmVyeVF1ZXVlQ2FwYWNpdHlJABJwYXJ0aXRpb25NYXhTcGxpdHNMAA1udW1QYXJ0aXRpb25zdAATTGphdmEvbGFuZy9JbnRlZ2VyO0wADnBhcnRpdGlvbkF3YXJldAASTGphdmEvbGFuZy9TdHJpbmc7TAAScGFydGl0aW9uQ2h1bmtTaXplcQB+AAFMABNwYXJ0aXRpb25Db2x1bW5OYW1lcQB+AAJMABRwYXJ0aXRpb25Db2x1bW5OYW1lc3QAEExqYXZhL3V0aWwvTGlzdDtMABZwYXJ0aXRpb25EaXNjb3ZlcnlNb2RlcQB+AAJMAB5wYXJ0aXRpb25EaXNjb3ZlcnlRdWVyeVRpbWVvdXR0ABRMamF2YS90aW1lL0R1cmF0aW9uO0wAHnBhcnRpdGlvbkRpc2NvdmVyeVJldHJ5QmFja29mZnEAfgAETAAecGFydGl0aW9uRGlzY292ZXJ5VG90YWxUaW1lb3V0cQB+AARMABNwYXJ0aXRpb25Mb3dlckJvdW5kdAAQTGphdmEvbGFuZy9Mb25nO0wAEXBhcnRpdGlvblN0cmF0ZWd5dABMTG9yZy9hcGFjaGUvZmxpbmsvY29ubmVjdG9yL2pkYmMvaW50ZXJuYWwvb3B0aW9ucy9KZGJjU2NhblBhcnRpdGlvblN0cmF0ZWd5O0wAE3BhcnRpdGlvblVwcGVyQm91bmRxAH4ABUwABXF1ZXJ5cQB+AAJ4cAAAAAPoAAAAIAAAAAMAAACAAAGGoHNyABFqYXZhLmxhbmcuSW50ZWdlchLioKT3gYc4AgABSQAFdmFsdWV4cgAQamF2YS5sYW5nLk51bWJlcoaslR0LlOCLAgAAeHAAAAALdAAEbm9uZXB0AAJpZHNyACZqYXZhLnV0aWwuQ29sbGVjdGlvbnMkVW5tb2RpZmlhYmxlTGlzdPwPJTG17I4QAgABTAAEbGlzdHEAfgADeHIALGphdmEudXRpbC5Db2xsZWN0aW9ucyRVbm1vZGlmaWFibGVDb2xsZWN0aW9uGUIAgMte9x4CAAFMAAFjdAAWTGphdmEvdXRpbC9Db2xsZWN0aW9uO3hwc3IAE2phdmEudXRpbC5BcnJheUxpc3R4gdIdmcdhnQMAAUkABHNpemV4cAAAAAF3BAAAAAFxAH4ADHhxAH4AEnQAA2FsbHNyAA1qYXZhLnRpbWUuU2VylV2EuhsiSLIMAAB4cHcNAQAAAAAAAAEsAAAAAHhzcQB+ABR3DQEAAAAAAAAAAQAAAAB4c3EAfgAUdw0BAAAAAAAABwgAAAAAeHNyAA5qYXZhLmxhbmcuTG9uZzuL5JDMjyPfAgABSgAFdmFsdWV4cQB+AAkAAAAAAAAAAX5yAEpvcmcuYXBhY2hlLmZsaW5rLmNvbm5lY3Rvci5qZGJjLmludGVybmFsLm9wdGlvbnMuSmRiY1NjYW5QYXJ0aXRpb25TdHJhdGVneQAAAAAAAAAAEgAAeHIADmphdmEubGFuZy5FbnVtAAAAAAAAAAASAAB4cHQAC0ZJWEVEX1JBTkdFc3EAfgAYAAAAAAAAA+dw";

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void assignmentGapsKeepFullMultiset(boolean reuse) throws Exception {
        try (Database db = new Database();
                Harness h = new Harness(db, reuse)) {
            for (int i = 0; i < 128; i++) {
                h.read(i, "SELECT ID, PAYLOAD FROM ORDERS ORDER BY ID", new Serializable[0], 10);
            }
            assertThat(h.output.getEmittedRecords()).hasSize(1280);
            for (String row : db.expected) {
                assertThat(Collections.frequency(h.output.getEmittedRecords(), row)).isEqualTo(128);
            }
            if (reuse) {
                assertThat(h.fetchers()).isEqualTo(1);
            } else {
                assertThat(h.fetchers()).isBetween(2, 128);
            }
            assertThat(db.ledger.opens.get()).isEqualTo(h.fetchers());
            h.finish();
        }
    }

    @Test
    void independentReadersSurviveOtherReaderClosing() throws Exception {
        try (Database db = new Database();
                Harness a = new Harness(db, true);
                Harness b = new Harness(db, true)) {
            a.read(0, "SELECT ID, PAYLOAD FROM ORDERS", new Serializable[0], 10);
            b.read(0, "SELECT ID, PAYLOAD FROM ORDERS", new Serializable[0], 10);
            assertThat(db.ledger.active).hasSize(2);
            a.close();
            b.read(1, "SELECT ID, PAYLOAD FROM ORDERS", new Serializable[0], 10);
            assertThat(b.output.getEmittedRecords()).hasSize(20);
            assertThat(b.fetchers()).isEqualTo(1);
            b.finish();
        }
    }

    @Test
    void emptyAndEarlyNoMoreTerminateWithoutWaiting() throws Exception {
        try (Database db = new Database();
                Harness h = new Harness(db, true)) {
            h.finish();
            assertThat(db.ledger.opens.get()).isZero();
        }
        try (Database db = new Database();
                Harness h = new Harness(db, true)) {
            h.reader.addSplits(
                    Collections.singletonList(
                            new JdbcSourceSplit(
                                    "early",
                                    "SELECT ID, PAYLOAD FROM ORDERS",
                                    new Serializable[0],
                                    null)));
            h.reader.notifyNoMoreSplits();
            h.drainEnd();
            assertThat(h.output.getEmittedRecords())
                    .containsExactlyInAnyOrderElementsOf(db.expected);
        }
    }

    @Test
    void emptySplitsDoNotHideFollowingRowsAndCancellationDoesNotNeedNoMore() throws Exception {
        try (Database db = new Database();
                Harness h = new Harness(db, true)) {
            h.read(0, "SELECT ID, PAYLOAD FROM ORDERS WHERE ID < 0", new Serializable[0], 0);
            h.read(1, "SELECT ID, PAYLOAD FROM ORDERS", new Serializable[0], 10);
            // No notifyNoMoreSplits: close must release the idle reader immediately.
            h.close();
            assertThat(db.ledger.active).isEmpty();
            assertThat(h.output.getEmittedRecords())
                    .containsExactlyInAnyOrderElementsOf(db.expected);
        }
    }

    @Test
    void reconnectsBetweenSplitsWithoutSharingOrLosingRows() throws Exception {
        try (Database db = new Database();
                Harness h = new Harness(db, true)) {
            h.read(0, "SELECT ID, PAYLOAD FROM ORDERS", new Serializable[0], 10);
            Connection first = db.ledger.active.iterator().next();
            first.close();
            h.read(1, "SELECT ID, PAYLOAD FROM ORDERS", new Serializable[0], 10);
            assertThat(db.ledger.opens.get()).isEqualTo(2);
            assertThat(h.output.getEmittedRecords()).hasSize(20);
            h.finish();
        }
    }

    @Test
    void realSqlErrorsAreNotSwallowedByRetention() throws Exception {
        try (Database db = new Database();
                Harness h = new Harness(db, true)) {
            h.reader.addSplits(
                    Collections.singletonList(
                            new JdbcSourceSplit(
                                    "bad",
                                    "SELECT * FROM MISSING_TABLE",
                                    new Serializable[0],
                                    null)));
            assertThatThrownBy(() -> h.awaitRequest(2)).hasStackTraceContaining("MISSING_TABLE");
        }
    }

    @Test
    void invalidOpenConnectionIsClosedBeforeReplacement() throws Exception {
        try (Database db = new Database()) {
            SimpleJdbcConnectionProvider p = new SimpleJdbcConnectionProvider(db.options());
            Connection old = p.getOrEstablishConnection();
            Connection invalid =
                    (Connection)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {Connection.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("isValid")) {
                                            return false;
                                        }
                                        try {
                                            return method.invoke(old, args);
                                        } catch (InvocationTargetException e) {
                                            throw e.getCause();
                                        }
                                    });
            Field f = SimpleJdbcConnectionProvider.class.getDeclaredField("connection");
            f.setAccessible(true);
            f.set(p, invalid);
            Connection replacement = p.getOrEstablishConnection();
            try {
                assertThat(old.isClosed()).isTrue();
                assertThat(replacement).isNotSameAs(invalid);
                assertThat(p.getOrEstablishConnection()).isSameAs(replacement);
            } finally {
                p.close();
            }
            assertThat(replacement.isClosed()).isTrue();
        }
    }

    @Test
    void oldReadOptionsDeserializeWithEnabledDefault() throws Exception {
        try (ObjectInputStream input =
                new ObjectInputStream(
                        new ByteArrayInputStream(Base64.getDecoder().decode(OLD_OPTIONS)))) {
            JdbcReadOptions old = (JdbcReadOptions) input.readObject();
            assertThat(old.isReaderReuseEnabled()).isTrue();
            assertThat(old.getAutoCommit()).isFalse();
            assertThat(old.getFetchSize()).isEqualTo(1000);
            assertThat(old.getNumPartitions()).contains(11);
            assertThat(old)
                    .isEqualTo(
                            JdbcReadOptions.builder()
                                    .setPartitionColumnName("id")
                                    .setPartitionLowerBound(1)
                                    .setPartitionUpperBound(999)
                                    .setNumPartitions(11)
                                    .setFetchSize(1000)
                                    .setAutoCommit(false)
                                    .build());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void serializedSourcePreservesOptionsAndIsolation(boolean autoCommit) throws Exception {
        try (Database db = new Database()) {
            JdbcSource<String> source = db.source(true).setAutoCommit(autoCommit).build();
            source =
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(source), getClass().getClassLoader());
            assertThat(source.getConfiguration().get(JdbcSourceOptions.READER_REUSE_ENABLED))
                    .isTrue();
            try (Harness h = new Harness(db, source)) {
                h.read(0, "SELECT ID, PAYLOAD FROM ORDERS", new Serializable[0], 10);
                assertThat(db.ledger.active.iterator().next().getAutoCommit())
                        .isEqualTo(autoCommit);
                h.finish();
            }
        }
    }

    @Test
    void snapshotsRetainSplitIdentityAndParameters() throws Exception {
        try (Database db = new Database();
                Harness h = new Harness(db, true)) {
            JdbcSourceSplit split =
                    new JdbcSourceSplit(
                            "pending",
                            "SELECT ID, PAYLOAD FROM ORDERS WHERE ID >= ?",
                            new Serializable[] {1},
                            new CheckpointedOffset(0, 0));
            h.reader.addSplits(Collections.singletonList(split));
            List<JdbcSourceSplit> state = h.reader.snapshotState(1);
            assertThat(state).hasSize(1);
            JdbcSource<String> source = db.source(true).build();
            JdbcSourceSplit restored =
                    source.getSplitSerializer()
                            .deserialize(
                                    source.getSplitSerializer().getVersion(),
                                    source.getSplitSerializer().serialize(state.get(0)));
            assertThat(restored.splitId()).isEqualTo("pending");
            assertThat(restored.getParameters()).containsExactly(1);
            try (Harness next = new Harness(db, true)) {
                next.reader.addSplits(
                        Collections.singletonList(
                                restored.updateWithCheckpointedPosition(
                                        new CheckpointedOffset(0, 0))));
                next.finish();
                assertThat(next.output.getEmittedRecords())
                        .containsExactlyInAnyOrderElementsOf(db.expected);
            }
        }
    }

    @Test
    void legacySourceConfigurationAndContinuousModeRetainOriginalPolicy() throws Exception {
        try (Database db = new Database()) {
            JdbcSource<String> bounded = db.source(true).build();
            assertThat(bounded.getConfiguration().get(JdbcSourceOptions.READER_REUSE_ENABLED))
                    .isTrue();
            JdbcSource<String> continuous =
                    db.source(true)
                            .setJdbcParameterValuesProvider(
                                    new org.apache.flink.connector.jdbc.split
                                            .JdbcSlideTimingParameterProvider(1L, 1000L, 1000L, 0L))
                            .setContinuousUnBoundingSettings(
                                    new org.apache.flink.connector.jdbc.core.datastream.source
                                            .config.ContinuousUnBoundingSettings(
                                            java.time.Duration.ZERO,
                                            java.time.Duration.ofSeconds(1)))
                            .build();
            assertThat(continuous.getConfiguration().get(JdbcSourceOptions.READER_REUSE_ENABLED))
                    .isFalse();
            bounded.getConfiguration().removeConfig(JdbcSourceOptions.READER_REUSE_ENABLED);
            bounded =
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(bounded),
                            getClass().getClassLoader());
            assertThat(bounded.getConfiguration().get(JdbcSourceOptions.READER_REUSE_ENABLED))
                    .isFalse();
            try (Harness h = new Harness(db, bounded)) {
                for (int i = 0; i < 32; i++) {
                    h.read(i, "SELECT ID,PAYLOAD FROM ORDERS", new Serializable[0], 10);
                }
                assertThat(h.fetchers()).isGreaterThan(1);
                h.finish();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void existingUninitializedSnapshotLimitationIsUnchanged(boolean reuse) throws Exception {
        try (Database db = new Database();
                Harness h = new Harness(db, reuse)) {
            h.reader.addSplits(
                    Collections.singletonList(
                            new JdbcSourceSplit(
                                    "pending",
                                    "SELECT ID, PAYLOAD FROM ORDERS",
                                    new Serializable[0],
                                    null)));
            assertThatThrownBy(() -> h.reader.snapshotState(1))
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @Test
    void midResultSetFailurePropagatesWithoutRestartingTheQuery() throws Exception {
        try (Database db = new Database();
                Harness h =
                        new Harness(
                                db,
                                db.source(true)
                                        .setConnectionProvider(
                                                new FaultProvider(db.options(), db.key))
                                        .build())) {
            db.ledger.failNext.set(true);
            h.reader.addSplits(
                    Collections.singletonList(
                            new JdbcSourceSplit(
                                    "fault",
                                    "SELECT ID, PAYLOAD FROM ORDERS",
                                    new Serializable[0],
                                    new CheckpointedOffset(0, 0))));
            assertThatThrownBy(() -> h.awaitRequest(2))
                    .hasStackTraceContaining("injected-resultset-next-fault");
            assertThat(db.ledger.opens.get()).isEqualTo(1);
            assertThat(h.fetchers()).isEqualTo(1);
        }
    }

    @Test
    @Timeout(1800)
    @EnabledIfSystemProperty(named = "jdbc.reuse.stress.recovery", matches = "true")
    void highSplitReaderFailureAndStateRestore() throws Exception {
        int count = 100000;
        for (boolean reuse : new boolean[] {true, false}) {
            try (Database db = new Database()) {
                JdbcSource<String> source =
                        db.source(reuse)
                                .setConnectionProvider(new FaultProvider(db.options(), db.key))
                                .setDeliveryGuarantee(
                                        org.apache.flink.connector.base.DeliveryGuarantee
                                                .AT_LEAST_ONCE)
                                .build();
                List<String> actual = new ArrayList<>();
                JdbcSourceSplit restored;
                try (Harness first = new Harness(db, source)) {
                    for (int i = 0; i < count / 2; i++) {
                        first.read(
                                i,
                                "SELECT ID, PAYLOAD FROM ORDERS WHERE ID = ?",
                                new Serializable[] {1 + i % 10},
                                1);
                    }
                    db.ledger.failNext.set(true);
                    first.reader.addSplits(
                            Collections.singletonList(
                                    new JdbcSourceSplit(
                                            "pending",
                                            "SELECT ID, PAYLOAD FROM ORDERS WHERE ID = ?",
                                            new Serializable[] {1},
                                            new CheckpointedOffset(0, 0))));
                    List<JdbcSourceSplit> state = first.reader.snapshotState(10);
                    assertThat(state).hasSize(1);
                    restored =
                            source.getSplitSerializer()
                                    .deserialize(
                                            source.getSplitSerializer().getVersion(),
                                            source.getSplitSerializer().serialize(state.get(0)));
                    assertThatThrownBy(() -> first.awaitRequest(first.context.count.get() + 1))
                            .hasStackTraceContaining("injected-resultset-next-fault");
                    actual.addAll(first.output.getEmittedRecords());
                }
                assertThat(db.ledger.active).isEmpty();
                try (Harness next = new Harness(db, source)) {
                    next.reader.addSplits(Collections.singletonList(restored));
                    next.awaitRequest(2);
                    for (int i = count / 2 + 1; i < count; i++) {
                        next.read(
                                i,
                                "SELECT ID, PAYLOAD FROM ORDERS WHERE ID = ?",
                                new Serializable[] {1 + i % 10},
                                1);
                    }
                    next.finish();
                    actual.addAll(next.output.getEmittedRecords());
                }
                assertThat(actual).hasSize(count);
                for (int i = 0; i < count; i++) {
                    assertThat(actual.get(i)).isEqualTo(db.expected.get(i % 10));
                }
                assertThat(db.ledger.active).isEmpty();
                System.out.printf(
                        "JDBC_REUSE_RECOVERY splits=%d reuse=%s rows=%d opens=%d cleanup=ok scope=reader-state-restore-not-remote-tm-jm%n",
                        count, reuse, actual.size(), db.ledger.opens.get());
            }
        }
    }

    @Test
    @Timeout(1800)
    @EnabledIfSystemProperty(named = "jdbc.reuse.stress", matches = "true")
    void highSplitStress() throws Exception {
        int[] sizes =
                System.getProperty("jdbc.reuse.stress.sizes", "1000,10000,100000,110000").isEmpty()
                        ? new int[0]
                        : Arrays.stream(
                                        System.getProperty(
                                                        "jdbc.reuse.stress.sizes",
                                                        "1000,10000,100000,110000")
                                                .split(","))
                                .mapToInt(Integer::parseInt)
                                .toArray();
        int rounds =
                Integer.parseInt(
                        System.getProperties().getProperty("jdbc.reuse.stress.rounds", "1"));
        for (int size : sizes) {
            for (boolean sparse : new boolean[] {false, true}) {
                for (boolean reuse : new boolean[] {false, true}) {
                    for (int round = 0; round < rounds; round++) {
                        runStress(size, sparse, reuse, round);
                    }
                }
            }
        }
    }

    private void runStress(int count, boolean sparse, boolean reuse, int round) throws Exception {
        long started = System.nanoTime();
        long gcBefore = gcTime();
        int parallelism =
                Integer.parseInt(
                        System.getProperties().getProperty("jdbc.reuse.stress.parallelism", "1"));
        java.util.concurrent.ExecutorService executor =
                java.util.concurrent.Executors.newFixedThreadPool(parallelism);
        try (Database db = new Database()) {
            List<java.util.concurrent.Future<long[]>> results = new ArrayList<>();
            java.util.concurrent.CountDownLatch ready =
                    new java.util.concurrent.CountDownLatch(parallelism);
            java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
            for (int worker = 0; worker < parallelism; worker++) {
                final int index = worker;
                results.add(
                        executor.submit(
                                () -> {
                                    try (Harness h = new Harness(db, reuse)) {
                                        ready.countDown();
                                        assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                                        int expected = 0;
                                        int assigned = 0;
                                        long memoryPeak = 0;
                                        for (int i = index; i < count; i += parallelism) {
                                            boolean empty = sparse && i % 20 != 0;
                                            int id = 1 + i % 10;
                                            h.read(
                                                    i,
                                                    "SELECT ID, PAYLOAD FROM ORDERS WHERE ID = ?",
                                                    new Serializable[] {empty ? -1 : id},
                                                    empty ? 0 : 1);
                                            assigned++;
                                            if (!empty) {
                                                assertThat(
                                                                h.output
                                                                        .getEmittedRecords()
                                                                        .get(expected++))
                                                        .isEqualTo(db.expected.get(id - 1));
                                            }
                                            if (assigned % 1000 == 0) {
                                                memoryPeak =
                                                        Math.max(
                                                                memoryPeak,
                                                                ManagementFactory.getMemoryMXBean()
                                                                        .getHeapMemoryUsage()
                                                                        .getUsed());
                                            }
                                        }
                                        assertThat(h.output.getEmittedRecords()).hasSize(expected);
                                        if (reuse) {
                                            assertThat(h.fetchers()).isEqualTo(1);
                                        } else {
                                            assertThat(h.fetchers()).isBetween(1, assigned);
                                        }
                                        h.finish();
                                        return new long[] {expected, h.fetchers(), memoryPeak};
                                    }
                                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            go.countDown();
            long rows = 0, fetchers = 0, memoryPeak = 0;
            for (java.util.concurrent.Future<long[]> result : results) {
                long[] values = result.get(1800, TimeUnit.SECONDS);
                rows += values[0];
                fetchers += values[1];
                memoryPeak = Math.max(memoryPeak, values[2]);
            }
            assertThat(rows).isEqualTo(sparse ? (count + 19) / 20 : count);
            int opened = db.ledger.opens.get();
            assertThat(opened).isEqualTo((int) fetchers);
            if (reuse) {
                assertThat(opened).isEqualTo(parallelism);
            } else {
                assertThat(opened).isBetween(parallelism, count);
            }
            assertThat(db.ledger.active).isEmpty();
            System.out.printf(
                    "JDBC_REUSE_STRESS splits=%d parallelism=%d sparse=%s reuse=%s round=%d rows=%d fetchers=%d opens=%d maxActive=%d elapsedMs=%d gcMs=%d heapPeak=%d%n",
                    count,
                    parallelism,
                    sparse,
                    reuse,
                    round,
                    rows,
                    fetchers,
                    opened,
                    db.ledger.peak.get(),
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                    gcTime() - gcBefore,
                    memoryPeak);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private static long gcTime() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(bean -> Math.max(0, bean.getCollectionTime()))
                .sum();
    }

    static final class Ledger {
        final java.util.concurrent.atomic.AtomicBoolean failNext =
                new java.util.concurrent.atomic.AtomicBoolean();
        final AtomicInteger opens = new AtomicInteger();
        final AtomicInteger peak = new AtomicInteger();
        final Set<Connection> active = ConcurrentHashMap.newKeySet();
    }

    /** Serializable provider tracking actual opened JDBC connections across source copies. */
    public static class TrackingProvider extends SimpleJdbcConnectionProvider {
        private static final long serialVersionUID = 1L;
        private final String key;

        TrackingProvider(JdbcConnectionOptions options, String key) {
            super(options);
            this.key = key;
        }

        @Override
        public Connection getOrEstablishConnection() throws SQLException, ClassNotFoundException {
            Connection before = getConnection();
            Connection result = super.getOrEstablishConnection();
            if (before != result) {
                Ledger ledger = LEDGERS.get(key);
                ledger.opens.incrementAndGet();
                if (before != null) {
                    ledger.active.remove(before);
                }
                ledger.active.add(result);
                ledger.peak.accumulateAndGet(ledger.active.size(), Math::max);
            }
            return result;
        }

        @Override
        public void closeConnection() {
            Connection connection = getConnection();
            super.closeConnection();
            if (connection != null) {
                LEDGERS.get(key).active.remove(connection);
            }
        }
    }

    /** Uses real statements/result sets, with a one-shot SQLException from next(). */
    public static final class FaultProvider extends TrackingProvider {
        private static final long serialVersionUID = 1L;
        private final String faultKey;

        FaultProvider(JdbcConnectionOptions options, String key) {
            super(options, key);
            faultKey = key;
        }

        @Override
        public Connection getOrEstablishConnection() throws SQLException, ClassNotFoundException {
            Connection raw = super.getOrEstablishConnection();
            return (Connection)
                    Proxy.newProxyInstance(
                            getClass().getClassLoader(),
                            new Class<?>[] {Connection.class},
                            (proxy, method, args) -> {
                                try {
                                    Object result = method.invoke(raw, args);
                                    if (method.getName().equals("prepareStatement")) {
                                        java.sql.PreparedStatement st =
                                                (java.sql.PreparedStatement) result;
                                        return Proxy.newProxyInstance(
                                                getClass().getClassLoader(),
                                                new Class<?>[] {java.sql.PreparedStatement.class},
                                                (p, m, a) -> {
                                                    try {
                                                        Object value = m.invoke(st, a);
                                                        if (m.getName().equals("executeQuery")) {
                                                            java.sql.ResultSet rs =
                                                                    (java.sql.ResultSet) value;
                                                            AtomicInteger nextCalls =
                                                                    new AtomicInteger();
                                                            return Proxy.newProxyInstance(
                                                                    getClass().getClassLoader(),
                                                                    new Class<?>[] {
                                                                        java.sql.ResultSet.class
                                                                    },
                                                                    (rp, rm, ra) -> {
                                                                        if (rm.getName()
                                                                                        .equals(
                                                                                                "next")
                                                                                && nextCalls
                                                                                                .incrementAndGet()
                                                                                        >= 2
                                                                                && LEDGERS.get(
                                                                                                faultKey)
                                                                                        .failNext
                                                                                        .compareAndSet(
                                                                                                true,
                                                                                                false)) {
                                                                            throw new SQLException(
                                                                                    "injected-resultset-next-fault");
                                                                        }
                                                                        try {
                                                                            return rm.invoke(
                                                                                    rs, ra);
                                                                        } catch (
                                                                                InvocationTargetException
                                                                                        e) {
                                                                            throw e.getCause();
                                                                        }
                                                                    });
                                                        }
                                                        return value;
                                                    } catch (InvocationTargetException e) {
                                                        throw e.getCause();
                                                    }
                                                });
                                    }
                                    return result;
                                } catch (InvocationTargetException e) {
                                    throw e.getCause();
                                }
                            });
        }
    }

    static final class Database implements AutoCloseable {
        final String key = UUID.randomUUID().toString();
        final String url = "jdbc:h2:mem:" + key;
        final Ledger ledger = new Ledger();
        final List<String> expected = new ArrayList<>();
        final Connection keeper;

        Database() throws Exception {
            LEDGERS.put(key, ledger);
            keeper = DriverManager.getConnection(url);
            try (Statement s = keeper.createStatement()) {
                s.execute("CREATE TABLE ORDERS (ID INT PRIMARY KEY, PAYLOAD VARCHAR(32))");
                for (int i = 1; i <= 10; i++) {
                    String payload = i == 10 ? null : "duplicate";
                    s.execute(
                            "INSERT INTO ORDERS VALUES ("
                                    + i
                                    + ","
                                    + (payload == null ? "NULL" : "'duplicate'")
                                    + ")");
                    expected.add(i + "|" + payload);
                }
            }
        }

        JdbcConnectionOptions options() {
            return new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                    .withUrl(url)
                    .withDriverName("org.h2.Driver")
                    .build();
        }

        JdbcSourceBuilder<String> source(boolean reuse) {
            return JdbcSource.<String>builder()
                    .setSql("SELECT ID, PAYLOAD FROM ORDERS")
                    .setConnectionProvider(new TrackingProvider(options(), key))
                    .setTypeInformation(Types.STRING)
                    .setResultExtractor(rs -> rs.getInt(1) + "|" + rs.getString(2))
                    .setReaderReuseEnabled(reuse);
        }

        @Override
        public void close() throws Exception {
            try {
                assertThat(ledger.active).isEmpty();
            } finally {
                for (Connection c : ledger.active) {
                    c.close();
                }
                keeper.close();
                LEDGERS.remove(key);
            }
        }
    }

    static final class Requests extends TestingReaderContext {
        final AtomicInteger count = new AtomicInteger();

        @Override
        public void sendSplitRequest() {
            count.incrementAndGet();
        }
    }

    static final class Harness implements AutoCloseable {
        final Requests context = new Requests();
        final SourceReader<String, JdbcSourceSplit> reader;
        final TestingReaderOutput<String> output = new TestingReaderOutput<>();
        boolean closed;

        Harness(Database db, boolean reuse) throws Exception {
            this(db, db.source(reuse).build());
        }

        Harness(Database db, JdbcSource<String> source) throws Exception {
            reader = source.createReader(context);
            reader.start();
        }

        void read(int id, String sql, Serializable[] parameters, int rows) throws Exception {
            int before = output.getEmittedRecords().size();
            int request = context.count.get() + 1;
            reader.addSplits(
                    Collections.singletonList(
                            new JdbcSourceSplit("split-" + id, sql, parameters, null)));
            awaitRequest(request);
            assertThat(output.getEmittedRecords().size() - before).isEqualTo(rows);
            // Deterministically execute the framework idle-retirement check before assigning again.
            assertThat(reader.pollNext(output)).isEqualTo(InputStatus.NOTHING_AVAILABLE);
        }

        void awaitRequest(int count) throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (context.count.get() < count) {
                InputStatus status = reader.pollNext(output);
                assertThat(status).isNotEqualTo(InputStatus.END_OF_INPUT);
                if (status == InputStatus.NOTHING_AVAILABLE && context.count.get() < count) {
                    reader.isAvailable().get(10, TimeUnit.SECONDS);
                }
                assertThat(System.nanoTime()).isLessThan(deadline);
            }
        }

        void finish() throws Exception {
            reader.notifyNoMoreSplits();
            drainEnd();
        }

        void drainEnd() throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (true) {
                InputStatus status = reader.pollNext(output);
                if (status == InputStatus.END_OF_INPUT) {
                    return;
                }
                if (status == InputStatus.NOTHING_AVAILABLE) {
                    reader.isAvailable().get(10, TimeUnit.SECONDS);
                }
                assertThat(System.nanoTime()).isLessThan(deadline);
            }
        }

        int fetchers() throws Exception {
            Field f = SourceReaderBase.class.getDeclaredField("splitFetcherManager");
            f.setAccessible(true);
            Object manager = f.get(reader);
            // Both the original and retained managers inherit this field from SplitFetcherManager.
            return fetcherIds(manager);
        }

        private static int fetcherIds(Object manager) throws Exception {
            Class<?> type = manager.getClass();
            while (type != null) {
                try {
                    Field f = type.getDeclaredField("fetcherIdGenerator");
                    f.setAccessible(true);
                    return ((AtomicInteger) f.get(manager)).get();
                } catch (NoSuchFieldException ignored) {
                    type = type.getSuperclass();
                }
            }
            throw new NoSuchFieldException("fetcherIdGenerator");
        }

        @Override
        public void close() throws Exception {
            if (!closed) {
                closed = true;
                reader.close();
            }
        }
    }
}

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

import org.apache.flink.api.connector.source.SupportsBatchSnapshot;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumeratorState;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Deterministic scheduling, rollback and batch snapshot tests. */
class JdbcIncrementalSplitEnumeratorTest {
    @Test
    void assignsBeforeDiscoveryFinishesAndDoesNotEndAnEmptyQueue() throws Exception {
        ManualContext context = new ManualContext();
        FakeDiscovery discovery = new FakeDiscovery(10);
        try (JdbcIncrementalSplitEnumerator enumerator = create(context, discovery, null)) {
            assertThat(enumerator).isInstanceOf(SupportsBatchSnapshot.class);
            enumerator.start();
            for (int reader = 0; reader < 4; reader++) {
                enumerator.handleSplitRequest(reader, null);
            }
            assertThat(discovery.calls).isZero();
            assertThat(context.getSplitAssignments()).isEmpty();
            context.runNext();
            assertThat(discovery.calls).isEqualTo(1);
            assertThat(context.getSplitAssignments().get(0).getAssignedSplits()).hasSize(1);
            assertThat(context.getSplitAssignments().get(1).getAssignedSplits()).hasSize(1);
            assertThat(context.getSplitAssignments().values())
                    .allSatisfy(
                            value -> assertThat(value.hasReceivedNoMoreSplitsSignal()).isFalse());
            assertThat(context.work).hasSize(1);
            assertThat(
                            ((JdbcKeysetDiscoveryState)
                                            enumerator
                                                    .snapshotState(-1)
                                                    .getOptionalUserDefinedSplitEnumeratorState())
                                    .finished)
                    .isFalse();
            context.runNext();
            assertThat(context.getSplitAssignments().get(2).getAssignedSplits()).hasSize(1);
            assertThat(context.getSplitAssignments().get(3).getAssignedSplits()).hasSize(1);
        }
    }

    @Test
    void appliesBackpressureAndOnlyDiscoversOneBatchAtATime() throws Exception {
        ManualContext context = new ManualContext();
        FakeDiscovery discovery = new FakeDiscovery(20);
        try (JdbcIncrementalSplitEnumerator enumerator = create(context, discovery, null)) {
            enumerator.start();
            context.runNext();
            assertThat(context.work).hasSize(1);
            context.runNext();
            assertThat(context.work).isEmpty();
            assertThat(enumerator.snapshotState(-1).getRemainingSplits()).hasSize(4);
            enumerator.handleSplitRequest(0, null);
            enumerator.handleSplitRequest(1, null);
            assertThat(context.work).hasSize(1);
            context.runNext();
            assertThat(enumerator.snapshotState(-1).getRemainingSplits()).hasSize(3);
            assertThat(discovery.maxRequested).isEqualTo(2);
        }
    }

    @Test
    void restoresCommittedCursorAndQueueButNotInflightWork() throws Exception {
        ManualContext first = new ManualContext();
        JdbcSourceEnumeratorState saved;
        try (JdbcIncrementalSplitEnumerator enumerator =
                create(first, new FakeDiscovery(6), null)) {
            enumerator.start();
            first.runNext(); // S0/S1 committed, next batch has not run.
            saved = roundTrip(enumerator.snapshotState(-1));
            first.runNext(); // Further discovery must not mutate the saved snapshot.
            assertThat(saved.getRemainingSplits())
                    .extracting(JdbcSourceSplit::splitId)
                    .containsExactly("s0", "s1");
        }
        ManualContext restored = new ManualContext();
        try (JdbcIncrementalSplitEnumerator enumerator =
                create(restored, new FakeDiscovery(6), saved)) {
            enumerator.start();
            enumerator.handleSplitRequest(0, null);
            enumerator.handleSplitRequest(1, null);
            restored.runNext();
            enumerator.handleSplitRequest(2, null);
            enumerator.handleSplitRequest(3, null);
            List<String> ids = new ArrayList<>();
            restored.getSplitAssignments()
                    .values()
                    .forEach(a -> a.getAssignedSplits().forEach(s -> ids.add(s.splitId())));
            assertThat(ids).containsExactly("s0", "s1", "s2", "s3");
        }
    }

    @Test
    void onlyReturnedSplitsAreReassignedAndQueueDeduplicatesThem() throws Exception {
        ManualContext context = new ManualContext();
        try (JdbcIncrementalSplitEnumerator enumerator =
                create(context, new FakeDiscovery(3), null)) {
            enumerator.start();
            context.runNext();
            enumerator.handleSplitRequest(0, null);
            enumerator.handleSplitRequest(0, null);
            JdbcSourceSplit s0 = context.getSplitAssignments().get(0).getAssignedSplits().get(0);
            JdbcSourceSplit s1 = context.getSplitAssignments().get(0).getAssignedSplits().get(1);
            enumerator.addSplitsBack(Arrays.asList(s0, s1, s0), 0);
            assertThat(enumerator.snapshotState(-1).getRemainingSplits())
                    .extracting(JdbcSourceSplit::splitId)
                    .containsExactly("s0", "s1");
            enumerator.handleSplitRequest(2, null);
            enumerator.handleSplitRequest(3, null);
            assertThat(context.getSplitAssignments().get(2).getAssignedSplits())
                    .containsExactly(s0);
            assertThat(context.getSplitAssignments().get(3).getAssignedSplits())
                    .containsExactly(s1);
        }
    }

    @Test
    void emptyInputEndsReadersOnlyAfterDiscoveryCompletes() throws Exception {
        ManualContext context = new ManualContext();
        try (JdbcIncrementalSplitEnumerator enumerator =
                create(context, new FakeDiscovery(0), null)) {
            enumerator.start();
            enumerator.handleSplitRequest(0, null);
            assertThat(context.getSplitAssignments()).isEmpty();
            context.runNext();
            assertThat(context.getSplitAssignments().get(0).hasReceivedNoMoreSplitsSignal())
                    .isTrue();
        }
    }

    @Test
    void failureDoesNotCommitCursorAndLateCallbacksCannotReviveClosedEnumerator() throws Exception {
        ManualContext context = new ManualContext();
        FakeDiscovery discovery = new FakeDiscovery(5);
        JdbcIncrementalSplitEnumerator enumerator = create(context, discovery, null);
        enumerator.start();
        discovery.fail = true;
        assertThatThrownBy(context::runNext).hasMessageContaining("Failed to discover");
        assertThat(
                        ((JdbcKeysetDiscoveryState)
                                        enumerator
                                                .snapshotState(-1)
                                                .getOptionalUserDefinedSplitEnumeratorState())
                                .nextSplitId)
                .isZero();
        enumerator.close();
        assertThat(discovery.closed).isTrue();
        ManualContext late = new ManualContext();
        JdbcIncrementalSplitEnumerator closed = create(late, new FakeDiscovery(2), null);
        closed.start();
        closed.close();
        late.runNext();
        assertThat(closed.snapshotState(-1).getRemainingSplits()).isEmpty();
    }

    @Test
    void serializesBigIntegerAndNullParametersAndRejectsBadVersions() throws Exception {
        BigInteger large = new BigInteger("18446744073709551615");
        JdbcSourceSplit split =
                new JdbcSourceSplit(
                        "s7",
                        "SELECT id FROM t WHERE id>=? AND ? IS NULL",
                        new Serializable[] {large, null},
                        null);
        JdbcSourceEnumeratorState original =
                new JdbcSourceEnumeratorState(
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonList(split),
                        new JdbcKeysetDiscoveryState(true, large, 8, false, 123));
        JdbcSourceEnumeratorState restored = roundTrip(original);
        assertThat(restored.getRemainingSplits()).containsExactly(split);
        assertThat(
                        ((JdbcKeysetDiscoveryState)
                                        restored.getOptionalUserDefinedSplitEnumeratorState())
                                .nextStart)
                .isEqualTo(large)
                .isInstanceOf(BigInteger.class);
        JdbcIncrementalStateSerializer serializer = new JdbcIncrementalStateSerializer();
        assertThatThrownBy(() -> serializer.deserialize(0, serializer.serialize(original)))
                .hasMessageContaining("version");
        assertThatThrownBy(() -> serializer.deserialize(1, new byte[0]))
                .hasMessageContaining("Invalid");
    }

    private static JdbcSourceEnumeratorState roundTrip(JdbcSourceEnumeratorState state)
            throws Exception {
        JdbcIncrementalStateSerializer serializer = new JdbcIncrementalStateSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(state));
    }

    private static JdbcIncrementalSplitEnumerator create(
            ManualContext context, FakeDiscovery discovery, JdbcSourceEnumeratorState state) {
        return new JdbcIncrementalSplitEnumerator(context, discovery, 2, 4, state);
    }

    private static final class ManualContext
            extends TestingSplitEnumeratorContext<JdbcSourceSplit> {
        final Queue<Runnable> work = new ArrayDeque<>();

        ManualContext() {
            super(4);
            for (int i = 0; i < 4; i++) {
                registerReader(i, "host");
            }
        }

        @Override
        public <T> void callAsync(Callable<T> callable, BiConsumer<T, Throwable> handler) {
            work.add(
                    () -> {
                        T result;
                        try {
                            result = callable.call();
                        } catch (Throwable error) {
                            handler.accept(null, error);
                            return;
                        }
                        handler.accept(result, null);
                    });
        }

        void runNext() {
            work.remove().run();
        }
    }

    private static final class FakeDiscovery implements JdbcSplitDiscovery {
        final int total;
        int calls;
        int maxRequested;
        boolean fail;
        boolean closed;

        FakeDiscovery(int total) {
            this.total = total;
        }

        @Override
        public Batch discover(JdbcKeysetDiscoveryState state, int maxCount) {
            calls++;
            maxRequested = Math.max(maxRequested, maxCount);
            if (fail) {
                throw new IllegalStateException("boundary query failed");
            }
            List<JdbcSourceSplit> splits = new ArrayList<>();
            int id = state.nextSplitId;
            while (id < total && splits.size() < maxCount) {
                splits.add(
                        new JdbcSourceSplit("s" + id, "SELECT ?", new Serializable[] {id++}, null));
            }
            return new Batch(
                    splits,
                    new JdbcKeysetDiscoveryState(
                            true, id, id, id == total, state.elapsedNanos + 1));
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}

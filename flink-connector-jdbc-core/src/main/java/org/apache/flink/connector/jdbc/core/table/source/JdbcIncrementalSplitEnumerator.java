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

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SupportsBatchSnapshot;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumeratorState;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Bounded, non-blocking split assignment with atomic cursor/batch commits. */
final class JdbcIncrementalSplitEnumerator
        implements SplitEnumerator<JdbcSourceSplit, JdbcSourceEnumeratorState>,
                SupportsBatchSnapshot {
    private static final Logger LOG = LoggerFactory.getLogger(JdbcIncrementalSplitEnumerator.class);
    private final SplitEnumeratorContext<JdbcSourceSplit> context;
    private final JdbcSplitDiscovery discovery;
    private final int batchSize;
    private final int capacity;
    private final Map<String, JdbcSourceSplit> pending = new LinkedHashMap<>();
    private final Set<Integer> awaiting = new LinkedHashSet<>();
    private JdbcKeysetDiscoveryState state;
    private boolean inFlight;
    private boolean closed;
    private boolean started;

    JdbcIncrementalSplitEnumerator(
            SplitEnumeratorContext<JdbcSourceSplit> context,
            JdbcSplitDiscovery discovery,
            int batchSize,
            int capacity,
            JdbcSourceEnumeratorState restored) {
        Preconditions.checkArgument(
                batchSize > 0 && capacity >= batchSize,
                "Discovery batch-size must be positive and <= queue-capacity.");
        this.context = context;
        this.discovery = discovery;
        this.batchSize = batchSize;
        this.capacity = capacity;
        this.state =
                restored == null
                        ? JdbcKeysetDiscoveryState.initial()
                        : (JdbcKeysetDiscoveryState)
                                restored.getOptionalUserDefinedSplitEnumeratorState();
        Preconditions.checkNotNull(state, "Missing incremental discovery state.");
        if (restored != null) {
            for (JdbcSourceSplit split : restored.getRemainingSplits()) {
                pending.put(split.splitId(), split);
            }
        }
    }

    @Override
    public void start() {
        started = true;
        assignAndDiscover();
    }

    @Override
    public void handleSplitRequest(int subtaskId, String hostname) {
        if (!closed && context.registeredReaders().containsKey(subtaskId)) {
            awaiting.add(subtaskId);
            assignAndDiscover();
        }
    }

    @Override
    public void addReader(int subtaskId) {
        /* Readers request work when ready. */
    }

    @Override
    public void addSplitsBack(List<JdbcSourceSplit> splits, int subtaskId) {
        // The coordinator's assignment tracker owns recovery, including completed splits.
        awaiting.remove(subtaskId);
        for (JdbcSourceSplit split : splits) {
            pending.putIfAbsent(split.splitId(), split);
        }
        assignAndDiscover();
    }

    private void assignAndDiscover() {
        if (closed || !started) {
            return;
        }
        Iterator<Integer> readers = awaiting.iterator();
        while (readers.hasNext()) {
            int reader = readers.next();
            if (!context.registeredReaders().containsKey(reader)) {
                readers.remove();
                continue;
            }
            if (!pending.isEmpty()) {
                JdbcSourceSplit split = pending.values().iterator().next();
                // Remove only after the framework has accepted/tracked this assignment.
                context.assignSplit(split, reader);
                pending.remove(split.splitId());
                readers.remove();
                LOG.info(
                        "Incremental JDBC assigned split {} to reader {}.",
                        split.splitId(),
                        reader);
            } else if (state.finished) {
                context.signalNoMoreSplits(reader);
                readers.remove();
            } else {
                break;
            }
        }
        if (!inFlight && !state.finished && pending.size() < capacity) {
            final JdbcKeysetDiscoveryState input = state;
            final int count = Math.min(batchSize, capacity - pending.size());
            inFlight = true;
            context.callAsync(
                    () -> discovery.discover(input, count),
                    (batch, error) -> {
                        if (closed) {
                            return;
                        }
                        inFlight = false;
                        if (error != null) {
                            throw new FlinkRuntimeException(
                                    "Failed to discover incremental JDBC partitions.", error);
                        }
                        Preconditions.checkState(
                                batch != null && batch.splits.size() <= count,
                                "Invalid incremental discovery batch.");
                        Preconditions.checkState(
                                batch.state.finished || !batch.splits.isEmpty(),
                                "Incremental discovery did not make progress.");
                        for (JdbcSourceSplit split : batch.splits) {
                            Preconditions.checkState(
                                    !pending.containsKey(split.splitId()),
                                    "Duplicate discovered split ID.");
                            pending.put(split.splitId(), split);
                        }
                        state = batch.state;
                        LOG.info(
                                "Incremental JDBC discovery committed: generated={}, pending={}, finished={}, discoveryMs={}.",
                                state.nextSplitId,
                                pending.size(),
                                state.finished,
                                state.elapsedNanos / 1_000_000);
                        assignAndDiscover();
                    });
        }
    }

    @Override
    public JdbcSourceEnumeratorState snapshotState(long checkpointId) {
        // Runs on the coordinator thread, so cursor and queue cannot be captured half-committed.
        return new JdbcSourceEnumeratorState(
                Collections.emptyList(),
                Collections.emptyList(),
                new ArrayList<>(pending.values()),
                state);
    }

    @Override
    public void close() {
        closed = true;
        discovery.close();
    }
}

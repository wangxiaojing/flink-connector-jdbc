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

import java.io.Serializable;

/**
 * Immutable committed discovery cursor. Connections and in-flight batches are never snapshotted.
 */
final class JdbcKeysetDiscoveryState implements Serializable {
    private static final long serialVersionUID = 1L;
    final boolean initialized;
    final Serializable nextStart;
    final int nextSplitId;
    final boolean finished;
    final long elapsedNanos;

    JdbcKeysetDiscoveryState(
            boolean initialized,
            Serializable nextStart,
            int nextSplitId,
            boolean finished,
            long elapsedNanos) {
        this.initialized = initialized;
        this.nextStart = nextStart;
        this.nextSplitId = nextSplitId;
        this.finished = finished;
        this.elapsedNanos = elapsedNanos;
    }

    static JdbcKeysetDiscoveryState initial() {
        return new JdbcKeysetDiscoveryState(false, null, 0, false, 0);
    }
}

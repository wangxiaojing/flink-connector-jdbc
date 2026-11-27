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

import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumStateSerializer;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumeratorState;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplitSerializer;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.IOException;

/** Separate version domain: legacy InputFormat and incremental states are not interchangeable. */
final class JdbcIncrementalStateSerializer
        implements SimpleVersionedSerializer<JdbcSourceEnumeratorState> {
    private final JdbcSourceEnumStateSerializer delegate =
            new JdbcSourceEnumStateSerializer(new JdbcSourceSplitSerializer());

    @Override
    public int getVersion() {
        return 1;
    }

    @Override
    public byte[] serialize(JdbcSourceEnumeratorState state) throws IOException {
        if (!(state.getOptionalUserDefinedSplitEnumeratorState()
                instanceof JdbcKeysetDiscoveryState)) {
            throw new IOException("Missing incremental JDBC discovery cursor.");
        }
        return delegate.serialize(state);
    }

    @Override
    public JdbcSourceEnumeratorState deserialize(int version, byte[] bytes) throws IOException {
        if (version != 1) {
            throw new IOException("Unknown incremental JDBC state version: " + version);
        }
        try {
            JdbcSourceEnumeratorState state = delegate.deserialize(delegate.getVersion(), bytes);
            if (!(state.getOptionalUserDefinedSplitEnumeratorState()
                    instanceof JdbcKeysetDiscoveryState)) {
                throw new IOException("Missing incremental JDBC discovery cursor.");
            }
            return state;
        } catch (RuntimeException e) {
            throw new IOException("Invalid incremental JDBC state.", e);
        }
    }
}

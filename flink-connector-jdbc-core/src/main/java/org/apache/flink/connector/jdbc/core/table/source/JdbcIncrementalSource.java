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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialectConverter;
import org.apache.flink.connector.jdbc.core.datastream.source.JdbcSourceOptions;
import org.apache.flink.connector.jdbc.core.datastream.source.enumerator.JdbcSourceEnumeratorState;
import org.apache.flink.connector.jdbc.core.datastream.source.reader.JdbcSourceReader;
import org.apache.flink.connector.jdbc.core.datastream.source.reader.JdbcSourceSplitReader;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplit;
import org.apache.flink.connector.jdbc.core.datastream.source.split.JdbcSourceSplitSerializer;
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.table.data.RowData;

/** Opt-in bounded Source API bridge; database discovery starts in the enumerator worker. */
final class JdbcIncrementalSource
        implements Source<RowData, JdbcSourceSplit, JdbcSourceEnumeratorState> {
    private static final long serialVersionUID = 1L;
    private final InternalJdbcConnectionOptions options;
    private final JdbcReadOptions readOptions;
    private final JdbcDynamicKeysetParametersProvider discovery;
    private final String query;
    private final JdbcDialectConverter converter;
    private final TypeInformation<RowData> type;

    JdbcIncrementalSource(
            InternalJdbcConnectionOptions options,
            JdbcReadOptions readOptions,
            JdbcDynamicKeysetParametersProvider discovery,
            String query,
            JdbcDialectConverter converter,
            TypeInformation<RowData> type) {
        this.options = options;
        this.readOptions = readOptions;
        this.discovery = discovery;
        this.query = query;
        this.converter = converter;
        this.type = type;
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public SourceReader<RowData, JdbcSourceSplit> createReader(SourceReaderContext context) {
        Configuration config = new Configuration();
        config.set(JdbcSourceOptions.RESULTSET_FETCH_SIZE, readOptions.getFetchSize());
        config.set(JdbcSourceOptions.AUTO_COMMIT, readOptions.getAutoCommit());
        config.set(JdbcSourceOptions.READER_REUSE_ENABLED, readOptions.isReaderReuseEnabled());
        // Re-read a returned split from its start. Never skip by unstable JDBC row numbers.
        return new JdbcSourceReader<>(
                () ->
                        new JdbcSourceSplitReader<>(
                                context,
                                config,
                                type,
                                new SimpleJdbcConnectionProvider(options),
                                DeliveryGuarantee.AT_LEAST_ONCE,
                                converter::toInternal),
                config,
                context);
    }

    @Override
    public SplitEnumerator<JdbcSourceSplit, JdbcSourceEnumeratorState> createEnumerator(
            SplitEnumeratorContext<JdbcSourceSplit> context) {
        return restoreEnumerator(context, null);
    }

    @Override
    public SplitEnumerator<JdbcSourceSplit, JdbcSourceEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<JdbcSourceSplit> context, JdbcSourceEnumeratorState state) {
        return new JdbcIncrementalSplitEnumerator(
                context,
                discovery.incrementalDiscovery(query),
                readOptions.getPartitionDiscoveryBatchSize(),
                readOptions.getPartitionDiscoveryQueueCapacity(),
                state);
    }

    @Override
    public SimpleVersionedSerializer<JdbcSourceSplit> getSplitSerializer() {
        return new JdbcSourceSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<JdbcSourceEnumeratorState>
            getEnumeratorCheckpointSerializer() {
        return new JdbcIncrementalStateSerializer();
    }
}

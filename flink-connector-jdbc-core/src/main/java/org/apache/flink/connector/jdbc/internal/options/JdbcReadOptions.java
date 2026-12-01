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

package org.apache.flink.connector.jdbc.internal.options;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Options for the JDBC scan. */
public class JdbcReadOptions implements Serializable {

    private static final long serialVersionUID = 7261530444990673756L;

    // Null in objects serialized before this option existed means the default, enabled.
    private final Boolean readerReuseEnabled;

    private final String query;
    private final String partitionColumnName;
    private final List<String> partitionColumnNames;
    private final String partitionAware;
    private final Long partitionLowerBound;
    private final Long partitionUpperBound;
    private final Integer numPartitions;
    private final JdbcScanPartitionStrategy partitionStrategy;
    private final Integer partitionChunkSize;
    private final int partitionMaxSplits;
    private final int partitionDiscoveryMaxRetries;
    private final Duration partitionDiscoveryRetryBackoff;
    private final Duration partitionDiscoveryQueryTimeout;
    private final Duration partitionDiscoveryTotalTimeout;

    private final String partitionDiscoveryMode;
    private final int partitionDiscoveryBatchSize;
    private final int partitionDiscoveryQueueCapacity;

    private final int fetchSize;
    private final boolean autoCommit;

    private JdbcReadOptions(
            String query,
            String partitionColumnName,
            List<String> partitionColumnNames,
            String partitionAware,
            Long partitionLowerBound,
            Long partitionUpperBound,
            Integer numPartitions,
            JdbcScanPartitionStrategy partitionStrategy,
            Integer partitionChunkSize,
            int partitionMaxSplits,
            int partitionDiscoveryMaxRetries,
            Duration partitionDiscoveryRetryBackoff,
            Duration partitionDiscoveryQueryTimeout,
            Duration partitionDiscoveryTotalTimeout,
            String partitionDiscoveryMode,
            int partitionDiscoveryBatchSize,
            int partitionDiscoveryQueueCapacity,
            int fetchSize,
            boolean autoCommit,
            boolean readerReuseEnabled) {
        this.query = query;
        this.partitionColumnName = partitionColumnName;
        this.partitionColumnNames =
                Collections.unmodifiableList(new ArrayList<>(partitionColumnNames));
        this.partitionAware = partitionAware;
        this.partitionLowerBound = partitionLowerBound;
        this.partitionUpperBound = partitionUpperBound;
        this.numPartitions = numPartitions;
        this.partitionStrategy = partitionStrategy;
        this.partitionChunkSize = partitionChunkSize;
        this.partitionMaxSplits = partitionMaxSplits;
        this.partitionDiscoveryMaxRetries = partitionDiscoveryMaxRetries;
        this.partitionDiscoveryRetryBackoff = partitionDiscoveryRetryBackoff;
        this.partitionDiscoveryQueryTimeout = partitionDiscoveryQueryTimeout;
        this.partitionDiscoveryTotalTimeout = partitionDiscoveryTotalTimeout;

        this.partitionDiscoveryMode = partitionDiscoveryMode;
        this.partitionDiscoveryBatchSize = partitionDiscoveryBatchSize;
        this.partitionDiscoveryQueueCapacity = partitionDiscoveryQueueCapacity;
        this.fetchSize = fetchSize;
        this.autoCommit = autoCommit;
        this.readerReuseEnabled = readerReuseEnabled;
    }

    public Optional<String> getQuery() {
        return Optional.ofNullable(query);
    }

    public Optional<String> getPartitionColumnName() {
        return Optional.ofNullable(partitionColumnName);
    }

    public List<String> getPartitionColumnNames() {
        return partitionColumnNames;
    }

    public String getPartitionAware() {
        return partitionAware;
    }

    public Optional<Long> getPartitionLowerBound() {
        return Optional.ofNullable(partitionLowerBound);
    }

    public Optional<Long> getPartitionUpperBound() {
        return Optional.ofNullable(partitionUpperBound);
    }

    public Optional<Integer> getNumPartitions() {
        return Optional.ofNullable(numPartitions);
    }

    public JdbcScanPartitionStrategy getPartitionStrategy() {
        return partitionStrategy;
    }

    public Optional<Integer> getPartitionChunkSize() {
        return Optional.ofNullable(partitionChunkSize);
    }

    public int getPartitionMaxSplits() {
        return partitionMaxSplits;
    }

    public int getPartitionDiscoveryMaxRetries() {
        return partitionDiscoveryMaxRetries;
    }

    public Duration getPartitionDiscoveryRetryBackoff() {
        return partitionDiscoveryRetryBackoff;
    }

    public Duration getPartitionDiscoveryQueryTimeout() {
        return partitionDiscoveryQueryTimeout;
    }

    public Duration getPartitionDiscoveryTotalTimeout() {
        return partitionDiscoveryTotalTimeout;
    }

    public String getPartitionDiscoveryMode() {
        return partitionDiscoveryMode;
    }

    public int getPartitionDiscoveryBatchSize() {
        return partitionDiscoveryBatchSize;
    }

    public int getPartitionDiscoveryQueueCapacity() {
        return partitionDiscoveryQueueCapacity;
    }

    public int getFetchSize() {
        return fetchSize;
    }

    public boolean isReaderReuseEnabled() {
        return readerReuseEnabled == null || readerReuseEnabled;
    }

    public boolean getAutoCommit() {
        return autoCommit;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public boolean equals(Object o) {
        if (o instanceof JdbcReadOptions) {
            JdbcReadOptions options = (JdbcReadOptions) o;
            return Objects.equals(query, options.query)
                    && Objects.equals(partitionColumnName, options.partitionColumnName)
                    && Objects.equals(partitionColumnNames, options.partitionColumnNames)
                    && Objects.equals(partitionAware, options.partitionAware)
                    && Objects.equals(partitionLowerBound, options.partitionLowerBound)
                    && Objects.equals(partitionUpperBound, options.partitionUpperBound)
                    && Objects.equals(numPartitions, options.numPartitions)
                    && Objects.equals(partitionStrategy, options.partitionStrategy)
                    && Objects.equals(partitionChunkSize, options.partitionChunkSize)
                    && partitionMaxSplits == options.partitionMaxSplits
                    && partitionDiscoveryMaxRetries == options.partitionDiscoveryMaxRetries
                    && Objects.equals(
                            partitionDiscoveryRetryBackoff, options.partitionDiscoveryRetryBackoff)
                    && Objects.equals(
                            partitionDiscoveryQueryTimeout, options.partitionDiscoveryQueryTimeout)
                    && Objects.equals(
                            partitionDiscoveryTotalTimeout, options.partitionDiscoveryTotalTimeout)
                    && Objects.equals(partitionDiscoveryMode, options.partitionDiscoveryMode)
                    && partitionDiscoveryBatchSize == options.partitionDiscoveryBatchSize
                    && partitionDiscoveryQueueCapacity == options.partitionDiscoveryQueueCapacity
                    && Objects.equals(fetchSize, options.fetchSize)
                    && Objects.equals(autoCommit, options.autoCommit)
                    && isReaderReuseEnabled() == options.isReaderReuseEnabled();
        } else {
            return false;
        }
    }

    /** Builder of {@link JdbcReadOptions}. */
    public static class Builder {
        protected String query;
        protected String partitionColumnName;
        protected List<String> partitionColumnNames = Collections.emptyList();
        protected String partitionAware = "none";
        protected Long partitionLowerBound;
        protected Long partitionUpperBound;
        protected Integer numPartitions;
        protected JdbcScanPartitionStrategy partitionStrategy =
                JdbcScanPartitionStrategy.FIXED_RANGE;
        protected Integer partitionChunkSize;
        protected int partitionMaxSplits = 100_000;
        protected int partitionDiscoveryMaxRetries = 3;
        protected Duration partitionDiscoveryRetryBackoff = Duration.ofSeconds(1);
        protected Duration partitionDiscoveryQueryTimeout = Duration.ofMinutes(5);
        protected Duration partitionDiscoveryTotalTimeout = Duration.ofMinutes(30);

        protected String partitionDiscoveryMode = "all";
        protected int partitionDiscoveryBatchSize = 32;
        protected int partitionDiscoveryQueueCapacity = 128;

        protected int fetchSize = 0;
        protected boolean autoCommit = true;
        protected boolean readerReuseEnabled = true;

        /** optional, SQL query statement for this JDBC source. */
        public Builder setQuery(String query) {
            this.query = query;
            return this;
        }

        /** optional, name of the column used for partitioning the input. */
        public Builder setPartitionColumnName(String partitionColumnName) {
            this.partitionColumnName = partitionColumnName;
            this.partitionColumnNames = Collections.singletonList(partitionColumnName);
            return this;
        }

        public Builder setPartitionColumnNames(List<String> names) {
            this.partitionColumnNames = new ArrayList<>(names);
            return this;
        }

        public Builder setPartitionAware(String value) {
            this.partitionAware = value;
            return this;
        }

        /** optional, the smallest value of the first partition. */
        public Builder setPartitionLowerBound(long partitionLowerBound) {
            this.partitionLowerBound = partitionLowerBound;
            return this;
        }

        /** optional, the largest value of the last partition. */
        public Builder setPartitionUpperBound(long partitionUpperBound) {
            this.partitionUpperBound = partitionUpperBound;
            return this;
        }

        /**
         * optional, the maximum number of partitions that can be used for parallelism in table
         * reading.
         */
        public Builder setNumPartitions(int numPartitions) {
            this.numPartitions = numPartitions;
            return this;
        }

        public Builder setPartitionStrategy(JdbcScanPartitionStrategy partitionStrategy) {
            this.partitionStrategy = partitionStrategy;
            return this;
        }

        public Builder setPartitionChunkSize(int partitionChunkSize) {
            this.partitionChunkSize = partitionChunkSize;
            return this;
        }

        public Builder setPartitionMaxSplits(int partitionMaxSplits) {
            this.partitionMaxSplits = partitionMaxSplits;
            return this;
        }

        public Builder setPartitionDiscoveryMaxRetries(int partitionDiscoveryMaxRetries) {
            this.partitionDiscoveryMaxRetries = partitionDiscoveryMaxRetries;
            return this;
        }

        public Builder setPartitionDiscoveryRetryBackoff(Duration partitionDiscoveryRetryBackoff) {
            this.partitionDiscoveryRetryBackoff = partitionDiscoveryRetryBackoff;
            return this;
        }

        public Builder setPartitionDiscoveryQueryTimeout(Duration partitionDiscoveryQueryTimeout) {
            this.partitionDiscoveryQueryTimeout = partitionDiscoveryQueryTimeout;
            return this;
        }

        public Builder setPartitionDiscoveryTotalTimeout(Duration partitionDiscoveryTotalTimeout) {
            this.partitionDiscoveryTotalTimeout = partitionDiscoveryTotalTimeout;
            return this;
        }

        /**
         * optional, the number of rows to fetch per round trip. default value is 0, according to
         * the jdbc api, 0 means that fetchSize hint will be ignored.
         */
        public Builder setFetchSize(int fetchSize) {
            this.fetchSize = fetchSize;
            return this;
        }

        /** optional, whether to set auto commit on the JDBC driver. */
        public Builder setReaderReuseEnabled(boolean enabled) {
            this.readerReuseEnabled = enabled;
            return this;
        }

        public Builder setAutoCommit(boolean autoCommit) {
            this.autoCommit = autoCommit;
            return this;
        }

        public Builder setPartitionDiscoveryMode(String value) {
            partitionDiscoveryMode = value;
            return this;
        }

        public Builder setPartitionDiscoveryBatchSize(int value) {
            partitionDiscoveryBatchSize = value;
            return this;
        }

        public Builder setPartitionDiscoveryQueueCapacity(int value) {
            partitionDiscoveryQueueCapacity = value;
            return this;
        }

        public JdbcReadOptions build() {
            return new JdbcReadOptions(
                    query,
                    partitionColumnName,
                    partitionColumnNames,
                    partitionAware,
                    partitionLowerBound,
                    partitionUpperBound,
                    numPartitions,
                    partitionStrategy,
                    partitionChunkSize,
                    partitionMaxSplits,
                    partitionDiscoveryMaxRetries,
                    partitionDiscoveryRetryBackoff,
                    partitionDiscoveryQueryTimeout,
                    partitionDiscoveryTotalTimeout,
                    partitionDiscoveryMode,
                    partitionDiscoveryBatchSize,
                    partitionDiscoveryQueueCapacity,
                    fetchSize,
                    autoCommit,
                    readerReuseEnabled);
        }
    }
}

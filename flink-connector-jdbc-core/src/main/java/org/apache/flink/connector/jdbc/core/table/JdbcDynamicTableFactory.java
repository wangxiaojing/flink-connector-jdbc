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

package org.apache.flink.connector.jdbc.core.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.core.database.JdbcFactoryLoader;
import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialect;
import org.apache.flink.connector.jdbc.core.table.sink.JdbcDynamicTableSink;
import org.apache.flink.connector.jdbc.core.table.source.JdbcDynamicTableSource;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcDmlOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcScanPartitionStrategy;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.cache.DefaultLookupCache;
import org.apache.flink.table.connector.source.lookup.cache.LookupCache;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.Preconditions;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.COMPATIBLE_MODE;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.DRIVER;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.FILTER_HANDLING_POLICY;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.LOOKUP_CACHE_MAX_ROWS;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.LOOKUP_CACHE_MISSING_KEY;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.LOOKUP_CACHE_TTL;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.LOOKUP_MAX_RETRIES;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.MAX_RETRY_TIMEOUT;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.PASSWORD;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_AUTO_COMMIT;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_FETCH_SIZE;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_AWARE;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_CHUNK_SIZE;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_COLUMN;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_COLUMNS;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_DISCOVERY_BATCH_SIZE;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_DISCOVERY_MAX_RETRIES;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_DISCOVERY_MODE;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_DISCOVERY_QUERY_TIMEOUT;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_DISCOVERY_QUEUE_CAPACITY;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_DISCOVERY_RETRY_BACKOFF;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_DISCOVERY_TOTAL_TIMEOUT;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_LOWER_BOUND;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_MAX_SPLITS;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_NUM;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_STRATEGY;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_PARTITION_UPPER_BOUND;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SCAN_READER_REUSE_ENABLED;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SINK_BUFFER_FLUSH_INTERVAL;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SINK_BUFFER_FLUSH_MAX_ROWS;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SINK_MAX_RETRIES;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.SINK_PARALLELISM;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.TABLE_NAME;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.URL;
import static org.apache.flink.connector.jdbc.core.table.JdbcConnectorOptions.USERNAME;
import static org.apache.flink.connector.jdbc.utils.JdbcUtils.getConnectionProperties;

/**
 * Factory for creating configured instances of {@link JdbcDynamicTableSource} and {@link
 * JdbcDynamicTableSink}.
 */
@Internal
public class JdbcDynamicTableFactory implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    public static final String IDENTIFIER = "jdbc";

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);
        final ReadableConfig config = helper.getOptions();

        helper.validate();
        validateConfigOptions(config, context.getClassLoader());
        validateDataTypeWithJdbcDialect(
                context.getPhysicalRowDataType(),
                config.get(URL),
                config.get(COMPATIBLE_MODE),
                context.getClassLoader());
        InternalJdbcConnectionOptions jdbcOptions =
                getJdbcOptions(config, context.getClassLoader());

        return new JdbcDynamicTableSink(
                jdbcOptions,
                getJdbcExecutionOptions(config),
                getJdbcDmlOptions(
                        jdbcOptions,
                        context.getPhysicalRowDataType(),
                        context.getPrimaryKeyIndexes()),
                context.getPhysicalRowDataType());
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);
        final ReadableConfig config = helper.getOptions();

        helper.validate();
        validateConfigOptions(config, context.getClassLoader());
        validateDynamicPartitionColumn(config, context.getPhysicalRowDataType());
        validateDataTypeWithJdbcDialect(
                context.getPhysicalRowDataType(),
                config.get(URL),
                config.get(COMPATIBLE_MODE),
                context.getClassLoader());
        final String tableIdentifier = context.getObjectIdentifier().asSummaryString();
        return new JdbcDynamicTableSource(
                getJdbcOptions(helper.getOptions(), context.getClassLoader()),
                getJdbcReadOptions(helper.getOptions()),
                helper.getOptions().get(LookupOptions.MAX_RETRIES),
                getLookupCache(config),
                helper.getOptions().get(FILTER_HANDLING_POLICY),
                context.getPhysicalRowDataType(),
                tableIdentifier);
    }

    private static void validateDynamicPartitionColumn(
            ReadableConfig config, DataType physicalRowDataType) {
        if (JdbcScanPartitionStrategy.fromOption(config.get(SCAN_PARTITION_STRATEGY))
                != JdbcScanPartitionStrategy.DYNAMIC_KEYSET) {
            return;
        }

        List<String> columns =
                config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()
                        ? Arrays.asList(config.get(SCAN_PARTITION_COLUMNS).split(",", -1)).stream()
                                .map(String::trim)
                                .collect(Collectors.toList())
                        : java.util.Collections.singletonList(config.get(SCAN_PARTITION_COLUMN));
        if (config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()
                || "oceanbase".equals(config.get(SCAN_PARTITION_AWARE))) {
            String table = config.get(TABLE_NAME);
            if (table.trim().isEmpty()
                    || table.contains(".")
                    || table.contains("`")
                    || table.contains("\"")) {
                throw new IllegalArgumentException(
                        "Keyset scans require an unqualified, unquoted table-name; select the database in the JDBC URL.");
            }
        }
        if (config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()
                && (columns.size() != 2
                        || columns.contains("")
                        || new HashSet<>(columns).size() != 2)) {
            throw new IllegalArgumentException(
                    "scan.partition.columns requires exactly two distinct non-empty columns.");
        }
        for (String partitionColumn : columns) {
            int fieldIndex = DataType.getFieldNames(physicalRowDataType).indexOf(partitionColumn);
            if (fieldIndex < 0) {
                throw new IllegalArgumentException(
                        "Dynamic partition column '"
                                + partitionColumn
                                + "' does not exist in the physical table schema.");
            }
            if (config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()
                    || "oceanbase".equals(config.get(SCAN_PARTITION_AWARE))) {
                switch (DataType.getFieldDataTypes(physicalRowDataType)
                        .get(fieldIndex)
                        .getLogicalType()
                        .getTypeRoot()) {
                    case TINYINT:
                    case SMALLINT:
                    case INTEGER:
                    case BIGINT:
                    case DECIMAL:
                    case CHAR:
                    case VARCHAR:
                    case DATE:
                    case TIME_WITHOUT_TIME_ZONE:
                    case TIMESTAMP_WITHOUT_TIME_ZONE:
                        break;
                    default:
                        throw new IllegalArgumentException(
                                "Unsupported keyset partition type for column '"
                                        + partitionColumn
                                        + "'.");
                }
            }
            if (DataType.getFieldDataTypes(physicalRowDataType)
                    .get(fieldIndex)
                    .getLogicalType()
                    .isNullable()) {
                throw new IllegalArgumentException(
                        "Dynamic partition column '"
                                + partitionColumn
                                + "' must be declared NOT NULL.");
            }
        }
    }

    private static void validateDataTypeWithJdbcDialect(
            DataType dataType, String url, String compatibleMode, ClassLoader classLoader) {
        final JdbcDialect dialect = JdbcFactoryLoader.loadDialect(url, classLoader, compatibleMode);
        dialect.validate((RowType) dataType.getLogicalType());
    }

    private InternalJdbcConnectionOptions getJdbcOptions(
            ReadableConfig readableConfig, ClassLoader classLoader) {
        final String url = readableConfig.get(URL);
        final InternalJdbcConnectionOptions.Builder builder =
                InternalJdbcConnectionOptions.builder()
                        .setClassLoader(classLoader)
                        .setDBUrl(url)
                        .setTableName(readableConfig.get(TABLE_NAME))
                        .setDialect(
                                JdbcFactoryLoader.loadDialect(
                                        url, classLoader, readableConfig.get(COMPATIBLE_MODE)))
                        .setParallelism(readableConfig.getOptional(SINK_PARALLELISM).orElse(null))
                        .setConnectionCheckTimeoutSeconds(
                                (int) readableConfig.get(MAX_RETRY_TIMEOUT).getSeconds());

        readableConfig.getOptional(DRIVER).ifPresent(builder::setDriverName);
        readableConfig.getOptional(USERNAME).ifPresent(builder::setUsername);
        readableConfig.getOptional(PASSWORD).ifPresent(builder::setPassword);
        readableConfig.getOptional(COMPATIBLE_MODE).ifPresent(builder::setCompatibleMode);
        getConnectionProperties(readableConfig)
                .forEach((key, value) -> builder.setProperty(key.toString(), value.toString()));
        return builder.build();
    }

    private JdbcReadOptions getJdbcReadOptions(ReadableConfig readableConfig) {
        final Optional<String> partitionColumnName =
                readableConfig.getOptional(SCAN_PARTITION_COLUMN).isPresent()
                        ? readableConfig.getOptional(SCAN_PARTITION_COLUMN)
                        : readableConfig.getOptional(SCAN_PARTITION_COLUMNS);
        final JdbcScanPartitionStrategy partitionStrategy =
                JdbcScanPartitionStrategy.fromOption(readableConfig.get(SCAN_PARTITION_STRATEGY));
        final JdbcReadOptions.Builder builder =
                JdbcReadOptions.builder()
                        .setPartitionStrategy(partitionStrategy)
                        .setPartitionDiscoveryMode(
                                readableConfig.get(SCAN_PARTITION_DISCOVERY_MODE))
                        .setPartitionDiscoveryBatchSize(
                                readableConfig.get(SCAN_PARTITION_DISCOVERY_BATCH_SIZE))
                        .setPartitionDiscoveryQueueCapacity(
                                readableConfig.get(SCAN_PARTITION_DISCOVERY_QUEUE_CAPACITY));
        if (partitionColumnName.isPresent()) {
            if (readableConfig.getOptional(SCAN_PARTITION_COLUMNS).isPresent()) {
                builder.setPartitionColumnNames(
                        Arrays.stream(partitionColumnName.get().split(",", -1))
                                .map(String::trim)
                                .collect(Collectors.toList()));
            } else {
                builder.setPartitionColumnName(partitionColumnName.get());
            }
            builder.setPartitionAware(readableConfig.get(SCAN_PARTITION_AWARE));
            if (partitionStrategy == JdbcScanPartitionStrategy.DYNAMIC_KEYSET) {
                builder.setPartitionChunkSize(readableConfig.get(SCAN_PARTITION_CHUNK_SIZE))
                        .setPartitionMaxSplits(readableConfig.get(SCAN_PARTITION_MAX_SPLITS))
                        .setPartitionDiscoveryMaxRetries(
                                readableConfig.get(SCAN_PARTITION_DISCOVERY_MAX_RETRIES))
                        .setPartitionDiscoveryRetryBackoff(
                                readableConfig.get(SCAN_PARTITION_DISCOVERY_RETRY_BACKOFF))
                        .setPartitionDiscoveryQueryTimeout(
                                readableConfig.get(SCAN_PARTITION_DISCOVERY_QUERY_TIMEOUT))
                        .setPartitionDiscoveryTotalTimeout(
                                readableConfig.get(SCAN_PARTITION_DISCOVERY_TOTAL_TIMEOUT));
            } else {
                builder.setPartitionLowerBound(readableConfig.get(SCAN_PARTITION_LOWER_BOUND));
                builder.setPartitionUpperBound(readableConfig.get(SCAN_PARTITION_UPPER_BOUND));
                builder.setNumPartitions(readableConfig.get(SCAN_PARTITION_NUM));
            }
        }
        readableConfig.getOptional(SCAN_FETCH_SIZE).ifPresent(builder::setFetchSize);
        builder.setAutoCommit(readableConfig.get(SCAN_AUTO_COMMIT));
        builder.setReaderReuseEnabled(readableConfig.get(SCAN_READER_REUSE_ENABLED));
        return builder.build();
    }

    private JdbcExecutionOptions getJdbcExecutionOptions(ReadableConfig config) {
        final JdbcExecutionOptions.Builder builder = new JdbcExecutionOptions.Builder();
        builder.withBatchSize(config.get(SINK_BUFFER_FLUSH_MAX_ROWS));
        builder.withBatchIntervalMs(config.get(SINK_BUFFER_FLUSH_INTERVAL).toMillis());
        builder.withMaxRetries(config.get(SINK_MAX_RETRIES));
        return builder.build();
    }

    private JdbcDmlOptions getJdbcDmlOptions(
            InternalJdbcConnectionOptions jdbcOptions, DataType dataType, int[] primaryKeyIndexes) {

        String[] keyFields =
                Arrays.stream(primaryKeyIndexes)
                        .mapToObj(i -> DataType.getFieldNames(dataType).get(i))
                        .toArray(String[]::new);

        return JdbcDmlOptions.builder()
                .withTableName(jdbcOptions.getTableName())
                .withDialect(jdbcOptions.getDialect())
                .withFieldNames(DataType.getFieldNames(dataType).toArray(new String[0]))
                .withKeyFields(keyFields.length > 0 ? keyFields : null)
                .build();
    }

    @Nullable
    private LookupCache getLookupCache(ReadableConfig tableOptions) {
        LookupCache cache = null;
        // Legacy cache options
        if (tableOptions.get(LOOKUP_CACHE_MAX_ROWS) > 0
                && tableOptions.get(LOOKUP_CACHE_TTL).compareTo(Duration.ZERO) > 0) {
            cache =
                    DefaultLookupCache.newBuilder()
                            .maximumSize(tableOptions.get(LOOKUP_CACHE_MAX_ROWS))
                            .expireAfterWrite(tableOptions.get(LOOKUP_CACHE_TTL))
                            .cacheMissingKey(tableOptions.get(LOOKUP_CACHE_MISSING_KEY))
                            .build();
        }
        if (tableOptions
                .get(LookupOptions.CACHE_TYPE)
                .equals(LookupOptions.LookupCacheType.PARTIAL)) {
            cache = DefaultLookupCache.fromConfig(tableOptions);
        }
        return cache;
    }

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> requiredOptions = new HashSet<>();
        requiredOptions.add(URL);
        requiredOptions.add(TABLE_NAME);
        return requiredOptions;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> optionalOptions = new HashSet<>();
        optionalOptions.add(DRIVER);
        optionalOptions.add(COMPATIBLE_MODE);
        optionalOptions.add(USERNAME);
        optionalOptions.add(PASSWORD);
        optionalOptions.add(SCAN_PARTITION_STRATEGY);
        optionalOptions.add(SCAN_PARTITION_COLUMN);
        optionalOptions.add(SCAN_PARTITION_COLUMNS);
        optionalOptions.add(SCAN_PARTITION_AWARE);
        optionalOptions.add(SCAN_PARTITION_CHUNK_SIZE);
        optionalOptions.add(SCAN_PARTITION_MAX_SPLITS);
        optionalOptions.add(SCAN_PARTITION_DISCOVERY_MAX_RETRIES);
        optionalOptions.add(SCAN_PARTITION_DISCOVERY_RETRY_BACKOFF);
        optionalOptions.add(SCAN_PARTITION_DISCOVERY_QUERY_TIMEOUT);
        optionalOptions.add(SCAN_PARTITION_DISCOVERY_TOTAL_TIMEOUT);
        optionalOptions.add(SCAN_PARTITION_DISCOVERY_MODE);
        optionalOptions.add(SCAN_PARTITION_DISCOVERY_BATCH_SIZE);
        optionalOptions.add(SCAN_PARTITION_DISCOVERY_QUEUE_CAPACITY);
        optionalOptions.add(SCAN_PARTITION_LOWER_BOUND);
        optionalOptions.add(SCAN_PARTITION_UPPER_BOUND);
        optionalOptions.add(SCAN_PARTITION_NUM);
        optionalOptions.add(SCAN_FETCH_SIZE);
        optionalOptions.add(SCAN_AUTO_COMMIT);
        optionalOptions.add(SCAN_READER_REUSE_ENABLED);
        optionalOptions.add(LOOKUP_CACHE_MAX_ROWS);
        optionalOptions.add(LOOKUP_CACHE_TTL);
        optionalOptions.add(LOOKUP_MAX_RETRIES);
        optionalOptions.add(LOOKUP_CACHE_MISSING_KEY);
        optionalOptions.add(SINK_BUFFER_FLUSH_MAX_ROWS);
        optionalOptions.add(SINK_BUFFER_FLUSH_INTERVAL);
        optionalOptions.add(SINK_MAX_RETRIES);
        optionalOptions.add(SINK_PARALLELISM);
        optionalOptions.add(MAX_RETRY_TIMEOUT);
        optionalOptions.add(LookupOptions.CACHE_TYPE);
        optionalOptions.add(LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_ACCESS);
        optionalOptions.add(LookupOptions.PARTIAL_CACHE_EXPIRE_AFTER_WRITE);
        optionalOptions.add(LookupOptions.PARTIAL_CACHE_MAX_ROWS);
        optionalOptions.add(LookupOptions.PARTIAL_CACHE_CACHE_MISSING_KEY);
        optionalOptions.add(LookupOptions.MAX_RETRIES);
        optionalOptions.add(FILTER_HANDLING_POLICY);
        return optionalOptions;
    }

    @Override
    public Set<ConfigOption<?>> forwardOptions() {
        return Stream.of(
                        URL,
                        TABLE_NAME,
                        USERNAME,
                        PASSWORD,
                        DRIVER,
                        COMPATIBLE_MODE,
                        SINK_BUFFER_FLUSH_MAX_ROWS,
                        SINK_BUFFER_FLUSH_INTERVAL,
                        SINK_MAX_RETRIES,
                        MAX_RETRY_TIMEOUT,
                        SCAN_FETCH_SIZE,
                        SCAN_AUTO_COMMIT,
                        SCAN_READER_REUSE_ENABLED)
                .collect(Collectors.toSet());
    }

    private void validateConfigOptions(ReadableConfig config, ClassLoader classLoader) {
        String jdbcUrl = config.get(URL);
        JdbcFactoryLoader.loadDialect(jdbcUrl, classLoader, config.get(COMPATIBLE_MODE));

        checkAllOrNone(config, new ConfigOption[] {USERNAME, PASSWORD});

        JdbcScanPartitionStrategy partitionStrategy =
                JdbcScanPartitionStrategy.fromOption(config.get(SCAN_PARTITION_STRATEGY));
        String aware = config.get(SCAN_PARTITION_AWARE);
        String discoveryMode = config.get(SCAN_PARTITION_DISCOVERY_MODE);
        if (!"all".equals(discoveryMode) && !"incremental".equals(discoveryMode)) {
            throw new IllegalArgumentException(
                    "scan.partition.discovery.mode must be all or incremental.");
        }
        int discoveryBatch = config.get(SCAN_PARTITION_DISCOVERY_BATCH_SIZE);
        int queueCapacity = config.get(SCAN_PARTITION_DISCOVERY_QUEUE_CAPACITY);
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException(
                    "scan.partition.discovery.queue-capacity must be greater than zero.");
        }
        if (discoveryBatch <= 0 || discoveryBatch > queueCapacity) {
            throw new IllegalArgumentException(
                    "scan.partition.discovery.batch-size must be positive and <= queue-capacity.");
        }
        if ("incremental".equals(discoveryMode)) {
            if (partitionStrategy != JdbcScanPartitionStrategy.DYNAMIC_KEYSET) {
                throw new IllegalArgumentException(
                        "incremental discovery requires dynamic-keyset.");
            }
            if (config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()) {
                throw new IllegalArgumentException(
                        "incremental discovery requires a single scan.partition.column.");
            }
            if (!"none".equals(aware)) {
                throw new IllegalArgumentException(
                        "incremental discovery requires scan.partition.aware=none.");
            }
        }

        if (!"none".equals(aware) && !"oceanbase".equals(aware)) {
            throw new IllegalArgumentException("scan.partition.aware must be none or oceanbase.");
        }
        if (config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()
                && config.getOptional(SCAN_PARTITION_COLUMN).isPresent()) {
            throw new IllegalArgumentException(
                    "scan.partition.column and scan.partition.columns are mutually exclusive.");
        }
        if (partitionStrategy != JdbcScanPartitionStrategy.DYNAMIC_KEYSET
                && (config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()
                        || !"none".equals(aware))) {
            throw new IllegalArgumentException(
                    "scan.partition.columns and scan.partition.aware require dynamic-keyset.");
        }
        if (partitionStrategy == JdbcScanPartitionStrategy.DYNAMIC_KEYSET) {
            if ((!config.getOptional(SCAN_PARTITION_COLUMN).isPresent()
                            && !config.getOptional(SCAN_PARTITION_COLUMNS).isPresent())
                    || !config.getOptional(SCAN_PARTITION_CHUNK_SIZE).isPresent()) {
                throw new IllegalArgumentException(
                        "The dynamic-keyset strategy requires scan.partition.column and "
                                + "scan.partition.chunk-size.");
            }
            if (config.getOptional(SCAN_PARTITION_NUM).isPresent()
                    || config.getOptional(SCAN_PARTITION_LOWER_BOUND).isPresent()
                    || config.getOptional(SCAN_PARTITION_UPPER_BOUND).isPresent()) {
                throw new IllegalArgumentException(
                        "The dynamic-keyset strategy must not be combined with "
                                + "scan.partition.num, scan.partition.lower-bound or "
                                + "scan.partition.upper-bound.");
            }
            if (config.get(SCAN_PARTITION_CHUNK_SIZE) <= 0) {
                throw new IllegalArgumentException(
                        "scan.partition.chunk-size must be greater than zero.");
            }
            if (config.get(SCAN_PARTITION_MAX_SPLITS) <= 0) {
                throw new IllegalArgumentException(
                        "scan.partition.max-splits must be greater than zero.");
            }
            if (config.get(SCAN_PARTITION_DISCOVERY_MAX_RETRIES) < 0) {
                throw new IllegalArgumentException(
                        "scan.partition.discovery.max-retries must not be negative.");
            }
            if (config.get(SCAN_PARTITION_DISCOVERY_RETRY_BACKOFF).isNegative()) {
                throw new IllegalArgumentException(
                        "scan.partition.discovery.retry-backoff must not be negative.");
            }
            if (config.get(SCAN_PARTITION_DISCOVERY_QUERY_TIMEOUT).isZero()
                    || config.get(SCAN_PARTITION_DISCOVERY_QUERY_TIMEOUT).isNegative()) {
                throw new IllegalArgumentException(
                        "scan.partition.discovery.query-timeout must be greater than zero.");
            }
            if (config.get(SCAN_PARTITION_DISCOVERY_TOTAL_TIMEOUT).isZero()
                    || config.get(SCAN_PARTITION_DISCOVERY_TOTAL_TIMEOUT).isNegative()) {
                throw new IllegalArgumentException(
                        "scan.partition.discovery.total-timeout must be greater than zero.");
            }
            JdbcDialect dialect =
                    JdbcFactoryLoader.loadDialect(
                            jdbcUrl, classLoader, config.get(COMPATIBLE_MODE));
            boolean optInOceanBase =
                    "OceanBase".equals(dialect.dialectName())
                            && (config.getOptional(SCAN_PARTITION_COLUMNS).isPresent()
                                    || "oceanbase".equals(aware))
                            && (config.get(COMPATIBLE_MODE) == null
                                    || "mysql".equalsIgnoreCase(config.get(COMPATIBLE_MODE)));
            if (!"MySQL".equals(dialect.dialectName()) && !optInOceanBase) {
                throw new IllegalArgumentException(
                        "The dynamic-keyset strategy currently supports only MySQL.");
            }
        } else {
            checkAllOrNone(
                    config,
                    new ConfigOption[] {
                        SCAN_PARTITION_COLUMN,
                        SCAN_PARTITION_NUM,
                        SCAN_PARTITION_LOWER_BOUND,
                        SCAN_PARTITION_UPPER_BOUND
                    });
            if (config.getOptional(SCAN_PARTITION_CHUNK_SIZE).isPresent()) {
                throw new IllegalArgumentException(
                        "scan.partition.chunk-size is only valid with dynamic-keyset strategy.");
            }
            if (config.getOptional(SCAN_PARTITION_LOWER_BOUND).isPresent()
                    && config.getOptional(SCAN_PARTITION_UPPER_BOUND).isPresent()) {
                long lowerBound = config.get(SCAN_PARTITION_LOWER_BOUND);
                long upperBound = config.get(SCAN_PARTITION_UPPER_BOUND);
                if (lowerBound > upperBound) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "'%s'='%s' must not be larger than '%s'='%s'.",
                                    SCAN_PARTITION_LOWER_BOUND.key(),
                                    lowerBound,
                                    SCAN_PARTITION_UPPER_BOUND.key(),
                                    upperBound));
                }
            }
        }

        checkAllOrNone(config, new ConfigOption[] {LOOKUP_CACHE_MAX_ROWS, LOOKUP_CACHE_TTL});

        if (config.get(LOOKUP_MAX_RETRIES) < 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "The value of '%s' option shouldn't be negative, but is %s.",
                            LOOKUP_MAX_RETRIES.key(), config.get(LOOKUP_MAX_RETRIES)));
        }

        if (config.get(SINK_MAX_RETRIES) < 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "The value of '%s' option shouldn't be negative, but is %s.",
                            SINK_MAX_RETRIES.key(), config.get(SINK_MAX_RETRIES)));
        }

        if (config.get(MAX_RETRY_TIMEOUT).getSeconds() <= 0) {
            throw new IllegalArgumentException(
                    String.format(
                            "The value of '%s' option must be in second granularity and shouldn't be smaller than 1 second, but is %s.",
                            MAX_RETRY_TIMEOUT.key(),
                            config.get(
                                    ConfigOptions.key(MAX_RETRY_TIMEOUT.key())
                                            .stringType()
                                            .noDefaultValue())));
        }
    }

    private void checkAllOrNone(ReadableConfig config, ConfigOption<?>[] configOptions) {
        int presentCount = 0;
        for (ConfigOption configOption : configOptions) {
            if (config.getOptional(configOption).isPresent()) {
                presentCount++;
            }
        }
        String[] propertyNames =
                Arrays.stream(configOptions).map(ConfigOption::key).toArray(String[]::new);
        Preconditions.checkArgument(
                configOptions.length == presentCount || presentCount == 0,
                "Either all or none of the following options should be provided:\n"
                        + String.join("\n", propertyNames));
    }
}

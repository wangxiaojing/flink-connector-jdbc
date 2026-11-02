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
import org.apache.flink.connector.jdbc.datasource.connections.SimpleJdbcConnectionProvider;
import org.apache.flink.connector.jdbc.internal.options.InternalJdbcConnectionOptions;
import org.apache.flink.connector.jdbc.internal.options.JdbcReadOptions;
import org.apache.flink.connector.jdbc.split.JdbcParameterValuesProvider;
import org.apache.flink.core.io.InputSplit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/** Separate opt-in execution path; the legacy scalar provider remains unchanged. */
final class JdbcPartitionedKeysetProvider implements JdbcParameterValuesProvider {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(JdbcPartitionedKeysetProvider.class);
    private final InternalJdbcConnectionOptions connectionOptions;
    private final JdbcReadOptions options;
    private final JdbcDynamicKeysetSqlBuilder sql;
    private final List<String> projection;
    private final Serializable[] filters;

    JdbcPartitionedKeysetProvider(
            InternalJdbcConnectionOptions connectionOptions,
            JdbcReadOptions options,
            List<String> projection,
            List<String> predicates,
            Serializable[] filters) {
        this.connectionOptions = connectionOptions;
        this.options = options;
        this.sql =
                new JdbcDynamicKeysetSqlBuilder(
                        connectionOptions.getDialect(),
                        connectionOptions.getTableName(),
                        options.getPartitionColumnNames(),
                        predicates);
        this.projection =
                projection.stream()
                        .map(connectionOptions.getDialect()::quoteIdentifier)
                        .collect(Collectors.toList());
        this.filters = filters.clone();
    }

    @Override
    public Serializable[][] getParameterValues() {
        throw new UnsupportedOperationException(
                "Partition-aware keyset scans require query-bearing splits.");
    }

    InputSplit[] createInputSplits() {
        JdbcConnectionProvider provider = new SimpleJdbcConnectionProvider(connectionOptions);
        try (Session session = new Session(provider)) {
            return discover(session);
        } catch (SQLException | ClassNotFoundException e) {
            throw new IllegalStateException(
                    "Failed to discover partition-aware JDBC keyset splits.", e);
        }
    }

    InputSplit[] discover(Session session) throws SQLException, ClassNotFoundException {
        try {
            InputSplit[] result = discoverSplits(session);
            session.logSummary("completed", null);
            return result;
        } catch (SQLException | ClassNotFoundException | RuntimeException failure) {
            session.logSummary("failed", failure);
            throw failure;
        }
    }

    private InputSplit[] discoverSplits(Session session)
            throws SQLException, ClassNotFoundException {
        LOG.info(
                "Starting JDBC keyset discovery: table={}, columns={}, aware={}, chunkSize={}, maxSplits={}.",
                connectionOptions.getTableName(),
                options.getPartitionColumnNames(),
                options.getPartitionAware(),
                options.getPartitionChunkSize().get(),
                options.getPartitionMaxSplits());
        List<String> partitions =
                "oceanbase".equals(options.getPartitionAware())
                        ? discoverPartitions(session)
                        : Collections.singletonList(null);
        List<JdbcKeysetInputSplit> discovered = new ArrayList<>();
        session.partitionCount = partitions.size();
        for (String partition : partitions) {
            session.partitionIndex++;
            session.partition = partition;
            long partitionStarted = System.nanoTime();
            int initialSplits = discovered.size();
            long initialQueries = session.queryCount;
            long initialFallbacks = session.fallbackCount;
            session.logProgress("partition-start");
            Serializable[] start = session.query(sql.first(partition), filters, this::readKey);
            while (start != null) {
                Serializable[] cursor = start;
                Candidate candidate =
                        session.query(
                                sql.boundary(partition, options.getPartitionChunkSize().get()),
                                sql.boundaryParameters(cursor, filters),
                                rs -> {
                                    if (!rs.next()) {
                                        return null;
                                    }
                                    Serializable[] values = readCurrentKey(rs);
                                    return new Candidate(values, rs.getBoolean(values.length + 1));
                                });
                Serializable[] end = candidate == null ? null : candidate.values;
                if (candidate != null && !candidate.advanced) {
                    session.fallbackCount++;
                    if (session.fallbackCount == initialFallbacks + 1) {
                        LOG.warn(
                                "JDBC keyset duplicate tuple group exceeds chunkSize={} in partition={}; keeping the group in one split.",
                                options.getPartitionChunkSize().get(),
                                partition);
                    }
                    end =
                            session.query(
                                    sql.nextDistinct(partition),
                                    JdbcDynamicKeysetSqlBuilder.concat(filters, cursor),
                                    this::readKey);
                    LOG.debug("Dynamic JDBC next-distinct fallback for partition {}.", partition);
                }
                if (discovered.size() >= options.getPartitionMaxSplits()) {
                    throw new IllegalStateException(
                            "Exceeded scan.partition.max-splits="
                                    + options.getPartitionMaxSplits()
                                    + "; increase scan.partition.chunk-size or scan.partition.max-splits.");
                }
                discovered.add(
                        new JdbcKeysetInputSplit(
                                discovered.size(),
                                0,
                                sql.data(partition, projection),
                                partition,
                                sql.dataParameters(start, end, filters)));
                session.splitCount = discovered.size();
                session.maybeLogProgress();
                if (end == null) {
                    break;
                }
                start = end;
            }
            session.closeStatements();
            LOG.info(
                    "Finished JDBC keyset partition: partition={}, position={}/{}, splits={}, queries={}, nextDistinct={}, elapsedMs={}.",
                    partition,
                    session.partitionIndex,
                    session.partitionCount,
                    discovered.size() - initialSplits,
                    session.queryCount - initialQueries,
                    session.fallbackCount - initialFallbacks,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - partitionStarted));
        }
        InputSplit[] result = new InputSplit[discovered.size()];
        for (int i = 0; i < result.length; i++) {
            JdbcKeysetInputSplit split = discovered.get(i);
            result[i] =
                    new JdbcKeysetInputSplit(
                            i,
                            result.length,
                            split.getQuery(),
                            split.getPartition(),
                            split.getParameters());
        }
        LOG.info(
                "Discovered {} JDBC keyset splits across {} partition scopes for columns {}.",
                result.length,
                partitions.size(),
                options.getPartitionColumnNames());
        return result;
    }

    private List<String> discoverPartitions(Session session)
            throws SQLException, ClassNotFoundException {
        String version =
                session.query(
                        "SELECT VERSION(), @@version_comment",
                        new Serializable[0],
                        rs -> {
                            if (!rs.next()) {
                                throw new SQLException("No database version returned.");
                            }
                            return rs.getString(1) + "|" + rs.getString(2);
                        });
        Matcher matcher =
                Pattern.compile("OceanBase(?:_CE)?[- ]v?(\\d+)\\.(\\d+)", Pattern.CASE_INSENSITIVE)
                        .matcher(version);
        boolean matched = matcher.find();
        if (!matched && version.toLowerCase(java.util.Locale.ROOT).contains("oceanbase")) {
            matcher = Pattern.compile("^(\\d+)\\.(\\d+)").matcher(version);
            matched = matcher.find();
        }
        if (!matched
                || Integer.parseInt(matcher.group(1)) < 3
                || (Integer.parseInt(matcher.group(1)) == 3
                        && Integer.parseInt(matcher.group(2)) < 1)) {
            throw new SQLException(
                    "scan.partition.aware=oceanbase requires OceanBase 3.1+ MySQL mode; version="
                            + version);
        }
        String query =
                "SELECT PARTITION_NAME, SUBPARTITION_NAME FROM information_schema.PARTITIONS"
                        + " WHERE TABLE_SCHEMA = DATABASE()"
                        + " AND TABLE_NAME = ? ORDER BY PARTITION_ORDINAL_POSITION, SUBPARTITION_ORDINAL_POSITION";
        Serializable[] params = new Serializable[] {connectionOptions.getTableName()};
        return session.query(
                query,
                params,
                rs -> {
                    List<String> partitions = new ArrayList<>();
                    while (rs.next()) {
                        if (rs.getString(2) != null) {
                            throw new SQLException(
                                    "OceanBase subpartitioned tables are not supported by aware mode yet.");
                        }
                        partitions.add(rs.getString(1));
                    }
                    if (partitions.isEmpty()) {
                        throw new SQLException(
                                "No table partition metadata found; check table name and permissions.");
                    }
                    return partitions;
                });
    }

    private Serializable[] readKey(ResultSet rs) throws SQLException {
        return rs.next() ? readCurrentKey(rs) : null;
    }

    private Serializable[] readCurrentKey(ResultSet rs) throws SQLException {
        Serializable[] result = new Serializable[options.getPartitionColumnNames().size()];
        for (int i = 0; i < result.length; i++) {
            Object value = rs.getObject(i + 1);
            if (!(value instanceof Serializable)) {
                throw new SQLException(
                        "Null or non-serializable boundary for "
                                + options.getPartitionColumnNames().get(i));
            }
            result[i] = (Serializable) value;
        }
        return result;
    }

    private static final class Candidate {
        private final Serializable[] values;
        private final boolean advanced;

        private Candidate(Serializable[] values, boolean advanced) {
            this.values = values;
            this.advanced = advanced;
        }
    }

    @FunctionalInterface
    interface ResultReader<T> {
        T read(ResultSet rs) throws SQLException;
    }

    /**
     * Owns one connection and reusable statements; timeout budget spans all physical partitions.
     */
    final class Session implements AutoCloseable {
        private final JdbcConnectionProvider provider;
        private final long started = System.nanoTime();
        private final Map<String, PreparedStatement> statements = new HashMap<>();
        private long queryCount;
        private long retryCount;
        private long reconnectCount;
        private long fallbackCount;
        private int splitCount;
        private int partitionCount;
        private int partitionIndex;
        private String partition;
        private long lastProgress = started;
        private int lastProgressSplits;

        Session(JdbcConnectionProvider provider) {
            this.provider = provider;
        }

        private void maybeLogProgress() {
            if (splitCount - lastProgressSplits >= 1000
                    || System.nanoTime() - lastProgress >= TimeUnit.SECONDS.toNanos(30)) {
                logProgress("progress");
            }
        }

        private void logProgress(String phase) {
            LOG.info(
                    "JDBC keyset discovery {}: table={}, partition={}, position={}/{}, splits={}, queries={}, nextDistinct={}, retries={}, reconnects={}, elapsedMs={}.",
                    phase,
                    connectionOptions.getTableName(),
                    partition,
                    partitionIndex,
                    partitionCount,
                    splitCount,
                    queryCount,
                    fallbackCount,
                    retryCount,
                    reconnectCount,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
            lastProgress = System.nanoTime();
            lastProgressSplits = splitCount;
        }

        private void logSummary(String status, Throwable failure) {
            LOG.info(
                    "JDBC keyset discovery summary: status={}, table={}, partition={}, splits={}, queries={}, nextDistinct={}, retries={}, reconnects={}, elapsedMs={}, failureType={}.",
                    status,
                    connectionOptions.getTableName(),
                    partition,
                    splitCount,
                    queryCount,
                    fallbackCount,
                    retryCount,
                    reconnectCount,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                    failure == null ? "none" : failure.getClass().getSimpleName());
        }

        private long remaining() throws SQLTimeoutException {
            long remaining =
                    options.getPartitionDiscoveryTotalTimeout().toNanos()
                            - (System.nanoTime() - started);
            if (remaining <= 0) {
                throw new SQLTimeoutException("Exceeded scan.partition.discovery.total-timeout.");
            }
            return remaining;
        }

        <T> T query(String query, Serializable[] params, ResultReader<T> reader)
                throws SQLException, ClassNotFoundException {
            for (int attempt = 0; ; attempt++) {
                remaining();
                try {
                    PreparedStatement statement = statements.get(query);
                    if (statement == null) {
                        Connection connection = provider.getOrEstablishConnection();
                        statement = connection.prepareStatement(query);
                        statements.put(query, statement);
                    }
                    statement.clearParameters();
                    for (int i = 0; i < params.length; i++) {
                        Object value = params[i];
                        statement.setObject(
                                i + 1,
                                value instanceof BigInteger
                                        ? new BigDecimal((BigInteger) value)
                                        : value);
                    }
                    long nanos =
                            Math.min(
                                    remaining(),
                                    options.getPartitionDiscoveryQueryTimeout().toNanos());
                    statement.setQueryTimeout(
                            (int)
                                    Math.min(
                                            Integer.MAX_VALUE,
                                            Math.max(
                                                    1,
                                                    TimeUnit.NANOSECONDS.toSeconds(nanos)
                                                            + (nanos % 1_000_000_000 == 0
                                                                    ? 0
                                                                    : 1))));
                    T result;
                    queryCount++;
                    maybeLogProgress();
                    try (ResultSet rs = statement.executeQuery()) {
                        result = reader.read(rs);
                    }
                    remaining();
                    return result;
                } catch (SQLException e) {
                    boolean reconnect = isConnectionFailure(e);
                    if (attempt >= options.getPartitionDiscoveryMaxRetries()
                            || (!reconnect && !isTransientFailure(e))) {
                        throw e;
                    }
                    if (reconnect) {
                        reconnectCount++;
                        closeStatements();
                        provider.closeConnection();
                    }
                    retryCount++;
                    LOG.warn(
                            "JDBC keyset discovery retry {}/{}; reconnect={}, partition={}, sqlState={}, errorCode={}.",
                            attempt + 1,
                            options.getPartitionDiscoveryMaxRetries(),
                            reconnect,
                            partition,
                            e.getSQLState(),
                            e.getErrorCode());
                    long delay = options.getPartitionDiscoveryRetryBackoff().toNanos();
                    if (delay >= remaining()) {
                        throw new SQLTimeoutException(
                                "Retry exceeds scan.partition.discovery.total-timeout.", e);
                    }
                    try {
                        TimeUnit.NANOSECONDS.sleep(delay);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new SQLException("Interrupted during discovery retry.", interrupted);
                    }
                }
            }
        }

        private void closeStatements() {
            for (PreparedStatement statement : statements.values()) {
                try {
                    statement.close();
                } catch (SQLException e) {
                    LOG.debug("Failed to close discovery statement.", e);
                }
            }
            statements.clear();
        }

        @Override
        public void close() {
            closeStatements();
            provider.closeConnection();
        }
    }

    private static boolean isConnectionFailure(SQLException e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException) {
                for (SQLException next = (SQLException) cause;
                        next != null;
                        next = next.getNextException()) {
                    if (next instanceof SQLRecoverableException
                            || next instanceof java.sql.SQLTransientConnectionException
                            || next instanceof java.sql.SQLNonTransientConnectionException
                            || (next.getSQLState() != null
                                    && next.getSQLState().startsWith("08"))) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static boolean isTransientFailure(SQLException e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException) {
                for (SQLException next = (SQLException) cause;
                        next != null;
                        next = next.getNextException()) {
                    String state = next.getSQLState();
                    if (next instanceof SQLTransientException
                            || (state != null && state.startsWith("40"))
                            || "HYT00".equals(state)
                            || "HYT01".equals(state)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }
}

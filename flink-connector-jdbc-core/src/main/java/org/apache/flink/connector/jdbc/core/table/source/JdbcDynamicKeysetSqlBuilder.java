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

import org.apache.flink.connector.jdbc.core.database.dialect.JdbcDialect;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/** SQL and parameter ordering for the opt-in keyset scan path. */
final class JdbcDynamicKeysetSqlBuilder implements Serializable {
    private static final long serialVersionUID = 1L;
    private final String table;
    private final List<String> keys;
    private final String filters;

    JdbcDynamicKeysetSqlBuilder(
            JdbcDialect dialect, String tableName, List<String> columns, List<String> predicates) {
        if (tableName.trim().isEmpty()
                || tableName.contains(".")
                || tableName.contains("`")
                || tableName.contains("\"")) {
            throw new IllegalArgumentException(
                    "Keyset scans require an unqualified, unquoted table-name; select the database in the JDBC URL.");
        }
        this.table = dialect.quoteIdentifier(tableName);
        this.keys = columns.stream().map(dialect::quoteIdentifier).collect(Collectors.toList());
        this.filters =
                predicates.stream().map(p -> "(" + p + ")").collect(Collectors.joining(" AND "));
    }

    String from(String partition) {
        // Partition names come from database metadata, never from SQL parameter values.
        return table
                + (partition == null ? "" : " PARTITION (`" + partition.replace("`", "``") + "`)");
    }

    private String tuple(List<String> expressions) {
        return expressions.size() == 1
                ? expressions.get(0)
                : "(" + String.join(", ", expressions) + ")";
    }

    private String placeholders() {
        return tuple(Collections.nCopies(keys.size(), "?"));
    }

    private String where(String range) {
        List<String> predicates = new ArrayList<>();
        if (!filters.isEmpty()) {
            predicates.add(filters);
        }
        if (range != null) {
            predicates.add(range);
        }
        return predicates.isEmpty() ? "" : " WHERE " + String.join(" AND ", predicates);
    }

    String first(String partition) {
        return "SELECT "
                + String.join(", ", keys)
                + " FROM "
                + from(partition)
                + where(null)
                + " ORDER BY "
                + String.join(", ", keys)
                + " LIMIT 1";
    }

    String boundary(String partition, int chunkSize) {
        // The extra result column compares the candidate with the cursor in database collation.
        return "SELECT "
                + String.join(", ", keys)
                + ", "
                + tuple(keys)
                + " > "
                + placeholders()
                + " FROM "
                + from(partition)
                + where(tuple(keys) + " >= " + placeholders())
                + " ORDER BY "
                + String.join(", ", keys)
                + " LIMIT "
                + chunkSize
                + ", 1";
    }

    String nextDistinct(String partition) {
        return "SELECT "
                + String.join(", ", keys)
                + " FROM "
                + from(partition)
                + where(tuple(keys) + " > " + placeholders())
                + " ORDER BY "
                + String.join(", ", keys)
                + " LIMIT 1";
    }

    String range() {
        return tuple(keys)
                + " >= "
                + placeholders()
                + " AND (? IS NULL OR "
                + tuple(keys)
                + " < "
                + placeholders()
                + ")";
    }

    String data(String partition, List<String> projection) {
        return "SELECT "
                + String.join(", ", projection)
                + " FROM "
                + from(partition)
                + " WHERE ("
                + range()
                + ")"
                + (filters.isEmpty() ? "" : " AND " + filters);
    }

    Serializable[] boundaryParameters(Serializable[] cursor, Serializable[] filters) {
        return concat(cursor, filters, cursor);
    }

    Serializable[] dataParameters(
            Serializable[] lower, Serializable[] upper, Serializable[] filters) {
        Serializable[] end = upper == null ? new Serializable[keys.size()] : upper;
        return concat(lower, new Serializable[] {end[0]}, end, filters);
    }

    static Serializable[] concat(Serializable[]... arrays) {
        List<Serializable> result = new ArrayList<>();
        for (Serializable[] array : arrays) {
            Collections.addAll(result, array);
        }
        return result.toArray(new Serializable[0]);
    }
}

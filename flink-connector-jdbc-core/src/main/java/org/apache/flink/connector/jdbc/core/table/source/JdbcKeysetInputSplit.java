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

import org.apache.flink.core.io.GenericInputSplit;

import java.io.Serializable;

/** Opt-in split carrying a partition-specific query and flat JDBC parameters. */
final class JdbcKeysetInputSplit extends GenericInputSplit {
    private static final long serialVersionUID = 1L;
    private final String query;
    private final String partition;
    private final Serializable[] parameters;

    JdbcKeysetInputSplit(
            int number, int total, String query, String partition, Serializable[] parameters) {
        super(number, total);
        this.query = query;
        this.partition = partition;
        this.parameters = parameters.clone();
    }

    String getQuery() {
        return query;
    }

    String getPartition() {
        return partition;
    }

    Serializable[] getParameters() {
        return parameters.clone();
    }
}

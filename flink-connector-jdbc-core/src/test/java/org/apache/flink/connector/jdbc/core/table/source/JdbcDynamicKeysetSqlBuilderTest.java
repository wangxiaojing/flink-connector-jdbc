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

import org.apache.flink.connector.jdbc.derby.database.dialect.DerbyDialect;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcDynamicKeysetSqlBuilderTest {
    @Test
    void laysOutCompositeBoundaryAndRangeParameters() {
        JdbcDynamicKeysetSqlBuilder sql =
                new JdbcDynamicKeysetSqlBuilder(
                        new DerbyDialect(),
                        "ORDERS",
                        Arrays.asList("ID", "CODE"),
                        Arrays.asList("STATUS = ?", "TENANT = ?"));
        Serializable[] cursor = {1L, "a"};
        Serializable[] filters = {7, "tenant"};
        assertThat(sql.boundaryParameters(cursor, filters))
                .containsExactly(1L, "a", 7, "tenant", 1L, "a");
        assertThat(sql.boundary("p0", 2))
                .isEqualTo(
                        "SELECT ID, CODE, (ID, CODE) > (?, ?) FROM ORDERS PARTITION (`p0`) WHERE (STATUS = ?) AND (TENANT = ?) AND (ID, CODE) >= (?, ?) ORDER BY ID, CODE LIMIT 2, 1");
        assertThat(sql.dataParameters(cursor, new Serializable[] {99L, "z"}, filters))
                .containsExactly(1L, "a", 99L, 99L, "z", 7, "tenant");
        assertThat(sql.dataParameters(cursor, null, filters))
                .containsExactly(1L, "a", null, null, null, 7, "tenant");
        assertThat(sql.from("p`0")).endsWith("PARTITION (`p``0`)");
    }

    @Test
    void retainsScalarRangeShapeInAwareModeAndRejectsInvalidTableNames() {
        JdbcDynamicKeysetSqlBuilder scalar =
                new JdbcDynamicKeysetSqlBuilder(
                        new DerbyDialect(),
                        "ORDERS",
                        Collections.singletonList("ID"),
                        Collections.emptyList());
        assertThat(scalar.range()).isEqualTo("ID >= ? AND (? IS NULL OR ID < ?)");
        assertThat(scalar.dataParameters(new Serializable[] {1L}, null, new Serializable[0]))
                .containsExactly(1L, null, null);
        for (String table : Arrays.asList("app.orders", "`orders`", "\"orders\"", " ")) {
            assertThatThrownBy(
                            () ->
                                    new JdbcDynamicKeysetSqlBuilder(
                                            new DerbyDialect(),
                                            table,
                                            Collections.singletonList("ID"),
                                            Collections.emptyList()))
                    .hasMessageContaining("unqualified, unquoted table-name");
        }
    }
}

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

package org.apache.flink.connector.jdbc.split;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Serializable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CompositeJdbcParameterValuesProvider}. */
class CompositeJdbcParameterValuesProviderTest {

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 128, 109296})
    void generatesEachSideOncePerMerge(int count) {
        Serializable[][] filters = new Serializable[count][0];
        CountingProvider ranges =
                new CountingProvider(
                        count == 0
                                ? new JdbcGenericParameterValuesProvider(new Serializable[0][])
                                : new JdbcNumericBetweenParametersProvider(1, count)
                                        .ofBatchNum(count));
        CountingProvider predicates =
                new CountingProvider(new JdbcGenericParameterValuesProvider(filters));
        CompositeJdbcParameterValuesProvider provider =
                new CompositeJdbcParameterValuesProvider(ranges, predicates);
        ranges.calls = 0;
        predicates.calls = 0;

        for (int invocation = 1; invocation <= 2; invocation++) {
            Serializable[][] actual = provider.getParameterValues();
            assertThat(ranges.calls).isEqualTo(invocation);
            assertThat(predicates.calls).isEqualTo(invocation);
            assertThat(actual.length).isEqualTo(count);
            for (int i = 0; i < count; i++) {
                assertThat(actual[i]).containsExactly((long) i + 1, (long) i + 1);
            }
        }
    }

    @Test
    void preservesRangeBoundariesAndPredicateOrder() {
        Serializable[][] filters = {{"factory", null}, {"factory", null}, {"factory", null}};
        CompositeJdbcParameterValuesProvider provider =
                new CompositeJdbcParameterValuesProvider(
                        new JdbcNumericBetweenParametersProvider(-5, 5).ofBatchNum(3),
                        new JdbcGenericParameterValuesProvider(filters));

        Serializable[][] actual = provider.getParameterValues();
        assertThat(actual.length).isEqualTo(3);
        assertThat(actual[0]).containsExactly(-5L, -2L, "factory", null);
        assertThat(actual[1]).containsExactly(-1L, 2L, "factory", null);
        assertThat(actual[2]).containsExactly(3L, 5L, "factory", null);
        assertThat(filters[0]).containsExactly("factory", null);
    }

    @Test
    void rejectsDifferentPartitionCounts() {
        assertThatThrownBy(
                        () ->
                                new CompositeJdbcParameterValuesProvider(
                                        new JdbcGenericParameterValuesProvider(
                                                new Serializable[1][0]),
                                        new JdbcGenericParameterValuesProvider(
                                                new Serializable[2][0])))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Both JdbcParameterValuesProvider should have the same length.");
    }

    private static class CountingProvider implements JdbcParameterValuesProvider {
        private final JdbcParameterValuesProvider delegate;
        private int calls;

        private CountingProvider(JdbcParameterValuesProvider delegate) {
            this.delegate = delegate;
        }

        @Override
        public Serializable[][] getParameterValues() {
            calls++;
            return delegate.getParameterValues();
        }
    }
}

/*
 * Copyright (C) 2017-2026 HERE Europe B.V.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 * License-Filename: LICENSE
 */

package com.here.xyz.psql.query.helpers;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.here.xyz.psql.query.helpers.HashLeafIdGroups.LeafIds;
import com.here.xyz.psql.query.helpers.HashLeafIdGroups.LeafQuery;
import com.here.xyz.util.Random;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.datasource.DatabaseSettings;
import com.here.xyz.util.runtime.LambdaFunctionRuntime;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;

/**
 * The grouping of the requested ids by the leaf of a hash-partitioned head, and when it keeps one filter over all ids. No database:
 * the grouping query is replaced or fails.
 */
class HashLeafIdGroupsTest {
  private static final Set<String> IDS = new LinkedHashSet<>(List.of("a", "b", "c", "d", "e"));
  //The leaves of IDS: e in 0, b and d in 1, a and c in 3
  private static final Map<String, Integer> REMAINDERS = remainders(3, 1, 3, 1, 0);
  private static final List<List<String>> GROUPS = List.of(List.of("e"), List.of("b", "d"), List.of("a", "c"));

  static {
    new LambdaFunctionRuntime(new SimulatedContext("localLambda", null),
        HashLeafIdGroupsTest.class.getSimpleName() + "_" + Random.randomAlpha(4));
  }

  @Test
  void idsAreGroupedByTheLeafThatHoldsThem() {
    //No leaf: the head is not hash-partitioned
    assertNull(HashLeafIdGroups.groups(IDS, 0, Map.of()));
    //All ids in one leaf
    assertNull(HashLeafIdGroups.groups(IDS, 16, remainders(7, 7, 7, 7, 7)));
    //An id without a leaf
    Map<String, Integer> withoutLeafOfC = new HashMap<>(REMAINDERS);
    withoutLeafOfC.remove("c");
    assertNull(HashLeafIdGroups.groups(IDS, 16, withoutLeafOfC));
    //The groups in the order of the remainders, the ids of each group in the order of the request
    assertEquals(GROUPS, HashLeafIdGroups.groups(IDS, 16, REMAINDERS));
    assertEquals(List.of(List.of("b", "d"), List.of("a", "c", "e")),
        HashLeafIdGroups.groups(IDS, 2, remainders(1, 0, 1, 0, 1)));
  }

  @Test
  void theGroupingQueryGetsTheDistinctIdsInTheOrderOfTheRequest() {
    DataSourceProvider dataSourceProvider = dataSourceProvider(null);
    List<Set<String>> queried = new ArrayList<>();
    List<String> ids = Arrays.asList("a", "b", null, "a", "c", "d", "e", "b");
    assertEquals(GROUPS, HashLeafIdGroups.load(dataSourceProvider, "public", "t", ids, distinctIds -> {
      queried.add(distinctIds);
      return new LeafIds(16, REMAINDERS);
    }));
    assertEquals(List.of(List.copyOf(IDS)), queried.stream().map(List::copyOf).toList());
  }

  @Test
  void onlyHeadsThatAreNotHashedAreCached() {
    DataSourceProvider dataSourceProvider = dataSourceProvider(null);
    AtomicInteger notHashedRuns = new AtomicInteger();
    LeafQuery notHashed = distinctIds -> {
      notHashedRuns.incrementAndGet();
      return new LeafIds(0, Map.of());
    };
    assertNull(HashLeafIdGroups.load(dataSourceProvider, "public", "t", IDS, notHashed));
    assertNull(HashLeafIdGroups.load(dataSourceProvider, "public", "t", IDS, notHashed));
    assertEquals(1, notHashedRuns.get(), "A head that is not hashed is looked up once");
    assertNull(HashLeafIdGroups.load(dataSourceProvider, "other", "t", IDS, notHashed));
    assertEquals(2, notHashedRuns.get(), "The cache is per table");

    AtomicInteger hashedRuns = new AtomicInteger();
    for (int i = 0; i < 2; i++)
      assertEquals(GROUPS, HashLeafIdGroups.load(dataSourceProvider, "public", "hashed", IDS, distinctIds -> {
        hashedRuns.incrementAndGet();
        return new LeafIds(16, REMAINDERS);
      }));
    for (int i = 0; i < 2; i++)
      assertNull(HashLeafIdGroups.load(dataSourceProvider, "public", "oneLeaf", IDS, distinctIds -> {
        hashedRuns.incrementAndGet();
        return new LeafIds(16, remainders(7, 7, 7, 7, 7));
      }));
    assertEquals(4, hashedRuns.get(), "A hashed head is not cached");
  }

  @Test
  void aFailingGroupingQueryKeepsOneFilterAndCachesNothing() {
    AtomicInteger connections = new AtomicInteger();
    DataSource failingReader = (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class[]{DataSource.class},
        (proxy, method, args) -> switch (method.getName()) {
          case "getConnection" -> {
            connections.incrementAndGet();
            throw new SQLException("Connection refused");
          }
          case "toString" -> "failingReader";
          default -> throw new UnsupportedOperationException(method.getName());
        });
    DataSourceProvider dataSourceProvider = dataSourceProvider(failingReader);
    for (int i = 0; i < 2; i++)
      assertNull(HashLeafIdGroups.load(dataSourceProvider, true, "public", "t", IDS));
    assertEquals(2, connections.get(), "The grouping query runs again after it failed");
  }

  @Test
  void idsAreNotGroupedOutsideTheLimitsWithoutTouchingTheDatabase() {
    DataSourceProvider unusable = new DataSourceProvider(null) {
      @Override
      public DataSource getReader() {
        throw new IllegalStateException("The database must not be used");
      }

      @Override
      public DataSource getWriter() {
        throw new IllegalStateException("The database must not be used");
      }

      @Override
      public DatabaseSettings getDatabaseSettings() {
        throw new IllegalStateException("The database must not be used");
      }

      @Override
      public void close() {}
    };
    List<String> tooMany = IntStream.rangeClosed(0, HashLeafIdGroups.MAX_GROUPED_IDS).mapToObj(i -> "id" + i).toList();
    for (List<String> ids : List.of(List.<String>of(), List.of("a"), List.of("a", "a"), tooMany))
      assertNull(HashLeafIdGroups.load(unusable, true, "public", "t", ids), ids.size() + " ids");
  }

  @Test
  void idListFilter() {
    assertEquals("FALSE", HashLeafIdGroups.buildIdListFilter(List.of(), "ids_g0").text());
    SQLQuery filter = HashLeafIdGroups.buildIdListFilter(List.of("x", "y"), "ids_g3");
    assertEquals("id IN (#{ids_g3_0}, #{ids_g3_1})", filter.text());
    assertEquals(Map.of("ids_g3_0", "x", "ids_g3_1", "y"), filter.getNamedParameters());
  }

  private static Map<String, Integer> remainders(int... remainderOfEachId) {
    Map<String, Integer> remainders = new HashMap<>();
    List<String> ids = List.copyOf(IDS);
    for (int i = 0; i < remainderOfEachId.length; i++)
      remainders.put(ids.get(i), remainderOfEachId[i]);
    return remainders;
  }

  /**
   * @param reader The reader, or null for none
   * @return A data source provider of a database of its own, so that tests do not share the cache, without a writer
   */
  private static DataSourceProvider dataSourceProvider(DataSource reader) {
    DatabaseSettings settings = new DatabaseSettings(HashLeafIdGroupsTest.class.getSimpleName())
        .withHost("host-" + Random.randomAlpha(8));
    return new DataSourceProvider(null) {
      @Override
      public DataSource getReader() {
        if (reader == null)
          throw new IllegalStateException("The database must not be used");
        return reader;
      }

      @Override
      public DataSource getWriter() {
        throw new IllegalStateException("The writer must not be used");
      }

      @Override
      public DatabaseSettings getDatabaseSettings() {
        return settings;
      }

      @Override
      public void close() {}
    };
  }
}

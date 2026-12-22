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

import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;

import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.runtime.FunctionRuntime;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import net.jodah.expiringmap.ExpirationPolicy;
import net.jodah.expiringmap.ExpiringMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Groups the ids of a read by ids by the hash partition (leaf) of the head that holds them.
 *
 * <p>PostgreSQL does not split {@code id = ANY(array)} by hash partition: on a hash-partitioned head every leaf that may hold one
 * of the ids is probed with the whole array. A read that filters each group with its own list of ids, one bind parameter per id,
 * looks up each id in its own leaf only. PostgreSQL prunes such a list in a custom plan when planning and in a generic plan when
 * the execution starts.
 *
 * <p>The leaf of an id is computed in the database with {@code satisfies_hash_partition()}, the function of PostgreSQL's own
 * partition constraint, so it cannot disagree with the table. The readers still read the root table per group, so a leaf is
 * never named.
 */
public class HashLeafIdGroups {
  private static final Logger logger = LogManager.getLogger(HashLeafIdGroups.class);
  /**
   * The most ids that are grouped. A grouped read binds one parameter per id, and PostgreSQL's protocol allows 65,535 parameters
   * per statement.
   */
  public static final int MAX_GROUPED_IDS = 10_000;
  /**
   * The tables whose head is not hash-partitioned, so that a read of today's tables runs the grouping query only once every few
   * minutes. A head that becomes hash-partitioned is grouped after the entry expired. Only "not hashed" is stored: a stale entry
   * costs speed, never correctness.
   */
  private static final Map<String, Boolean> NOT_HASHED = ExpiringMap.builder()
      .maxSize(10_000)
      .expirationPolicy(ExpirationPolicy.CREATED)
      .expiration(3, TimeUnit.MINUTES)
      .build();

  private HashLeafIdGroups() {}

  /**
   * @param dataSourceProvider The database of the table
   * @param useReplica Whether to read from the reader, as the calling query does
   * @param schema The schema of the table
   * @param rootTable The root table of the space, whose head is {@code <rootTable>_head}
   * @param ids The requested ids
   * @return The distinct ids grouped by the leaf of the head that holds them, ordered by the leaf's remainder, the ids of each group
   *  in the order of the request; or null if the read keeps one filter over all ids: for fewer than 2 or more than
   *  {@link #MAX_GROUPED_IDS} distinct ids, for a head that is not hash-partitioned, if all ids fall into one leaf, if an id falls
   *  into no leaf, or if the grouping query fails
   */
  public static List<List<String>> load(DataSourceProvider dataSourceProvider, boolean useReplica, String schema, String rootTable,
      Collection<String> ids) {
    return load(dataSourceProvider, schema, rootTable, ids,
        distinctIds -> buildGroupingQuery(schema, rootTable, distinctIds).run(dataSourceProvider, HashLeafIdGroups::readLeafIds,
            useReplica));
  }

  /**
   * {@link #load(DataSourceProvider, boolean, String, String, Collection)} with the grouping query run by {@code leafQuery}
   */
  static List<List<String>> load(DataSourceProvider dataSourceProvider, String schema, String rootTable, Collection<String> ids,
      LeafQuery leafQuery) {
    if (ids == null || ids.size() < 2)
      return null;

    Set<String> distinctIds = new LinkedHashSet<>();
    for (String id : ids) {
      //Today's filter id = ANY(...) matches no null
      if (id != null && distinctIds.add(id) && distinctIds.size() > MAX_GROUPED_IDS)
        return null;
    }
    if (distinctIds.size() < 2)
      return null;

    String cacheKey = dataSourceProvider.getDatabaseSettings().getCacheKey() + "/" + schema + "/" + rootTable;
    if (NOT_HASHED.containsKey(cacheKey))
      return null;

    LeafIds leafIds;
    try {
      leafIds = leafQuery.run(distinctIds);
    }
    catch (SQLException e) {
      logger.warn("{} Could not group the ids by hash partition for the table {}.{}, reading them with one filter.",
          FunctionRuntime.getInstance().getStreamId(), schema, rootTable, e);
      return null;
    }

    if (leafIds.leaves() == 0)
      NOT_HASHED.put(cacheKey, true);
    return groups(distinctIds, leafIds.leaves(), leafIds.remainderOfId());
  }

  /**
   * @param distinctIds The distinct requested ids, in the order of the request
   * @param leaves The number of leaves of the head, 0 if the head is not hash-partitioned
   * @param remainderOfId The remainder of the leaf of each requested id that falls into a leaf
   * @return The ids grouped by remainder as described for {@link #load(DataSourceProvider, boolean, String, String, Collection)},
   *  or null if there is no leaf, if all ids fall into one leaf or if an id falls into no leaf
   */
  static List<List<String>> groups(Set<String> distinctIds, int leaves, Map<String, Integer> remainderOfId) {
    if (leaves == 0)
      return null;

    Map<Integer, List<String>> groups = new TreeMap<>();
    for (String id : distinctIds) {
      Integer remainder = remainderOfId.get(id);
      if (remainder == null)
        //A head that lacks the leaf of this id. The id can still have rows in a history partition, so keep today's filter.
        return null;
      groups.computeIfAbsent(remainder, r -> new ArrayList<>()).add(id);
    }

    return groups.size() < 2 ? null : new ArrayList<>(groups.values());
  }

  private static LeafIds readLeafIds(ResultSet rs) throws SQLException {
    int leaves = 0;
    Map<String, Integer> remainderOfId = new HashMap<>();
    while (rs.next()) {
      leaves++;
      int remainder = rs.getInt("remainder");
      Array leafIdArray = rs.getArray("ids");
      if (leafIdArray != null)
        for (String id : (String[]) leafIdArray.getArray())
          remainderOfId.putIfAbsent(id, remainder);
    }
    return new LeafIds(leaves, remainderOfId);
  }

  /**
   * @return One row per leaf of the head, ordered by remainder, with the requested ids that fall into it (NULL for none); no row if
   *  the head is not hash-partitioned or does not exist
   */
  static SQLQuery buildGroupingQuery(String schema, String rootTable, Collection<String> ids) {
    return new SQLQuery("""
        SELECT l.remainder, array_agg(i.id) FILTER (WHERE i.id IS NOT NULL) AS ids
          FROM xyz_hash_leaves(to_regclass(#{head})) l
            LEFT JOIN unnest(#{ids}::TEXT[]) AS i(id)
              ON satisfies_hash_partition(to_regclass(#{head})::OID, l.modulus, l.remainder, i.id)
          GROUP BY l.remainder
          ORDER BY l.remainder
        """)
        .withNamedParameter("head", quote(schema) + "." + quote(rootTable + HEAD_TABLE_SUFFIX))
        .withNamedParameter("ids", ids.toArray(new String[0]));
  }

  /**
   * @return {@code id IN (...)} with one named parameter per id ({@code <parameterPrefix>_<n>}), or {@code FALSE} for no id
   */
  public static SQLQuery buildIdListFilter(Collection<String> ids, String parameterPrefix) {
    if (ids.isEmpty())
      return new SQLQuery("FALSE");

    List<String> placeholders = new ArrayList<>(ids.size());
    Map<String, Object> parameters = new HashMap<>();
    for (String id : ids) {
      String parameterName = parameterPrefix + "_" + placeholders.size();
      placeholders.add("#{" + parameterName + "}");
      parameters.put(parameterName, id);
    }
    return new SQLQuery("id IN (" + String.join(", ", placeholders) + ")")
        .withNamedParameters(parameters);
  }

  /**
   * @return {@code (arm0) UNION ALL (arm1) ...}, the arms of a grouped read
   */
  public static SQLQuery unionAll(List<SQLQuery> arms) {
    List<String> placeholders = new ArrayList<>(arms.size());
    SQLQuery query = new SQLQuery("");
    for (SQLQuery arm : arms) {
      String fragmentName = "arm" + placeholders.size();
      placeholders.add("(${{" + fragmentName + "}})");
      query.setQueryFragment(fragmentName, arm);
    }
    query.setText(String.join(" UNION ALL ", placeholders));
    return query;
  }

  private static String quote(String identifier) {
    return "\"" + identifier.replace("\"", "\"\"") + "\"";
  }

  /**
   * Runs the grouping query of {@link #buildGroupingQuery(String, String, Collection)} for the distinct requested ids.
   */
  @FunctionalInterface
  interface LeafQuery {
    LeafIds run(Set<String> distinctIds) throws SQLException;
  }

  /**
   * @param leaves The number of leaves of the head, 0 if the head is not hash-partitioned
   * @param remainderOfId The remainder of the leaf of each requested id that falls into a leaf
   */
  record LeafIds(int leaves, Map<String, Integer> remainderOfId) {}
}

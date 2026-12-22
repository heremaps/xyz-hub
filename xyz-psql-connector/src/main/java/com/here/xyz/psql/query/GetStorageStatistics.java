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

package com.here.xyz.psql.query;

import com.here.xyz.connectors.ErrorResponseException;
import com.here.xyz.events.GetStorageStatisticsEvent;
import com.here.xyz.responses.StatisticsResponse.Value;
import com.here.xyz.responses.StorageStatistics;
import com.here.xyz.responses.StorageStatistics.SpaceByteSizes;
import com.here.xyz.util.db.ConnectorParameters;
import com.here.xyz.util.db.SQLQuery;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class GetStorageStatistics extends XyzQueryRunner<GetStorageStatisticsEvent, StorageStatistics> {

  private static final String ROOT_NAME = "root_name";
  private static final String KIND = "kind";
  private static final String HISTORY = "history";
  private static final String TABLE_BYTES = "table_bytes";
  private static final String INDEX_BYTES = "index_bytes";
  private final String connectorId;
  private final Set<String> remainingSpaceIds;
  private Map<String, Set<String>> tableNameToSpaceIds;

  public GetStorageStatistics(GetStorageStatisticsEvent event)
      throws SQLException, ErrorResponseException {
    super(event);
    setUseReadReplica(true);
    remainingSpaceIds = new LinkedHashSet<>(event.getSpaceIds());
    connectorId = ConnectorParameters.fromEvent(event).getConnectorId();
  }

  @Override
  protected SQLQuery buildQuery(GetStorageStatisticsEvent event) {
    List<String> tableNames = event.getSpaceIds().stream()
        .map(spaceId -> resolveTableName(event, spaceId))
        .distinct()
        .toList();

    String tableNameParameters = IntStream.range(0, tableNames.size())
        .mapToObj(i -> "#{tableName" + i + "}")
        .collect(Collectors.joining(","));
    //One row per root with the content of its head, summed over the leaves of the head's partition tree, and one per history
    //partition. The head is the partition of the root which is no history partition, or a detached head of the same name.
    SQLQuery query = new SQLQuery("""
        WITH roots AS (
          SELECT DISTINCT c.oid AS root_oid, c.relname AS root_name, c.relnamespace
          FROM unnest(ARRAY[${{tableNames}}]) AS t
          JOIN pg_class c ON c.oid = to_regclass(t)
        ),
        history AS (
          SELECT r.root_name, h.partition
          FROM roots r,
               LATERAL xyz_history_partitions(r.root_oid) h
        ),
        heads AS (
          SELECT r.root_name, i.inhrelid AS head
          FROM roots r
          JOIN pg_inherits i ON i.inhparent = r.root_oid
          WHERE NOT EXISTS (SELECT 1 FROM history h WHERE h.partition::oid = i.inhrelid)
          UNION
          SELECT r.root_name, d.oid
          FROM roots r
          JOIN pg_class d ON d.relnamespace = r.relnamespace AND d.relname = r.root_name || '_head' AND NOT d.relispartition
        ),
        leaves AS (
          SELECT DISTINCT h.root_name, l AS leaf
          FROM heads h,
               LATERAL xyz_tree_leaves(h.head::regclass) l
        )
        SELECT
          root_name,
          'content' AS kind,
          sum(pg_total_relation_size(leaf) - pg_indexes_size(leaf))::BIGINT AS table_bytes,
          sum(pg_indexes_size(leaf))::BIGINT AS index_bytes
        FROM leaves
        GROUP BY root_name
        UNION ALL
        SELECT
          root_name,
          'history' AS kind,
          pg_total_relation_size(partition) - pg_indexes_size(partition) AS table_bytes,
          pg_indexes_size(partition) AS index_bytes
        FROM history;
        """)
        .withQueryFragment("tableNames", tableNameParameters)
        .withTimeout(15);
    for (int i = 0; i < tableNames.size(); i++)
      query.withNamedParameter("tableName" + i, qualifiedTableName(tableNames.get(i)));
    return query;
  }

  private String resolveTableName(GetStorageStatisticsEvent event, String spaceId) {
    if (tableNameToSpaceIds == null)
      tableNameToSpaceIds = new HashMap<>();

    String tableName = resolvePhysicalTableName(event, spaceId);
    tableNameToSpaceIds.computeIfAbsent(tableName, k -> new LinkedHashSet<>()).add(spaceId);
    return tableName;
  }

  private String qualifiedTableName(String tableName) {
    return "\"" + getSchema().replace("\"", "\"\"") + "\".\"" + tableName.replace("\"", "\"\"") + "\"";
  }

  static String resolvePhysicalTableName(GetStorageStatisticsEvent event, String spaceId) {
    Map<String, String> explicitTableNames = event.getSpaceIdToTableName();
    String tableName = explicitTableNames != null ? explicitTableNames.get(spaceId) : null;
    if (tableName == null || tableName.isEmpty())
      tableName = XyzEventBasedQueryRunner.getTableNameForSpaceId(event, spaceId);
    return tableName;
  }

  @Override
  public StorageStatistics handle(ResultSet rs) throws SQLException {
    Map<String, SpaceByteSizes> byteSizes = new HashMap<>();
    StorageStatistics stats = new StorageStatistics()
        .withCreatedAt(System.currentTimeMillis())
        .withByteSizes(byteSizes);

    //Read the space / history info from the returned ResultSet
    while (rs.next()) {
      String rootName = rs.getString(ROOT_NAME);
      boolean isHistoryTable = HISTORY.equals(rs.getString(KIND));
      Set<String> spaceIds = tableNameToSpaceIds.getOrDefault(rootName, Set.of(rootName));

      long tableBytes = rs.getLong(TABLE_BYTES),
           indexBytes = rs.getLong(INDEX_BYTES);

      for (String spaceId : spaceIds) {
        SpaceByteSizes sizes = byteSizes.computeIfAbsent(spaceId, k -> new SpaceByteSizes().withStorageId(connectorId));
        if (isHistoryTable)
          sizes.setHistoryBytes(new Value<>(tableBytes + indexBytes).withEstimated(true));
        else {
          sizes.setContentBytes(new Value<>(tableBytes).withEstimated(true));
          sizes.setSearchablePropertiesBytes(new Value<>(indexBytes).withEstimated(true));
          remainingSpaceIds.remove(spaceId);
        }
      }
    }

    //For non-existing tables (no features written to the space yet), set all values to zero
    remainingSpaceIds.forEach(spaceId -> byteSizes.computeIfAbsent(spaceId, k -> new SpaceByteSizes())
          .withContentBytes(new Value<>(0L).withEstimated(true)));

    return stats;
  }
}

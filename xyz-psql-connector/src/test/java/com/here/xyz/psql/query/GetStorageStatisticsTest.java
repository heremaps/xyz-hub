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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.events.GetStorageStatisticsEvent;
import com.here.xyz.responses.StorageStatistics;
import com.here.xyz.responses.StorageStatistics.SpaceByteSizes;
import com.here.xyz.util.Hasher;
import com.here.xyz.util.db.SQLQuery;
import java.sql.Types;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.rowset.CachedRowSet;
import javax.sql.rowset.RowSetMetaDataImpl;
import javax.sql.rowset.RowSetProvider;
import org.junit.jupiter.api.Test;

class GetStorageStatisticsTest {

  @Test
  void usesTheExplicitPhysicalTableName() {
    GetStorageStatisticsEvent event = new GetStorageStatisticsEvent()
        .withSpaceIdToTableName(Map.of("space-id", "physical_table"))
        .withConnectorParams(Map.of("enableHashedSpaceId", true));

    assertEquals("physical_table", GetStorageStatistics.resolvePhysicalTableName(event, "space-id"));
  }

  @Test
  void hashesLegacySpaceIdsWhenConfigured() {
    GetStorageStatisticsEvent event = new GetStorageStatisticsEvent()
        .withConnectorParams(Map.of("enableHashedSpaceId", true));

    assertEquals(Hasher.getHash("legacy-space"),
        GetStorageStatistics.resolvePhysicalTableName(event, "legacy-space"));
  }

  @Test
  void keepsLegacySpaceIdsWhenHashingIsDisabled() {
    GetStorageStatisticsEvent event = new GetStorageStatisticsEvent();

    assertEquals("legacy-space", GetStorageStatistics.resolvePhysicalTableName(event, "legacy-space"));
  }

  @Test
  void bindsPhysicalTableNamesAsQueryParameters() throws Exception {
    GetStorageStatisticsEvent event = event(List.of("space-id"),
        Map.of("space-id", "physical'table"));
    SQLQuery query = queryRunner(event).buildQuery(event);

    assertFalse(query.text().contains("physical'table"));
    assertEquals("\"public\".\"physical'table\"", query.getNamedParameters().get("tableName0"));
    assertFalse(query.substitute().text().contains("physical'table"));
  }

  @Test
  void reportsSharedPhysicalTablesForEveryLogicalSpaceId() throws Exception {
    GetStorageStatisticsEvent event = event(List.of("first-space", "second-space"), Map.of(
        "first-space", "shared_table",
        "second-space", "shared_table"));
    GetStorageStatistics queryRunner = queryRunner(event);
    queryRunner.buildQuery(event);

    StorageStatistics statistics = queryRunner.handle(resultSet(row("shared_table", "content", 100, 25)));

    assertEquals(100L, statistics.getByteSizes().get("first-space").getContentBytes().getValue());
    assertEquals(100L, statistics.getByteSizes().get("second-space").getContentBytes().getValue());
    assertEquals(25L, statistics.getByteSizes().get("first-space").getSearchablePropertiesBytes().getValue());
    assertEquals(25L, statistics.getByteSizes().get("second-space").getSearchablePropertiesBytes().getValue());
  }

  @Test
  void reportsZeroBytesWithoutStorageIdForASpaceWithoutTable() throws Exception {
    //The Hub adds the storage ID for a lazy space, see StorageStatisticsProvider
    GetStorageStatisticsEvent event = event(List.of("empty-space"), Map.of("empty-space", "missing_table"));
    GetStorageStatistics queryRunner = queryRunner(event);
    queryRunner.buildQuery(event);

    StorageStatistics statistics = queryRunner.handle(emptyResultSet());

    assertEquals(0L, statistics.getByteSizes().get("empty-space").getContentBytes().getValue());
    assertNull(statistics.getByteSizes().get("empty-space").getStorageId());
  }

  @Test
  void reportsContentAndHistoryRowsOfARoot() throws Exception {
    GetStorageStatisticsEvent event = event(List.of("space-id"), Map.of("space-id", "physical_table"));
    GetStorageStatistics queryRunner = queryRunner(event);
    queryRunner.buildQuery(event);

    StorageStatistics statistics = queryRunner.handle(resultSet(row("physical_table", "content", 100, 25),
        row("physical_table", "history", 40, 2)));

    SpaceByteSizes sizes = statistics.getByteSizes().get("space-id");
    assertEquals(100L, sizes.getContentBytes().getValue());
    assertEquals(25L, sizes.getSearchablePropertiesBytes().getValue());
    assertEquals(42L, sizes.getHistoryBytes().getValue());
    assertEquals("test-connector", sizes.getStorageId());
    assertEquals(Set.of("space-id"), statistics.getByteSizes().keySet());
  }

  @Test
  void takesTheRootFromTheRowAndNotFromTheTableName() throws Exception {
    //A name ending in _p<N> was taken for a history partition before
    GetStorageStatisticsEvent event = event(List.of("space-id"), Map.of("space-id", "table_p3"));
    GetStorageStatistics queryRunner = queryRunner(event);
    queryRunner.buildQuery(event);

    StorageStatistics statistics = queryRunner.handle(resultSet(row("table_p3", "content", 100, 25)));

    SpaceByteSizes sizes = statistics.getByteSizes().get("space-id");
    assertEquals(100L, sizes.getContentBytes().getValue());
    assertNull(sizes.getHistoryBytes());
    assertEquals(Set.of("space-id"), statistics.getByteSizes().keySet());
  }

  @Test
  void readsTheContentOfTheHeadsLeavesAndTheHistoryPartitionsFromThePartitionTree() throws Exception {
    GetStorageStatisticsEvent event = event(List.of("space-id"), Map.of("space-id", "physical_table"));
    String sql = queryRunner(event).buildQuery(event).text();

    assertTrue(sql.contains("xyz_history_partitions"), sql);
    assertTrue(sql.contains("xyz_tree_leaves"), sql);
  }

  private static GetStorageStatisticsEvent event(List<String> spaceIds, Map<String, String> tableNames) {
    return new GetStorageStatisticsEvent()
        .withSpaceIds(spaceIds)
        .withSpaceIdToTableName(tableNames)
        .withConnectorParams(Map.of("connectorId", "test-connector"));
  }

  private static GetStorageStatistics queryRunner(GetStorageStatisticsEvent event) throws Exception {
    return new GetStorageStatistics(event) {
      @Override
      protected String getSchema() {
        return "public";
      }
    };
  }

  private record Row(String rootName, String kind, long tableBytes, long indexBytes) {}

  private static Row row(String rootName, String kind, long tableBytes, long indexBytes) {
    return new Row(rootName, kind, tableBytes, indexBytes);
  }

  private static CachedRowSet resultSet(Row... rows) throws Exception {
    CachedRowSet rowSet = emptyResultSet();
    for (Row row : rows) {
      rowSet.moveToInsertRow();
      rowSet.updateString(1, row.rootName());
      rowSet.updateString(2, row.kind());
      rowSet.updateLong(3, row.tableBytes());
      rowSet.updateLong(4, row.indexBytes());
      rowSet.insertRow();
    }
    rowSet.moveToCurrentRow();
    rowSet.beforeFirst();
    return rowSet;
  }

  private static CachedRowSet emptyResultSet() throws Exception {
    RowSetMetaDataImpl metadata = new RowSetMetaDataImpl();
    metadata.setColumnCount(4);
    metadata.setColumnName(1, "root_name");
    metadata.setColumnType(1, Types.VARCHAR);
    metadata.setColumnName(2, "kind");
    metadata.setColumnType(2, Types.VARCHAR);
    metadata.setColumnName(3, "table_bytes");
    metadata.setColumnType(3, Types.BIGINT);
    metadata.setColumnName(4, "index_bytes");
    metadata.setColumnType(4, Types.BIGINT);

    CachedRowSet rowSet = RowSetProvider.newFactory().createCachedRowSet();
    rowSet.setMetaData(metadata);
    return rowSet;
  }
}
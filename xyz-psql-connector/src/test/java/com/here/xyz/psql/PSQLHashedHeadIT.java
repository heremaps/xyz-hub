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

package com.here.xyz.psql;

import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static com.here.xyz.util.Random.randomAlpha;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.OLD_LAYOUT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.hashedHeadLeafName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.events.GetFeaturesByBBoxEvent;
import com.here.xyz.events.GetStatisticsEvent;
import com.here.xyz.events.GetStorageStatisticsEvent;
import com.here.xyz.events.PropertiesQuery;
import com.here.xyz.events.SearchForFeaturesEvent;
import com.here.xyz.models.geojson.coordinates.BBox;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.hub.Space;
import com.here.xyz.psql.query.EraseSpace;
import com.here.xyz.psql.query.GetFastStatistics;
import com.here.xyz.psql.query.GetFeaturesByBBoxClustered;
import com.here.xyz.psql.query.GetStatistics;
import com.here.xyz.psql.query.GetStorageStatistics;
import com.here.xyz.psql.query.bbox.GetSamplingStrengthEstimation;
import com.here.xyz.psql.query.bbox.GetSamplingStrengthEstimation.SamplingStrengthEstimation;
import com.here.xyz.psql.query.helpers.GetTablesWithComment;
import com.here.xyz.psql.query.helpers.GetTablesWithComment.GetTablesWithCommentInput;
import com.here.xyz.responses.ErrorResponse;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.responses.StatisticsResponse.PropertyStatistics;
import com.here.xyz.responses.StorageStatistics;
import com.here.xyz.responses.StorageStatistics.SpaceByteSizes;
import com.here.xyz.responses.XyzError;
import com.here.xyz.responses.XyzResponse;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Tests the code that reads statistics, sizes and history partitions from the catalog on a space whose head is hash-partitioned
 * by id (the fixture of {@link XyzSpaceTableHelper}), next to a space with today's single head and the same rows.
 * The hashed space's leaves are analyzed one by one, as autovacuum does, so its partitioned head keeps reltuples = -1.
 */
public class PSQLHashedHeadIT extends PSQLAbstractIT {
  private static final String SCHEMA = "public";
  private static final String PREFIX = "psqlhashedheadit_" + randomAlpha(5).toLowerCase(Locale.ROOT);
  private static final String SINGLE = PREFIX + "_s";
  private static final String HASHED = PREFIX + "_h";
  private static final int ROWS = 20_000;
  private static final int HISTORY_ROWS = 5_000;
  private static final List<String> spaces = new ArrayList<>();
  private static final List<String> detachedHeads = new ArrayList<>();

  @BeforeAll
  public static void setup() throws Exception {
    createSpace(SINGLE, false);
    createSpace(HASHED, true);
    for (String table : List.of(SINGLE, HASHED)) {
      insertRows(table, 1, ROWS);
      insertHistoryRows(table, ROWS + 1, ROWS + HISTORY_ROWS);
      createHistoryPartitions(table, 2);
    }
    //VACUUM as well, so that autovacuum does not change the sizes while the tests compare them
    execute("VACUUM ANALYZE " + qualified(SINGLE));
    vacuumAnalyzeLeaves(HASHED);
    execute("VACUUM ANALYZE " + qualified(HASHED + "_p0"));
  }

  @AfterAll
  public static void tearDown() throws Exception {
    //A detached head has to go first, its default of the column i depends on the sequence of the root
    for (String head : detachedHeads)
      execute("DROP TABLE IF EXISTS " + qualified(head));
    for (String space : spaces)
      invokeDeleteTestSpace(defaultTestConnectorParams, space, Map.of(TABLE_NAME, space));
  }

  @Test
  public void deleteChangesetsDropsOnlyHistoryPartitions() throws Exception {
    for (boolean hashed : List.of(false, true)) {
      String table = createSpace(PREFIX + "_dc" + (hashed ? "h" : "s"), hashed);
      createHistoryPartitions(table, 2);
      execute("SELECT xyz_delete_changesets('" + SCHEMA + "', '" + table + "', 100000, 150000)");
      assertEquals(Stream.concat(Stream.of(table + "_p1", table + "_p2"), treeBelowRoot(table, hashed).stream()).sorted().toList(),
          partitionsBelowRoot(table));
    }
  }

  @Test
  public void isSpaceTableOnlyForTheRoots() throws Exception {
    String isSpaceTable = "SELECT xyz_is_space_table('" + SCHEMA + "', '%s')::TEXT";
    for (String table : List.of(SINGLE, HASHED)) {
      assertEquals("true", queryString(isSpaceTable.formatted(table)), table);
      for (String partition : partitionsBelowRoot(table))
        assertEquals("false", queryString(isSpaceTable.formatted(partition)), partition);
    }
  }

  @Test
  public void tablesWithCommentListOnlyTheRoots() throws Exception {
    String comment = PREFIX + "_comment";
    List<String> tables = List.of(createSpace(PREFIX + "_cs", false), createSpace(PREFIX + "_ch", true));
    for (String table : tables) {
      //The same comment on every table of the tree, so that only the check of partitions can tell them apart
      for (String partition : Stream.concat(Stream.of(table), partitionsBelowRoot(table).stream()).toList())
        execute("COMMENT ON TABLE " + qualified(partition) + " IS '" + comment + "'");
    }
    GetTablesWithComment query = new GetTablesWithComment(new GetTablesWithCommentInput(comment, true, Integer.MAX_VALUE, 100_000));
    query.setDataSourceProvider(LAMBDA.dataSourceProvider);
    assertEquals(tables.stream().sorted().toList(), query.run().stream().sorted().toList());
  }

  @Test
  public void dropOtherHistoryPartitions() throws Exception {
    for (boolean keepNewest : List.of(true, false)) {
      for (boolean hashed : List.of(false, true)) {
        String table = createSpace(PREFIX + "_do" + (keepNewest ? "n" : "f") + (hashed ? "h" : "s"), hashed);
        createHistoryPartitions(table, 2);
        execute(EraseSpace.buildDropOtherHistoryPartitionsQuery(SCHEMA, table, keepNewest));
        assertEquals(Stream.concat(Stream.of(table + (keepNewest ? "_p2" : "_p0")), treeBelowRoot(table, hashed).stream()).sorted()
            .toList(), partitionsBelowRoot(table));
      }
    }
  }

  @Test
  public void fastStatisticsOfAHashedHead() throws Exception {
    StatisticsResponse statistics = fastStatistics(HASHED);
    assertTrue(statistics.getByteSize().getValue() > 0, "byteSize " + statistics.getByteSize().getValue());
    assertEquals(statistics.getByteSize().getValue(), statistics.getDataSize().getValue());
    //Below the threshold of 300,000 rows the count is exact
    assertEquals(ROWS, statistics.getCount().getValue().longValue());
    assertFalse(statistics.getCount().getEstimated());
  }

  @Test
  public void fastStatisticsOfASingleHeadAreTodays() throws Exception {
    StatisticsResponse statistics = fastStatistics(SINGLE);
    assertTrue(statistics.getByteSize().getValue() > 0);
    assertEquals(ROWS, statistics.getCount().getValue().longValue());
    assertFalse(statistics.getCount().getEstimated());
    //One statement, so that a concurrent autovacuum cannot change the size in between
    assertEquals("true", queryString(("SELECT (table_size = pg_total_relation_size(%1$s))::TEXT "
        + "FROM calculate_space_statistics(%1$s, NULL, 'DEFAULT')").formatted(regclass(head(SINGLE)))));
  }

  @Test
  public void tableCountAboveTheThresholdIsEstimatedFromTheLeaves() throws Exception {
    //The parent's own reltuples is -1, which would make it count all rows
    assertEquals(-1, queryLong("SELECT reltuples::BIGINT FROM pg_class WHERE oid = " + regclass(head(HASHED))));
    String count = "SELECT table_count || ':' || is_estimated FROM fetch_table_count(%s, 1000)";
    String[] hashed = queryString(count.formatted(regclass(head(HASHED)))).split(":");
    assertEquals("true", hashed[1]);
    assertEquals(ROWS, Long.parseLong(hashed[0]), ROWS * 0.05);
    assertEquals("true:true", queryString(("SELECT (a.table_count = round(c.reltuples))::TEXT || ':' || a.is_estimated "
        + "FROM fetch_table_count(%1$s, 1000) a, pg_class c WHERE c.oid = %1$s").formatted(regclass(head(SINGLE)))));
  }

  @Test
  public void fastStatisticsOfAnEmptyHashedHead() throws Exception {
    String table = createSpace(PREFIX + "_e", true);
    vacuumAnalyzeLeaves(table);
    StatisticsResponse statistics = fastStatistics(table);
    assertEquals(0, statistics.getCount().getValue().longValue());
    assertFalse(statistics.getCount().getEstimated());
  }

  @Test
  public void fullStatisticsOfAHashedHead() throws Exception {
    //Above 10,000 rows, the full statistics sample the head and estimate its extent
    StatisticsResponse statistics = fullStatistics(HASHED);
    assertTrue(statistics.getByteSize().getValue() > 0, "byteSize " + statistics.getByteSize().getValue());
    assertEquals(ROWS, statistics.getCount().getValue(), ROWS * 0.05);
    assertTrue(statistics.getCount().getEstimated());
    Map<String, Long> properties = propertyCounts(statistics);
    assertEquals(ROWS, properties.get("n"), ROWS * 0.1, properties.toString());
    assertEquals(ROWS, properties.get("cat"), ROWS * 0.1, properties.toString());
    assertEquals(ROWS, tagCount(statistics, "a"), ROWS * 0.1);
    BBox bbox = statistics.getBbox().getValue();
    assertTrue(bbox.minLon() >= -0.5 && bbox.minLon() <= 1 && bbox.minLat() >= -0.5 && bbox.minLat() <= 1, bbox.toString());
    assertTrue(bbox.maxLon() >= 9 && bbox.maxLon() <= 10.5 && bbox.maxLat() >= 9 && bbox.maxLat() <= 10.5, bbox.toString());
  }

  @Test
  public void fullStatisticsOfAHashedHeadSumTheLeavesBehindALegacyCopyOnTheSearchPath() throws Exception {
    //As on databases with copies of the statistics functions in "public" from before the script schemas, which comes first on the
    //connector's search path. Created in a transaction that is rolled back, so that no other test sees the copy.
    String legacySchema = PREFIX + "_legacy";
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      try {
        statement.execute("CREATE SCHEMA \"" + legacySchema + "\"");
        statement.execute("""
            CREATE FUNCTION "%s".xyz_statistic_xl_space(schema TEXT, spaceid TEXT, tablesamplecnt INTEGER)
              RETURNS TABLE(tablesize JSONB, geometrytypes JSONB, properties JSONB, tags JSONB, count JSONB, bbox JSONB, searchable TEXT)
            AS $$ SELECT jsonb_build_object('value', pg_total_relation_size(format('%%I.%%I', schema, spaceid)), 'estimated', true),
                '{"value": [], "estimated": true}'::JSONB, '{"value": [], "estimated": true}'::JSONB,
                '{"value": [], "estimated": true}'::JSONB, '{"value": 0, "estimated": true}'::JSONB,
                '{"value": "", "estimated": true}'::JSONB, 'ALL' $$ LANGUAGE sql
            """.formatted(legacySchema));
        statement.execute("SELECT set_config('search_path', '\"" + legacySchema + "\", ' || current_setting('search_path'), true)");
        String[] sizeAndCount = queryString(statement, "SELECT (tablesize->>'value') || ':' || (count->>'value') "
            + "FROM xyz_statistic_space('" + SCHEMA + "', '" + HASHED + "', false, '{}')").split(":");
        long byteSize = Long.parseLong(sizeAndCount[0]);
        assertEquals(queryLong(statement, "SELECT xyz_tree_total_relation_size(" + regclass(head(HASHED)) + ")"), byteSize);
        assertTrue(byteSize > 0, "byteSize " + byteSize);
        assertEquals(queryLong(statement, "SELECT xyz_tree_reltuples(" + regclass(head(HASHED)) + ")::BIGINT"),
            Long.parseLong(sizeAndCount[1]));
      }
      finally {
        connection.rollback();
        connection.setAutoCommit(true);
      }
    }
  }

  @Test
  public void fullStatisticsOfASingleHeadAreTodays() throws Exception {
    StatisticsResponse statistics = fullStatistics(SINGLE);
    long reltuples = queryLong("SELECT reltuples::BIGINT FROM pg_class WHERE oid = " + regclass(head(SINGLE)));
    assertEquals(reltuples, statistics.getCount().getValue().longValue());
    assertEquals(queryLong("SELECT pg_total_relation_size(" + regclass(head(SINGLE)) + ")"),
        statistics.getByteSize().getValue().longValue());
    //Every row has these, so every row of the sample of 1,000 does: today's scaling by 1,000 gives reltuples as well
    assertEquals(Map.of("cat", reltuples, "n", reltuples), propertyCounts(statistics));
    assertEquals(reltuples, tagCount(statistics, "a"));
    assertTrue(statistics.getBbox().getValue().maxLon() > 0);
  }

  @Test
  public void fullStatisticsOfAHashedHeadSampleAboutAsManyRowsAsOfASingleHead() throws Exception {
    long single = sampledRows(SINGLE), hashed = sampledRows(HASHED);
    String message = "rows read from the head: single " + single + ", hashed " + hashed;
    //The samples of the geometry types, the properties and the tags take 1,000 rows each from the single head
    assertTrue(single >= 3000, message);
    assertTrue(hashed <= 1.1 * single, message);
  }

  @Test
  public void searchOnANonIndexedPropertyIsRejectedAbove10000Rows() throws Exception {
    for (String table : List.of(SINGLE, HASHED)) {
      XyzResponse response = searchNonIndexedProperty(table);
      assertTrue(response instanceof ErrorResponse, table + ": " + response.getClass().getSimpleName());
      assertEquals(XyzError.ILLEGAL_ARGUMENT, ((ErrorResponse) response).getError(), table);
    }
  }

  @Test
  public void searchOnANonIndexedPropertyIsAllowedBelow10000Rows() throws Exception {
    String table = createSpace(PREFIX + "_sa", true);
    insertRows(table, 1, 100);
    vacuumAnalyzeLeaves(table);
    XyzResponse response = searchNonIndexedProperty(table);
    assertTrue(response instanceof FeatureCollection, response.getClass().getSimpleName());
    assertEquals(1, ((FeatureCollection) response).getFeatures().size());
  }

  @Test
  public void veryLargeSpaceCheckReadsTheRowsOfTheHeadOnly() throws Exception {
    for (String table : List.of(SINGLE, HASHED)) {
      //The history rows are analyzed as well, so that a sum over the children of the root would include them
      assertEquals(HISTORY_ROWS, queryLong("SELECT reltuples::BIGINT FROM pg_class WHERE oid = " + regclass(table + "_p0")), table);
      SamplingStrengthEstimation estimation = samplingStrengthEstimation(table);
      assertEquals(ROWS, estimation.headTuples, ROWS * 0.05, table);
      assertTrue(estimation.rTuples.contains(HISTORY_ROWS + "~" + table + "_p0"), estimation.rTuples);
    }
    assertEquals(queryLong("SELECT reltuples::BIGINT FROM pg_class WHERE oid = " + regclass(head(SINGLE))),
        samplingStrengthEstimation(SINGLE).headTuples);
  }

  @Test
  public void vizSamplingEstimateOfAHashedHeadFollowsItsLeaves() throws Exception {
    //A quarter of the rows, so that the estimate depends on the spatial statistics
    BBox bbox = new BBox(0, 0, 5, 5);
    int single = samplingStrengthEstimation(SINGLE, bbox).rCount, hashed = samplingStrengthEstimation(HASHED, bbox).rCount;
    String message = "rCount of " + bbox + ": single " + single + ", hashed " + hashed;
    assertTrue(hashed > 0, message);
    assertEquals(single, hashed, single * 0.15, message);
  }

  @Test
  public void quadbinEstimatesOfAHashedHeadCallTheSelectivityOncePerQuadkey() throws Exception {
    //Each space has its own random points, so the real counts are compared by their sum, which covers every row
    Quadbin singleReal = quadbin(SINGLE, "real"), hashedReal = quadbin(HASHED, "real");
    assertEquals(singleReal.counts().keySet(), hashedReal.counts().keySet());
    assertEquals(ROWS, singleReal.total());
    assertEquals(ROWS, hashedReal.total());

    Quadbin single = quadbin(SINGLE, "estimated"), hashed = quadbin(HASHED, "estimated");
    String message = "single " + single + ", hashed " + hashed;
    assertQuadkeysWithManyRowsAreEstimated(singleReal, single, message);
    assertQuadkeysWithManyRowsAreEstimated(hashedReal, hashed, message);
    assertEquals(single.total(), hashed.total(), single.total() * 0.15, message);
    assertTrue(single.selectivityCalls() > 0, message);
    assertEquals(single.selectivityCalls(), hashed.selectivityCalls(), message);
  }

  /**
   * An edge quadkey with a few rows may be estimated at 0 and left out on either layout, a quadkey with many rows may not.
   */
  static void assertQuadkeysWithManyRowsAreEstimated(Quadbin real, Quadbin estimated, String message) {
    real.counts().forEach((quadkey, count) -> assertTrue(count < 100 || estimated.counts().containsKey(quadkey),
        quadkey + " with " + count + " rows: " + message));
  }

  record Quadbin(Map<String, Long> counts, long selectivityCalls) {
    long total() {
      return counts.values().stream().mapToLong(Long::longValue).sum();
    }
  }

  /**
   * Runs the quadbin clustering of the bbox 0,0,10,10 at relativeResolution 2 in a transaction that is rolled back.
   * @return The count per quadkey and the calls of xyz_postgis_selectivity
   */
  static Quadbin quadbin(String table, String countMode) throws Exception {
    GetFeaturesByBBoxEvent event = new GetFeaturesByBBoxEvent();
    event.setSpace(table);
    event.setParams(Map.of(TABLE_NAME, table));
    event.setConnectorParams(defaultTestConnectorParams);
    event.setBbox(new BBox(0, 0, 10, 10));
    event.setClusteringType("quadbin");
    event.setClusteringParams(Map.of("countmode", countMode, "relativeResolution", 2));
    GetFeaturesByBBoxClustered<GetFeaturesByBBoxEvent, ?> runner = new GetFeaturesByBBoxClustered<>(event);
    runner.setDataSourceProvider(LAMBDA.dataSourceProvider);
    SQLQuery query = runner.buildQuadbinClusteringQuery(event).substitute();
    assertEquals(List.of(), query.parameters());
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      try {
        statement.execute("SET LOCAL track_functions = 'all'");
        String calls = "SELECT COALESCE(sum(calls), 0) FROM pg_stat_xact_user_functions WHERE funcname = 'xyz_postgis_selectivity'";
        long callsBefore = queryLong(statement, calls);
        Map<String, Long> counts = new HashMap<>();
        try (ResultSet result = statement.executeQuery("SELECT jsondata->'properties'->>'qk', "
            + "(jsondata->'properties'->>'count')::BIGINT FROM (" + query.text() + ") q")) {
          while (result.next())
            counts.put(result.getString(1), result.getLong(2));
        }
        return new Quadbin(counts, queryLong(statement, calls) - callsBefore);
      }
      finally {
        connection.rollback();
        connection.setAutoCommit(true);
      }
    }
  }

  static SamplingStrengthEstimation samplingStrengthEstimation(String table) throws Exception {
    return samplingStrengthEstimation(table, new BBox(0, 0, 10, 10));
  }

  static SamplingStrengthEstimation samplingStrengthEstimation(String table, BBox bbox) throws Exception {
    GetFeaturesByBBoxEvent event = new GetFeaturesByBBoxEvent();
    event.setSpace(table);
    event.setParams(Map.of(TABLE_NAME, table));
    event.setConnectorParams(defaultTestConnectorParams);
    event.setBbox(bbox);
    GetSamplingStrengthEstimation<GetFeaturesByBBoxEvent> query = new GetSamplingStrengthEstimation<>(event);
    query.setDataSourceProvider(LAMBDA.dataSourceProvider);
    return query.run();
  }

  @Test
  public void storageStatisticsSumTheLeaves() throws Exception {
    StorageStatistics statistics = storageStatistics(SINGLE, HASHED);
    assertEquals(Set.of(SINGLE, HASHED), statistics.getByteSizes().keySet());
    SpaceByteSizes single = statistics.getByteSizes().get(SINGLE), hashed = statistics.getByteSizes().get(HASHED);
    for (SpaceByteSizes sizes : List.of(single, hashed)) {
      assertTrue(sizes.getContentBytes().getValue() > 0, sizes.getContentBytes().getValue().toString());
      assertTrue(sizes.getSearchablePropertiesBytes().getValue() > 0);
      assertNotNull(sizes.getHistoryBytes());
    }
    assertEquals(single.getContentBytes().getValue(), hashed.getContentBytes().getValue(), single.getContentBytes().getValue() * 0.2);
  }

  @Test
  public void storageStatisticsOfADetachedHead() throws Exception {
    String table = createSpace(PREFIX + "_dh", true);
    insertRows(table, 1, 1_000);
    detachedHeads.add(head(table));
    execute("ALTER TABLE " + qualified(table) + " DETACH PARTITION " + qualified(head(table)));
    SpaceByteSizes sizes = storageStatistics(table).getByteSizes().get(table);
    assertTrue(sizes.getContentBytes().getValue() > 0, sizes.getContentBytes().getValue().toString());
  }

  /**
   * The on-demand indexes of an import into an empty layer: one datatype resolved on the detached head, the same kind of index on
   * every leaf, attached to an index ON ONLY the head, which the index creation on the root after the attach finds and attaches.
   */
  @Test
  public void onDemandIndexesOfALoadedHashedHead() throws Exception {
    String table = createSpace(PREFIX + "_od", false);
    execute(XyzSpaceTableHelper.buildPrepareDetachedHashedHeadQuery(SCHEMA, table, HASHED_HEAD_LEAF_COUNT).substitute().text());
    assertEquals(Map.of("cat", "unknown"), resolveDatatypes(head(table), List.of("cat")));
    insertRows(head(table), 1, 200);
    Map<String, String> datatypes = resolveDatatypes(head(table), List.of("cat", "tags::array"));
    assertEquals(Map.of("cat", "number", "tags::array", "array"), datatypes);

    List<String> leaves = IntStream.range(0, HASHED_HEAD_LEAF_COUNT).mapToObj(remainder -> hashedHeadLeafName(table, remainder)).toList();
    for (String leaf : leaves)
      for (SQLQuery query : IndexHelper.buildLeafIndexQueries(SCHEMA, leaf, IndexHelper.systemIndexes(OLD_LAYOUT), datatypes))
        execute(query.substitute().text());
    //The pinned datatype: B-tree for the number, GIN for the array, on every leaf
    assertEquals(List.of("btree:" + HASHED_HEAD_LEAF_COUNT, "gin:" + HASHED_HEAD_LEAF_COUNT), queryStrings("SELECT am.amname || ':' "
        + "|| count(*) "
        + "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am am ON am.oid = c.relam "
        + "JOIN xyz_tree_leaves(" + regclass(head(table)) + ") l ON l = i.indrelid WHERE c.relname LIKE '%\\_m' "
        + "GROUP BY am.amname ORDER BY am.amname"));
    for (SQLQuery query : IndexHelper.buildHeadIndexQueries(SCHEMA, table, leaves, IndexHelper.systemIndexes(OLD_LAYOUT), datatypes))
      execute(query.substitute().text());
    execute(XyzSpaceTableHelper.buildAttachHashedHeadQuery(SCHEMA, table).substitute().text());
    String leafIndexes = "SELECT array_agg(i.indexrelid ORDER BY i.indexrelid)::TEXT FROM xyz_tree_leaves(" + regclass(head(table))
        + ") l JOIN pg_index i ON i.indrelid = l";
    String leafIndexesBefore = queryString(leafIndexes);

    //The index creation on the root, as today: name and datatype computed for the root
    for (String propertyPath : datatypes.keySet()) {
      IndexHelper.buildOnDemandIndexCreationQuery(SCHEMA, table, propertyPath, false).run(LAMBDA.dataSourceProvider);
      String rootIndex = new OnDemandIndex().withPropertyPath(propertyPath).getIndexName(table);
      String headIndex = new OnDemandIndex().withPropertyPath(propertyPath).getIndexName(head(table));
      assertEquals(headIndex, queryString("SELECT xyz_index_name_for_property('" + head(table) + "', '" + propertyPath + "', 'm')"));
      //The root's index has the head's as partition, and one on the history partition
      assertEquals(List.of(headIndex, table + "_p0"), queryStrings("SELECT CASE WHEN c.relname = '" + headIndex + "' THEN c.relname "
          + "ELSE t.relname END FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_index x ON x.indexrelid = c.oid "
          + "JOIN pg_class t ON t.oid = x.indrelid WHERE i.inhparent = " + regclass(rootIndex) + " ORDER BY 1"));
    }
    assertEquals(leafIndexesBefore, queryString(leafIndexes));
  }

  static Map<String, String> resolveDatatypes(String headTable, List<String> propertyPaths) throws SQLException {
    return IndexHelper.buildResolveOnDemandDatatypesQuery(SCHEMA, headTable, propertyPaths).run(LAMBDA.dataSourceProvider, rs -> {
      Map<String, String> datatypes = new LinkedHashMap<>();
      while (rs.next())
        datatypes.put(rs.getString("property_path"), rs.getString("datatype"));
      return datatypes;
    });
  }

  static StorageStatistics storageStatistics(String... tables) throws Exception {
    GetStorageStatistics query = new GetStorageStatistics(new GetStorageStatisticsEvent()
        .withSpaceIds(List.of(tables))
        .withSpaceIdToTableName(Stream.of(tables).collect(Collectors.toMap(table -> table, table -> table)))
        .withConnectorParams(defaultTestConnectorParams));
    query.setDataSourceProvider(LAMBDA.dataSourceProvider);
    return query.run();
  }

  static XyzResponse searchNonIndexedProperty(String table) throws Exception {
    SearchForFeaturesEvent event = new SearchForFeaturesEvent();
    event.setSpace(table);
    event.setParams(Map.of(TABLE_NAME, table));
    event.setConnectorParams(defaultTestConnectorParams);
    event.setPropertiesQuery(PropertiesQuery.fromString("p.n=5", "", false));
    return XyzSerializable.deserialize(invokeLambda(event));
  }

  static StatisticsResponse fullStatistics(String table) throws Exception {
    GetStatistics query = new GetStatistics(new GetStatisticsEvent()
        .withSpace(table)
        .withParams(Map.of(TABLE_NAME, table))
        .withConnectorParams(defaultTestConnectorParams));
    query.setDataSourceProvider(LAMBDA.dataSourceProvider);
    return query.run();
  }

  static Map<String, Long> propertyCounts(StatisticsResponse statistics) {
    return statistics.getProperties().getValue().stream()
        .collect(Collectors.toMap(PropertyStatistics::getKey, PropertyStatistics::getCount));
  }

  static long tagCount(StatisticsResponse statistics, String tag) {
    return statistics.getTags().getValue().stream().filter(t -> tag.equals(t.getKey())).findFirst().orElseThrow().getCount();
  }

  static StatisticsResponse fastStatistics(String table) throws Exception {
    GetFastStatistics query = new GetFastStatistics(new GetStatisticsEvent()
        .withSpace(table)
        .withParams(Map.of(TABLE_NAME, table))
        .withConnectorParams(defaultTestConnectorParams)
        .withFastMode(true));
    query.setDataSourceProvider(LAMBDA.dataSourceProvider);
    return query.run();
  }

  static String createSpace(String table, boolean hashed) throws Exception {
    spaces.add(table);
    invokeCreateTestSpace(defaultTestConnectorParams, new Space().withId(table), Map.of(TABLE_NAME, table));
    if (hashed)
      for (SQLQuery query : XyzSpaceTableHelper.buildReplaceEmptyHeadWithHashedHeadQueries(SCHEMA, table, HASHED_HEAD_LEAF_COUNT, true))
        execute(query.substitute().text());
    return table;
  }

  static void insertRows(String table, int from, int to) throws SQLException {
    execute("""
        INSERT INTO %s (id, version, operation, author, jsondata, geo)
          SELECT 'f' || g, 1, 'I', 'test', jsonb_build_object('id', 'f' || g, 'type', 'Feature', 'properties',
              jsonb_build_object('cat', g %% 10, 'n', g, '@ns:com:here:xyz',
                  jsonb_build_object('createdAt', 0, 'updatedAt', 0, 'tags', jsonb_build_array('a')))),
            ST_Force3D(ST_SetSRID(ST_MakePoint(random() * 10, random() * 10), 4326))
          FROM generate_series(%d, %d) g
        """.formatted(qualified(table), from, to));
  }

  /**
   * Inserts rows of version 1 which were replaced in version 2, so that they go into the history partition _p0.
   */
  static void insertHistoryRows(String table, int from, int to) throws SQLException {
    execute("""
        INSERT INTO %s (id, version, next_version, operation, author, jsondata, geo)
          SELECT 'f' || g, 1, 2, 'I', 'test', jsonb_build_object('id', 'f' || g, 'type', 'Feature', 'properties',
              jsonb_build_object('n', g)), ST_Force3D(ST_SetSRID(ST_MakePoint(random() * 10, random() * 10), 4326))
          FROM generate_series(%d, %d) g
        """.formatted(qualified(table), from, to));
  }

  /**
   * Creates the history partitions _p1 to _p{count}; _p0 exists from the creation of the space.
   */
  static void createHistoryPartitions(String table, int count) throws SQLException {
    for (int partitionNo = 1; partitionNo <= count; partitionNo++)
      execute("SELECT xyz_create_history_partition('" + SCHEMA + "', '" + table + "', " + partitionNo + ", 100000)");
  }

  /**
   * Processes the leaves one by one, as autovacuum does, which leaves the reltuples of the partitioned head at -1.
   */
  static void vacuumAnalyzeLeaves(String table) throws SQLException {
    for (int remainder = 0; remainder < HASHED_HEAD_LEAF_COUNT; remainder++)
      execute("VACUUM ANALYZE " + qualified(hashedHeadLeafName(table, remainder)));
  }

  /**
   * @return The head and, for a hashed head, its leaves
   */
  static List<String> treeBelowRoot(String table, boolean hashed) {
    return Stream.concat(Stream.of(head(table)), hashed
        ? IntStream.range(0, HASHED_HEAD_LEAF_COUNT).mapToObj(remainder -> hashedHeadLeafName(table, remainder)) : Stream.empty())
        .toList();
  }

  /**
   * @return The names of all tables below the root in the partition tree, sorted
   */
  static List<String> partitionsBelowRoot(String table) throws SQLException {
    return queryStrings("SELECT c.relname FROM pg_partition_tree(" + regclass(table) + ") t JOIN pg_class c ON c.oid = t.relid "
        + "WHERE t.level > 0").stream().sorted().toList();
  }

  static String head(String table) {
    return table + HEAD_TABLE_SUFFIX;
  }

  static String qualified(String table) {
    return "\"" + SCHEMA + "\".\"" + table + "\"";
  }

  static String regclass(String table) {
    return "'" + qualified(table) + "'::REGCLASS";
  }

  static void execute(String sql) throws SQLException {
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  /**
   * Runs the full statistics of the table in a transaction that is rolled back.
   * @return The rows they read from the leaves of the head, as counted by the table statistics of the backend. These include the
   *     counts of earlier transactions that were not yet reported, so the difference is taken within the transaction.
   */
  static long sampledRows(String table) throws SQLException {
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement()) {
      connection.setAutoCommit(false);
      try {
        String rowsRead = "SELECT COALESCE(sum(s.seq_tup_read), 0) FROM xyz_tree_leaves(" + regclass(head(table)) + ") l "
            + "JOIN pg_stat_xact_user_tables s ON s.relid = l";
        long rowsReadBefore = queryLong(statement, rowsRead);
        statement.execute("SELECT * FROM xyz_statistic_space('" + SCHEMA + "', '" + table + "', false, '{}')");
        return queryLong(statement, rowsRead) - rowsReadBefore;
      }
      finally {
        connection.rollback();
        connection.setAutoCommit(true);
      }
    }
  }

  static List<String> queryStrings(String sql) throws SQLException {
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(sql)) {
      List<String> rows = new ArrayList<>();
      while (result.next())
        rows.add(result.getString(1));
      return rows;
    }
  }

  static String queryString(String sql) throws SQLException {
    List<String> rows = queryStrings(sql);
    assertEquals(1, rows.size(), sql);
    return rows.get(0);
  }

  static long queryLong(String sql) throws SQLException {
    return Long.parseLong(queryString(sql));
  }

  static String queryString(Statement statement, String sql) throws SQLException {
    try (ResultSet result = statement.executeQuery(sql)) {
      result.next();
      return result.getString(1);
    }
  }
  static long queryLong(Statement statement, String sql) throws SQLException {
    try (ResultSet result = statement.executeQuery(sql)) {
      result.next();
      return result.getLong(1);
    }
  }
}

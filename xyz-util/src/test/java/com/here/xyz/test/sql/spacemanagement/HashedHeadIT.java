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

package com.here.xyz.test.sql.spacemanagement;

import static com.here.xyz.util.Random.randomAlpha;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.OLD_LAYOUT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.hashedHeadLeafName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.test.sql.base.SQLITBase;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Tests the hashed-head fixture of {@link XyzSpaceTableHelper} and the SQL helpers over the partition tree of common.sql on a
 * single head, a hash-partitioned head and a plain table.
 */
@Tag("hashed-head")
public class HashedHeadIT extends SQLITBase {
  private static final String SCHEMA = "public";
  private static final String PREFIX = HashedHeadIT.class.getSimpleName() + "_" + randomAlpha(5);
  private static final String SINGLE = PREFIX + "_s";
  private static final String HASHED = PREFIX + "_h";
  private static final String PLAIN = PREFIX + "_plain";
  private static final int ROWS = 2_000;
  private static final List<String> spaceTables = new ArrayList<>();
  private static final List<String> detachedHeads = new ArrayList<>();
  private static DataSourceProvider dsp;

  @BeforeAll
  public static void setup() throws Exception {
    dsp = getDataSourceProvider();
    createSpaceTable(SINGLE);
    createSpaceTable(HASHED);
    replaceHead(HASHED, true);
    insertRows(SINGLE, 1, ROWS);
    insertRows(HASHED, 1, ROWS);
    execute("ANALYZE " + qualified(SINGLE));
    //Analyze only the leaves, as autovacuum does
    for (int remainder = 0; remainder < HASHED_HEAD_LEAF_COUNT; remainder++)
      execute("ANALYZE " + qualified(hashedHeadLeafName(HASHED, remainder)));
    execute("CREATE TABLE " + qualified(PLAIN) + " (col TEXT)");
    execute("INSERT INTO " + qualified(PLAIN) + " SELECT 'value' || g FROM generate_series(1, 100) g");
    execute("ANALYZE " + qualified(PLAIN));
  }

  @AfterAll
  public static void tearDown() throws Exception {
    try {
      for (String head : detachedHeads)
        execute("DROP TABLE IF EXISTS " + qualified(head));
      for (String table : spaceTables)
        SQLQuery.batchOf(XyzSpaceTableHelper.buildCleanUpQuery(SCHEMA, table, "_version_seq", OLD_LAYOUT)).writeBatch(dsp);
      execute("DROP TABLE IF EXISTS " + qualified(PLAIN));
    }
    finally {
      dsp.close();
    }
  }

  @Test
  public void fixtureCreatesAHashPartitionedHead() throws Exception {
    assertEquals("p", queryString("SELECT relkind::TEXT FROM pg_class WHERE oid = " + regclass(head(HASHED))));
    assertEquals(expectedLeafNames(HASHED), queryStrings("SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
        + "WHERE i.inhparent = " + regclass(head(HASHED)) + " ORDER BY c.relname COLLATE \"C\""));
    //Every leaf carries the check of the head
    assertEquals(HASHED_HEAD_LEAF_COUNT, queryLong("SELECT count(*) FROM pg_constraint co JOIN pg_inherits i ON i.inhrelid = co.conrelid "
        + "WHERE i.inhparent = " + regclass(head(HASHED)) + " AND co.contype = 'c' AND co.conname = '" + head(HASHED) + "_nv' "
        + "AND pg_get_constraintdef(co.oid) LIKE '%next_version = ''9223372036854775807''::bigint%'"));
  }

  @Test
  public void fixtureCascadesTheIndexesAndConstraintsOfTheRoot() throws Exception {
    long rootIndexes = queryLong("SELECT count(*) FROM pg_index WHERE indrelid = " + regclass(HASHED));
    assertEquals(IndexHelper.systemIndexes(OLD_LAYOUT).size() + 2, rootIndexes);
    //Per leaf: the number of indexes that belong to an index of the root, and the number of unique constraints
    List<String> perLeaf = queryStrings("""
        SELECT (SELECT count(DISTINCT ri.indexrelid) FROM pg_index li
                  CROSS JOIN LATERAL pg_partition_ancestors(li.indexrelid) a
                  JOIN pg_index ri ON ri.indexrelid = a.relid AND ri.indrelid = %1$s
                  WHERE li.indrelid = i.inhrelid)
            || ':' || (SELECT count(*) FROM pg_constraint co WHERE co.conrelid = i.inhrelid AND co.contype IN ('p', 'u'))
          FROM pg_inherits i WHERE i.inhparent = %2$s
        """.formatted(regclass(HASHED), regclass(head(HASHED))));
    assertEquals(HASHED_HEAD_LEAF_COUNT, perLeaf.size());
    perLeaf.forEach(row -> assertEquals(rootIndexes + ":2", row));
  }

  @Test
  public void fixtureSetsCollationCAndKeepsStorageAndCompression() throws Exception {
    //Root, history partition, head and leaves
    assertEquals(List.of("C:" + (3 + HASHED_HEAD_LEAF_COUNT)), queryStrings("SELECT co.collname || ':' || count(*) "
        + "FROM pg_partition_tree(" + regclass(HASHED) + ") t JOIN pg_attribute a ON a.attrelid = t.relid AND a.attname = 'id' "
        + "JOIN pg_collation co ON co.oid = a.attcollation GROUP BY co.collname"));
    //The columns of the root keep the storage and compression of a table without the fixture
    String columns = "SELECT a.attname || ':' || a.attstorage::TEXT || ':' || a.attcompression::TEXT FROM pg_attribute a "
        + "WHERE a.attrelid = %s AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attname";
    List<String> singleRootColumns = queryStrings(columns.formatted(regclass(SINGLE)));
    assertTrue(singleRootColumns.contains("id:m:l"), singleRootColumns.toString());
    assertEquals(singleRootColumns, queryStrings(columns.formatted(regclass(HASHED))));
    //Each table of the tree has them too
    for (String partition : queryStrings("SELECT c.relname FROM pg_partition_tree(" + regclass(HASHED) + ") t "
        + "JOIN pg_class c ON c.oid = t.relid WHERE t.level > 0"))
      assertEquals(singleRootColumns, queryStrings(columns.formatted(regclass(partition))), partition);
  }

  @Test
  public void fixtureKeepsTheHistoryPartition() throws Exception {
    String partition = "SELECT c.relkind::TEXT || ':' || pg_get_expr(c.relpartbound, c.oid) || ':' || i.inhparent::REGCLASS::TEXT "
        + "|| ':' || (SELECT count(*) FROM pg_index WHERE indrelid = c.oid) FROM pg_class c JOIN pg_inherits i ON i.inhrelid = c.oid "
        + "WHERE c.oid = %s";
    assertEquals(queryString(partition.formatted(regclass(SINGLE + "_p0"))).replace(SINGLE, "<t>"),
        queryString(partition.formatted(regclass(HASHED + "_p0"))).replace(HASHED, "<t>"));
  }

  @Test
  public void fixtureFailsOnATableWithRows() throws Exception {
    String table = PREFIX + "_r";
    createSpaceTable(table);
    insertRows(table, 1, 1);
    SQLException exception = assertThrows(SQLException.class, () -> replaceHead(table, true));
    assertTrue(exception.getMessage().contains("is not empty"), exception.getMessage());
    assertEquals("r", queryString("SELECT relkind::TEXT FROM pg_class WHERE oid = " + regclass(head(table))));
  }

  @Test
  public void cleanUpDropsTheLeaves() throws Exception {
    String table = PREFIX + "_c";
    createSpaceTable(table);
    replaceHead(table, true);
    String relations = "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        + "WHERE n.nspname = '" + SCHEMA + "' AND strpos(c.relname, '" + table + "') > 0";
    assertTrue(queryLong(relations) > HASHED_HEAD_LEAF_COUNT);
    SQLQuery.batchOf(XyzSpaceTableHelper.buildCleanUpQuery(SCHEMA, table, "_version_seq", OLD_LAYOUT)).writeBatch(dsp);
    assertEquals(0, queryLong(relations));
  }

  @Test
  public void treeLeaves() throws Exception {
    String leaves = "SELECT c.relname FROM xyz_tree_leaves(%s) l JOIN pg_class c ON c.oid = l ORDER BY c.relname COLLATE \"C\"";
    assertEquals(List.of(head(SINGLE)), queryStrings(leaves.formatted(regclass(head(SINGLE)))));
    assertEquals(expectedLeafNames(HASHED), queryStrings(leaves.formatted(regclass(head(HASHED)))));
    assertEquals(List.of(PLAIN), queryStrings(leaves.formatted(regclass(PLAIN))));
  }

  @Test
  public void treeTotalRelationSize() throws Exception {
    String sizes = "SELECT xyz_tree_total_relation_size(%1$s) || ':' || pg_total_relation_size(%1$s)";
    String singleSizes = queryString(sizes.formatted(regclass(head(SINGLE))));
    assertEquals(singleSizes.split(":")[1], singleSizes.split(":")[0]);
    assertTrue(Long.parseLong(singleSizes.split(":")[0]) > 0, singleSizes);
    String plainSizes = queryString(sizes.formatted(regclass(PLAIN)));
    assertEquals(plainSizes.split(":")[1], plainSizes.split(":")[0]);

    long hashedSize = queryLong("SELECT xyz_tree_total_relation_size(" + regclass(head(HASHED)) + ")");
    assertTrue(hashedSize > 0);
    assertEquals(queryLong("SELECT sum(pg_total_relation_size(inhrelid)) FROM pg_inherits WHERE inhparent = " + regclass(head(HASHED))),
        hashedSize);
  }

  @Test
  public void treeReltuples() throws Exception {
    assertEquals(queryDouble("SELECT reltuples FROM pg_class WHERE oid = " + regclass(head(SINGLE))),
        queryDouble("SELECT xyz_tree_reltuples(" + regclass(head(SINGLE)) + ")"));
    assertEquals(ROWS, queryDouble("SELECT xyz_tree_reltuples(" + regclass(head(HASHED)) + ")"), ROWS * 0.05);
  }

  @Test
  public void treeReltuplesOfAPartlyAnalyzedAndOfAGrowingHashedHead() throws Exception {
    String table = PREFIX + "_x";
    createSpaceTable(table);
    replaceHead(table, false);
    insertRows(table, 1, 100);
    String reltuples = "SELECT xyz_tree_reltuples(" + regclass(head(table)) + ")";

    for (int remainder = 0; remainder < HASHED_HEAD_LEAF_COUNT - 1; remainder++)
      execute("ANALYZE " + qualified(hashedHeadLeafName(table, remainder)));
    assertEquals(-1, queryDouble(reltuples));
    //The basis of the estimates counts the leaf that was never analyzed as empty, as a sum of per-leaf estimates did
    assertEquals(queryDouble("SELECT sum(c.reltuples) FROM xyz_tree_leaves(" + regclass(head(table)) + ") l JOIN pg_class c "
        + "ON c.oid = l WHERE c.reltuples >= 0"),
        queryDouble("SELECT reltuples FROM xyz_tree_estimation_basis(" + regclass(head(table)) + ")"));

    execute("ANALYZE " + qualified(hashedHeadLeafName(table, HASHED_HEAD_LEAF_COUNT - 1)));
    assertEquals(100, queryDouble(reltuples), 5);

    //More rows and an analysis of the leaves only: the sum follows, the head's own value is never refreshed
    insertRows(table, 101, 600);
    for (int remainder = 0; remainder < HASHED_HEAD_LEAF_COUNT; remainder++)
      execute("ANALYZE " + qualified(hashedHeadLeafName(table, remainder)));
    assertEquals(600, queryDouble(reltuples), 30);
  }

  @Test
  public void treeSampleRows() throws Exception {
    String sampleRows = "SELECT xyz_tree_sample_rows(%s, 1000)";
    assertEquals((long) Math.ceil(1000d / HASHED_HEAD_LEAF_COUNT), queryLong(sampleRows.formatted(regclass(head(HASHED)))));
    assertEquals(1000, queryLong(sampleRows.formatted(regclass(head(SINGLE)))));
    assertEquals(1000, queryLong(sampleRows.formatted(regclass(PLAIN))));
  }

  @Test
  public void treeEstimationBasis() throws Exception {
    String basis = "SELECT c.relname || ':' || b.reltuples FROM xyz_tree_estimation_basis(%s) b JOIN pg_class c ON c.oid = b.leaf";
    //One leaf with the most rows of all leaves, and the rows of the whole head
    List<String> hashed = queryStrings(basis.formatted(regclass(head(HASHED))));
    assertEquals(1, hashed.size(), hashed.toString());
    String leaf = hashed.get(0).split(":")[0];
    assertTrue(expectedLeafNames(HASHED).contains(leaf), leaf);
    assertEquals(queryDouble("SELECT max(c.reltuples) FROM xyz_tree_leaves(" + regclass(head(HASHED)) + ") l JOIN pg_class c ON c.oid = l"),
        queryDouble("SELECT reltuples FROM pg_class WHERE oid = " + regclass(leaf)));
    assertEquals(queryDouble("SELECT xyz_tree_reltuples(" + regclass(head(HASHED)) + ")"), Double.parseDouble(hashed.get(0).split(":")[1]));
    //A table without partitions stands for itself
    assertEquals(List.of(head(SINGLE) + ":" + queryString("SELECT reltuples FROM pg_class WHERE oid = " + regclass(head(SINGLE)))),
        queryStrings(basis.formatted(regclass(head(SINGLE)))));
    assertEquals(List.of(PLAIN + ":" + queryString("SELECT reltuples FROM pg_class WHERE oid = " + regclass(PLAIN))),
        queryStrings(basis.formatted(regclass(PLAIN))));
  }

  @Test
  public void hashLeaves() throws Exception {
    String hashLeaves = "SELECT h.modulus || ':' || h.remainder || ':' || c.relname FROM xyz_hash_leaves(%s) h "
        + "JOIN pg_class c ON c.oid = h.leaf";
    assertEquals(expectedHashLeaves(HASHED), queryStrings(hashLeaves.formatted(regclass(head(HASHED)))));
    assertEquals(List.of(), queryStrings(hashLeaves.formatted(regclass(head(SINGLE)))));
    assertEquals(List.of(), queryStrings(hashLeaves.formatted(regclass(PLAIN))));
    //The range partitions of the root are no hash partitions
    assertEquals(List.of(), queryStrings(hashLeaves.formatted(regclass(HASHED))));
  }

  @Test
  public void hashLeavesAndTreeLeavesOfADetachedHead() throws Exception {
    String table = PREFIX + "_d";
    createSpaceTable(table);
    replaceHead(table, false);
    detachedHeads.add(head(table));
    execute("ALTER TABLE " + qualified(table) + " DETACH PARTITION " + qualified(head(table)));
    assertEquals(expectedHashLeaves(table), queryStrings("SELECT h.modulus || ':' || h.remainder || ':' || c.relname "
        + "FROM xyz_hash_leaves(" + regclass(head(table)) + ") h JOIN pg_class c ON c.oid = h.leaf"));
    assertEquals(HASHED_HEAD_LEAF_COUNT, queryLong("SELECT count(*) FROM xyz_tree_leaves(" + regclass(head(table)) + ")"));
  }

  @Test
  public void helpersReturnNullForNull() throws Exception {
    String missing = "to_regclass('" + SCHEMA + ".\"" + PREFIX + "_missing\"')";
    assertNull(queryString("SELECT xyz_tree_total_relation_size(" + missing + ")::TEXT"));
    assertNull(queryString("SELECT xyz_tree_reltuples(" + missing + ")::TEXT"));
    assertNull(queryString("SELECT xyz_tree_total_relation_size(NULL)::TEXT"));
    assertNull(queryString("SELECT xyz_tree_reltuples(NULL)::TEXT"));
    assertNull(queryString("SELECT xyz_tree_sample_rows(" + missing + ", 1000)::TEXT"));
    assertNull(queryString("SELECT xyz_tree_sample_rows(NULL, 1000)::TEXT"));
    assertEquals(0, queryLong("SELECT count(*) FROM xyz_tree_estimation_basis(NULL)"));
    assertEquals(0, queryLong("SELECT count(*) FROM xyz_tree_leaves(NULL)"));
    assertEquals(0, queryLong("SELECT count(*) FROM xyz_hash_leaves(NULL)"));
    assertEquals(0, queryLong("SELECT count(*) FROM xyz_history_partitions(NULL)"));
  }

  @Test
  public void historyPartitions() throws Exception {
    String single = PREFIX + "_hs", hashed = PREFIX + "_hh";
    createSpaceTable(single);
    createSpaceTable(hashed);
    replaceHead(hashed, false);
    String history = "SELECT c.relname || ':' || h.range_min || ':' || h.range_max FROM xyz_history_partitions(%s) h "
        + "JOIN pg_class c ON c.oid = h.partition";
    for (String table : List.of(single, hashed)) {
      assertEquals(List.of(table + "_p0:0:100000"), queryStrings(history.formatted(regclass(table))));
      for (int partitionNo = 2; partitionNo > 0; partitionNo--)
        execute("SELECT xyz_create_history_partition('" + SCHEMA + "', '" + table + "', " + partitionNo + ", 100000)");
      //Ordered by the range, never the head or a partition of it
      assertEquals(List.of(table + "_p0:0:100000", table + "_p1:100000:200000", table + "_p2:200000:300000"),
          queryStrings(history.formatted(regclass(table))));
      assertEquals(List.of(), queryStrings(history.formatted(regclass(head(table)))));
    }
    assertEquals(List.of(), queryStrings(history.formatted(regclass(PLAIN))));
  }

  private static void createSpaceTable(String table) throws SQLException {
    spaceTables.add(table);
    SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateSpaceTableQueriesForTests(SCHEMA, table)).writeBatch(dsp);
  }

  /**
   * Runs the substituted text of the fixture over plain JDBC.
   */
  private static void replaceHead(String table, boolean idCollateC) throws SQLException {
    for (SQLQuery query : XyzSpaceTableHelper.buildReplaceEmptyHeadWithHashedHeadQueries(SCHEMA, table, HASHED_HEAD_LEAF_COUNT,
        idCollateC))
      execute(query.substitute().text());
  }

  private static void insertRows(String table, int from, int to) throws SQLException {
    execute("""
        INSERT INTO %s (id, version, operation, author, jsondata, geo)
          SELECT 'f' || g, 1, 'I', 'test', jsonb_build_object('id', 'f' || g, 'type', 'Feature', 'properties',
              jsonb_build_object('cat', g %% 10, 'n', g, '@ns:com:here:xyz', jsonb_build_object('createdAt', 0, 'updatedAt', 0))),
            ST_Force3D(ST_SetSRID(ST_MakePoint(random() * 10, random() * 10), 4326))
          FROM generate_series(%d, %d) g
        """.formatted(qualified(table), from, to));
  }

  private static String head(String table) {
    return table + HEAD_TABLE_SUFFIX;
  }

  private static String qualified(String table) {
    return "\"" + SCHEMA + "\".\"" + table + "\"";
  }

  private static String regclass(String table) {
    return "'" + qualified(table) + "'::REGCLASS";
  }

  private static List<String> expectedLeafNames(String table) {
    return IntStream.range(0, HASHED_HEAD_LEAF_COUNT).mapToObj(remainder -> hashedHeadLeafName(table, remainder)).sorted().toList();
  }

  private static List<String> expectedHashLeaves(String table) {
    return IntStream.range(0, HASHED_HEAD_LEAF_COUNT)
        .mapToObj(remainder -> HASHED_HEAD_LEAF_COUNT + ":" + remainder + ":" + hashedHeadLeafName(table, remainder))
        .toList();
  }

  private static void execute(String sql) throws SQLException {
    try (Connection connection = dsp.getWriter().getConnection(); Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private static List<String> queryStrings(String sql) throws SQLException {
    try (Connection connection = dsp.getWriter().getConnection(); Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery(sql)) {
      List<String> rows = new ArrayList<>();
      while (result.next())
        rows.add(result.getString(1));
      return rows;
    }
  }

  private static String queryString(String sql) throws SQLException {
    List<String> rows = queryStrings(sql);
    assertEquals(1, rows.size(), sql);
    return rows.get(0);
  }

  private static long queryLong(String sql) throws SQLException {
    return Long.parseLong(queryString(sql));
  }

  private static double queryDouble(String sql) throws SQLException {
    return Double.parseDouble(queryString(sql));
  }
}

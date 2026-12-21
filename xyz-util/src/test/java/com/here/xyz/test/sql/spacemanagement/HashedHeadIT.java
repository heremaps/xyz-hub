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
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.db.pg.SQLError;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper.HeadLayout;
import java.io.IOException;
import java.io.StringReader;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.postgresql.copy.CopyManager;
import org.postgresql.core.BaseConnection;

/**
 * Tests the hashed-head fixture of {@link XyzSpaceTableHelper} and the SQL helpers over the partition tree of common.sql on a
 * single head, a hash-partitioned head and a plain table, and the statements of the import into an empty layer that prepare,
 * load and attach a detached hash-partitioned head.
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
  private static final List<SystemIndex> SYSTEM_INDEXES = IndexHelper.systemIndexes(OLD_LAYOUT);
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

  @Test
  public void prepareCreatesADetachedHashedHeadWithCollationC() throws Exception {
    String table = PREFIX + "_pr";
    createSpaceTable(table);
    String idColumns = "SELECT c.relname || ':' || co.collname || ':' || a.attstorage::TEXT || ':' || a.attcompression::TEXT "
        + "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'id' "
        + "JOIN pg_collation co ON co.oid = a.attcollation WHERE n.nspname = '" + SCHEMA + "' AND c.relkind IN ('r', 'p') "
        + "AND starts_with(c.relname, '" + table + "') ORDER BY c.relname COLLATE \"C\"";
    List<String> before = queryStrings(idColumns);
    assertEquals(3, before.size(), before.toString());
    //Root, history partition and single head have the same storage and compression of id (":<storage>:<compression>")
    Set<String> storageBefore = before.stream().map(row -> row.substring(row.indexOf(':', row.indexOf(':') + 1)))
        .collect(Collectors.toSet());
    assertEquals(1, storageBefore.size(), before.toString());

    prepare(table);
    assertEquals(new HeadLayout(true, true, false, HASHED_HEAD_LEAF_COUNT, expectedLeafNamesByRemainder(table)), headLayout(table));
    //Root, history partition, head and leaves: collation C, the storage and compression of id as before
    List<String> after = queryStrings(idColumns);
    assertEquals(3 + HASHED_HEAD_LEAF_COUNT, after.size(), after.toString());
    after.forEach(row -> assertTrue(row.endsWith(":C" + storageBefore.iterator().next()), row + " " + before));
    assertEquals("r", queryString("SELECT relkind::TEXT FROM pg_class WHERE oid = " + regclass(table + "_p0")));
    //No index on the head, every leaf carries the check of the head
    assertEquals(0, queryLong("SELECT count(*) FROM pg_index i JOIN xyz_tree_leaves(" + regclass(head(table)) + ") l ON l = i.indrelid"));
    assertEquals(HASHED_HEAD_LEAF_COUNT, queryLong("SELECT count(*) FROM pg_constraint co JOIN pg_inherits i ON i.inhrelid = co.conrelid "
        + "WHERE i.inhparent = " + regclass(head(table)) + " AND co.conname = '" + head(table) + "_nv'"));

    //A second run is a no-op
    long headOid = queryLong("SELECT " + regclass(head(table)) + "::OID");
    prepare(table);
    assertEquals(headOid, queryLong("SELECT " + regclass(head(table)) + "::OID"));
  }

  @Test
  public void prepareFailsOnATableWithRows() throws Exception {
    String withHeadRow = PREFIX + "_n1", withHistoryRow = PREFIX + "_n2";
    createSpaceTable(withHeadRow);
    createSpaceTable(withHistoryRow);
    insertRows(withHeadRow, 1, 1);
    //A row of an older version, only in the history partition
    execute("INSERT INTO " + qualified(withHistoryRow) + " (id, version, next_version, operation) VALUES ('old', 1, 2, 'I')");
    assertEquals(1, queryLong("SELECT count(*) FROM " + qualified(withHistoryRow + "_p0")));
    for (String table : List.of(withHeadRow, withHistoryRow)) {
      SQLException exception = assertThrows(SQLException.class, () -> prepare(table));
      assertEquals(SQLError.IMPORT_TARGET_NOT_EMPTY, SQLError.fromErrorCode(exception.getSQLState()), exception.getMessage());
      assertEquals(new HeadLayout(true, false, true, 0, List.of()), headLayout(table));
    }
  }

  @Test
  public void prepareReplacesTheHashedHeadOfAnErasedTable() throws Exception {
    String table = PREFIX + "_e";
    createSpaceTable(table);
    replaceHead(table, true);
    insertRows(table, 1, 50);
    //What EraseSpace does
    execute("TRUNCATE TABLE " + qualified(table));
    assertEquals(new HeadLayout(true, true, true, HASHED_HEAD_LEAF_COUNT, expectedLeafNamesByRemainder(table)), headLayout(table));
    prepare(table);
    assertEquals(new HeadLayout(true, true, false, HASHED_HEAD_LEAF_COUNT, expectedLeafNamesByRemainder(table)), headLayout(table));
  }

  @Test
  public void loadAttachAndSequenceOfAHashedHead() throws Exception {
    String table = PREFIX + "_l";
    createSpaceTable(table);
    prepare(table);
    copyRows(head(table), "a\t1\tI\tauthor\t10\nb\t1\tI\tauthor\t30\nc\t1\tI\tauthor\t20\n");
    //Each row is in the leaf of its hash
    assertEquals(List.of("a", "b", "c"), queryStrings("SELECT h.id FROM " + qualified(head(table)) + " h "
        + "JOIN xyz_hash_leaves(" + regclass(head(table)) + ") l ON l.leaf = h.tableoid "
        + "WHERE satisfies_hash_partition(" + regclass(head(table)) + ", l.modulus, l.remainder, h.id) ORDER BY h.id"));

    buildLeafIndexes(table);
    //Each statement a second time: nothing changes
    List<String> leafIndexes = leafIndexOids(table);
    assertEquals(HASHED_HEAD_LEAF_COUNT * (SYSTEM_INDEXES.size() + 2), leafIndexes.size());
    buildLeafIndexes(table);
    assertEquals(leafIndexes, leafIndexOids(table));
    assertEquals(List.of(), missingLeafIndexes(table));

    buildHeadIndexes(table);
    attach(table);
    //The attach built no index, neither on a leaf nor anywhere else under the head
    assertEquals(leafIndexes, leafIndexOids(table));
    assertEquals(SYSTEM_INDEXES.size() + 2, queryLong("SELECT count(*) FROM pg_index WHERE indrelid = " + regclass(head(table))));
    assertEquals(new HeadLayout(true, true, true, HASHED_HEAD_LEAF_COUNT, expectedLeafNamesByRemainder(table)), headLayout(table));
    assertEquals(List.of(head(table) + "_primKey:p", head(table) + "_unique:u"), queryStrings("SELECT conname || ':' || contype::TEXT "
        + "FROM pg_constraint WHERE conrelid = " + regclass(head(table)) + " AND contype IN ('p', 'u') ORDER BY conname COLLATE \"C\""));
    assertEquals(3, queryLong("SELECT count(*) FROM " + qualified(table)));
    //Every index of the root has the one of the head as partition
    assertEquals(0, queryLong("SELECT count(*) FROM pg_index ri WHERE ri.indrelid = " + regclass(table) + " AND NOT EXISTS ("
        + "SELECT 1 FROM pg_inherits i JOIN pg_index hi ON hi.indexrelid = i.inhrelid WHERE i.inhparent = ri.indexrelid "
        + "AND hi.indrelid = " + regclass(head(table)) + ")"));
    //A second run is a no-op
    attach(table);

    execute(XyzSpaceTableHelper.buildSetISequencePastMaxQuery(SCHEMA, table).substitute().text());
    assertEquals(31, queryLong("SELECT nextval('" + qualified(table + "_i_seq") + "')"));
  }

  @Test
  public void attachAndSequenceOfAnEmptyHashedHead() throws Exception {
    String table = PREFIX + "_z";
    createSpaceTable(table);
    prepare(table);
    buildLeafIndexes(table);
    //A missing leaf index is listed, and the statements of the leaf create it again
    String leaf = hashedHeadLeafName(table, 7);
    String dropped = IndexHelper.leafIndexName(leaf, "viz");
    execute("DROP INDEX " + qualified(dropped));
    assertEquals(List.of(dropped), missingLeafIndexes(table));
    runAll(IndexHelper.buildLeafIndexQueries(SCHEMA, leaf, SYSTEM_INDEXES, Map.of()));
    assertEquals(List.of(), missingLeafIndexes(table));
    List<String> leafIndexes = leafIndexOids(table);

    buildHeadIndexes(table);
    attach(table);
    assertEquals(leafIndexes, leafIndexOids(table));
    assertEquals(new HeadLayout(true, true, true, HASHED_HEAD_LEAF_COUNT, expectedLeafNamesByRemainder(table)), headLayout(table));
    assertEquals(0, queryLong("SELECT count(*) FROM " + qualified(table)));
    execute(XyzSpaceTableHelper.buildSetISequencePastMaxQuery(SCHEMA, table).substitute().text());
    assertEquals(1, queryLong("SELECT nextval('" + qualified(table + "_i_seq") + "')"));
  }

  @Test
  public void duplicateIdsOfALeaf() throws Exception {
    String table = PREFIX + "_u";
    createSpaceTable(table);
    prepare(table);
    String leaf = hashedHeadLeafName(table, 3);
    List<String> ids = queryStrings("SELECT 'd' || g FROM generate_series(1, 1000) g WHERE satisfies_hash_partition("
        + regclass(head(table)) + ", " + HASHED_HEAD_LEAF_COUNT + ", 3, 'd' || g) ORDER BY ('d' || g) COLLATE \"C\" LIMIT 3");
    copyRows(head(table), ids.stream().map(id -> id + "\t1\tI\tauthor\t1\n").collect(Collectors.joining())
        + ids.get(0) + "\t1\tI\tauthor\t2\n" + ids.get(1) + "\t1\tI\tauthor\t3\n");
    SQLException exception = assertThrows(SQLException.class,
        () -> runAll(IndexHelper.buildLeafIndexQueries(SCHEMA, leaf, SYSTEM_INDEXES, Map.of())));
    assertEquals(SQLError.DUPLICATE_KEY, SQLError.fromErrorCode(exception.getSQLState()), exception.getMessage());
    List<String> duplicates = XyzSpaceTableHelper.buildLoadDuplicateIdsQuery(SCHEMA, leaf, 100).run(dsp, rs -> {
      List<String> rows = new ArrayList<>();
      while (rs.next())
        rows.add(rs.getLong("duplicate_ids") + ":" + rs.getString("id"));
      return rows;
    });
    assertEquals(List.of("2:" + ids.get(0), "2:" + ids.get(1)), duplicates);
    assertEquals(List.of(), XyzSpaceTableHelper.buildLoadDuplicateIdsQuery(SCHEMA, hashedHeadLeafName(table, 4), 100)
        .run(dsp, rs -> rs.next() ? List.of(rs.getString("id")) : List.of()));
  }

  @Test
  public void rootIndexesAfterTheAttachBuildOnlyOnTheHistoryPartition() throws Exception {
    String table = PREFIX + "_ri";
    createSpaceTable(table);
    //The import into an empty layer drops the system indexes of the root first and creates them after the import
    for (SystemIndex index : SYSTEM_INDEXES)
      execute("DROP INDEX " + qualified(index.getIndexName(table)) + " CASCADE");
    prepare(table);
    copyRows(head(table), "a\t1\tI\tauthor\t1\nb\t1\tI\tauthor\t2\n");
    buildLeafIndexes(table);
    buildHeadIndexes(table);
    attach(table);
    List<String> leafIndexes = leafIndexOids(table);
    String headIndexes = "SELECT array_agg(indexrelid ORDER BY indexrelid)::TEXT FROM pg_index WHERE indrelid = " + regclass(head(table));
    String headIndexesBefore = queryString(headIndexes);

    runAll(IndexHelper.buildSpaceTableIndexQueries(SCHEMA, table, SYSTEM_INDEXES));
    //The root's indexes attached the ones of the head, and only the history partition got new ones
    assertEquals(leafIndexes, leafIndexOids(table));
    assertEquals(headIndexesBefore, queryString(headIndexes));
    assertEquals(SYSTEM_INDEXES.size() + 2, queryLong("SELECT count(*) FROM pg_index WHERE indrelid = " + regclass(table + "_p0")));
    assertEquals(SYSTEM_INDEXES.size() + 2, queryLong("SELECT count(*) FROM pg_index ri WHERE ri.indrelid = " + regclass(table)
        + " AND EXISTS (SELECT 1 FROM pg_inherits i JOIN pg_index hi ON hi.indexrelid = i.inhrelid WHERE i.inhparent = ri.indexrelid "
        + "AND hi.indrelid = " + regclass(head(table)) + ")"));
  }

  @Test
  public void singleHeadBackOnAnEmptyHashedHead() throws Exception {
    String table = PREFIX + "_b", withHistoryRow = PREFIX + "_bh";
    for (String t : List.of(table, withHistoryRow)) {
      createSpaceTable(t);
      replaceHead(t, true);
    }
    //A layer whose head is empty but whose history partition holds a row
    execute("INSERT INTO " + qualified(withHistoryRow) + " (id, version, next_version, operation) VALUES ('old', 1, 2, 'I')");
    String historyPartition = "SELECT %s::OID || ':' || (SELECT count(*) FROM %s) || ':' "
        + "|| (SELECT count(*) FROM pg_index WHERE indrelid = %1$s)";
    for (String t : List.of(table, withHistoryRow)) {
      String historyBefore = queryString(historyPartition.formatted(regclass(t + "_p0"), qualified(t + "_p0")));
      replaceWithSingleHead(t);
      assertEquals(new HeadLayout(true, false, true, 0, List.of()), headLayout(t));
      //The head got the constraints and indexes of the root, and its collation of id
      assertEquals(2, queryLong("SELECT count(*) FROM pg_constraint WHERE conrelid = " + regclass(head(t)) + " AND contype IN ('p', 'u')"));
      assertEquals(SYSTEM_INDEXES.size() + 2, queryLong("SELECT count(*) FROM pg_index WHERE indrelid = " + regclass(head(t))));
      assertEquals("C", queryString("SELECT co.collname FROM pg_attribute a JOIN pg_collation co ON co.oid = a.attcollation "
          + "WHERE a.attrelid = " + regclass(head(t)) + " AND a.attname = 'id'"));
      assertEquals(historyBefore, queryString(historyPartition.formatted(regclass(t + "_p0"), qualified(t + "_p0"))));
      //A second run is a no-op
      long headOid = queryLong("SELECT " + regclass(head(t)) + "::OID");
      replaceWithSingleHead(t);
      assertEquals(headOid, queryLong("SELECT " + regclass(head(t)) + "::OID"));
    }
  }

  @Test
  public void singleHeadBackChangesNothingOnAHeadWithRowsOrASingleHead() throws Exception {
    for (String table : List.of(HASHED, SINGLE)) {
      String head = "SELECT " + regclass(head(table)) + "::OID || ':' || (SELECT count(*) FROM " + qualified(head(table)) + ")";
      String before = queryString(head);
      replaceWithSingleHead(table);
      assertEquals(before, queryString(head), table);
    }
  }

  @Test
  public void dropOfADetachedHeadAndASingleHeadAgain() throws Exception {
    String table = PREFIX + "_dr";
    createSpaceTable(table);
    prepare(table);
    execute(XyzSpaceTableHelper.buildDropDetachedHeadQuery(SCHEMA, table).substitute().text());
    assertEquals(new HeadLayout(false, false, false, 0, List.of()), headLayout(table));
    SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateHeadPartitionQuery(SCHEMA, table, OLD_LAYOUT)).writeBatch(dsp);
    assertEquals(new HeadLayout(true, false, true, 0, List.of()), headLayout(table));
    //An attached head is never dropped
    execute(XyzSpaceTableHelper.buildDropDetachedHeadQuery(SCHEMA, table).substitute().text());
    assertEquals(new HeadLayout(true, false, true, 0, List.of()), headLayout(table));
  }

  @Test
  public void cleanUpDropsATableWithADetachedHead() throws Exception {
    String table = PREFIX + "_q";
    createSpaceTable(table);
    prepare(table);
    String relations = "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        + "WHERE n.nspname = '" + SCHEMA + "' AND starts_with(c.relname, '" + table + "')";
    assertTrue(queryLong(relations) > HASHED_HEAD_LEAF_COUNT);
    SQLQuery.batchOf(XyzSpaceTableHelper.buildCleanUpQuery(SCHEMA, table, "_version_seq", OLD_LAYOUT)).writeBatch(dsp);
    assertEquals(0, queryLong(relations));
  }

  private static void prepare(String table) throws SQLException {
    execute(XyzSpaceTableHelper.buildPrepareDetachedHashedHeadQuery(SCHEMA, table, HASHED_HEAD_LEAF_COUNT).substitute().text());
  }

  private static void attach(String table) throws SQLException {
    execute(XyzSpaceTableHelper.buildAttachHashedHeadQuery(SCHEMA, table).substitute().text());
  }

  /**
   * Runs the statements of every leaf, as the leaf tasks of the import do.
   */
  private static void buildLeafIndexes(String table) throws SQLException {
    for (int remainder = 0; remainder < HASHED_HEAD_LEAF_COUNT; remainder++)
      runAll(IndexHelper.buildLeafIndexQueries(SCHEMA, hashedHeadLeafName(table, remainder), SYSTEM_INDEXES, Map.of()));
  }

  private static void buildHeadIndexes(String table) throws SQLException {
    runAll(IndexHelper.buildHeadIndexQueries(SCHEMA, table, expectedLeafNamesByRemainder(table), SYSTEM_INDEXES, Map.of()));
  }

  private static List<String> missingLeafIndexes(String table) throws SQLException {
    List<String> expected = expectedLeafNamesByRemainder(table).stream()
        .flatMap(leaf -> IndexHelper.leafIndexNames(leaf, SYSTEM_INDEXES, List.of()).stream()).toList();
    return IndexHelper.buildLoadMissingLeafIndexesQuery(SCHEMA, table, expected).run(dsp, rs -> {
      List<String> rows = new ArrayList<>();
      while (rs.next())
        rows.add(rs.getString("missing_index"));
      return rows;
    });
  }

  /**
   * @return The oids of all indexes of the leaves of the head, sorted
   */
  private static List<String> leafIndexOids(String table) throws SQLException {
    return queryStrings("SELECT i.indexrelid::BIGINT::TEXT FROM xyz_tree_leaves(" + regclass(head(table)) + ") l "
        + "JOIN pg_index i ON i.indrelid = l ORDER BY i.indexrelid");
  }

  /**
   * Runs the substituted texts of the queries one by one, as the import embeds them.
   */
  private static void runAll(List<SQLQuery> queries) throws SQLException {
    for (SQLQuery query : queries)
      execute(query.substitute().text());
  }

  private static void replaceWithSingleHead(String table) throws SQLException {
    execute(XyzSpaceTableHelper.buildReplaceEmptyHashedHeadWithSingleHeadQuery(SCHEMA, table).substitute().text());
  }

  private static HeadLayout headLayout(String table) throws SQLException {
    return XyzSpaceTableHelper.buildLoadHeadLayoutQuery(SCHEMA, table).run(dsp, HeadLayout::fromResultSet);
  }

  /**
   * Loads rows with the columns id, version, operation, author and i in the text format of COPY, as the import does.
   */
  private static void copyRows(String table, String rows) throws SQLException, IOException {
    try (Connection connection = dsp.getWriter().getConnection()) {
      new CopyManager(connection.unwrap(BaseConnection.class)).copyIn("COPY " + qualified(table)
          + " (id, version, operation, author, i) FROM STDIN", new StringReader(rows));
    }
  }

  private static List<String> expectedLeafNamesByRemainder(String table) {
    return IntStream.range(0, HASHED_HEAD_LEAF_COUNT).mapToObj(remainder -> hashedHeadLeafName(table, remainder)).toList();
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

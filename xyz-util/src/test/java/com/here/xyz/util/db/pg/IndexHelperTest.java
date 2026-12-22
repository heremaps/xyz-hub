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

package com.here.xyz.util.db.pg;

import static com.here.xyz.util.db.ConnectorParameters.TableLayout.OLD_LAYOUT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelperTest.assertNoWrapperTag;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class IndexHelperTest {
  private static final String LEAF = XyzSpaceTableHelper.hashedHeadLeafName("t", 3);
  private static final Map<String, String> DATATYPES = new LinkedHashMap<>(Map.of("name", "string"));

  static {
    DATATYPES.put("tags::array", "array");
  }

  @Test
  void leafStatementsInTheirOrder() {
    List<String> sql = texts(IndexHelper.buildLeafIndexQueries("public", LEAF, IndexHelper.systemIndexes(OLD_LAYOUT), DATATYPES));
    assertEquals(2 * 2 + 7 + 2, sql.size(), sql.toString());
    assertTrue(sql.get(0).endsWith("CREATE UNIQUE INDEX IF NOT EXISTS \"t_head_h3_unique\" ON \"public\".\"t_head_h3\" (id, next_version)"),
        sql.get(0));
    assertTrue(sql.get(1).contains("ADD CONSTRAINT %I UNIQUE USING INDEX %I', 'public', 't_head_h3', 't_head_h3_unique', "
        + "'t_head_h3_unique');"), sql.get(1));
    assertTrue(sql.get(1).contains("conname = 't_head_h3_unique'::NAME"), sql.get(1));
    assertTrue(sql.get(2).endsWith("CREATE UNIQUE INDEX IF NOT EXISTS \"t_head_h3_primKey\" ON \"public\".\"t_head_h3\" "
        + "(id, version, next_version)"), sql.get(2));
    assertTrue(sql.get(3).contains("ADD CONSTRAINT %I PRIMARY KEY USING INDEX %I'"), sql.get(3));
    assertTrue(sql.get(4).contains("IF NOT EXISTS \"idx_t_head_h3_geo\" ON \"public\".\"t_head_h3\" USING GIST (geo)"), sql.get(4));
    assertTrue(sql.get(9).contains("IF NOT EXISTS \"idx_t_head_h3_viz\" ON \"public\".\"t_head_h3\" USING BTREE "
        + "((left(md5('' || i), 5)))"), sql.get(9));
    //The on-demand indexes with the given datatype, not one sampled per leaf
    String nameIndex = new OnDemandIndex().withPropertyPath("name").getIndexName("t_head_h3");
    assertTrue(sql.get(11).endsWith("SELECT xyz_index_creation_on_property_object('public', 't_head_h3', 'name', '" + nameIndex
        + "', 'string', 'm', 'jsondata')"), sql.get(11));
    assertTrue(sql.get(12).contains("'tags::array', '" + new OnDemandIndex().withPropertyPath("tags::array").getIndexName("t_head_h3")
        + "', 'array', 'm', 'jsondata')"), sql.get(12));
    for (String statement : sql) {
      assertFalse(statement.contains("xyz_property_datatype") || statement.contains("?") || statement.contains("${")
          || statement.contains("#{"), statement);
      assertNoWrapperTag(statement);
    }
    for (int i : new int[]{1, 3})
      assertTrue(sql.get(i).matches("(?s)(/\\*labels\\(.*\\)\\*/ )?DO \\$hh\\$\n.*\nEND \\$hh\\$"), sql.get(i));
  }

  @Test
  void leafIndexNamesFollowTheStatements() {
    List<String> names = IndexHelper.leafIndexNames(LEAF, IndexHelper.systemIndexes(OLD_LAYOUT), DATATYPES.keySet());
    assertEquals(List.of("t_head_h3_unique", "t_head_h3_primKey", "idx_t_head_h3_geo", "idx_t_head_h3_versionid",
        "idx_t_head_h3_nextversion", "idx_t_head_h3_operation", "idx_t_head_h3_serial", "idx_t_head_h3_viz", "idx_t_head_h3_author",
        new OnDemandIndex().withPropertyPath("name").getIndexName(LEAF),
        new OnDemandIndex().withPropertyPath("tags::array").getIndexName(LEAF)), names);
    List<String> sql = texts(IndexHelper.buildLeafIndexQueries("public", LEAF, IndexHelper.systemIndexes(OLD_LAYOUT), DATATYPES));
    for (int i = 0; i < names.size(); i++) {
      int statement = i < 2 ? 2 * i : i + 2;
      assertTrue(sql.get(statement).contains(names.get(i)), names.get(i) + " in " + sql.get(statement));
    }
  }

  @Test
  void longLeafNamesGetAHashedIndexName() {
    //A root of 54 bytes, the longest a hashed head allows, gives leaves of 63 bytes
    String root = "a".repeat(54);
    String leaf14 = XyzSpaceTableHelper.hashedHeadLeafName(root, 14), leaf15 = XyzSpaceTableHelper.hashedHeadLeafName(root, 15);
    assertEquals(63, leaf15.length());
    String name15 = IndexHelper.leafIndexName(leaf15, "nextversion");
    assertTrue(name15.matches("idx_[0-9a-f]{16}_nextversion"), name15);
    assertNotEquals(name15, IndexHelper.leafIndexName(leaf14, "nextversion"));
    assertNotEquals(name15, IndexHelper.leafIndexName(leaf15, "versionid"));
    for (String name : IndexHelper.leafIndexNames(leaf15, IndexHelper.systemIndexes(OLD_LAYOUT), DATATYPES.keySet()))
      assertTrue(name.getBytes(StandardCharsets.UTF_8).length <= 63, name);
    assertTrue(IndexHelper.leafIndexNames(leaf15, List.of(), List.of()).get(0).matches("h[0-9a-f]{16}_unique"));
    //A name that fits is kept
    assertEquals("idx_t_head_h3_geo", IndexHelper.leafIndexName(LEAF, "geo"));
    String fitting = "b".repeat(63 - "idx__geo".length());
    assertEquals("idx_" + fitting + "_geo", IndexHelper.leafIndexName(fitting, "geo"));
  }

  @Test
  void headIndexesAreCreatedOnOnlyTheHeadAndAttachTheLeafIndexes() {
    List<String> leaves = List.of(XyzSpaceTableHelper.hashedHeadLeafName("t", 0), XyzSpaceTableHelper.hashedHeadLeafName("t", 1));
    List<String> sql = texts(IndexHelper.buildHeadIndexQueries("public", "t", leaves, List.of(SystemIndex.GEO, SystemIndex.SERIAL),
        Map.of("name", "string")));
    assertEquals(6, sql.size(), sql.toString());
    assertTrue(sql.get(0).contains("IF NOT EXISTS \"idx_t_head_geo\" ON ONLY \"public\".\"t_head\" USING GIST (geo)"), sql.get(0));
    assertTrue(sql.get(1).contains("parent_index REGCLASS := format('%I.%I', 'public', 'idx_t_head_geo')::REGCLASS;"), sql.get(1));
    assertTrue(sql.get(1).contains("ARRAY[format('%I.%I', 'public', 'idx_t_head_h0_geo'), format('%I.%I', 'public', "
        + "'idx_t_head_h1_geo')]::TEXT[]"), sql.get(1));
    assertTrue(sql.get(1).contains("IF NOT EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = leaf_index::REGCLASS AND inhparent = "
        + "parent_index) THEN\n      EXECUTE format('ALTER INDEX %s ATTACH PARTITION %s', parent_index, leaf_index);"), sql.get(1));
    assertTrue(sql.get(2).contains("IF NOT EXISTS \"idx_t_head_serial\" ON ONLY \"public\".\"t_head\" USING BTREE (i)"), sql.get(2));
    String headName = new OnDemandIndex().withPropertyPath("name").getIndexName("t_head");
    assertTrue(sql.get(4).contains("PERFORM xyz_index_creation_on_property_object('public', 't_head', 'name', '" + headName
        + "', 'string', 'm', 'jsondata', true);"), sql.get(4));
    assertTrue(sql.get(5).contains("'" + headName + "')::REGCLASS") && sql.get(5).contains("'"
        + new OnDemandIndex().withPropertyPath("name").getIndexName(leaves.get(1)) + "')]::TEXT[]"), sql.get(5));
    for (String statement : sql) {
      assertFalse(statement.contains("?") || statement.contains("${") || statement.contains("#{"), statement);
      assertNoWrapperTag(statement);
    }
  }

  @Test
  void statementsEscapeLiterals() {
    String sql = String.join("\n", texts(IndexHelper.buildLeafIndexQueries("sch'ema", "ta'ble_head_h0",
        List.of(SystemIndex.GEO), Map.of("na'me", "string"))))
        + String.join("\n", texts(IndexHelper.buildHeadIndexQueries("sch'ema", "ta'ble", List.of("ta'ble_head_h0"),
        List.of(SystemIndex.GEO), Map.of("na'me", "string"))));
    assertTrue(sql.contains("'sch''ema', 'ta''ble_head_h0'") && sql.contains("'na''me'"), sql);
    assertTrue(sql.contains("\"ta'ble_head_h0\""), sql);
    //Quoted identifiers keep the quote, literals double it
    assertFalse(sql.contains("'sch'ema") || sql.contains("'ta'ble") || sql.contains("'idx_ta'ble") || sql.contains("'na'me"), sql);
  }

  @Test
  void readQueriesOfTheLeafIndexes() {
    String datatypes = IndexHelper.buildResolveOnDemandDatatypesQuery("public", "t_head", List.of("a", "b.c")).substitute().text();
    assertTrue(datatypes.contains("xyz_property_datatype(?, ?, p.path, 5000, 'jsondata') AS datatype "
        + "FROM unnest(ARRAY[?, ?]::TEXT[]) WITH ORDINALITY AS p(path, ord) ORDER BY p.ord"), datatypes);
    String empty = IndexHelper.buildResolveOnDemandDatatypesQuery("public", "t_head", List.of()).substitute().text();
    assertTrue(empty.contains("unnest(ARRAY[]::TEXT[])"), empty);
    String missing = IndexHelper.buildLoadMissingLeafIndexesQuery("public", "t", List.of("x", "y", "z")).substitute().text();
    assertTrue(missing.contains("unnest(ARRAY[?, ?, ?]::TEXT[]) WITH ORDINALITY AS e(name, ord)"), missing);
    assertTrue(missing.contains("xyz_hash_leaves(to_regclass(format('%I.%I', ?::TEXT, ?::TEXT)))")
        && missing.contains("i.indisvalid"), missing);
  }

  private static List<String> texts(List<SQLQuery> queries) {
    return queries.stream().map(query -> query.substitute().text()).toList();
  }
}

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

import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HISTORY_PARTITION_LOCK_TIMEOUT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.util.db.ConnectorParameters.TableLayout;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class XyzSpaceTableHelperTest {

  @ParameterizedTest
  @EnumSource(TableLayout.class)
  void spaceTablesKeepVersioningWithoutCreatingBranchSequences(TableLayout layout) {
    String sql = XyzSpaceTableHelper.buildCreateSpaceTableQueries("public", "test-table", "logical-space", layout).stream()
        .map(query -> query.substitute().text())
        .collect(Collectors.joining("\n"));

    assertTrue(sql.contains("test-table_version_seq"), sql);
    assertTrue(sql.contains("xyz_create_history_partition"), sql);
    assertFalse(sql.contains("branches_seq"), sql);
  }

  @Test
  void historyPartitionCreationBoundsAndRestoresTheLockTimeout() {
    String sql = XyzSpaceTableHelper.buildCreateHistoryPartitionQuery("public", "test-table", 7, HISTORY_PARTITION_LOCK_TIMEOUT, false)
        .substitute().text();
    assertEquals("200ms", HISTORY_PARTITION_LOCK_TIMEOUT);
    assertTrue(sql.contains("DO $partition$"), sql);
    assertTrue(sql.contains("previous_lock_timeout TEXT := current_setting('lock_timeout');"), sql);
    int set = sql.indexOf("PERFORM set_config('lock_timeout', '200ms', true);");
    int creation = sql.indexOf("PERFORM xyz_create_history_partition('public', 'test-table', 7, 100000);");
    int restore = sql.indexOf("PERFORM set_config('lock_timeout', previous_lock_timeout, true);");
    assertTrue(set >= 0 && set < creation && creation < restore, sql);
    assertFalse(sql.contains("lock_not_available"), sql);
  }

  @Test
  void spareHistoryPartitionCreationToleratesALockTimeout() {
    String sql = XyzSpaceTableHelper.buildCreateHistoryPartitionQuery("public", "test-table", 8, HISTORY_PARTITION_LOCK_TIMEOUT, true)
        .substitute().text();
    int creation = sql.indexOf("PERFORM xyz_create_history_partition('public', 'test-table', 8, 100000);");
    int handler = sql.indexOf("EXCEPTION WHEN lock_not_available THEN");
    int restore = sql.indexOf("PERFORM set_config('lock_timeout', previous_lock_timeout, true);");
    assertTrue(creation >= 0 && creation < handler && handler < restore, sql);
    assertTrue(sql.contains("RAISE WARNING"), sql);
  }

  @Test
  void historyPartitionCreationEscapesLiterals() {
    String sql = XyzSpaceTableHelper.buildCreateHistoryPartitionQuery("sch'ema", "ta'ble", 1, "1'0ms", true).substitute().text();
    assertTrue(sql.contains("xyz_create_history_partition('sch''ema', 'ta''ble', 1, 100000)"), sql);
    assertTrue(sql.contains("set_config('lock_timeout', '1''0ms', true)"), sql);
    assertFalse(sql.contains("ta'ble"), sql);
  }

  @Test
  void setsTheCacheOfTheSequenceOfI() {
    String sql = XyzSpaceTableHelper.buildSetISequenceCacheQuery("public", "test-table", 1000).substitute().text();
    assertTrue(sql.endsWith(" ALTER SEQUENCE IF EXISTS \"public\".\"test-table_i_seq\" CACHE 1000"), sql);
  }

  @ParameterizedTest
  @EnumSource(TableLayout.class)
  void spaceTablesCreateTheSequenceOfIWithoutACache(TableLayout layout) {
    String sql = XyzSpaceTableHelper.buildCreateSpaceTableQueries("public", "test-table", "logical-space", layout).stream()
        .map(query -> query.substitute().text())
        .collect(Collectors.joining("\n"));
    assertTrue(sql.contains("i BIGSERIAL"), sql);
    assertFalse(sql.contains("CACHE"), sql);
  }

  @Test
  void hashedHeadLeavesAreNamedByRemainder() {
    assertEquals(16, XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT);
    assertEquals("t_head_h0", XyzSpaceTableHelper.hashedHeadLeafName("t", 0));
    assertEquals("t_head_h15", XyzSpaceTableHelper.hashedHeadLeafName("t", 15));
  }

  @Test
  void hashedHeadLeafNamesMustFitIntoAnIdentifier() {
    //"_head_h15" has 9 bytes, PostgreSQL identifiers at most 63
    XyzSpaceTableHelper.checkHashedHeadNames("a".repeat(54), 16);
    assertThrows(IllegalArgumentException.class, () -> XyzSpaceTableHelper.checkHashedHeadNames("a".repeat(55), 16));
    //The check counts bytes, not characters
    XyzSpaceTableHelper.checkHashedHeadNames("\u00e4".repeat(27), 16);
    assertThrows(IllegalArgumentException.class, () -> XyzSpaceTableHelper.checkHashedHeadNames("\u00e4".repeat(28), 16));
    assertThrows(IllegalArgumentException.class, () -> XyzSpaceTableHelper.checkHashedHeadNames("t", 0));
    assertThrows(IllegalArgumentException.class,
        () -> XyzSpaceTableHelper.buildReplaceEmptyHeadWithHashedHeadQueries("public", "a".repeat(55), 16, true));
  }

  @Test
  void hashedHeadQueryIsAPlainDoBlock() {
    String sql = hashedHeadSql("public", "test-table", true);
    //The text holds only the query id label in front of the block
    assertTrue(sql.matches("(?s)(/\\*labels\\(.*\\)\\*/ )?DO \\$hh\\$\n.*\nEND \\$hh\\$"), sql);
    assertTrue(sql.contains("ALTER COLUMN id TYPE TEXT COLLATE \"C\""), sql);
    assertTrue(sql.contains("ALTER TABLE ONLY %I.%I ALTER COLUMN id SET STORAGE %s, ALTER COLUMN id SET COMPRESSION %s"), sql);
    assertTrue(sql.contains("CONSTRAINT %I CHECK (next_version = 9223372036854775807::BIGINT)"), sql);
    assertTrue(sql.contains("'test-table_head_nv'"), sql);
    assertTrue(sql.contains("PARTITION BY HASH (id)"), sql);
    assertEquals(16, sql.split("REMAINDER ", -1).length - 1, sql);
    for (int remainder = 0; remainder < 16; remainder++)
      assertTrue(sql.contains("(MODULUS 16, REMAINDER " + remainder + ")', 'public', 'test-table_head_h" + remainder + "'"), sql);
    assertFalse(sql.contains("#{") || sql.contains("${") || sql.contains("?"), sql);
    String sqlWithoutCollation = hashedHeadSql("public", "test-table", false);
    assertFalse(sqlWithoutCollation.contains("COLLATE") || sqlWithoutCollation.contains("SET STORAGE"), sqlWithoutCollation);
  }

  @Test
  void hashedHeadQueryEscapesLiterals() {
    String sql = hashedHeadSql("sch'ema", "ta'ble", false);
    assertTrue(sql.contains("format('%I.%I', 'sch''ema', 'ta''ble')"), sql);
    assertTrue(sql.contains("'ta''ble_head_h15'"), sql);
    assertFalse(sql.contains("ta'ble") || sql.contains("sch'ema"), sql);
  }

  private static String hashedHeadSql(String schema, String table, boolean idCollateC) {
    return XyzSpaceTableHelper.buildReplaceEmptyHeadWithHashedHeadQueries(schema, table, XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT,
        idCollateC).stream().map(query -> query.substitute().text()).collect(Collectors.joining("\n"));
  }
}

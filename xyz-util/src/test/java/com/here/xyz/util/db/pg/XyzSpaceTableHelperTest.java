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
}

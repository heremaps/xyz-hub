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

package com.here.xyz.jobs.steps.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.outputs.HashedHeadIndexPlan;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper.HeadLayout;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The checks of AttachHashedHead before its attach query, with the head layout from a seam instead of the database.
 */
class AttachHashedHeadTest {

  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  void aTransientErrorOfTheLayoutReadFailsRetryableWithoutAttaching() {
    LayoutStep step = new LayoutStep(null, new SQLException("connection lost", "08006"));
    assertTrue(assertThrows(StepException.class, () -> step.execute(false)).isRetryable());
    assertEquals(0, step.planLoads, "Nothing may happen after the failed read");
  }

  @Test
  void aSpaceWithoutDetachedHashedHeadFailsNotRetryable() {
    for (HeadLayout layout : List.of(new HeadLayout(false, false, false, 0, List.of()), new HeadLayout(true, false, false, 0, List.of()))) {
      LayoutStep step = new LayoutStep(layout, null);
      assertFalse(assertThrows(StepException.class, () -> step.execute(false)).isRetryable(), layout.toString());
      assertEquals(0, step.planLoads);
    }
  }

  @Test
  void anAttachedHeadSucceedsWithoutAQuery() throws Exception {
    LayoutStep step = new LayoutStep(new HeadLayout(true, true, true, 16, List.of()), null);
    step.execute(true);
    assertEquals(0, step.planLoads);
    assertEquals("SUCCEEDED", String.valueOf(step.getExecutionState()));
  }

  @Test
  void theAttachQueryBuildsTheHeadIndexesBeforeTheAttach() {
    HashedHeadIndexPlan plan = new HashedHeadIndexPlan().withSystemIndexes(List.of(SystemIndex.GEO))
        .withOnDemandDatatypes(Map.of("p", "string"));
    String text = AttachHashedHead.buildAttachQuery("xyz", "t", List.of("t_head_h0", "t_head_h1"), plan).substitute().text();
    int lock = text.indexOf("LOCK TABLE \"xyz\".\"t_head\" IN ACCESS EXCLUSIVE MODE;");
    int headIndex = text.indexOf("CREATE INDEX");
    int dropDefaults = text.indexOf("ALTER COLUMN version DROP DEFAULT");
    int attach = text.indexOf("ATTACH PARTITION %s FOR VALUES FROM (max_bigint())");
    int setSequence = text.indexOf("PERFORM setval(");
    assertTrue(lock >= 0 && lock < headIndex && headIndex < dropDefaults && dropDefaults < attach && attach < setSequence, text);
    assertFalse(text.contains("$wrapped$"), text);
    assertTrue(text.lastIndexOf("/*labels(") <= 0, "The parts of the query carry no labels of their own: " + text);
  }

  private static class LayoutStep extends AttachHashedHead {
    private final HeadLayout layout;
    private final SQLException failure;
    int planLoads;

    LayoutStep(HeadLayout layout, SQLException failure) {
      this.layout = layout;
      this.failure = failure;
      withSpaceId("space");
    }

    @Override
    protected HeadLayout readHeadLayout() throws SQLException {
      if (failure != null)
        throw failure;
      return layout;
    }

    @Override
    protected HashedHeadIndexPlan loadIndexPlan() {
      planLoads++;
      return new HashedHeadIndexPlan();
    }
  }
}

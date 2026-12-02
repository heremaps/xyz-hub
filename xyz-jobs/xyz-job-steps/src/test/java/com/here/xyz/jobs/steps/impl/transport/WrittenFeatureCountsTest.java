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

package com.here.xyz.jobs.steps.impl.transport;

import static com.here.xyz.jobs.steps.Step.Visibility.SYSTEM;
import static com.here.xyz.jobs.steps.Step.Visibility.USER;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.STATISTICS;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.WRITTEN_COUNTS;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.withWrittenFeatures;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.Step.OutputSet;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput.ImportProgress;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput.WrittenFeatures;
import com.here.xyz.jobs.steps.outputs.FeatureStatistics;
import com.here.xyz.jobs.steps.outputs.ModelBasedOutput;
import com.here.xyz.jobs.steps.outputs.WrittenFeatureCounts;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The output of an import with what it has actually changed in the target space, for later steps.
 */
class WrittenFeatureCountsTest {
  private static final ImportProgress LOADED = new ImportProgress(true);

  /**
   * Creating a step reads the config. Do not rely on another test class in the same JVM having created it.
   */
  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  void takesTheCountsOfTheStatistics() {
    FeatureStatistics statistics = withWrittenFeatures(new FeatureStatistics().withFeatureCount(10), List.of(
        new ImportOutput("10 rows imported", 100, 7, LOADED, new WrittenFeatures(2, 3, 1, 10))));

    WrittenFeatureCounts counts = WrittenFeatureCounts.of(statistics);

    assertNotNull(counts);
    assertCounts(counts, 10, 2, 3, 1, 4);
  }

  /**
   * An import without anything to import (e.g., an empty category of a patch) has written nothing, its counts are known to be 0.
   */
  @Test
  void countsAnImportWithoutTasksAsNothingWritten() {
    WrittenFeatureCounts counts = WrittenFeatureCounts.of(withWrittenFeatures(new FeatureStatistics(), List.of()));

    assertNotNull(counts);
    assertCounts(counts, 0, 0, 0, 0, 0);
  }

  @Test
  void hasNoCountsIfTheImportHasNotCountedAllRows() {
    //A task which did not report what it has written (e.g., of a previous version)
    FeatureStatistics statistics = withWrittenFeatures(new FeatureStatistics().withFeatureCount(10), List.of(
        new ImportOutput("10 rows imported", 100, 7, LOADED, null)));

    assertNull(WrittenFeatureCounts.of(statistics));
  }

  /**
   * Zero counts have to be in the output too, so that a reader can tell "nothing deleted" from "not counted".
   */
  @Test
  void serializesAllCountsAndDeserializesAsItsType() throws Exception {
    WrittenFeatureCounts counts = new WrittenFeatureCounts().withFeatureCount(5).withInsertedCount(5);

    for (String json : List.of(XyzSerializable.serialize(counts), XyzSerializable.serialize(counts, Static.class))) {
      for (String field : List.of("\"featureCount\":5", "\"insertedCount\":5", "\"updatedCount\":0", "\"deletedCount\":0",
          "\"unchangedCount\":0", "\"type\":\"WrittenFeatureCounts\""))
        assertTrue(json.contains(field), json);

      ModelBasedOutput restored = XyzSerializable.deserialize(json, ModelBasedOutput.class);
      assertCounts(assertInstanceOf(WrittenFeatureCounts.class, restored), 5, 5, 0, 0, 0);
    }
  }

  @Test
  void declaresTheCountsAsASystemOutputNextToTheUserStatistics() {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace();

    assertEquals(USER, step.getOutputSet(STATISTICS).visibility);
    OutputSet writtenCounts = step.getOutputSet(WRITTEN_COUNTS);
    assertEquals(SYSTEM, writtenCounts.visibility);
    assertTrue(writtenCounts.modelBased);
  }

  /**
   * A step which was compiled by a previous version (and stored with the job) keeps its output sets, so it has no output set for the
   * counts. The step must still be readable and must not fail at the end of the import (see registerWrittenCounts()).
   */
  @Test
  void keepsTheOutputSetsOfAStepCompiledByAPreviousVersion() throws Exception {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace().withJobId("jobid");
    String json = XyzSerializable.serialize(step, Static.class);
    String previous = json.replaceAll(",?\\{[^{}]*\"name\":\"" + WRITTEN_COUNTS + "\"[^{}]*}", "");

    TaskedImportFilesToSpace restored = (TaskedImportFilesToSpace) XyzSerializable.deserialize(previous, Step.class);

    assertNotNull(restored.getOutputSetOrNull(STATISTICS), previous);
    assertNull(restored.getOutputSetOrNull(WRITTEN_COUNTS), previous);
  }

  private static void assertCounts(WrittenFeatureCounts counts, long featureCount, long inserted, long updated, long deleted,
      long unchanged) {
    assertEquals(featureCount, counts.getFeatureCount(), "featureCount");
    assertEquals(inserted, counts.getInsertedCount(), "inserted");
    assertEquals(updated, counts.getUpdatedCount(), "updated");
    assertEquals(deleted, counts.getDeletedCount(), "deleted");
    assertEquals(unchanged, counts.getUnchangedCount(), "unchanged");
  }
}

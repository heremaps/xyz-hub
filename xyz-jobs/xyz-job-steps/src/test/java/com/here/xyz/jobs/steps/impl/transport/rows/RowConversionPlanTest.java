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

package com.here.xyz.jobs.steps.impl.transport.rows;

import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.toJson;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Batch;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Inflated;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PartDescriptor;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.SkipList;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.Input;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.Plan;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.PlanB;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.PlanInput;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class RowConversionPlanTest {
  private static final long MIB = 1024 * 1024;
  private static final long T = 16 * MIB;
  private static final String PREFIX = "job/s_conv/";

  @Test
  public void inputsAreOrderedAndThePartsNumberedDensely() {
    Plan plan = RowConversionPlan.plan(List.of(new Input("b2", "a", 10, false), new Input("b1", "z", 2 * T + 1, false),
        new Input("b1", "c.gz", 5, true), new Input("b1", "a", T, false)), 4, T, 1);

    assertEquals(List.of("b1/a", "b1/c.gz", "b1/z", "b2/a"), plan.inputs().stream().map(input -> input.bucket() + "/" + input.key())
        .toList());
    assertEquals(List.of(1, 2, 3, 4), plan.inputs().stream().map(PlanInput::inputNo).toList());
    //b1/a has one part, b1/z three, b2/a one; the gzip input has none before it is inflated
    assertEquals(List.of(1L, 2L, 5L), plan.inputs().stream().filter(input -> !input.gzip()).map(PlanInput::firstFileNo).toList());
    assertEquals(List.of(1L, 3L, 1L), plan.inputs().stream().filter(input -> !input.gzip()).map(PlanInput::parts).toList());
    assertNull(plan.inputs().get(1).firstFileNo());
  }

  @Test
  public void partSizeOfThePlan() {
    RowConversionPlan conversion = conversion(RowConversionPlan.plan(List.of(new Input("b", "big", 40 * MIB, false)), 100, T, 1), null);

    assertEquals(3, conversion.stageAParts());
    List<PartDescriptor> parts = new ArrayList<>();
    for (int k = 0; k < conversion.batches(); k++)
      parts.addAll(conversion.batch(k).parts());
    assertEquals(List.of(0L, T, 2 * T), parts.stream().map(PartDescriptor::offset).toList());
    assertEquals(List.of(T, T, 8 * MIB), parts.stream().map(PartDescriptor::length).toList());
    assertEquals(List.of(1L, 2L, 3L), parts.stream().map(PartDescriptor::fileNo).toList());
  }

  @Test
  public void batchSizePerStage() {
    assertEquals(1, RowConversionPlan.batchSize(0, 100));
    assertEquals(1, RowConversionPlan.batchSize(100, 100));
    assertEquals(2, RowConversionPlan.batchSize(401, 100));
    assertEquals(32, RowConversionPlan.batchSize(186_000, 100));
  }

  @Test
  public void oneBatchSequenceWithTheInflateBatchesFirstAndStageBLast() {
    List<Input> inputs = new ArrayList<>();
    for (int i = 0; i < 10; i++)
      inputs.add(new Input("b", "plain-" + i, 3 * T, false));
    inputs.add(new Input("b", "zipped-1.gz", 100, true));
    inputs.add(new Input("b", "zipped-2.gz", 100, true));
    Plan plan = RowConversionPlan.plan(inputs, 2, T, 1);
    RowConversionPlan stageA = conversion(plan, null);

    //30 parts with W = 2: b = ceil(30 / 8) = 4, so 8 part batches after the one inflate batch
    assertEquals(4, plan.batchSize());
    assertEquals(List.of(List.of(11, 12)), plan.inflateBatches());
    assertEquals(9, stageA.batches());
    assertEquals(Batch.INFLATE, stageA.batch(0).kind());
    assertEquals(List.of(1L, 2L, 3L, 4L), stageA.members(1));
    assertEquals(List.of(29L, 30L), stageA.members(8));

    PlanB planB = RowConversionPlan.planB(plan, Map.of(11, new Inflated(11, 2 * T, "\"e1\""), 12, new Inflated(12, 0L, null)));
    RowConversionPlan both = conversion(plan, planB);
    assertEquals(9, planB.firstBatch());
    assertEquals(List.of(31L, 33L), planB.inputs().stream().map(RowConversionPlan.PlanBInput::firstFileNo).toList());
    assertEquals(List.of(2L, 0L), planB.inputs().stream().map(RowConversionPlan.PlanBInput::parts).toList());
    //Two parts of stage B with W = 2 give one part per batch
    assertEquals(11, both.batches());
    Batch stageBBatch = both.batch(9);
    assertEquals("B", stageBBatch.stage());
    assertEquals(List.of(31L), stageBBatch.parts().stream().map(PartDescriptor::fileNo).toList());
    assertEquals("jobs-bucket", stageBBatch.parts().get(0).bucket());
    assertEquals(RowConversionMarkers.inflated(PREFIX, 11), stageBBatch.parts().get(0).key());
    assertEquals(10, both.batchOfPart(32));
  }

  @Test
  public void gzipInputsAreGroupedIntoInflateBatches() {
    List<Input> inputs = new ArrayList<>();
    //Sorted by key: 40 small ones (at most 32 per batch), a large one alone, then five of 255 MiB (at most 1 GiB per batch)
    for (int i = 0; i < 40; i++)
      inputs.add(new Input("b", String.format("a-%02d.gz", i), MIB, true));
    inputs.add(new Input("b", "b-large.gz", 256 * MIB, true));
    for (int i = 0; i < 5; i++)
      inputs.add(new Input("b", "c-" + i + ".gz", 255 * MIB, true));
    Plan plan = RowConversionPlan.plan(inputs, 10, T, 1);

    assertEquals(List.of(32, 8, 1, 4, 1), plan.inflateBatches().stream().map(List::size).toList());
    assertEquals(List.of(41), plan.inflateBatches().get(2));
    assertEquals(0, plan.partBatches());
  }

  @Test
  public void planningTwiceGivesTheSameObjects() {
    List<Input> inputs = List.of(new Input("b", "x", 5 * T, false), new Input("b", "y.gz", 7, true), new Input("a", "z", T / 2, false));
    RowConversionPlan first = conversion(RowConversionPlan.plan(inputs, 3, T, 42), null);
    List<Input> reversed = new ArrayList<>(inputs);
    java.util.Collections.reverse(reversed);
    RowConversionPlan second = conversion(RowConversionPlan.plan(reversed, 3, T, 42), null);

    assertArrayEquals(toJson(first.plan()), toJson(second.plan()));
    for (int k = 0; k < first.batches(); k++)
      assertArrayEquals(toJson(first.batch(k)), toJson(second.batch(k)));
  }

  @Test
  public void stageBPlanNeedsEverySize() {
    Plan plan = RowConversionPlan.plan(List.of(new Input("b", "a.gz", 7, true), new Input("b", "b.gz", 7, true)), 3, T, 1);
    assertThrows(IllegalStateException.class, () -> RowConversionPlan.planB(plan, Map.of(1, new Inflated(1, 10L, null))));
  }

  @Test
  public void skipListOfVersion1WithAnUnknownFieldParses() throws Exception {
    SkipList skipList = RowConversionMarkers.fromJson(("{\"fileNos\":[1,5],\"inflated\":[{\"inputNo\":3,\"inflatedBytes\":1234567890,"
        + "\"etag\":\"\\\"e-19\\\"\",\"later\":true}],\"addedLater\":[1]}").getBytes(), SkipList.class);

    assertEquals(List.of(1L, 5L), skipList.fileNos());
    assertEquals(new Inflated(3, 1_234_567_890L, "\"e-19\""), skipList.inflated().get(0));
  }

  @Test
  public void progressCountsConvertedInputBytes() {
    Plan plan = RowConversionPlan.plan(List.of(new Input("b", "a", 2 * T, false), new Input("b", "z.gz", 100, true)), 2, T, 1);
    RowConversionPlan stageA = conversion(plan, null);
    long total = 2 * T + 100;

    assertEquals(0, RowConversionScheduler.progress(stageA, java.util.Set.of(), java.util.Set.of()));
    assertEquals((T + 50d) / total, RowConversionScheduler.progress(stageA, java.util.Set.of(1L), java.util.Set.of(2)), 1e-12);
    assertTrue(RowConversionScheduler.progress(conversion(RowConversionPlan.plan(List.of(), 2, T, 1), null), java.util.Set.of(),
        java.util.Set.of()) == 0);
  }

  private static RowConversionPlan conversion(Plan plan, PlanB planB) {
    return new RowConversionPlan(plan, planB, PREFIX, "jobs-bucket");
  }
}

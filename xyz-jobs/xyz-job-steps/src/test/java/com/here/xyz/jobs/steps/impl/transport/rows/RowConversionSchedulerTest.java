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

import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.CONTENT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.NOT_RUN;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.OK;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.SKIPPED;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.STOPPED;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.TRANSIENT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.VERSION;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.DEAD_AFTER_MILLIS;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.LOST_AFTER_MILLIS;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.State.FAILED;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.State.RUNNING;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.State.SUCCEEDED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Entry;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Inflated;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Result;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RoundOpen;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.SkipList;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.Input;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.Plan;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.PlanB;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.Decision;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionStorage.StoredObject;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The rules of the {@link RowConversionScheduler} from marker listings, parsed results, skip lists and a fixed clock.
 */
public class RowConversionSchedulerTest {
  private static final long T = 16L * 1024 * 1024;
  private static final long NOW = 100_000_000_000L;
  private final List<StoredObject> objects = new ArrayList<>();
  private final Map<String, Result> results = new HashMap<>();
  private RoundOpen open = new RoundOpen(1, 1, 0L);
  private SkipList skipList;

  @Test
  public void emptyPlanSucceeds() {
    RowConversionPlan plan = plan(4, List.of());

    assertEquals(SUCCEEDED, decide(plan).state());
    assertEquals(0, RowConversionScheduler.progress(plan, Set.of(), Set.of()));
  }

  @Test
  public void firstBatchOfEachSlotIsDue() {
    Decision decision = decide(plan(2, List.of(plain("a", 3 * T))));

    assertEquals(RUNNING, decision.state());
    assertEquals(List.of("0.0", "1.0"), runs(decision));
  }

  @Test
  public void okResultsCountFromTheKeyAlone() {
    RowConversionPlan plan = plan(10, List.of(plain("a", 3 * T)));
    for (int k = 0; k < 3; k++) {
      marker("d/" + k + ".0", 1);
      marker("r/" + k + ".0.ok.json", 1);
    }

    assertEquals(SUCCEEDED, decide(plan).state());
  }

  @Test
  public void contentErrorFailsNotRetryable() {
    dispatched("0", 0);
    fail("0", 0, new Entry(1L, null, CONTENT, null, null, null, null, null, null, null, 1d, "INVALID_JSON", "in/a.geojsonl", 12L, 2L,
        0L, "the line is not valid JSON"));

    Decision decision = decide(plan(2, List.of(plain("in/a.geojsonl", T))));

    assertEquals(FAILED, decision.state());
    assertFalse(decision.retryable());
    assertEquals("ROWS_CONTENT", decision.code());
    assertEquals("input in/a.geojsonl, byte offset 12 (line 2 of part 0): the line is not valid JSON", decision.message());
  }

  @Test
  public void versionOutcomeFailsRetryable() {
    dispatched("0", 0);
    fail("0", 0, entry(1, VERSION));

    Decision decision = decide(plan(2, List.of(plain("a", T))));

    assertEquals(List.of(FAILED, true, "ROWS_VERSION"), List.of(decision.state(), decision.retryable(), decision.code()));
  }

  @Test
  public void failResultOfAnotherProtocolVersionFailsRetryable() {
    dispatched("0", 0);
    marker("r/0.0.fail.json", 1);
    results.put("r/0.0.fail.json", new Result(2, 1, "0", 0, 0L, 0L, List.of(entry(1, OK))));

    Decision decision = decide(plan(2, List.of(plain("a", T))));

    assertEquals(List.of(FAILED, true, "ROWS_VERSION"), List.of(decision.state(), decision.retryable(), decision.code()));
  }

  @Test
  public void transientPartIsRetriedAloneThenFailsRetryable() {
    RowConversionPlan plan = plan(2, List.of(plain("a", T)));
    dispatched("0", 0);
    fail("0", 0, entry(1, TRANSIENT));
    assertEquals(List.of("0x1.1"), runs(decide(plan)));
    assertEquals(List.of(1L), decide(plan).dispatches().get(0).subset());

    //While the retry is in flight, nothing more
    dispatched("0x1", 1);
    assertEquals(List.of(), runs(decide(plan)));

    fail("0x1", 1, entry(1, TRANSIENT));
    assertEquals(List.of("0x1.2"), runs(decide(plan)));
    dispatched("0x1", 2);
    fail("0x1", 2, entry(1, TRANSIENT));

    Decision decision = decide(plan);
    assertEquals(List.of(FAILED, true, "ROWS_TRANSIENT"), List.of(decision.state(), decision.retryable(), decision.code()));
  }

  @Test
  public void deadSlotBatchLetsItsSlotMoveOn() {
    RowConversionPlan plan = plan(1, List.of(plain("a", 2 * T)));
    dispatched("0", 0);
    started("0", 0, DEAD_AFTER_MILLIS + 1_000);

    assertEquals(List.of("1.0"), runs(decide(plan)), "The slot's next batch, the retry has no free slot");
  }

  @Test
  public void partsOfADeadRunAreRetriedAloneAndFailAfterThreeDeaths() {
    RowConversionPlan plan = plan(2, List.of(plain("a", 2 * T)));
    dispatched("0", 0);
    started("0", 0, DEAD_AFTER_MILLIS + 1_000);
    dispatched("1", 0);
    marker("r/1.0.ok.json", 1);
    assertEquals(List.of("0x1.1"), runs(decide(plan)));

    for (int attempt = 1; attempt <= 2; attempt++) {
      dispatched("0x1", attempt);
      started("0x1", attempt, DEAD_AFTER_MILLIS + 1_000);
    }
    Decision decision = decide(plan);
    assertEquals(List.of(FAILED, false, "ROWS_WORKER_DIED"), List.of(decision.state(), decision.retryable(), decision.code()));
  }

  @Test
  public void continuationIsDueAfterNotRunPartsAndTheSlotWaits() {
    //Five parts with W = 1 give two parts per batch: [1, 2], [3, 4], [5]
    RowConversionPlan plan = plan(1, List.of(plain("a", 5 * T)));
    dispatched("0", 0);
    fail("0", 0, entry(1, OK), entry(2, NOT_RUN));

    Decision decision = decide(plan);
    assertEquals(List.of("0c1.0"), runs(decision));
    assertEquals(List.of(2L), decision.dispatches().get(0).subset());

    dispatched("0c1", 0);
    marker("r/0c1.0.ok.json", 1);
    assertEquals(List.of("1.0"), runs(decide(plan)), "The slot moves on once the continuation is finished");
  }

  @Test
  public void retriesNeverRaiseTheRunsInFlightAboveW() {
    RowConversionPlan plan = plan(2, List.of(plain("a", 8 * T)));
    for (int k = 0; k < 8; k++) {
      dispatched(String.valueOf(k), 0);
      fail(String.valueOf(k), 0, entry(k + 1, TRANSIENT));
    }
    assertEquals(2, decide(plan).dispatches().size());

    dispatched("0x1", 1);
    assertEquals(1, decide(plan).dispatches().size());
  }

  @Test
  public void stoppedTriggersNoRule() {
    RowConversionPlan plan = plan(1, List.of(plain("a", 2 * T)));
    dispatched("0", 0);
    fail("0", 0, entry(1, STOPPED));

    Decision decision = decide(plan);
    assertEquals(RUNNING, decision.state());
    assertEquals(List.of("1.0"), runs(decision));
  }

  @Test
  public void lostRunIsDispatchedAgainOnceThenFailsRetryable() {
    RowConversionPlan plan = plan(2, List.of(plain("a", 2 * T)));
    dispatched("0", 0);
    marker("r/0.0.ok.json", 1);
    marker("d/1.0", LOST_AFTER_MILLIS + 1_000);
    assertEquals(List.of("1.1"), runs(decide(plan)));

    marker("d/1.1", LOST_AFTER_MILLIS + 1_000);
    Decision decision = decide(plan);
    assertEquals(List.of(FAILED, true, "ROWS_LOST"), List.of(decision.state(), decision.retryable(), decision.code()));
  }

  @Test
  public void existingStageBPlanLeadsToTheStageBDispatches() {
    Plan stageA = RowConversionPlan.plan(List.of(plain("a", T), gzip("z.gz", 100)), 2, T, 1);
    PlanB planB = RowConversionPlan.planB(stageA, Map.of(2, new Inflated(2, 3 * T, "\"e\"")));
    RowConversionPlan plan = new RowConversionPlan(stageA, planB, "job/s/", "jobs");
    //Batch 0 inflates, batch 1 is the stage A part; stage B starts at batch 2
    dispatched("0", 0);
    marker("r/0.0.ok.json", 1);
    dispatched("1", 0);
    marker("r/1.0.ok.json", 1);

    assertEquals(List.of("2.0", "3.0"), runs(decide(plan)));
  }

  @Test
  public void stageBPlanFromTheSkipListAndTheCurrentRound() {
    Plan stageA = RowConversionPlan.plan(List.of(gzip("a.gz", 100), gzip("b.gz", 200)), 2, T, 1);
    RowConversionPlan plan = new RowConversionPlan(stageA, null, "job/s/", "jobs");
    skipList = new SkipList(List.of(), List.of(new Inflated(1, 5 * T, "\"e1\"")));
    dispatched("0", 0);
    marker("r/0.0.ok.json", 1);
    Entry inflated = new Entry(null, 2, OK, null, null, "\"e2\"", 2 * T, null, null, null, 1d, null, null, null, null, null, null);
    results.put("r/0.0.ok.json", new Result(1, 1, "0", 0, 0L, 0L, List.of(new Entry(null, 1, SKIPPED, null, null, null, null, null, null,
        null, null, null, null, null, null, null, null), inflated)));

    PlanB stageB = decide(plan).stageB();

    assertNotNull(stageB);
    assertEquals(RowConversionPlan.planB(stageA, Map.of(1, new Inflated(1, 5 * T, "\"e1\""), 2, new Inflated(2, 2 * T, "\"e2\""))),
        stageB);
  }

  @Test
  public void convertedInflateItemWithoutASizeIsABug() {
    Plan stageA = RowConversionPlan.plan(List.of(gzip("a.gz", 100)), 2, T, 1);
    dispatched("0", 0);
    marker("r/0.0.ok.json", 1);
    results.put("r/0.0.ok.json", new Result(1, 1, "0", 0, 0L, 0L, List.of(new Entry(null, 1, OK, null, null, null, null, null, null, null,
        null, null, null, null, null, null, null))));

    assertThrows(IllegalStateException.class, () -> decide(new RowConversionPlan(stageA, null, "job/s/", "jobs")));
  }

  @Test
  public void resultsOfAnotherRulesVersionDoNotCount() {
    RowConversionPlan plan = plan(2, List.of(plain("a", T)));
    dispatched("0", 0);
    marker("r/0.0.fail.json", 1);
    results.put("r/0.0.fail.json", new Result(1, 2, "0", 0, 0L, 0L, List.of(entry(1, OK), entry(1, STOPPED))));

    assertEquals(RUNNING, decide(plan).state());
  }

  @Test
  public void fixedVersion1ResultIsRead() throws Exception {
    //Fourteen parts with W = 1 give four parts per batch: batch 3 holds the parts 13 and 14
    RowConversionPlan plan = plan(1, List.of(plain("a", 14 * T)));
    dispatched("3", 0);
    marker("r/3.0.fail.json", 1);
    try (InputStream stream = getClass().getResourceAsStream("/rows/protocol-v1-result.json")) {
      results.put("r/3.0.fail.json", RowConversionMarkers.fromJson(stream.readAllBytes(), Result.class));
    }

    Decision decision = decide(plan);
    assertTrue(runs(decision).contains("3c1.0"), "The NOT_RUN part 14 gets a continuation: " + runs(decision));
    assertEquals(List.of(14L), decision.dispatches().stream().filter(d -> d.run().toString().equals("3c1")).findFirst().get().subset());
  }

  @Test
  public void progressOfAGzipOnlyPlanIsHalfBeforeStageB() {
    Plan stageA = RowConversionPlan.plan(List.of(gzip("a.gz", 100), gzip("b.gz", 300)), 2, T, 1);

    assertEquals(0.5, RowConversionScheduler.progress(new RowConversionPlan(stageA, null, "p/", "b"), Set.of(), Set.of(1, 2)));
  }

  @Test
  public void progressDoesNotChangeWhenStageBIsPlannedAndNeverDrops() {
    Plan stageA = RowConversionPlan.plan(List.of(plain("a", 2 * T), gzip("z.gz", 100)), 2, T, 1);
    RowConversionPlan before = new RowConversionPlan(stageA, null, "p/", "b");
    RowConversionPlan after = new RowConversionPlan(stageA, RowConversionPlan.planB(stageA, Map.of(2, new Inflated(2, 3 * T, null))),
        "p/", "b");
    double atPlanning = RowConversionScheduler.progress(before, Set.of(1L), Set.of(2));

    assertEquals(atPlanning, RowConversionScheduler.progress(after, Set.of(1L), Set.of(2)), 1e-12);
    double previous = atPlanning;
    for (Set<Long> parts : List.of(Set.of(1L, 3L), Set.of(1L, 2L, 3L), Set.of(1L, 2L, 3L, 4L), Set.of(1L, 2L, 3L, 4L, 5L))) {
      double progress = RowConversionScheduler.progress(after, parts, Set.of(2));
      assertTrue(progress >= previous, parts + ": " + progress + " < " + previous);
      previous = progress;
    }
    assertEquals(1, previous, 1e-12);
  }

  private RowConversionPlan plan(int slots, List<Input> inputs) {
    return new RowConversionPlan(RowConversionPlan.plan(inputs, slots, T, 1), null, "job/s/", "jobs");
  }

  private static Input plain(String key, long size) {
    return new Input("b", key, size, false);
  }

  private static Input gzip(String key, long size) {
    return new Input("b", key, size, true);
  }

  private Decision decide(RowConversionPlan plan) {
    return RowConversionScheduler.decide(new RowConversionScheduler.Input(plan, open, skipList, objects, results, NOW));
  }

  private static List<String> runs(Decision decision) {
    return decision.dispatches().stream().map(dispatch -> dispatch.run() + "." + dispatch.attempt()).toList();
  }

  private void marker(String key, long agoMillis) {
    objects.add(new StoredObject(key, 1, null, NOW - agoMillis));
  }

  private void dispatched(String run, int attempt) {
    marker("d/" + run + "." + attempt, 1_000);
  }

  private void started(String run, int attempt, long agoMillis) {
    marker("s/" + run + "." + attempt, agoMillis);
  }

  private void fail(String run, int attempt, Entry... entries) {
    String key = "r/" + run + "." + attempt + ".fail.json";
    marker(key, 1);
    results.put(key, new Result(1, 1, run, attempt, 0L, 0L, List.of(entries)));
  }

  private static Entry entry(long fileNo, Outcome outcome) {
    return new Entry(fileNo, null, outcome, outcome == OK ? 1L : null, outcome == OK ? 10L : null, outcome == OK ? "\"e\"" : null, null,
        null, null, null, 1d, null, "a", null, null, null, outcome.name());
  }
}

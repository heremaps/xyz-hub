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

package com.here.xyz.jobs.steps.execution;

import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_HEAD;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_SNAPSHOT;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE_ABOVE;
import static com.here.xyz.jobs.steps.execution.JobExecutor.findResourceConflict;
import static com.here.xyz.jobs.steps.execution.JobExecutor.olderPendingConflicts;
import static com.here.xyz.jobs.steps.execution.JobExecutor.resourcesConflict;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.RuntimeStatus;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.claims.AccessPlan;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.JobExecutor.ResourceConflict;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerStatePatch;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The scheduler's conflict check between two jobs, with and without access plans.
 */
public class VersionAwareConflictTest {
  private static final long HISTORY = 1_000_000_000;
  private static final String LAYER = "layer-1";
  private static final String CATALOG = "catalog-1";
  //Base / global resource (detected by the "-stable-" naming convention)
  private static final String STABLE_BASE = "base-stable-1";
  private static SchedulerState previousSchedulerState;

  @BeforeAll
  public static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @BeforeEach
  public void enableVersionAwareConflictCheck() {
    previousSchedulerState = JobExecutor.loadSchedulerState().result();
    switchVersionAwareConflictCheck(true);
  }

  @AfterEach
  public void restoreSwitch() {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(previousSchedulerState.state(),
        previousSchedulerState.singleJobAllowedPoliciesEnabled(), previousSchedulerState.singleJobPerResourceEnabled(),
        previousSchedulerState.versionAwareConflictCheckEnabled()));
  }

  //(a) Switch off
  @Test
  public void withTheSwitchOffTwoPlanReadersOfOneLayerConflictAsToday() {
    switchVersionAwareConflictCheck(false);
    assertFalse(JobExecutor.isVersionAwareConflictCheckEnabled());
    assertConflict(layerReader("reader-1", 5), layerReader("reader-2", 7), true);
  }

  @Test
  public void theSwitchIsOffByDefault() {
    Config config = Config.instance;
    com.here.xyz.jobs.steps.Config stepsConfig = com.here.xyz.jobs.steps.Config.instance;
    try {
      assertFalse(new Config().VERSION_AWARE_CONFLICT_CHECK_ENABLED);
    }
    finally {
      //The constructor replaces the global instances
      Config.instance = config;
      com.here.xyz.jobs.steps.Config.instance = stepsConfig;
    }
  }

  @Test
  public void theSwitchIsChangedAtRuntimeWithoutChangingTheOtherSchedulerSettings() {
    SchedulerState before = JobExecutor.loadSchedulerState().result();
    Job reader = layerReader("reader-1", 5);
    Job otherReader = layerReader("reader-2", 7);
    assertConflict(reader, otherReader, false);

    assertTrue(JobExecutor.applySchedulerState(new SchedulerStatePatch(null, null, null, false)));
    assertFalse(JobExecutor.loadSchedulerState().result().versionAwareConflictCheckEnabled());
    assertConflict(reader, otherReader, true);

    assertTrue(JobExecutor.applySchedulerState(new SchedulerStatePatch(null, null, null, true)));
    assertEquals(before, JobExecutor.loadSchedulerState().result());
    assertConflict(reader, otherReader, false);
  }

  @Test
  public void aPatchWithoutTheSwitchKeepsIt() {
    assertTrue(JobExecutor.applySchedulerState(new SchedulerStatePatch(null, null, false, null)));
    assertTrue(JobExecutor.isVersionAwareConflictCheckEnabled());
    assertFalse(JobExecutor.applySchedulerState(new SchedulerStatePatch(null, null, null, null)));
    assertTrue(JobExecutor.isVersionAwareConflictCheckEnabled());
  }

  @Test
  public void theConfiguredValueIsTheInitialValue() {
    Config config = Config.instance;
    com.here.xyz.jobs.steps.Config stepsConfig = com.here.xyz.jobs.steps.Config.instance;
    try {
      Config configured = new Config();
      configured.VERSION_AWARE_CONFLICT_CHECK_ENABLED = false;
      JobExecutor.initSchedulerState(configured);
      assertFalse(JobExecutor.isVersionAwareConflictCheckEnabled());
      configured.VERSION_AWARE_CONFLICT_CHECK_ENABLED = true;
      JobExecutor.initSchedulerState(configured);
      assertTrue(JobExecutor.isVersionAwareConflictCheckEnabled());
    }
    finally {
      //The constructor replaces the global instances
      Config.instance = config;
      com.here.xyz.jobs.steps.Config.instance = stepsConfig;
    }
  }

  //(b) One job without a plan
  @Test
  public void aJobWithoutAPlanIsCheckedByTheResourceKeys() {
    Job reader = layerReader("reader", 5);
    Job readerWithoutPlan = exportJob("reader-without-plan", space(LAYER), Set.of(LAYER), null);
    assertConflict(reader, readerWithoutPlan, true);
  }

  @Test
  public void withoutAPlanCompositeJobsSharingOnlyAStableBaseDoNotConflict() {
    //With both plans, READ_HEAD vs WRITE_ABOVE@H on the base would conflict
    Job export = exportJob("export", space("comp-a"), Set.of("comp-a", STABLE_BASE),
        plan(Claim.readSnapshot("comp-a", 9, HISTORY), Claim.readHead(STABLE_BASE)));
    Job importWithoutPlan = importJob("import", space("comp-b"), Set.of("comp-b", STABLE_BASE), null);
    assertConflict(export, importWithoutPlan, false);
  }

  @Test
  public void withoutAPlanJobsDirectlyOnAStableLayerConflict() {
    //With both plans, two READ_SNAPSHOT readers would not conflict
    Job reader = exportJob("reader", space(STABLE_BASE), Set.of(STABLE_BASE), plan(Claim.readSnapshot(STABLE_BASE, 5, HISTORY)));
    Job readerWithoutPlan = exportJob("reader-without-plan", space(STABLE_BASE), Set.of(STABLE_BASE), null);
    assertConflict(reader, readerWithoutPlan, true);
  }

  //(c) Unsupported plans
  @Test
  public void aPlanWithAnotherSchemaVersionIsCheckedByTheResourceKeys() {
    Map<String, Object> futurePlan = Map.of("schemaVersion", 2,
        "claims", Map.of(LAYER, Map.of("mode", "READ_SNAPSHOT", "version", 5, "versionsToKeep", HISTORY)));
    Job futureReader = stored(exportJob("future-reader", space(LAYER), Set.of(LAYER), null), futurePlan);
    assertFalse(futureReader.getAccessPlan().isSupported());
    assertConflict(layerReader("reader", 5), futureReader, true);
  }

  @Test
  public void aPlanWithAnUnknownModeIsCheckedByTheResourceKeys() {
    Map<String, Object> futurePlan = Map.of("schemaVersion", 1, "claims", Map.of(LAYER, Map.of("mode", "SHARED_FUTURE")));
    Job futureReader = stored(exportJob("future-reader", space(LAYER), Set.of(LAYER), null), futurePlan);
    assertFalse(futureReader.getAccessPlan().isSupported());
    assertConflict(layerReader("reader", 5), futureReader, true);
  }

  @Test
  public void anUnsupportedPlanKeepsTheStableBaseExemption() {
    Map<String, Object> futurePlan = Map.of("schemaVersion", 2, "claims", Map.of(STABLE_BASE, Map.of("mode", "STRUCTURAL")));
    Job futureImport = stored(importJob("future-import", space("comp-b"), Set.of("comp-b", STABLE_BASE), null), futurePlan);
    Job export = exportJob("export", space("comp-a"), Set.of("comp-a", STABLE_BASE),
        plan(Claim.readSnapshot("comp-a", 9, HISTORY), Claim.readHead(STABLE_BASE)));
    assertConflict(export, futureImport, false);
  }

  //(d) Readers
  @Test
  public void twoReadersOfTheSameLayerDoNotConflict() {
    assertConflict(layerReader("reader-1", 5), layerReader("reader-2", 7), false);
    assertConflict(layerReader("reader-1", 5),
        exportJob("live-reader", space(LAYER), Set.of(LAYER), plan(Claim.readHead(LAYER))), false);
  }

  @Test
  public void twoReadersOfTheSameMapDoNotConflict() {
    assertConflict(mapReader("map-reader-1", 5), mapReader("map-reader-2", 9), false);
  }

  //(e) Map reader vs map writer
  @Test
  public void aMapReaderBelowTheWritersHDoesNotConflict() {
    assertEquals(CATALOG, mapReader("map-reader", 957).getResourceKey());
    assertEquals(CATALOG, mapWriter("map-writer", 957).getResourceKey());
    assertConflict(mapReader("map-reader", 957), mapWriter("map-writer", 957), false);
    assertConflict(mapReader("map-reader", 900), mapWriter("map-writer", 957), false);
  }

  @Test
  public void aMapReaderAndAMapWriterConflictToday() {
    switchVersionAwareConflictCheck(false);
    assertConflict(mapReader("map-reader", 900), mapWriter("map-writer", 957), true);
  }

  //(f) Incident case
  @Test
  public void aMapReaderAboveTheWritersHConflicts() {
    Job reader = mapReader("map-reader", 958);
    Job writer = mapWriter("map-writer", 957);
    assertConflict(reader, writer, true);
    assertEquals(new ResourceConflict(LAYER, READ_SNAPSHOT, WRITE_ABOVE), findResourceConflict(reader, writer));
  }

  //(g) Catalog key
  @Test
  public void twoMapWritersConflictOnTheCatalogKey() {
    Job writer = mapWriter("map-writer-1", 957);
    Job otherWriter = mapWriter("map-writer-2", 960);
    assertConflict(writer, otherWriter, true);
    assertEquals(new ResourceConflict(CATALOG, WRITE, WRITE), findResourceConflict(writer, otherWriter));
  }

  @Test
  public void theCatalogKeyOfAMapReaderIsOnlyAResourceKey() {
    Job reader = mapReader("map-reader", 900);
    assertTrue(reader.getResourceKeys().contains(CATALOG));
    assertFalse(reader.getAccessPlan().getClaims().containsKey(CATALOG));
    assertNull(findResourceConflict(reader, mapWriter("map-writer", 957)));
  }

  //(h) Retention
  @Test
  public void aReaderOfALayerWithTooFewVersionsToKeepConflicts() {
    long vtk = 999_999;
    Job reader = exportJob("reader", space(LAYER), Set.of(LAYER), plan(Claim.readSnapshot(LAYER, 5, vtk)));
    Job writer = importJob("writer", space(LAYER), Set.of(LAYER), plan(Claim.writeAbove(LAYER, 10, vtk)));
    assertConflict(reader, writer, true);
  }

  @Test
  public void aReaderTooCloseToTheRetentionBoundConflicts() {
    long vtk = AccessPlan.MIN_VERSIONS_TO_KEEP, h = 2_000_000, bound = h - vtk + AccessPlan.RETENTION_MARGIN;
    Job writer = importJob("writer", space(LAYER), Set.of(LAYER), plan(Claim.writeAbove(LAYER, h, vtk)));
    Job readerAtTheBound = exportJob("reader", space(LAYER), Set.of(LAYER), plan(Claim.readSnapshot(LAYER, bound, vtk)));
    Job readerAboveTheBound = exportJob("reader", space(LAYER), Set.of(LAYER), plan(Claim.readSnapshot(LAYER, bound + 1, vtk)));
    assertConflict(readerAtTheBound, writer, true);
    assertConflict(readerAboveTheBound, writer, false);
  }

  //(i) Behaviour changes with plans
  @Test
  public void anUnpinnedCompositeExportConflictsWithAWriterIntoItsStableBase() {
    assertConflict(unpinnedCompositeExport("export", true), baseMapWriter("base-writer", true), true);
    assertConflict(unpinnedCompositeExport("export", false), baseMapWriter("base-writer", false), false);
  }

  @Test
  public void anImportIntoAnUnpinnedCompositeConflictsWithAWriterIntoItsStableBase() {
    Set<String> resourceKeys = Set.of("comp-a", STABLE_BASE);
    Job importWithPlan = importJob("import", space("comp-a"), resourceKeys,
        plan(Claim.writeAbove("comp-a", 50, HISTORY), Claim.readHead(STABLE_BASE)));
    Job importWithoutPlan = importJob("import", space("comp-a"), resourceKeys, null);
    assertConflict(importWithPlan, baseMapWriter("base-writer", true), true);
    assertConflict(importWithoutPlan, baseMapWriter("base-writer", false), false);
  }

  @Test
  public void aCopyIntoAStableLayerConflictsWithAnUnpinnedCompositeExportOfIt() {
    Set<String> resourceKeys = Set.of("copy-source", STABLE_BASE);
    Job copyWithPlan = job("copy", space("copy-source"), space(STABLE_BASE), resourceKeys,
        plan(Claim.readSnapshot("copy-source", 8, HISTORY), Claim.writeAbove(STABLE_BASE, 50, HISTORY)), 1);
    Job copyWithoutPlan = job("copy", space("copy-source"), space(STABLE_BASE), resourceKeys, null, 1);
    assertEquals("copy-source", copyWithPlan.getResourceKey());
    assertConflict(copyWithPlan, unpinnedCompositeExport("export", true), true);
    assertConflict(copyWithoutPlan, unpinnedCompositeExport("export", false), false);
  }

  //(j) FIFO
  @Test
  public void anOlderPendingReaderDoesNotBlockANewerReader() {
    Job olderReader = job("older-reader", space(LAYER), new Files<>(), Set.of(LAYER), plan(Claim.readSnapshot(LAYER, 5, HISTORY)), 1);
    Job reader = job("reader", space(LAYER), new Files<>(), Set.of(LAYER), plan(Claim.readSnapshot(LAYER, 7, HISTORY)), 10);
    assertEquals(List.of(), ids(olderPendingConflicts(reader, List.of(olderReader, reader))));
  }

  @Test
  public void anOlderPendingWriterBelowTheReadersVersionBlocks() {
    Job olderWriterBelow = job("older-writer-below", new Files<>(), space(LAYER), Set.of(LAYER),
        plan(Claim.writeAbove(LAYER, 6, HISTORY)), 1);
    Job olderWriterAbove = job("older-writer-above", new Files<>(), space(LAYER), Set.of(LAYER),
        plan(Claim.writeAbove(LAYER, 7, HISTORY)), 2);
    Job reader = job("reader", space(LAYER), new Files<>(), Set.of(LAYER), plan(Claim.readSnapshot(LAYER, 7, HISTORY)), 10);
    assertEquals(List.of("older-writer-below"), ids(olderPendingConflicts(reader, List.of(olderWriterAbove, reader, olderWriterBelow))));
  }

  //(k) Deterministic report
  @Test
  public void theConflictIsReportedForTheFirstSharedKeyWithTheModesOfBothJobs() {
    Job writer = importJob("writer", space("b"), Set.of("a", "b", "c"),
        plan(Claim.writeAbove("a", 5, HISTORY), Claim.writeAbove("b", 5, HISTORY), Claim.readHead("c")));
    Job reader = exportJob("reader", space("b"), Set.of("a", "b", "c"),
        plan(Claim.readSnapshot("a", 5, HISTORY), Claim.readHead("b"), Claim.readHead("c")));
    for (int i = 0; i < 3; i++) {
      assertEquals(new ResourceConflict("b", WRITE_ABOVE, READ_HEAD), findResourceConflict(writer, reader));
      assertEquals(new ResourceConflict("b", READ_HEAD, WRITE_ABOVE), findResourceConflict(reader, writer));
    }
  }

  @Test
  public void withoutPlansTheFirstSharedKeyInSortedOrderIsReported() {
    Job job = importJob("import", space("m"), Set.of("z", "m", "a", "only-own"), null);
    Job otherJob = exportJob("export", space("x"), Set.of("x", "a", "z", "m"), null);
    for (int i = 0; i < 3; i++) {
      assertEquals(new ResourceConflict("a", null, null), findResourceConflict(job, otherJob));
      assertEquals(new ResourceConflict("a", null, null), findResourceConflict(otherJob, job));
    }
  }

  //Helpers

  private static void assertConflict(Job job, Job otherJob, boolean expectedConflict) {
    assertEquals(expectedConflict, resourcesConflict(job, otherJob), job.getId() + " vs " + otherJob.getId());
    assertEquals(expectedConflict, resourcesConflict(otherJob, job), otherJob.getId() + " vs " + job.getId());
  }

  private static Job layerReader(String jobId, long version) {
    return exportJob(jobId, space(LAYER), Set.of(LAYER), plan(Claim.readSnapshot(LAYER, version, HISTORY)));
  }

  /**
   * A job reading a map at version V of its layer. The catalog key is its primary resource key but carries no claim.
   */
  private static Job mapReader(String jobId, long version) {
    return exportJob(jobId, map(CATALOG), Set.of(CATALOG, LAYER), plan(Claim.readSnapshot(LAYER, version, HISTORY)));
  }

  /**
   * A job writing into a map: WRITE on the catalog key and WRITE_ABOVE@H on its layer.
   */
  private static Job mapWriter(String jobId, long h) {
    return importJob(jobId, map(CATALOG), Set.of(CATALOG, LAYER), plan(Claim.write(CATALOG), Claim.writeAbove(LAYER, h, HISTORY)));
  }

  /**
   * A job writing into a map whose layer is the stable base of composite layers.
   */
  private static Job baseMapWriter(String jobId, boolean withPlan) {
    return importJob(jobId, map(CATALOG), Set.of(CATALOG, STABLE_BASE),
        withPlan ? plan(Claim.write(CATALOG), Claim.writeAbove(STABLE_BASE, 50, HISTORY)) : null);
  }

  /**
   * An export of a composite layer that extends the stable base without a pinned version.
   */
  private static Job unpinnedCompositeExport(String jobId, boolean withPlan) {
    return exportJob(jobId, space("comp-a"), Set.of("comp-a", STABLE_BASE),
        withPlan ? plan(Claim.readSnapshot("comp-a", 9, HISTORY), Claim.readHead(STABLE_BASE)) : null);
  }

  private static Job importJob(String jobId, DatasetDescription target, Set<String> resourceKeys, AccessPlan plan) {
    return job(jobId, new Files<>(), target, resourceKeys, plan, 1);
  }

  private static Job exportJob(String jobId, DatasetDescription source, Set<String> resourceKeys, AccessPlan plan) {
    return job(jobId, source, new Files<>(), resourceKeys, plan, 1);
  }

  /**
   * Simulates a PENDING job that was submitted, stored and loaded again (as the scheduler sees it).
   */
  private static Job job(String jobId, DatasetDescription source, DatasetDescription target, Set<String> resourceKeys,
      AccessPlan plan, long createdAt) {
    Job job = new Job()
        .withId(jobId)
        .withSource(source)
        .withTarget(target)
        .withStatus(new RuntimeStatus().withState(PENDING))
        .withCreatedAt(createdAt);
    Map<String, Object> persistedJob = job.toMap(Static.class);
    persistedJob.put("resourceKeys", resourceKeys);
    if (plan != null)
      persistedJob.put("accessPlan", plan.toMap());
    return XyzSerializable.fromMap(persistedJob, Job.class);
  }

  /**
   * Replaces the access plan of a stored job with the provided persisted form.
   */
  private static Job stored(Job job, Map<String, Object> persistedAccessPlan) {
    Map<String, Object> persistedJob = job.toMap(Static.class);
    persistedJob.put("accessPlan", persistedAccessPlan);
    return XyzSerializable.fromMap(persistedJob, Job.class);
  }

  private static AccessPlan plan(Claim... claims) {
    return AccessPlan.of(List.of(claims));
  }

  private static Space space(String spaceId) {
    return (Space) new Space<>().withId(spaceId);
  }

  private static DatasetDescription map(String id) {
    return (DatasetDescription) new DatasetDescription.Map().withId(id);
  }

  private static void switchVersionAwareConflictCheck(boolean enabled) {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(null, null, null, enabled));
  }

  private static List<String> ids(Collection<Job> jobs) {
    return jobs.stream().map(Job::getId).toList();
  }
}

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

package com.here.xyz.jobs.steps.compiler;

import static com.here.xyz.jobs.datasets.files.FileFormat.EntityPerLine.Feature;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_SNAPSHOT;
import static com.here.xyz.jobs.steps.claims.ClaimMode.STRUCTURAL;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE_ABOVE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.JobTest;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.FileOutputSettings;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.datasets.files.FileInputSettings;
import com.here.xyz.jobs.datasets.files.GeoJson;
import com.here.xyz.jobs.processes.CopyViaFiles;
import com.here.xyz.jobs.processes.Maintain;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.CompilationStepGraph;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.claims.AccessPlan;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.claims.ClaimMode;
import com.here.xyz.jobs.steps.compiler.maintenance.RunSpaceMaintenance;
import com.here.xyz.jobs.steps.impl.transport.CopySpace;
import com.here.xyz.jobs.steps.impl.transport.CopySpacePost;
import com.here.xyz.jobs.steps.impl.transport.GetNextSpaceVersion;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.service.Core;
import io.vertx.core.Vertx;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The access plan of the jobs each compiler builds, computed as at submit: compile, prepare the source and the target, prepare every
 * step, then {@link Job#buildAccessPlan}. Needs the local Hub, no job service.
 */
public class CompilerAccessPlanTest extends JobTest {
  private static final int VERSIONS_TO_KEEP = 1_000_000;

  /**
   * The index wrapper of an import into an empty layer reads the job service config. Creating it would also replace the step config
   * of the test base, which points to the local services. The preparation of the datasets runs on Vert.x workers.
   */
  @BeforeAll
  public static void setUpServiceConfig() {
    if (Core.vertx == null)
      Core.vertx = Vertx.vertx();
    com.here.xyz.jobs.steps.Config stepConfig = com.here.xyz.jobs.steps.Config.instance;
    if (Config.instance == null)
      new Config();
    com.here.xyz.jobs.steps.Config.instance = stepConfig;
  }

  @Test
  public void exportToFilesClaimsAReadSnapshotAtHead() throws Exception {
    String sourceId = createSpaceWithFeatures("source", 2);
    Job job = new Job()
        .withId(JOB_ID)
        .withSource(new DatasetDescription.Space<>().withId(sourceId).withVersionRef(new Ref(Ref.HEAD)))
        .withTarget(new Files<>().withOutputSettings(new FileOutputSettings().withFormat(new GeoJson().withEntityPerLine(Feature))));

    Map<String, Claim> claims = accessPlan(job, new ExportToFiles().compile(job)).getClaims();
    assertEquals(Set.of(sourceId), claims.keySet());
    assertClaim(claims.get(sourceId), READ_SNAPSHOT, maxVersion(sourceId));
  }

  @Test
  public void importFromFilesIntoANonEmptyLayerClaimsWriteAbove() throws Exception {
    String targetId = createSpaceWithFeatures("target", 2);
    Job job = importJob(targetId);

    Map<String, Claim> claims = accessPlan(job, new ImportFromFiles().compile(job)).getClaims();
    assertEquals(Set.of(targetId), claims.keySet());
    assertClaim(claims.get(targetId), WRITE_ABOVE, maxVersion(targetId));
  }

  @Test
  public void importFromFilesIntoAnEmptyLayerIsStructural() throws Exception {
    String targetId = createSpaceWithFeatures("target", 0);
    Job job = importJob(targetId);
    CompilationStepGraph steps = new ImportFromFiles().compile(job);
    assertTrue(steps.stepStream().count() > 1, "An import into an empty layer is wrapped with the index steps");

    Map<String, Claim> claims = accessPlan(job, steps).getClaims();
    assertEquals(Set.of(targetId), claims.keySet());
    assertClaim(claims.get(targetId), STRUCTURAL, null);
  }

  @Test
  public void spaceCopyUsesOneMaxVersionOfTheTargetForTheWholeChain() throws Exception {
    String sourceId = createSpaceWithFeatures("source", 2);
    String targetId = createSpaceWithFeatures("target", 3);
    long h = maxVersion(targetId);
    Job job = new Job()
        .withId(JOB_ID)
        .withSource(new DatasetDescription.Space<>().withId(sourceId).withVersionRef(new Ref(Ref.HEAD)))
        .withTarget(new DatasetDescription.Space<>().withId(targetId));
    CompilationStepGraph steps = new SpaceCopy().compile(job);

    Map<String, Claim> claims = accessPlan(job, steps).getClaims();
    assertEquals(Set.of(sourceId, targetId), claims.keySet());
    assertClaim(claims.get(sourceId), READ_SNAPSHOT, maxVersion(sourceId));
    assertClaim(claims.get(targetId), WRITE_ABOVE, h);

    List<Step> chain = steps.stepStream().toList();
    assertEquals(1, chain.stream().filter(step -> step.getClass() == GetNextSpaceVersion.class).count());
    assertEquals(1, chain.stream().filter(step -> step instanceof CopySpacePost).count());
    assertTrue(chain.stream().anyMatch(step -> step instanceof CopySpace));
    for (Step step : chain) {
      if (step instanceof GetNextSpaceVersion<?> nextVersion)
        assertEquals(h, nextVersion.getMaxSpaceVersion(), "H of " + step.getClass().getSimpleName());
      else if (step instanceof CopySpace copy)
        assertEquals(h, copy.getTargetMaxSpaceVersion(), "H of " + step.getClass().getSimpleName());
      else if (step instanceof CopySpacePost post)
        assertEquals(h, post.getMaxSpaceVersion(), "H of " + step.getClass().getSimpleName());
    }
  }

  @Test
  public void exportToFilesAndImportClaimsAReadSnapshotOfTheSourceAndTheTarget() throws Exception {
    String sourceId = createSpaceWithFeatures("source", 2);
    for (int targetWrites : List.of(0, 2)) {
      String targetId = createSpaceWithFeatures("target" + targetWrites, targetWrites);
      Job job = new Job()
          .withId(JOB_ID)
          .withProcess(new CopyViaFiles())
          .withSource(new DatasetDescription.Space<>().withId(sourceId).withVersionRef(new Ref(Ref.HEAD)))
          .withTarget(new DatasetDescription.Space<>().withId(targetId));

      Map<String, Claim> claims = accessPlan(job, new ExportToFilesAndImport().compile(job)).getClaims();
      assertEquals(Set.of(sourceId, targetId), claims.keySet());
      assertClaim(claims.get(sourceId), READ_SNAPSHOT, maxVersion(sourceId));
      if (targetWrites == 0)
        assertClaim(claims.get(targetId), STRUCTURAL, null);
      else
        assertClaim(claims.get(targetId), WRITE_ABOVE, maxVersion(targetId));
    }
  }

  @Test
  public void runSpaceMaintenanceHasNoPlan() throws Exception {
    String spaceId = createSpaceWithFeatures("source", 1);
    Job job = new Job()
        .withId(JOB_ID)
        .withProcess(new Maintain())
        .withSource(new DatasetDescription.Space<>().withId(spaceId));

    //SpawnMaintenanceJobs does not declare its claims
    assertNull(buildAccessPlan(job, new RunSpaceMaintenance().compile(job)));
  }

  /**
   * @return The ID of a new space with history and the provided number of writes of two features each
   */
  private String createSpaceWithFeatures(String suffix, int writes) {
    String spaceId = SPACE_ID + "_" + suffix;
    assertNotNull(createSpace(new Space().withId(spaceId).withVersionsToKeep(VERSIONS_TO_KEEP), false),
        "The space " + spaceId + " was not created");
    for (int i = 0; i < writes; i++)
      putRandomFeatureCollectionToSpace(spaceId, 2);
    return spaceId;
  }

  private long maxVersion(String spaceId) {
    return getStatistics(spaceId).getMaxVersion().getValue();
  }

  private Job importJob(String targetId) {
    return new Job()
        .withId(JOB_ID)
        .withSource(new Files<>().withInputSettings(new FileInputSettings().withFormat(new GeoJson().withEntityPerLine(Feature))))
        .withTarget(new DatasetDescription.Space<>().withId(targetId));
  }

  private AccessPlan accessPlan(Job job, CompilationStepGraph steps) throws Exception {
    AccessPlan plan = buildAccessPlan(job, steps);
    assertNotNull(plan, "The job has no access plan");
    assertTrue(plan.isSupported(), "The plan is not supported: " + plan.getClaims());
    for (Claim claim : plan.getClaims().values())
      assertFalse(claim.getClaimMode() == WRITE, "A WRITE claim on " + claim.getResourceKey());
    return plan;
  }

  /**
   * Computes the access plan of the job as {@link Job#submit()} does it.
   */
  private static AccessPlan buildAccessPlan(Job job, CompilationStepGraph steps) throws Exception {
    assertNotNull(steps, "The compiler built no steps");
    job.setSteps(steps);
    job.getSource().prepare().toCompletionStage().toCompletableFuture().get(60, SECONDS);
    if (job.getTarget() != null)
      job.getTarget().prepare().toCompletionStage().toCompletableFuture().get(60, SECONDS);
    for (Step step : steps.stepStream().toList())
      step.prepare(null, null);
    return Job.buildAccessPlan(job.getSteps(), job.getSource(), job.getTarget());
  }

  private static void assertClaim(Claim claim, ClaimMode mode, Long version) {
    assertNotNull(claim);
    assertEquals(mode, claim.getClaimMode(), "Unexpected claim " + claim);
    assertEquals(version, claim.getVersion(), "Unexpected claim " + claim);
  }
}

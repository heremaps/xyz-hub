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

import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;
import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState.SchedulerRuntimeState.PAUSED;
import static com.here.xyz.util.Random.randomAlpha;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.PendingReason;
import com.here.xyz.jobs.PendingReason.Kind;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.RuntimeStatus;
import com.here.xyz.jobs.config.InMemJobConfigClient;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.claims.AccessPlan;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerStatePatch;
import com.here.xyz.jobs.steps.execution.fusion.SimpleTestStep;
import com.here.xyz.jobs.steps.resources.ExecutionResource;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The reason why a job stays PENDING, as recorded by {@link JobExecutor#startExecution(Job, String)} in the
 * {@link InMemJobConfigClient}, which checks the same write conditions as the DynamoJobConfigClient.
 * None of the jobs starts, so no state machine is called.
 */
public class PendingReasonTest {
  private static final String PREFIX = PendingReasonTest.class.getSimpleName() + "_" + randomAlpha(5);
  private static final long HISTORY = 1_000_000_000;
  private static Object previousConfigClient;
  private static CountingConfigClient client;
  private static SchedulerState previousSchedulerState;
  private boolean previousSwitch;

  @BeforeAll
  public static void setUp() throws Exception {
    if (Core.vertx == null)
      Core.vertx = Vertx.vertx();
    if (Config.instance == null)
      new Config();
    XyzSerializable.registerSubtypes(StepGraph.class, SimpleTestStep.class);
    previousConfigClient = configClientField().get(null);
    client = new CountingConfigClient();
    configClientField().set(null, client);
    previousSchedulerState = JobExecutor.loadSchedulerState().result();
  }

  @AfterAll
  public static void tearDown() throws Exception {
    configClientField().set(null, previousConfigClient);
  }

  @BeforeEach
  public void enableChecks() {
    previousSwitch = Config.instance.VERSION_AWARE_CONFLICT_CHECK_ENABLED;
    Config.instance.VERSION_AWARE_CONFLICT_CHECK_ENABLED = true;
    JobExecutor.applySchedulerState(new SchedulerStatePatch(SchedulerState.SchedulerRuntimeState.RUNNING, null, true));
  }

  @AfterEach
  public void restore() {
    Config.instance.VERSION_AWARE_CONFLICT_CHECK_ENABLED = previousSwitch;
    JobExecutor.applySchedulerState(new SchedulerStatePatch(previousSchedulerState.state(),
        previousSchedulerState.singleJobAllowedPoliciesEnabled(), previousSchedulerState.singleJobPerResourceEnabled()));
  }

  @Test
  public void aRunningConflictIsRecordedOnce() throws Exception {
    String layer = layer("running");
    Job blocker = storeJob("_running_blocker", RUNNING, 100, layer, Claim.live(layer));
    Job job = storeJob("_running_job", PENDING, 200, layer, Claim.exclusive(layer, 50, HISTORY));
    long updatedAt = storedUpdatedAt(job);
    int writes = client.writes.get();

    await(JobExecutor.getInstance().startExecution(job, null));

    Job storedJob = load(job);
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertReason(Kind.RUNNING_CONFLICT, layer, "EXCLUSIVE", "LIVE", blocker.getId(), 0, storedJob.getStatus().getPendingReason());
    assertEquals(storedJob.getStatus().getPendingReason(), job.getStatus().getPendingReason());
    assertEquals(updatedAt, storedUpdatedAt(job), "The update time of the status must not change");
    assertEquals(writes + 1, client.writes.get());

    //The next check finds the same reason and does not write it again
    await(JobExecutor.getInstance().startExecution(storedJob, null));
    assertEquals(writes + 1, client.writes.get());
    assertEquals(PENDING, load(job).getStatus().getState());
  }

  @Test
  public void theOldestRunningBlockerIsReported() throws Exception {
    String layer = layer("oldest");
    //The older blocker has the greater ID, so the creation time decides
    Job olderBlocker = storeJob("_oldest_z_blocker", RUNNING, 100, layer, Claim.live(layer));
    Job newerBlocker = storeJob("_oldest_a_blocker", RUNNING, 200, layer, Claim.live(layer));
    Job job = storeJob("_oldest_job", PENDING, 300, layer, Claim.exclusive(layer, 50, HISTORY));

    await(JobExecutor.getInstance().startExecution(job, null));

    assertReason(Kind.RUNNING_CONFLICT, layer, "EXCLUSIVE", "LIVE", olderBlocker.getId(), 1, load(job).getStatus().getPendingReason());
    //With the same creation time, the ID decides
    Job sameAgeBlocker = storeJob("_oldest_0_blocker", RUNNING, 200, layer, Claim.live(layer));
    assertEquals(sameAgeBlocker.getId(), JobExecutor.selectBlocker(List.of(newerBlocker, sameAgeBlocker)).getId());
  }

  @Test
  public void anOlderPendingConflictIsRecorded() throws Exception {
    String layer = layer("older");
    Job olderJob = storeJob("_older_pending", PENDING, 100, layer, Claim.exclusive(layer, 50, HISTORY));
    Job job = storeJob("_older_job", PENDING, 200, layer, Claim.exclusive(layer, 50, HISTORY));

    await(JobExecutor.getInstance().startExecution(job, null));

    assertReason(Kind.OLDER_PENDING, layer, "EXCLUSIVE", "EXCLUSIVE", olderJob.getId(), 0, load(job).getStatus().getPendingReason());
  }

  @Test
  public void aPausedSchedulerIsRecorded() throws Exception {
    Job job = storeJob("_paused_job", PENDING, 100, layer("paused"), Claim.live(layer("paused")));
    JobExecutor.applySchedulerState(new SchedulerStatePatch(PAUSED, null, null));
    int writes = client.writes.get();

    await(JobExecutor.getInstance().startExecution(job, null));

    assertReason(Kind.PAUSED, null, null, null, null, 0, load(job).getStatus().getPendingReason());
    assertEquals(writes + 1, client.writes.get());
  }

  @Test
  public void aJobThatIsNotPendingAnymoreIsNotFailed() throws Exception {
    String layer = layer("concurrent");
    storeJob("_concurrent_blocker", RUNNING, 100, layer, Claim.live(layer));
    Job job = storeJob("_concurrent_job", PENDING, 200, layer, Claim.exclusive(layer, 50, HISTORY));
    //Another node started the job in the meantime
    Job concurrentlyStartedJob = load(job);
    concurrentlyStartedJob.getStatus().setState(RUNNING);
    await(concurrentlyStartedJob.storeStatus(PENDING));
    int writes = client.writes.get();

    await(JobExecutor.getInstance().startExecution(job, null));

    assertEquals(writes + 1, client.writes.get(), "The reason must have been tried to be written");
    assertEquals(RUNNING, load(job).getStatus().getState());
    assertEquals(PENDING, job.getStatus().getState(), "The job must not be failed");
    assertNull(job.getStatus().getPendingReason());
  }

  @Test
  public void aChangedBlockerIsRecordedAgain() throws Exception {
    String layer = layer("changed");
    Job firstBlocker = storeJob("_changed_first_blocker", RUNNING, 100, layer, Claim.live(layer));
    Job job = storeJob("_changed_job", PENDING, 300, layer, Claim.exclusive(layer, 50, HISTORY));
    int writes = client.writes.get();
    await(JobExecutor.getInstance().startExecution(job, null));
    assertEquals(firstBlocker.getId(), load(job).getStatus().getPendingReason().getBlockingJobId());

    //The first blocker failed, another one is running now
    Job failedBlocker = load(firstBlocker);
    failedBlocker.getStatus().setState(FAILED);
    await(failedBlocker.storeStatus(RUNNING));
    Job secondBlocker = storeJob("_changed_second_blocker", RUNNING, 200, layer, Claim.live(layer));

    await(JobExecutor.getInstance().startExecution(load(job), null));

    assertReason(Kind.RUNNING_CONFLICT, layer, "EXCLUSIVE", "LIVE", secondBlocker.getId(), 0, load(job).getStatus().getPendingReason());
    assertEquals(writes + 2, client.writes.get());
  }

  @Test
  public void theVirtualUnitsReasonNamesTheResource() {
    ExecutionResource resource = new ExecutionResource() {
      @Override
      public Future<Double> getUtilizedUnits() {
        return Future.succeededFuture(0d);
      }

      @Override
      protected double getMaxUnits() {
        return 0;
      }

      @Override
      protected double getMaxVirtualUnits() {
        return 0;
      }

      @Override
      protected String getId() {
        return "some-resource";
      }
    };
    PendingReason reason = PendingReason.virtualUnits(String.valueOf(resource));
    assertEquals("some-resource", reason.getExecutionResource());
    assertEquals(PendingReason.EXECUTION_RESOURCE, reason.getResource());
  }

  private static void assertReason(Kind kind, String resource, String ownMode, String otherMode, String blockingJobId,
      int otherBlockers, PendingReason reason) {
    assertEquals(kind.name(), reason.getKind());
    assertEquals(resource, reason.getResource());
    assertEquals(ownMode, reason.getOwnMode());
    assertEquals(otherMode, reason.getOtherMode());
    assertEquals(blockingJobId, reason.getBlockingJobId());
    assertEquals(otherBlockers, reason.getOtherBlockers());
  }

  private static String layer(String name) {
    return PREFIX + "-layer-" + name;
  }

  /**
   * Stores a prepared job with one step that writes into or reads from the provided layer with the provided claim.
   */
  private static Job storeJob(String suffix, State state, long createdAt, String layer, Claim claim) throws Exception {
    String jobId = PREFIX + suffix;
    Map<String, Object> jobMap = new Job()
        .withId(jobId)
        .withSource(new Files<>())
        .withTarget((Space) new Space<>().withId(layer))
        .withStatus(new RuntimeStatus().withState(state).withOverallStepCount(1))
        .withCreatedAt(createdAt)
        .withSteps(new StepGraph().addExecution(new SimpleTestStep<>("param").withJobId(jobId)))
        .toMap(Static.class);
    //Simulates a prepared job
    jobMap.put("resourceKeys", Set.of(layer));
    jobMap.put("accessPlan", AccessPlan.of(List.of(claim)).toMap());
    Job job = XyzSerializable.fromMap(jobMap, Job.class);
    await(job.store());
    return job;
  }

  private static Job load(Job job) throws Exception {
    return await(Job.load(job.getId()));
  }

  /**
   * Reads the update time of the stored job instance, because every load returns a deserialized copy, whose status may have been
   * touched by the deserialization.
   */
  private static long storedUpdatedAt(Job job) throws Exception {
    Field field = InMemJobConfigClient.class.getDeclaredField("jobMap");
    field.setAccessible(true);
    return ((Map<String, Job>) field.get(client)).get(job.getId()).getStatus().getUpdatedAt();
  }

  private static Field configClientField() throws Exception {
    Field field = JobConfigClient.Provider.class.getDeclaredField("client");
    field.setAccessible(true);
    return field;
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, SECONDS);
  }

  /**
   * Counts the writes of the pending reason.
   */
  private static class CountingConfigClient extends InMemJobConfigClient {
    private final AtomicInteger writes = new AtomicInteger();

    @Override
    public synchronized Future<Void> updatePendingReason(Job job, PendingReason pendingReason) {
      writes.incrementAndGet();
      return super.updatePendingReason(job, pendingReason);
    }
  }
}

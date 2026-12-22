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
import static com.here.xyz.jobs.RuntimeInfo.State.SUCCEEDED;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_HEAD;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE_ABOVE;
import static com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState.SchedulerRuntimeState.PAUSED;
import static com.here.xyz.util.Random.randomAlpha;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.amazonaws.AmazonServiceException;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.google.common.cache.Cache;
import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.JobClientInfo;
import com.here.xyz.jobs.PendingReason;
import com.here.xyz.jobs.PendingReason.Kind;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.RuntimeInfo.State.IllegalStateTransition;
import com.here.xyz.jobs.RuntimeStatus;
import com.here.xyz.jobs.config.InMemJobConfigClient;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.Datasets;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.datasets.StubHub;
import com.here.xyz.jobs.datasets.streams.Notifications;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.CompilationStepGraph;
import com.here.xyz.jobs.steps.JobCompiler;
import com.here.xyz.jobs.steps.JobCompiler.CompilationError;
import com.here.xyz.jobs.steps.JobCompiler.TransientCompilationError;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.claims.AccessPlan;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.claims.ClaimMode;
import com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerStatePatch;
import com.here.xyz.jobs.steps.execution.db.Database;
import com.here.xyz.jobs.steps.execution.fusion.SimpleTestStep;
import com.here.xyz.jobs.steps.resources.IOResource;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A job whose compiler supports the replan is compiled again right before its first start by
 * {@link JobExecutor#startExecution(Job, String)}, against the source versions pinned at submit. The writes are recorded by an
 * {@link InMemJobConfigClient}, which checks the same write conditions as the DynamoJobConfigClient.
 * There is no state machine for the test steps, so a job that is started successfully ends FAILED with {@link #START_FAILURE} after
 * its switch to RUNNING.
 */
public class JobReplanTest {
  private static final String PREFIX = JobReplanTest.class.getSimpleName() + "_" + randomAlpha(5);
  private static final long HISTORY = 1_000_000_000;
  private static final String START_FAILURE = "Unexpected error while trying to start the execution of the job.";
  private static final String IO_RESOURCE = "io-execution-resource";
  private static final String ALL_IO_UNITS = "ALL_IO_UNITS";
  private static final String REPLAN_FAILURE = "The job could not be compiled again right before its start.";
  private static final String RUNNING_SWITCH = "updateStatus RUNNING<-PENDING";
  //The switch of a replanned job, which also stores its new access plan and loads
  private static final String REPLANNED_RUNNING_SWITCH = "updateStatusAndAccessPlan RUNNING<-PENDING";
  private static final String START_FAILED = "updateStatus FAILED<-RUNNING";
  //A replanned job that has to wait stores the reason together with its new access plan
  private static final String PENDING_REASON_WITH_ACCESS_PLAN = "updatePendingReasonAndAccessPlan";
  //Job ID -> what the test compilers do when compiling the job
  private static final Map<String, Behaviour> behaviours = new ConcurrentHashMap<>();
  //Job ID -> the compilations of the job, in order
  private static final Map<String, List<Compilation>> compilations = new ConcurrentHashMap<>();
  //Job ID -> the value of Step#isReplan() at each preparation of one of its steps, in order
  private static final Map<String, List<Boolean>> preparations = new ConcurrentHashMap<>();
  private static StubHub hub;
  private static String previousHubEndpoint;
  private static Object previousConfigClient;
  private static SchedulerState previousSchedulerState;
  private RecordingConfigClient client;

  @BeforeAll
  public static void setUp() throws Exception {
    if (Core.vertx == null)
      Core.vertx = Vertx.vertx();
    if (Config.instance == null)
      new Config();
    XyzSerializable.registerSubtypes(StepGraph.class, SimpleTestStep.class);
    hub = new StubHub();
    previousHubEndpoint = com.here.xyz.jobs.steps.Config.instance.HUB_ENDPOINT;
    com.here.xyz.jobs.steps.Config.instance.HUB_ENDPOINT = hub.endpoint();
    previousConfigClient = configClientField().get(null);
    JobCompiler.registerCompilationInterceptor(ReplanCompiler.class);
    JobCompiler.registerCompilationInterceptor(PlainCompiler.class);
    JobCompiler.registerCompilationInterceptor(AmbiguousCompiler.class);
    JobCompiler.registerCompilationInterceptor(OtherAmbiguousCompiler.class);
    previousSchedulerState = JobExecutor.loadSchedulerState().result();
  }

  @AfterAll
  public static void tearDown() throws Exception {
    JobCompiler.deregisterCompilationInterceptor(ReplanCompiler.class);
    JobCompiler.deregisterCompilationInterceptor(PlainCompiler.class);
    JobCompiler.deregisterCompilationInterceptor(AmbiguousCompiler.class);
    JobCompiler.deregisterCompilationInterceptor(OtherAmbiguousCompiler.class);
    configClientField().set(null, previousConfigClient);
    com.here.xyz.jobs.steps.Config.instance.HUB_ENDPOINT = previousHubEndpoint;
    hub.close();
    databaseCache().invalidateAll();
  }

  @BeforeEach
  public void init() throws Exception {
    client = new RecordingConfigClient();
    configClientField().set(null, client);
    //No databases are needed by the test steps, this avoids loading them from the hub for the capacity check
    databaseCache().put("ALL_DATABASES", List.of());
    runScheduler();
  }

  @AfterEach
  public void restoreScheduler() {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(previousSchedulerState.state(),
        previousSchedulerState.singleJobAllowedPoliciesEnabled(), previousSchedulerState.singleJobPerResourceEnabled(),
        previousSchedulerState.versionAwareConflictCheckEnabled()));
  }

  @Test
  public void aJobOfACompilerWithoutReplanSupportIsNotCompiledAgain() throws Exception {
    String layer = layer("plain");
    Job job = newJob("_plain", PlainCompiler.DESCRIPTION, new Datasets().withDatasets(new LinkedHashMap<>(Map.of("road", space(layer)))),
        new Files<>());
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    pauseScheduler();
    assertTrue(await(job.submit()));
    Job storedJob = load(job);
    assertNull(storedJob.getPinRecord());
    Set<String> stepIds = stepIds(storedJob);
    String accessPlan = storedJob.getAccessPlan().serialize();
    runScheduler();
    client.clear();

    startUntilExecution(storedJob);

    assertEquals(1, compilations(job).size());
    Job startedJob = load(job);
    assertEquals(stepIds, stepIds(startedJob));
    assertEquals(accessPlan, startedJob.getAccessPlan().serialize());
    assertEquals(List.of(RUNNING_SWITCH, START_FAILED), client.writes(job));
    assertFailed(startedJob, START_FAILURE);
  }

  @Test
  public void aPinRecordIsIgnoredIfTheCompilerDoesNotSupportTheReplan() throws Exception {
    String layer = layer("withdrawn");
    Job job = storeJob("_withdrawn", PlainCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> stepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    client.clear();

    startUntilExecution(job);

    assertTrue(compilations(job).isEmpty());
    assertEquals(stepIds, stepIds(load(job)));
    assertEquals(List.of(RUNNING_SWITCH, START_FAILED), client.writes(job));
  }

  @Test
  public void theReplanCompilesACopyOfTheJobAgainstThePinnedVersions() throws Exception {
    String roadId = PREFIX + "_pinned_road", laneId = PREFIX + "_pinned_lane";
    hub.setHead(roadId, 10);
    hub.setTag(laneId, "t1", 5);
    Datasets source = new Datasets().withDatasets(new LinkedHashMap<>(Map.of("road", space(roadId, Ref.HEAD), "lane",
        space(laneId, "t1"))));
    Job job = newJob("_pinned", ReplanCompiler.DESCRIPTION, source, new Files<>());
    behaviours.put(job.getId(), j -> graph(step(roadId, READ_HEAD), step(laneId, READ_HEAD)));
    pauseScheduler();
    assertTrue(await(job.submit()));
    //HEAD and the tag move after the submission
    hub.setHead(roadId, 11);
    hub.setTag(laneId, "t1", 6);
    int hubRequests = hub.requests().size();
    runScheduler();
    Job storedJob = load(job);

    startUntilExecution(storedJob);

    List<Compilation> jobCompilations = compilations(job);
    assertEquals(2, jobCompilations.size());
    Map<String, String> pinnedRefs = Map.of("road", "10", "lane", "5");
    assertFalse(jobCompilations.get(0).replan());
    assertEquals(pinnedRefs, jobCompilations.get(0).sourceRefs());
    assertTrue(jobCompilations.get(1).replan());
    assertEquals(pinnedRefs, jobCompilations.get(1).sourceRefs());
    assertNotSame(storedJob, jobCompilations.get(1).job(), "The replan must compile a copy of the job");
    assertFalse(storedJob.isReplan());
    assertEquals(List.of(false, false, true, true), preparations.get(job.getId()));
    assertEquals(hubRequests, hub.requests().size(), "The replan must not resolve the refs again");

    Job startedJob = load(job);
    assertEquals(stepIds(jobCompilations.get(1).job()), stepIds(startedJob));
    assertEquals(Map.of("road", "HEAD", "lane", "t1"), refs(startedJob.getSource()));
    assertFailed(startedJob, START_FAILURE);
  }

  @Test
  public void theReplannedJobIsStoredAfterTheSwitchToRunning() throws Exception {
    String layer = layer("order");
    Job job = storeJob("_order", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true, step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(step(layer, WRITE_ABOVE), step(layer, WRITE_ABOVE)));
    client.clear();

    startUntilExecution(job);

    Job startedJob = load(job);
    Set<String> newStepIds = stepIds(startedJob);
    assertEquals(2, newStepIds.size());
    assertTrue(Collections.disjoint(oldStepIds, newStepIds));
    assertEquals(List.of(REPLANNED_RUNNING_SWITCH, "storeJob " + sorted(newStepIds), "deleteStepConfigs " + sorted(oldStepIds),
        START_FAILED), client.writes(job));
    assertEquals(2, startedJob.getStatus().getOverallStepCount());
    String newAccessPlan = AccessPlan.of(List.of(Claim.writeAbove(layer, 50, HISTORY), Claim.writeAbove(layer, 50, HISTORY))).serialize();
    assertEquals(newAccessPlan, startedJob.getAccessPlan().serialize());
    //The start checks of other jobs see the new plan from the switch on
    assertEquals(newAccessPlan, client.accessPlanAtSwitch(job));
    assertFailed(startedJob, START_FAILURE);
  }

  @Test
  public void aReplannedJobThatHasToWaitStoresOnlyItsNewAccessPlan() throws Exception {
    String layer = layer("wait");
    Job blocker = storeJob("_wait_blocker", PlainCompiler.DESCRIPTION, RUNNING, 100, layer, Claim.readHead(layer), false,
        step(layer, READ_HEAD));
    //With its current plan, the job may run next to the blocker, with the new plan it may not
    Job job = storeJob("_wait", ReplanCompiler.DESCRIPTION, PENDING, 200, layer, Claim.readHead(layer), true, step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    String newAccessPlan = AccessPlan.of(List.of(Claim.writeAbove(layer, 50, HISTORY))).serialize();
    behaviours.put(job.getId(), j -> graph(step(layer, WRITE_ABOVE)));
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    assertEquals(1, compilations(job).size());
    Job storedJob = load(job);
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(newAccessPlan, storedJob.getAccessPlan().serialize());
    assertEquals(List.of(PENDING_REASON_WITH_ACCESS_PLAN), client.writes(job));
    PendingReason reason = storedJob.getStatus().getPendingReason();
    assertEquals(Kind.RUNNING_CONFLICT.name(), reason.getKind());
    assertEquals(blocker.getId(), reason.getBlockingJobId());
    assertEquals("WRITE_ABOVE", reason.getOwnMode());
    assertEquals(reason, job.getStatus().getPendingReason());
    assertEquals(newAccessPlan, job.getAccessPlan().serialize());
    assertEquals(PENDING, job.getStatus().getState());
    assertEquals(oldStepIds, stepIds(job));

    //While the blocker runs, the next check finds the conflict with the stored new plan, before it compiles the job again
    client.clear();
    await(JobExecutor.getInstance().startExecution(storedJob, null));

    assertEquals(1, compilations(job).size());
    assertEquals(List.of(), client.writes(job));

    //Once the blocker ended, the next start compiles the job again, and its new graph is stored after the switch to RUNNING
    blocker.getStatus().setState(SUCCEEDED);
    await(blocker.storeStatus(RUNNING));
    client.clear();
    startUntilExecution(load(job));

    assertEquals(2, compilations(job).size());
    Job startedJob = load(job);
    Set<String> newStepIds = stepIds(startedJob);
    assertTrue(Collections.disjoint(oldStepIds, newStepIds));
    assertEquals(List.of(REPLANNED_RUNNING_SWITCH, "storeJob " + sorted(newStepIds), "deleteStepConfigs " + sorted(oldStepIds),
        START_FAILED), client.writes(job));
    assertFailed(startedJob, START_FAILURE);
  }

  @Test
  public void aNewerJobThatConflictsOnlyWithTheNewPlanWaitsBehindTheReplannedJob() throws Exception {
    String layer = layer("fifo");
    storeJob("_fifo_blocker", PlainCompiler.DESCRIPTION, RUNNING, 100, layer, Claim.readHead(layer), false, step(layer, READ_HEAD));
    Job job = storeJob("_fifo", ReplanCompiler.DESCRIPTION, PENDING, 200, layer, Claim.readHead(layer), true, step(layer, READ_HEAD));
    behaviours.put(job.getId(), j -> graph(step(layer, WRITE_ABOVE)));
    //The job has to wait for the blocker with its new plan
    await(JobExecutor.getInstance().startExecution(job, null));
    assertEquals(PENDING, load(job).getStatus().getState());
    //A newer reader conflicts only with the new plan of the job, so with the old plan, it would start next to the blocker
    Job newerJob = storeJob("_fifo_newer", PlainCompiler.DESCRIPTION, PENDING, 300, layer, Claim.readHead(layer), false,
        step(layer, READ_HEAD));
    client.clear();

    await(JobExecutor.getInstance().startExecution(newerJob, null));

    Job storedNewerJob = load(newerJob);
    assertEquals(PENDING, storedNewerJob.getStatus().getState());
    assertEquals(List.of("updatePendingReason"), client.writes(newerJob));
    PendingReason reason = storedNewerJob.getStatus().getPendingReason();
    assertEquals(Kind.OLDER_PENDING.name(), reason.getKind());
    assertEquals(job.getId(), reason.getBlockingJobId());
    assertEquals("READ_HEAD", reason.getOwnMode());
    assertEquals("WRITE_ABOVE", reason.getOtherMode());
  }

  @Test
  public void aConcurrentStartDuringTheReplanStoresNothingOfTheReplan() throws Exception {
    String layer = layer("concurrent");
    Job job = storeJob("_concurrent", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> {
      //Another node starts the job while it is compiled again
      startConcurrently(j);
      return graph(step(layer, READ_HEAD));
    });
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    assertEquals(1, compilations(job).size());
    assertEquals(List.of(RUNNING_SWITCH, REPLANNED_RUNNING_SWITCH), client.writes(job), "Only the status may have been written");
    Job storedJob = load(job);
    assertEquals(RUNNING, storedJob.getStatus().getState());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(RUNNING, job.getStatus().getState(), "The job instance must reflect the stored status");
  }

  @Test
  public void anEmptyReplanSucceedsWithoutExecution() throws Exception {
    String layer = layer("empty");
    Job job = storeJob("_empty", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true, step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> new CompilationStepGraph());
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    Job storedJob = load(job);
    assertEquals(SUCCEEDED, storedJob.getStatus().getState());
    assertEquals(0, storedJob.getStatus().getOverallStepCount());
    assertEquals(Set.of(), stepIds(storedJob));
    assertEquals(List.of("updateStatus SUCCEEDED<-PENDING", "storeJob []", "deleteStepConfigs " + sorted(oldStepIds)),
        client.writes(job));
    assertEquals(SUCCEEDED, job.getStatus().getState());
  }

  @Test
  public void aCompilationErrorFailsTheJob() throws Exception {
    String layer = layer("compilationError");
    Job job = storeJob("_compilationError", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> {
      throw new CompilationError("The source of the job does not exist anymore.");
    });
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    Job storedJob = load(job);
    assertFailed(storedJob, REPLAN_FAILURE);
    assertEquals("The source of the job does not exist anymore.", storedJob.getStatus().getErrorCause());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(List.of("updateStatus FAILED<-PENDING"), client.writes(job));
    assertEquals(FAILED, job.getStatus().getState());
  }

  @Test
  public void aTransientErrorKeepsTheJobPending() throws Exception {
    String layer = layer("transient");
    Job job = storeJob("_transient", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> {
      throw new TransientCompilationError("The platform API answered with 503.");
    });
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    assertEquals(1, compilations(job).size());
    Job storedJob = load(job);
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(List.of(transientFailures(1)), client.writes(job));
    assertEquals(PENDING, job.getStatus().getState());
    assertEquals(1, storedJob.getTransientReplanFailures());
    assertEquals(1, job.getTransientReplanFailures());
    //The admin view shows the number, the public view does not
    assertTrue(XyzSerializable.serialize(storedJob, XyzSerializable.Internal.class).contains("\"transientReplanFailures\":1"));
    assertFalse(storedJob.toMap(XyzSerializable.Public.class).containsKey("transientReplanFailures"));

    //The next check compiles the job again and starts it
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    client.clear();
    startUntilExecution(storedJob);

    assertEquals(2, compilations(job).size());
    Job startedJob = load(job);
    Set<String> newStepIds = stepIds(startedJob);
    assertTrue(Collections.disjoint(oldStepIds, newStepIds));
    assertEquals(List.of(REPLANNED_RUNNING_SWITCH, "storeJob " + sorted(newStepIds), "deleteStepConfigs " + sorted(oldStepIds),
        START_FAILED), client.writes(job));
    assertFailed(startedJob, START_FAILURE);
    //The replan without a transient error reset the number, it was stored with the replanned job
    assertEquals(0, startedJob.getTransientReplanFailures());
  }

  @Test
  public void theTenthTransientErrorInARowFailsTheJob() throws Exception {
    String layer = layer("transientLimit");
    Job job = storeJob("_transientLimit", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> {
      throw new TransientCompilationError("The platform API answered with 502.");
    });

    for (int attempt = 1; attempt < 10; attempt++) {
      client.clear();
      await(JobExecutor.getInstance().startExecution(load(job), null));

      Job storedJob = load(job);
      assertEquals(PENDING, storedJob.getStatus().getState());
      assertEquals(attempt, storedJob.getTransientReplanFailures());
      assertEquals(List.of(transientFailures(attempt)), client.writes(job));
    }
    client.clear();
    Job lastStart = load(job);
    await(JobExecutor.getInstance().startExecution(lastStart, null));

    assertEquals(10, compilations(job).size());
    Job storedJob = load(job);
    assertFailed(storedJob, "The job could not be compiled again right before its start: 10 attempts in a row failed with a transient "
        + "error. Last error: The platform API answered with 502.");
    assertEquals("The platform API answered with 502.", storedJob.getStatus().getErrorCause());
    assertEquals(10, storedJob.getTransientReplanFailures());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(List.of(transientFailures(10), "updateStatus FAILED<-PENDING"), client.writes(job));
    assertEquals(FAILED, lastStart.getStatus().getState());
  }

  @Test
  public void theLimitOfTransientErrorsInARowIsConfigurable() throws Exception {
    String layer = layer("transientLimitConfig");
    Job job = storeJob("_transientLimitConfig", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    behaviours.put(job.getId(), j -> {
      throw new TransientCompilationError("The platform API answered with 502.");
    });
    client.clear();
    int previousLimit = Config.instance.MAX_TRANSIENT_REPLAN_FAILURES;
    Config.instance.MAX_TRANSIENT_REPLAN_FAILURES = 2;
    try {
      await(JobExecutor.getInstance().startExecution(job, null));
      assertEquals(PENDING, load(job).getStatus().getState());

      await(JobExecutor.getInstance().startExecution(load(job), null));
    }
    finally {
      Config.instance.MAX_TRANSIENT_REPLAN_FAILURES = previousLimit;
    }

    Job storedJob = load(job);
    assertFailed(storedJob, "The job could not be compiled again right before its start: 2 attempts in a row failed with a transient "
        + "error. Last error: The platform API answered with 502.");
    assertEquals(List.of(transientFailures(1), transientFailures(2), "updateStatus FAILED<-PENDING"), client.writes(job));
  }

  @Test
  public void aReplanThatHasToWaitResetsTheTransientErrors() throws Exception {
    String layer = layer("transientWait");
    Job blocker = storeJob("_transientWait_blocker", PlainCompiler.DESCRIPTION, RUNNING, 100, layer, Claim.readHead(layer), false,
        step(layer, READ_HEAD));
    Job job = storeJob("_transientWait", ReplanCompiler.DESCRIPTION, PENDING, 200, layer, Claim.readHead(layer), true,
        Map.of("transientReplanFailures", 3), step(layer, READ_HEAD));
    //With the new plan, the job has to wait for the blocker
    behaviours.put(job.getId(), j -> graph(step(layer, WRITE_ABOVE)));
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    Job storedJob = load(job);
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertEquals(Kind.RUNNING_CONFLICT.name(), storedJob.getStatus().getPendingReason().getKind());
    assertEquals(0, storedJob.getTransientReplanFailures());
    assertEquals(0, job.getTransientReplanFailures());
    assertEquals(List.of(PENDING_REASON_WITH_ACCESS_PLAN, transientFailures(0)), client.writes(job));

    //So the next transient error is the first one in a row
    blocker.getStatus().setState(SUCCEEDED);
    await(blocker.storeStatus(RUNNING));
    behaviours.put(job.getId(), j -> {
      throw new TransientCompilationError("The platform API answered with 503.");
    });
    client.clear();

    await(JobExecutor.getInstance().startExecution(storedJob, null));

    assertEquals(1, load(job).getTransientReplanFailures());
    assertEquals(List.of(transientFailures(1), "updatePendingReason"), client.writes(job));
  }

  @Test
  public void aStartedReplanResetsTheTransientErrors() throws Exception {
    String layer = layer("transientStart");
    Job job = storeJob("_transientStart", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        Map.of("transientReplanFailures", 3), step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    client.clear();

    startUntilExecution(job);

    Job startedJob = load(job);
    assertEquals(0, startedJob.getTransientReplanFailures());
    assertEquals(List.of(REPLANNED_RUNNING_SWITCH, "storeJob " + sorted(stepIds(startedJob)), "deleteStepConfigs " + sorted(oldStepIds),
        START_FAILED), client.writes(job));
  }

  @Test
  public void aTransientErrorOfAJobThatIsNotPendingAnymoreChangesNothing() throws Exception {
    String layer = layer("transientConcurrent");
    //One failure before the limit
    Job job = storeJob("_transientConcurrent", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        Map.of("transientReplanFailures", 9), step(layer, READ_HEAD));
    behaviours.put(job.getId(), j -> {
      //Another node starts the job while it is compiled again
      startConcurrently(j);
      throw new TransientCompilationError("The platform API answered with 503.");
    });
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    Job storedJob = load(job);
    assertEquals(RUNNING, storedJob.getStatus().getState());
    assertEquals(9, storedJob.getTransientReplanFailures());
    assertEquals(9, job.getTransientReplanFailures());
    //The conditional write of the number failed, so the job is not failed
    assertEquals(List.of(RUNNING_SWITCH, transientFailures(10)), client.writes(job));
    assertEquals(PENDING, job.getStatus().getState());
  }

  @Test
  public void anUnexpectedErrorFailsTheJobAsBefore() throws Exception {
    String layer = layer("unexpected");
    Job job = storeJob("_unexpected", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> {
      throw new IllegalStateException("Unexpected state of the compiler.");
    });
    client.clear();

    assertInstanceOf(IllegalStateException.class, startWithFailure(job));

    Job storedJob = load(job);
    assertFailed(storedJob, START_FAILURE);
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(List.of("updateStatus FAILED<-PENDING"), client.writes(job));
  }

  @Test
  public void aReplannedGraphThatIsNotReadyFailsTheJobAsBefore() throws Exception {
    String layer = layer("notReady");
    Job job = storeJob("_notReady", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(new SimpleTestStep<>("param")));
    client.clear();

    assertInstanceOf(IllegalStateException.class, startWithFailure(job));

    Job storedJob = load(job);
    assertFailed(storedJob, START_FAILURE);
    assertEquals("The steps of the replanned job are not ready for the execution.", storedJob.getStatus().getErrorCause());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(List.of("updateStatus FAILED<-PENDING"), client.writes(job));
  }

  @Test
  public void theReplanOfAPipelineDoesNotCheckTheReadinessLikeItsSubmission() throws Exception {
    //At the submission, the readiness of a pipeline is not checked, and its start fails at its NOT_READY steps
    Job submittedJob = newJob("_pipeline_submitted", ReplanCompiler.DESCRIPTION, new Notifications(), new Files<>());
    behaviours.put(submittedJob.getId(), j -> graph(new SimpleTestStep<>("param")));
    assertInstanceOf(IllegalStateTransition.class,
        assertThrows(ExecutionException.class, () -> await(submittedJob.submit())).getCause());

    String layer = layer("pipeline");
    Job job = storeJob("_pipeline", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        Map.of("source", new Notifications().toMap(Static.class)), step(layer, READ_HEAD));
    assertTrue(job.isPipeline());
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(new SimpleTestStep<>("param")));
    client.clear();

    //The replan passes the readiness check, and the steps that are not ready can not be switched to PENDING, like at the submission
    assertInstanceOf(IllegalStateTransition.class, startWithFailure(job));

    assertEquals(1, compilations(job).size());
    Job storedJob = load(job);
    assertFailed(storedJob, START_FAILURE);
    assertEquals("Illegal state transition: NOT_READY -> PENDING", storedJob.getStatus().getErrorCause());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(List.of("updateStatus FAILED<-PENDING"), client.writes(job));
  }

  @Test
  public void aResumedJobIsNotCompiledAgain() throws Exception {
    String layer = layer("resumed");
    Job job = storeJob("_resumed", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    //Started by another node, so that no execution is resumed here
    startConcurrently(job);

    await(JobExecutor.getInstance().startExecution(job, PREFIX + "_former_execution"));

    assertTrue(compilations(job).isEmpty());
    assertEquals(RUNNING, job.getStatus().getState());
  }

  @Test
  public void aJobWithAnExecutionIdIsNotCompiledAgain() throws Exception {
    String layer = layer("executed");
    Job job = storeJob("_executed", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    await(job.withExecutionId(PREFIX + "_execution").store());
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    //Started by another node, so that no execution is started here
    startConcurrently(job);

    await(JobExecutor.getInstance().startExecution(job, null));

    assertTrue(compilations(job).isEmpty());
    assertEquals(RUNNING, job.getStatus().getState());
  }

  @Test
  public void aJobWithoutPinRecordIsNotCompiledAgain() throws Exception {
    String layer = layer("unpinned");
    //E.g., a job that was submitted before its compiler supported the replan
    Job job = storeJob("_unpinned", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), false,
        step(layer, READ_HEAD));
    Set<String> stepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    client.clear();

    startUntilExecution(job);

    assertTrue(compilations(job).isEmpty());
    assertEquals(stepIds, stepIds(load(job)));
    assertEquals(List.of(RUNNING_SWITCH, START_FAILED), client.writes(job));
  }

  @Test
  public void aJobWithAPinRecordButNoCompilerStartsWithoutReplan() throws Exception {
    //E.g., the compiler of the job was removed after its submission
    assertStartsWithoutReplan("_noCompiler", PREFIX + " job without compiler");
  }

  @Test
  public void aJobWithAPinRecordAndSeveralCompilersStartsWithoutReplan() throws Exception {
    assertStartsWithoutReplan("_ambiguous", AmbiguousCompiler.DESCRIPTION);
  }

  /**
   * Checks that a stored PENDING job with a pin record, for which the compiler can not be determined, is started without replan, and
   * that this is logged as a warning.
   */
  private void assertStartsWithoutReplan(String suffix, String description) throws Exception {
    String layer = layer(suffix);
    Job job = storeJob(suffix, description, PENDING, 100, layer, Claim.readHead(layer), true, step(layer, READ_HEAD));
    Set<String> stepIds = stepIds(job);
    client.clear();
    CapturingAppender appender = new CapturingAppender();
    org.apache.logging.log4j.core.Logger compilerLogger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(
        JobCompiler.class);
    appender.start();
    compilerLogger.addAppender(appender);
    try {
      startUntilExecution(job);

      //The logging is asynchronous
      long deadline = System.currentTimeMillis() + 10_000;
      while (appender.warnings(job).isEmpty() && System.currentTimeMillis() < deadline)
        Thread.sleep(50);
      assertEquals(List.of("[" + job.getId() + "] Could not determine whether the compiler of the job supports a replan. Starting the "
          + "job without replan."), appender.warnings(job));
    }
    finally {
      compilerLogger.removeAppender(appender);
      appender.stop();
    }
    assertTrue(compilations(job).isEmpty());
    Job startedJob = load(job);
    assertEquals(stepIds, stepIds(startedJob));
    assertEquals(List.of(RUNNING_SWITCH, START_FAILED), client.writes(job));
    assertFailed(startedJob, START_FAILURE);
  }

  @Test
  public void aResumedJobWithoutExecutionIdIsNotCompiledAgain() throws Exception {
    String layer = layer("resumedWithoutExecutionId");
    Job job = storeJob("_resumedWithoutExecutionId", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    //The job was started before, e.g., its execution ID could not be stored and it was resumed after it failed
    job.getStatus().setStartedAt(Core.currentTimeMillis());
    await(job.store());
    Set<String> stepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    client.clear();

    startUntilExecution(job);

    assertTrue(compilations(job).isEmpty());
    assertEquals(stepIds, stepIds(load(job)));
    assertEquals(List.of(RUNNING_SWITCH, START_FAILED), client.writes(job));
  }

  @Test
  public void aTransientErrorRemovesTheReasonOfAnEarlierWait() throws Exception {
    String layer = layer("staleReason");
    Job job = storeJob("_staleReason", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    //E.g., the job waited for another job that has ended meanwhile
    job.getStatus().setPendingReason(PendingReason.virtualUnits("db-1"));
    await(job.store());
    behaviours.put(job.getId(), j -> {
      throw new TransientCompilationError("The platform API answered with 503.");
    });
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    Job storedJob = load(job);
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertNull(storedJob.getStatus().getPendingReason());
    assertNull(job.getStatus().getPendingReason());
    assertEquals(List.of(transientFailures(1), "updatePendingReason"), client.writes(job));
  }

  @Test
  public void aTransientErrorOfTheCheckWithTheNewPlanKeepsTheJobPending() throws Exception {
    String layer = layer("transientCheck");
    Job job = storeJob("_transientCheck", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    //Loading the RUNNING jobs is throttled once the job was compiled again, so the check with the new plan fails
    client.failRunningJobsLoads(() -> compilations(job).isEmpty() ? null : throttling());
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    assertEquals(1, compilations(job).size());
    Job storedJob = load(job);
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertEquals(oldStepIds, stepIds(storedJob));
    assertEquals(List.of(transientFailures(1)), client.writes(job));

    //The next check compiles the job again and starts it
    client.failRunningJobsLoads(null);
    client.clear();
    startUntilExecution(storedJob);

    assertEquals(2, compilations(job).size());
    Set<String> newStepIds = stepIds(load(job));
    assertTrue(Collections.disjoint(oldStepIds, newStepIds));
    assertEquals(List.of(REPLANNED_RUNNING_SWITCH, "storeJob " + sorted(newStepIds), "deleteStepConfigs " + sorted(oldStepIds),
        START_FAILED), client.writes(job));
  }

  @Test
  public void aReplannedJobWaitsForTheLoadsOfItsNewSteps() throws Exception {
    String layer = layer("loads");
    //With its stored loads, the job may start, the new step needs more units than there are
    Job job = storeJob("_loads", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        Map.of("calculatedResourceLoads", List.of(Map.of("resource", IO_RESOURCE, "units", 1d))), step(layer, READ_HEAD));
    Set<String> oldStepIds = stepIds(job);
    String oldAccessPlan = job.getAccessPlan().serialize();
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD, ALL_IO_UNITS)));
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    assertEquals(1, compilations(job).size());
    Job storedJob = load(job);
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertEquals(oldStepIds, stepIds(storedJob));
    //The new plan claims the same as the old one
    assertEquals(oldAccessPlan, storedJob.getAccessPlan().serialize());
    //The loads of the new steps are not stored while the job waits
    assertEquals(List.of(Map.of("resource", IO_RESOURCE, "units", 1d)), storedJob.toMap(Static.class).get("calculatedResourceLoads"));
    assertEquals(List.of(PENDING_REASON_WITH_ACCESS_PLAN), client.writes(job));
    PendingReason reason = storedJob.getStatus().getPendingReason();
    assertEquals(Kind.VIRTUAL_UNITS.name(), reason.getKind());
    assertEquals(IO_RESOURCE, reason.getExecutionResource());
  }

  @Test
  public void aReplannedJobReusesTheStepsOfASucceededJob() throws Exception {
    String layer = layer("fusion");
    ReplanTestStep succeededStep = step(layer, READ_HEAD);
    succeededStep.getStatus().setState(SUCCEEDED);
    Job succeededJob = storeJob("_fusion_succeeded", PlainCompiler.DESCRIPTION, SUCCEEDED, 50, layer, Claim.readHead(layer), false,
        succeededStep);
    Job job = storeJob("_fusion", ReplanCompiler.DESCRIPTION, PENDING, 100, layer, Claim.readHead(layer), true,
        step(layer, WRITE_ABOVE));
    Set<String> oldStepIds = stepIds(job);
    //The new graph does what the succeeded job did already
    behaviours.put(job.getId(), j -> graph(step(layer, READ_HEAD)));
    client.clear();

    await(JobExecutor.getInstance().startExecution(job, null));

    Job storedJob = load(job);
    assertEquals(SUCCEEDED, storedJob.getStatus().getState());
    List<Step> storedSteps = storedJob.getSteps().stepStream().toList();
    assertEquals(1, storedSteps.size());
    DelegateStep delegateStep = assertInstanceOf(DelegateStep.class, storedSteps.get(0));
    assertEquals(succeededJob.getId(), delegateStep.getDelegate().getJobId());
    Set<String> newStepIds = stepIds(storedJob);
    assertTrue(Collections.disjoint(oldStepIds, newStepIds));
    assertEquals(List.of("updateStatus SUCCEEDED<-PENDING", "storeJob " + sorted(newStepIds), "deleteStepConfigs " + sorted(oldStepIds)),
        client.writes(job));
  }

  /**
   * Starts the job up to its execution. There is no state machine for the test steps, so the start fails there, see
   * {@link #START_FAILURE}.
   */
  private static void startUntilExecution(Job job) {
    assertInstanceOf(NotImplementedException.class, startWithFailure(job));
  }

  /**
   * @return The error with which the start of the job failed
   */
  private static Throwable startWithFailure(Job job) {
    return assertThrows(ExecutionException.class, () -> await(JobExecutor.getInstance().startExecution(job, null))).getCause();
  }

  private static void assertFailed(Job storedJob, String errorMessage) {
    assertEquals(FAILED, storedJob.getStatus().getState());
    assertEquals(errorMessage, storedJob.getStatus().getErrorMessage());
  }

  private static void runScheduler() {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(SchedulerState.SchedulerRuntimeState.RUNNING, null, true, true));
  }

  private static void pauseScheduler() {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(PAUSED, null, null, null));
  }

  private static String layer(String name) {
    return PREFIX + "-layer-" + name;
  }

  private static Space space(String spaceId) {
    return (Space) new Space<>().withId(spaceId);
  }

  private static Space space(String spaceId, String ref) {
    return (Space) space(spaceId).withVersionRef(new Ref(ref));
  }

  private static ReplanTestStep step(String layer, ClaimMode mode) {
    return new ReplanTestStep(layer, mode, null);
  }

  /**
   * @param loads {@link #ALL_IO_UNITS} for a step that needs all units of the IO resource, null for a step without loads
   */
  private static ReplanTestStep step(String layer, ClaimMode mode, String loads) {
    return new ReplanTestStep(layer, mode, loads);
  }

  private static AmazonServiceException throttling() {
    AmazonServiceException throttling = new AmazonServiceException("Rate exceeded");
    throttling.setErrorCode("ThrottlingException");
    return throttling;
  }

  private static CompilationStepGraph graph(Step<?>... steps) {
    CompilationStepGraph graph = new CompilationStepGraph();
    for (Step<?> step : steps)
      graph.addExecution(step);
    return graph;
  }

  private static Job newJob(String suffix, String description, DatasetDescription source, DatasetDescription target) {
    return new Job().withId(PREFIX + suffix).withDescription(description).withSource(source).withTarget(target).create();
  }

  /**
   * Stores a prepared job with the provided steps that reads from or writes into the provided layer. Its source and target are files, so
   * that no other compiler chooses the job.
   *
   * @param pinned Whether the job has an (empty) pin record, as the jobs of compilers that support the replan have
   */
  private static Job storeJob(String suffix, String description, State state, long createdAt, String layer, Claim claim,
      boolean pinned, Step<?>... steps) throws Exception {
    return storeJob(suffix, description, state, createdAt, layer, claim, pinned, Map.of(), steps);
  }

  /**
   * @param fields Further stored fields of the job
   */
  private static Job storeJob(String suffix, String description, State state, long createdAt, String layer, Claim claim,
      boolean pinned, Map<String, Object> fields, Step<?>... steps) throws Exception {
    String jobId = PREFIX + suffix;
    StepGraph graph = new StepGraph();
    for (Step<?> step : steps)
      graph.addExecution(step.withJobId(jobId));
    Map<String, Object> jobMap = new Job()
        .withId(jobId)
        .withDescription(description)
        .withSource(new Files<>())
        .withTarget(new Files<>())
        .withStatus(new RuntimeStatus().withState(state).withOverallStepCount(steps.length))
        .withCreatedAt(createdAt)
        .withSteps(graph)
        .toMap(Static.class);
    //Simulates a prepared job
    jobMap.put("resourceKeys", Set.of(layer));
    jobMap.put("accessPlan", AccessPlan.of(List.of(claim)).toMap());
    if (pinned)
      jobMap.put("pinRecord", Map.of());
    jobMap.putAll(fields);
    Job job = XyzSerializable.fromMap(jobMap, Job.class);
    await(job.store());
    return job;
  }

  /**
   * Simulates another node that starts the job: it stores the RUNNING state, while the provided instance stays PENDING.
   */
  private static void startConcurrently(Job job) throws Exception {
    Job concurrentlyStartedJob = await(Job.load(job.getId()));
    concurrentlyStartedJob.getStatus().setState(RUNNING);
    await(concurrentlyStartedJob.storeStatus(PENDING));
  }

  private static Set<String> stepIds(Job job) {
    return job.getSteps() == null ? Set.of() : job.getSteps().stepStream().map(Step::getId).collect(Collectors.toSet());
  }

  private static String sorted(Set<String> stepIds) {
    return new TreeSet<>(stepIds).toString();
  }

  private static Map<String, String> refs(DatasetDescription source) {
    Map<String, String> refs = new LinkedHashMap<>();
    if (source instanceof Datasets datasets)
      datasets.getDatasets().forEach((name, dataset) -> refs.put(name, ((Space) dataset).getVersionRef().toString()));
    return refs;
  }

  private static List<Compilation> compilations(Job job) {
    return compilations.getOrDefault(job.getId(), List.of());
  }

  private static Job load(Job job) throws Exception {
    return await(Job.load(job.getId()));
  }

  private static Field configClientField() throws Exception {
    Field field = JobConfigClient.Provider.class.getDeclaredField("client");
    field.setAccessible(true);
    return field;
  }

  private static Cache<String, List<Database>> databaseCache() throws Exception {
    Field field = Database.class.getDeclaredField("cache");
    field.setAccessible(true);
    return (Cache<String, List<Database>>) field.get(null);
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, SECONDS);
  }

  private static CompilationStepGraph compileAndRecord(Job job) {
    compilations.computeIfAbsent(job.getId(), id -> new CopyOnWriteArrayList<>())
        .add(new Compilation(job, job.isReplan(), refs(job.getSource())));
    Behaviour behaviour = behaviours.get(job.getId());
    if (behaviour == null)
      throw new IllegalStateException("No compilation is defined for the job " + job.getId());
    try {
      return behaviour.compile(job);
    }
    catch (RuntimeException e) {
      throw e;
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * What a test compiler does when it compiles a job: return a graph or throw.
   */
  private interface Behaviour {
    CompilationStepGraph compile(Job job) throws Exception;
  }

  /**
   * @param job The job instance that was passed to the compiler
   * @param replan The value of {@link Job#isReplan()} at the compilation
   * @param sourceRefs The refs of the source datasets at the compilation (dataset name -> ref)
   */
  private record Compilation(Job job, boolean replan, Map<String, String> sourceRefs) {}

  /**
   * @return How {@link RecordingConfigClient} records the write of the number of transient replan failures
   */
  private static String transientFailures(int transientReplanFailures) {
    return "updateTransientReplanFailures " + transientReplanFailures;
  }

  /**
   * Records the writes per job ID, in order: storeJob with the step IDs, updateStatus with the new and the expected state,
   * updatePendingReason, updatePendingReasonAndAccessPlan, updateTransientReplanFailures with the number and deleteStepConfigs with
   * the step IDs. Writes that fail because of a state conflict are recorded as well.
   */
  private static class RecordingConfigClient extends InMemJobConfigClient {
    private final Map<String, List<String>> writes = new ConcurrentHashMap<>();
    //Job ID -> the stored access plan right after the switch that also stores the access plan
    private final Map<String, String> accessPlansAtSwitch = new ConcurrentHashMap<>();
    //If set, provides the error with which loading the RUNNING jobs fails, or null to load them
    private volatile Supplier<Exception> runningJobsLoadFailure;

    List<String> writes(Job job) {
      return List.copyOf(writes.getOrDefault(job.getId(), List.of()));
    }

    String accessPlanAtSwitch(Job job) {
      return accessPlansAtSwitch.get(job.getId());
    }

    void failRunningJobsLoads(Supplier<Exception> failure) {
      runningJobsLoadFailure = failure;
    }

    void clear() {
      writes.clear();
    }

    private void record(String jobId, String write) {
      writes.computeIfAbsent(jobId, id -> new CopyOnWriteArrayList<>()).add(write);
    }

    @Override
    public synchronized Future<Void> storeJob(Job job) {
      record(job.getId(), "storeJob " + sorted(stepIds(job)));
      return super.storeJob(job);
    }

    @Override
    public synchronized Future<Void> updateStatus(Job job, State expectedPreviousState) {
      record(job.getId(), "updateStatus " + job.getStatus().getState() + "<-" + expectedPreviousState);
      return super.updateStatus(job, expectedPreviousState);
    }

    @Override
    public synchronized Future<Void> updateStatusAndAccessPlan(Job job, State expectedPreviousState) {
      record(job.getId(), "updateStatusAndAccessPlan " + job.getStatus().getState() + "<-" + expectedPreviousState);
      return super.updateStatusAndAccessPlan(job, expectedPreviousState)
          .compose(v -> loadJob(job.getId()))
          .onSuccess(storedJob -> accessPlansAtSwitch.put(job.getId(), storedJob.getAccessPlan().serialize()))
          .mapEmpty();
    }

    @Override
    public synchronized Future<Void> updatePendingReason(Job job, PendingReason pendingReason) {
      record(job.getId(), "updatePendingReason");
      return super.updatePendingReason(job, pendingReason);
    }

    @Override
    public synchronized Future<Void> updatePendingReasonAndAccessPlan(Job job, PendingReason pendingReason) {
      record(job.getId(), PENDING_REASON_WITH_ACCESS_PLAN);
      return super.updatePendingReasonAndAccessPlan(job, pendingReason);
    }

    @Override
    public synchronized Future<Void> updateTransientReplanFailures(Job job, int transientReplanFailures) {
      record(job.getId(), transientFailures(transientReplanFailures));
      return super.updateTransientReplanFailures(job, transientReplanFailures);
    }

    @Override
    public Future<List<Job>> loadJobs(State state) {
      Supplier<Exception> failure = runningJobsLoadFailure;
      Exception error = state == RUNNING && failure != null ? failure.get() : null;
      return error != null ? Future.failedFuture(error) : super.loadJobs(state);
    }

    @Override
    public Future<Void> deleteStepConfigs(String jobId, List<String> stepIds) {
      record(jobId, "deleteStepConfigs " + new TreeSet<>(stepIds));
      return super.deleteStepConfigs(jobId, stepIds);
    }
  }

  /**
   * A step that is ready for the execution, claims the layer in paramA with the mode in paramB, needs all units of the IO resource if
   * paramC is {@link #ALL_IO_UNITS} and records {@link Step#isReplan()} at its preparation. It is stored as a {@link SimpleTestStep},
   * because a subtype that is registered after a mapper of the fork deserialized steps already, could not be deserialized by that
   * mapper.
   */
  @JsonTypeName("SimpleTestStep")
  public static class ReplanTestStep extends SimpleTestStep<ReplanTestStep> {
    ReplanTestStep(String layer, ClaimMode mode, String loads) {
      super(layer, mode.name(), loads);
    }

    @Override
    public List<Load> getNeededResources() {
      return ALL_IO_UNITS.equals(paramC)
          ? List.of(new Load().withResource(IOResource.getInstance()).withEstimatedVirtualUnits(Long.MAX_VALUE))
          : List.of();
    }

    @Override
    public void prepare(String owner, JobClientInfo ownerAuth) {
      preparations.computeIfAbsent(getJobId(), id -> new CopyOnWriteArrayList<>()).add(isReplan());
    }

    @Override
    public boolean validate() {
      return true;
    }

    @Override
    public List<Claim> declareClaims() {
      return switch (ClaimMode.of(paramB)) {
        case READ_HEAD -> List.of(Claim.readHead(paramA));
        case WRITE_ABOVE -> List.of(Claim.writeAbove(paramA, 50, HISTORY));
        default -> throw new IllegalArgumentException("The test step does not support the mode " + paramB);
      };
    }
  }

  /**
   * Supports the replan and records the jobs it compiles.
   */
  public static class ReplanCompiler implements JobCompilationInterceptor {
    static final String DESCRIPTION = PREFIX + " replan job";

    @Override
    public boolean chooseMe(Job job) {
      return DESCRIPTION.equals(job.getDescription());
    }

    @Override
    public CompilationStepGraph compile(Job job) {
      return compileAndRecord(job);
    }

    @Override
    public boolean supportsReplan() {
      return true;
    }
  }

  /**
   * Does not support the replan and records the jobs it compiles.
   */
  public static class PlainCompiler implements JobCompilationInterceptor {
    static final String DESCRIPTION = PREFIX + " plain job";

    @Override
    public boolean chooseMe(Job job) {
      return DESCRIPTION.equals(job.getDescription());
    }

    @Override
    public CompilationStepGraph compile(Job job) {
      return compileAndRecord(job);
    }
  }

  /**
   * Supports the replan and chooses the same jobs as {@link OtherAmbiguousCompiler}, so no compiler can be determined for them.
   */
  public static class AmbiguousCompiler extends ReplanCompiler {
    static final String DESCRIPTION = PREFIX + " ambiguous job";

    @Override
    public boolean chooseMe(Job job) {
      return DESCRIPTION.equals(job.getDescription());
    }
  }

  /**
   * See {@link AmbiguousCompiler}.
   */
  public static class OtherAmbiguousCompiler extends AmbiguousCompiler {}

  /**
   * Captures the log events of a logger.
   */
  private static class CapturingAppender extends AbstractAppender {
    private final List<LogEvent> events = new CopyOnWriteArrayList<>();

    CapturingAppender() {
      super(JobReplanTest.class.getSimpleName() + "-" + randomAlpha(5), null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      events.add(event.toImmutable());
    }

    /**
     * @return The messages of the warnings about the job
     */
    List<String> warnings(Job job) {
      return events.stream()
          .filter(event -> event.getLevel() == Level.WARN)
          .map(event -> event.getMessage().getFormattedMessage())
          .filter(message -> message.contains(job.getId()))
          .toList();
    }
  }
}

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

package com.here.xyz.jobs.service;

import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLED;
import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;
import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.RuntimeInfo.State.SUBMITTED;
import static com.here.xyz.jobs.RuntimeInfo.State.SUCCEEDED;
import static com.here.xyz.jobs.RuntimeStatus.Action.START;
import static com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState.SchedulerRuntimeState.PAUSED;
import static com.here.xyz.util.Random.randomAlpha;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonTypeName;
import com.google.common.cache.Cache;
import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.RuntimeInfo;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.RuntimeStatus;
import com.here.xyz.jobs.config.InMemJobConfigClient;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.steps.CompilationStepGraph;
import com.here.xyz.jobs.steps.JobCompiler;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor;
import com.here.xyz.jobs.steps.execution.EmrJobRunFailure;
import com.here.xyz.jobs.steps.execution.JobExecutor;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerStatePatch;
import com.here.xyz.jobs.steps.execution.db.Database;
import com.here.xyz.jobs.steps.execution.fusion.SimpleTestStep;
import com.here.xyz.jobs.util.AwsClientFactory;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.sfn.SfnAsyncClient;
import software.amazon.awssdk.services.sfn.model.GetExecutionHistoryRequest;
import software.amazon.awssdk.services.sfn.model.GetExecutionHistoryResponse;
import software.amazon.awssdk.services.sfn.model.HistoryEvent;
import software.amazon.awssdk.services.sfn.model.HistoryEventType;
import software.amazon.awssdk.services.sfn.model.StateEnteredEventDetails;
import software.amazon.awssdk.services.sfn.model.TaskFailedEventDetails;

/**
 * Concurrent writes of the job status (DS-1188, DS-2201), checked against the {@link InMemJobConfigClient}, which checks the
 * same write conditions as the DynamoJobConfigClient.
 */
public class JobStatusWriteConflictsTest {
  private static final String PREFIX = JobStatusWriteConflictsTest.class.getSimpleName() + "_" + randomAlpha(5);
  private static final int STEP_COUNT = 8;
  private static final String EMR_JOB_RUN_ID = "run1";
  private static final String THROTTLING_STATE_DETAILS = "Unable to push logs, please ensure logging destination is valid and "
      + "execution role has sufficient permissions. Error: \"An error occurred (ThrottlingException) when calling the "
      + "DescribeLogGroups operation (reached max retries: 4): Rate exceeded\".";
  private static final AtomicInteger compilations = new AtomicInteger();
  //If set, the compilations wait for each other, so that concurrent submissions compile at the same time
  private static volatile CyclicBarrier compilationBarrier;
  private static Object previousConfigClient;
  private static SchedulerState previousSchedulerState;

  @BeforeAll
  public static void setUp() throws Exception {
    if (Core.vertx == null)
      Core.vertx = Vertx.vertx();
    if (Config.instance == null)
      new Config();
    XyzSerializable.registerSubtypes(StepGraph.class, SimpleTestStep.class);
    previousConfigClient = configClientField().get(null);
    configClientField().set(null, new InMemJobConfigClient());
    JobCompiler.registerCompilationInterceptor(TestCompiler.class);
    previousSchedulerState = JobExecutor.loadSchedulerState().result();
  }

  @AfterAll
  public static void tearDown() throws Exception {
    JobCompiler.deregisterCompilationInterceptor(TestCompiler.class);
    configClientField().set(null, previousConfigClient);
    databaseCache().invalidateAll();
  }

  @AfterEach
  public void resetScheduler() {
    compilationBarrier = null;
    JobExecutor.applySchedulerState(new SchedulerStatePatch(previousSchedulerState.state(),
        previousSchedulerState.singleJobAllowedPoliciesEnabled(), previousSchedulerState.singleJobPerResourceEnabled(),
        previousSchedulerState.versionAwareConflictCheckEnabled()));
  }

  @Test
  public void concurrentSubmissionsStartTheJobOnce() throws Exception {
    pauseScheduler();
    Job job = new Job().withId(PREFIX + "_submit").withDescription(TestCompiler.DESCRIPTION).withSource(new Files<>())
        .withTarget(new Files<>()).create();
    //The job is stored as NOT_READY first, e.g., while its inputs are scanned
    await(job.store());
    Job jobOfCreation = await(Job.load(job.getId()));
    Job jobOfStartRequest = await(Job.load(job.getId()));
    int compilationsBefore = compilations.get();
    compilationBarrier = new CyclicBarrier(2);

    Future<Boolean> submission1 = jobOfCreation.submit();
    Future<Boolean> submission2 = jobOfStartRequest.submit();
    boolean submitted1 = await(submission1);
    boolean submitted2 = await(submission2);

    assertEquals(2, compilations.get() - compilationsBefore, "Both submissions must have compiled concurrently");
    assertNotEquals(submitted1, submitted2, "Exactly one submission must have been done");
    Job winner = submitted1 ? jobOfCreation : jobOfStartRequest;
    Job loser = submitted1 ? jobOfStartRequest : jobOfCreation;
    Job storedJob = await(Job.load(job.getId()));
    //The scheduler is paused, so the started job stays PENDING
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertEquals(stepIds(winner), stepIds(storedJob), "The step graph of the submission that was done must be stored");
    assertTrue(Set.of(SUBMITTED, PENDING).contains(loser.getStatus().getState()),
        "The other submission must provide the stored status, but it was " + loser.getStatus().getState());
  }

  @Test
  public void startOfASubmittedJobReturnsTheCurrentStatus() throws Exception {
    pauseScheduler();
    Job job = new Job().withId(PREFIX + "_start").withDescription(TestCompiler.DESCRIPTION).withSource(new Files<>())
        .withTarget(new Files<>()).create();
    assertTrue(await(job.submit()));
    int compilationsBefore = compilations.get();

    RuntimeStatus status = await(new JobApi().tryExecuteAction(null, new RuntimeStatus().withDesiredAction(START),
        await(Job.load(job.getId()))));

    assertEquals(PENDING, status.getState());
    assertEquals(compilationsBefore, compilations.get(), "A job that was submitted already must not be compiled again");
    assertEquals(PENDING, await(Job.load(job.getId())).getStatus().getState());
  }

  @Test
  public void startExecutionDoesNotFailAJobThatWasStartedConcurrently() throws Exception {
    //No databases are needed by the test steps, this avoids loading them from the hub
    databaseCache().put("ALL_DATABASES", List.of());
    //The concurrent start stored RUNNING already, while this instance was loaded in PENDING state
    Job job = storeJob(PREFIX + "_execution", PENDING, PENDING);
    Job concurrentlyStartedJob = await(Job.load(job.getId()));
    concurrentlyStartedJob.getStatus().setState(RUNNING);
    await(concurrentlyStartedJob.storeStatus(PENDING));

    await(JobExecutor.getInstance().startExecution(job, null));

    assertEquals(RUNNING, await(Job.load(job.getId())).getStatus().getState());
    assertEquals(RUNNING, job.getStatus().getState(), "The job instance must reflect the stored status");
  }

  @Test
  public void nonFinalUpdateOfAFinalStepIsIgnored() throws Exception {
    Job job = storeJob(PREFIX + "_outOfOrder", RUNNING, PENDING);
    String stepId = job.getSteps().stepStream().findFirst().get().getId();
    //Loaded before the step succeeded
    Job staleJob = await(Job.load(job.getId()));
    await(await(Job.load(job.getId())).updateStepStatus(stepId, new RuntimeInfo().withState(SUCCEEDED), true));

    await(staleJob.updateStepStatus(stepId, new RuntimeInfo().withState(RUNNING), true));

    Job storedJob = await(Job.load(job.getId()));
    assertEquals(SUCCEEDED, storedJob.getStepById(stepId).getStatus().getState());
    assertEquals(RUNNING, storedJob.getStatus().getState());
  }

  @Test
  public void statusUpdatesOfARunningStepKeepTheGreatestProgress() throws Exception {
    Job job = storeJob(PREFIX + "_progress", RUNNING, RUNNING);
    String stepId = job.getSteps().stepStream().findFirst().get().getId();

    await(await(Job.load(job.getId())).updateStepStatus(stepId, new RuntimeInfo().withState(RUNNING).withEstimatedProgress(0.4f),
        true));
    assertEquals(0.4f, await(Job.load(job.getId())).getStepById(stepId).getStatus().getEstimatedProgress());

    //The form of an EMR job run state event, which carries no progress
    await(await(Job.load(job.getId())).updateStepStatus(stepId, new RuntimeInfo().withState(RUNNING), true));
    assertEquals(0.4f, await(Job.load(job.getId())).getStepById(stepId).getStatus().getEstimatedProgress());

    //A final state does not take the progress of the update
    await(await(Job.load(job.getId())).updateStepStatus(stepId, new RuntimeInfo().withState(FAILED).withEstimatedProgress(0.9f),
        false));
    assertEquals(0.4f, await(Job.load(job.getId())).getStepById(stepId).getStatus().getEstimatedProgress());
  }

  @Test
  public void succeededStepsAreCountedAfterParallelCompletions() throws Exception {
    Job job = storeJob(PREFIX + "_parallel", RUNNING, RUNNING);
    //All step updates load the job before any of the others stores its update
    List<Job> loadedJobs = IntStream.range(0, STEP_COUNT).mapToObj(i -> loadJob(job.getId())).toList();
    List<String> stepIds = stepIds(job);

    await(Future.all(IntStream.range(0, STEP_COUNT)
        .mapToObj(i -> loadedJobs.get(i).updateStepStatus(stepIds.get(i), new RuntimeInfo().withState(SUCCEEDED), true))
        .toList()));
    //Precondition: The step updates overwrote each other's count
    assertEquals(1, await(Job.load(job.getId())).getStatus().getSucceededSteps());

    await(JobAdminApi.processSfnStateChangeEvent(sfnEvent(job.getId(), "SUCCEEDED")));

    Job storedJob = await(Job.load(job.getId()));
    assertEquals(SUCCEEDED, storedJob.getStatus().getState());
    assertEquals(STEP_COUNT, storedJob.getStatus().getSucceededSteps());
    assertEquals(storedJob.getStatus().getOverallStepCount(), storedJob.getStatus().getSucceededSteps());
  }

  @Test
  public void stepCompletionAfterTheJobSucceededIsCounted() throws Exception {
    Job job = storeJob(PREFIX + "_late", RUNNING, RUNNING);
    List<String> stepIds = stepIds(job);
    //Loaded before the state machine reported the job's success
    Job jobOfLateStepUpdate = await(Job.load(job.getId()));
    for (String stepId : stepIds.subList(1, STEP_COUNT))
      await(await(Job.load(job.getId())).updateStepStatus(stepId, new RuntimeInfo().withState(SUCCEEDED), true));
    await(JobAdminApi.processSfnStateChangeEvent(sfnEvent(job.getId(), "SUCCEEDED")));
    assertEquals(STEP_COUNT - 1, await(Job.load(job.getId())).getStatus().getSucceededSteps());

    await(jobOfLateStepUpdate.updateStepStatus(stepIds.get(0), new RuntimeInfo().withState(SUCCEEDED), true));

    Job storedJob = await(Job.load(job.getId()));
    assertEquals(SUCCEEDED, storedJob.getStatus().getState());
    assertEquals(STEP_COUNT, storedJob.getStatus().getSucceededSteps());
  }

  @Test
  public void retryableStepFailureMakesTheJobResumable() throws Exception {
    Job storedJob = failFirstStepAfterOthersSucceeded(PREFIX + "_retryable", true);

    assertTrue(storedJob.getStepById(stepIds(storedJob).get(0)).getStatus().isFailedRetryable());
    assertTrue(storedJob.isResumable());
  }

  @Test
  public void nonRetryableStepFailureDoesNotMakeTheJobResumable() throws Exception {
    Job storedJob = failFirstStepAfterOthersSucceeded(PREFIX + "_nonRetryable", false);

    assertFalse(storedJob.getStepById(stepIds(storedJob).get(0)).getStatus().isFailedRetryable());
    assertFalse(storedJob.isResumable());
  }

  @Test
  public void throttledEmrJobRunMakesTheJobResumable() throws Exception {
    Job job = storeJob(PREFIX + "_emrEventFirst", RUNNING, RUNNING);
    List<String> stepIds = stepIds(job);
    String failedStepId = stepIds.get(0);
    for (String stepId : stepIds.subList(1, STEP_COUNT))
      await(await(Job.load(job.getId())).updateStepStatus(stepId, new RuntimeInfo().withState(SUCCEEDED), false));
    //The status as it is created from the EMR job run state change event
    RuntimeInfo status = JobAdminApi.applyEmrStateDetails(new RuntimeInfo()
        .withState(FAILED)
        .withErrorMessage(EmrJobRunFailure.errorMessage(emrJobRunName(job.getId(), failedStepId), EMR_JOB_RUN_ID)),
        THROTTLING_STATE_DETAILS);

    await(await(Job.load(job.getId())).updateStepStatus(failedStepId, status, false));

    Job storedJob = await(Job.load(job.getId()));
    assertEquals(FAILED, storedJob.getStatus().getState());
    assertTrue(storedJob.getStepById(failedStepId).getStatus().isFailedRetryable());
    assertTrue(storedJob.isResumable());
  }

  @Test
  public void throttledEmrJobRunThatIsReportedByTheStateMachineFirstMakesTheJobResumable() throws Exception {
    Job job = storeJob(PREFIX + "_sfnEventFirst", RUNNING, RUNNING);
    List<String> stepIds = stepIds(job);
    String failedStepId = stepIds.get(0);
    String jobRunName = emrJobRunName(job.getId(), failedStepId);
    //The cause of a failed startJobRun.sync task is the EMR job run
    String cause = new JsonObject()
        .put("ApplicationId", "app-1")
        .put("Arn", "arn:aws:emr-serverless:us-east-1:000000000000:/applications/app-1/jobruns/" + EMR_JOB_RUN_ID)
        .put("JobRunId", EMR_JOB_RUN_ID)
        .put("Name", jobRunName)
        .put("State", "FAILED")
        .put("StateDetails", THROTTLING_STATE_DETAILS)
        .encode();
    failStepThroughStateMachine(job.getId(), failedStepId, cause);

    Job storedJob = await(Job.load(job.getId()));
    RuntimeInfo stepStatus = storedJob.getStepById(failedStepId).getStatus();
    assertEquals(FAILED, stepStatus.getState());
    assertEquals(EmrJobRunFailure.errorMessage(jobRunName, EMR_JOB_RUN_ID), stepStatus.getErrorMessage());
    assertEquals(THROTTLING_STATE_DETAILS, stepStatus.getErrorCause());
    assertTrue(stepStatus.isFailedRetryable());
    for (String stepId : stepIds.subList(1, STEP_COUNT))
      assertEquals(CANCELLED, storedJob.getStepById(stepId).getStatus().getState());
    assertEquals(FAILED, storedJob.getStatus().getState());
    assertTrue(storedJob.isResumable());
  }

  @Test
  public void emrJobRunOfAStepThatIsNotPartOfTheJobIsIgnored() throws Exception {
    Job job = storeJob(PREFIX + "_emrClone", RUNNING, RUNNING);
    String stepId = stepIds(job).get(0);
    //E.g., the job run was cloned in the EMR Serverless console
    String cloneStepId = stepId + "-clone";
    AtomicInteger failureLookups = new AtomicInteger();

    for (String emrState : List.of("RUNNING", "FAILED", "SUCCESS"))
      await(JobAdminApi.updateStepFromEmrJobRun(await(Job.load(job.getId())), cloneStepId, emrJobRunName(job.getId(), cloneStepId),
          EMR_JOB_RUN_ID, emrState, status -> {
            failureLookups.incrementAndGet();
            return Future.succeededFuture(status);
          }));

    Job storedJob = await(Job.load(job.getId()));
    assertEquals(0, failureLookups.get());
    assertEquals(RUNNING, storedJob.getStatus().getState());
    for (String id : stepIds(storedJob))
      assertEquals(RUNNING, storedJob.getStepById(id).getStatus().getState());
  }

  @Test
  public void emrJobRunOfAStepOfTheJobUpdatesTheStep() throws Exception {
    Job job = storeJob(PREFIX + "_emrStep", RUNNING, RUNNING);
    String stepId = stepIds(job).get(0);

    await(JobAdminApi.updateStepFromEmrJobRun(await(Job.load(job.getId())), stepId, emrJobRunName(job.getId(), stepId),
        EMR_JOB_RUN_ID, "SUCCESS", Future::succeededFuture));

    assertEquals(SUCCEEDED, await(Job.load(job.getId())).getStepById(stepId).getStatus().getState());
  }

  @Test
  public void resumedStepOfARetryableFailureIsExecutedAgain() throws Exception {
    Job failedJob = failFirstStepAfterOthersSucceeded(PREFIX + "_resume", true);
    List<String> stepIds = stepIds(failedJob);
    String failedStepId = stepIds.get(0);
    //The scheduler is paused, so the resumed job stays PENDING
    pauseScheduler();

    assertTrue(await(await(Job.load(failedJob.getId())).resume()));

    Job resumedJob = await(Job.load(failedJob.getId()));
    assertEquals(PENDING, resumedJob.getStatus().getState());
    assertEquals(PENDING, resumedJob.getStepById(failedStepId).getStatus().getState());
    for (String stepId : stepIds.subList(1, STEP_COUNT))
      assertEquals(SUCCEEDED, resumedJob.getStepById(stepId).getStatus().getState());

    await(await(Job.load(failedJob.getId())).updateStepStatus(failedStepId, new RuntimeInfo().withState(RUNNING), false));
    assertEquals(RUNNING, await(Job.load(failedJob.getId())).getStepById(failedStepId).getStatus().getState());
    await(await(Job.load(failedJob.getId())).updateStepStatus(failedStepId, new RuntimeInfo().withState(SUCCEEDED), false));
    assertEquals(SUCCEEDED, await(Job.load(failedJob.getId())).getStepById(failedStepId).getStatus().getState());
  }

  @Test
  public void resumedStepThatFailsAgainWithoutAnEmrJobRunCauseDoesNotKeepTheRetryableFlag() throws Exception {
    Job failedJob = failFirstStepAfterOthersSucceeded(PREFIX + "_resumeFailsAgain", true);
    String failedStepId = stepIds(failedJob).get(0);
    //The scheduler is paused, so the resumed job stays PENDING
    pauseScheduler();
    assertTrue(await(await(Job.load(failedJob.getId())).resume()));
    Job resumedJob = await(Job.load(failedJob.getId()));
    assertFalse(resumedJob.getStepById(failedStepId).getStatus().isFailedRetryable());
    resumedJob.getStatus().setState(RUNNING);
    await(resumedJob.storeStatus(PENDING));
    await(await(Job.load(failedJob.getId())).updateStepStatus(failedStepId, new RuntimeInfo().withState(RUNNING), false));

    //E.g., startJobRun was rejected, so the cause of the failed task is not an EMR job run
    failStepThroughStateMachine(failedJob.getId(), failedStepId, "Application app-1 is not in a valid state to start job runs.");

    Job storedJob = await(Job.load(failedJob.getId()));
    RuntimeInfo stepStatus = storedJob.getStepById(failedStepId).getStatus();
    assertEquals(FAILED, stepStatus.getState());
    assertFalse(stepStatus.isFailedRetryable());
    assertEquals(FAILED, storedJob.getStatus().getState());
    assertFalse(storedJob.isResumable());
  }

  /**
   * Lets all steps but the first one succeed and then the first one fail, as reported by an incoming event.
   *
   * @return The job as it is stored afterwards
   */
  private static Job failFirstStepAfterOthersSucceeded(String jobId, boolean failedRetryable) throws Exception {
    Job job = storeJob(jobId, RUNNING, RUNNING);
    List<String> stepIds = stepIds(job);
    for (String stepId : stepIds.subList(1, STEP_COUNT))
      await(await(Job.load(job.getId())).updateStepStatus(stepId, new RuntimeInfo().withState(SUCCEEDED), false));

    await(await(Job.load(job.getId())).updateStepStatus(stepIds.get(0), new RuntimeInfo()
        .withState(FAILED)
        .withErrorMessage("Step failed")
        .withFailedRetryable(failedRetryable), false));

    Job storedJob = await(Job.load(job.getId()));
    assertEquals(FAILED, storedJob.getStatus().getState());
    return storedJob;
  }

  /**
   * Stores a job with {@link #STEP_COUNT} parallel steps.
   */
  private static Job storeJob(String jobId, State state, State stepState) throws Exception {
    StepGraph steps = new StepGraph().withParallel(true);
    for (int i = 0; i < STEP_COUNT; i++) {
      SimpleTestStep<?> step = new SimpleTestStep<>("param").withJobId(jobId);
      step.getStatus().setState(stepState);
      steps.addExecution(step);
    }
    Map<String, Object> jobMap = new Job()
        .withId(jobId)
        .withStatus(new RuntimeStatus().withState(state).withOverallStepCount(STEP_COUNT))
        .withSteps(steps)
        .toMap(Static.class);
    //Simulates a prepared job
    jobMap.put("resourceKeys", Set.of());
    Job job = XyzSerializable.fromMap(jobMap, Job.class);
    await(job.store());
    return job;
  }

  private static JsonObject sfnEvent(String jobId, String status) {
    return new JsonObject()
        .put("source", "aws.states")
        .put("detail", new JsonObject().put("name", jobId).put("status", status));
  }

  private static String emrJobRunName(String jobId, String stepId) {
    return "step:" + jobId + "." + stepId;
  }

  /**
   * Processes the failure event of the state machine for a failed task of the given step, with the given cause.
   */
  private static void failStepThroughStateMachine(String jobId, String failedStepId, String cause) throws Exception {
    JsonObject event = sfnEvent(jobId, "FAILED");
    event.getJsonObject("detail")
        .put("executionArn", "arn:aws:states:us-east-1:000000000000:execution:test:" + jobId)
        .put("error", "States.TaskFailed")
        .put("cause", cause);
    SfnAsyncClient previousSfnClient = getAsyncSfnClient();
    setAsyncSfnClient(createAsyncSfnClient(request -> GetExecutionHistoryResponse.builder()
        .events(
            HistoryEvent.builder()
                .id(1L)
                .type(HistoryEventType.TASK_STATE_ENTERED)
                .stateEnteredEventDetails(StateEnteredEventDetails.builder().name("RunEmrJob." + failedStepId).build())
                .build(),
            HistoryEvent.builder()
                .id(2L)
                .previousEventId(1L)
                .type(HistoryEventType.TASK_FAILED)
                .taskFailedEventDetails(TaskFailedEventDetails.builder().error("States.TaskFailed").cause(cause).build())
                .build())
        .build()));

    try {
      await(JobAdminApi.processSfnStateChangeEvent(event));
    }
    finally {
      setAsyncSfnClient(previousSfnClient);
    }
  }

  private static void pauseScheduler() {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(PAUSED, null, null, null));
  }

  private static List<String> stepIds(Job job) {
    return job.getSteps().stepStream().map(Step::getId).sorted().collect(Collectors.toList());
  }

  private static Job loadJob(String jobId) {
    try {
      return await(Job.load(jobId));
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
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

  private static SfnAsyncClient createAsyncSfnClient(Function<GetExecutionHistoryRequest, GetExecutionHistoryResponse> historyResponder) {
    return (SfnAsyncClient) Proxy.newProxyInstance(
        SfnAsyncClient.class.getClassLoader(),
        new Class[]{SfnAsyncClient.class},
        (proxy, method, args) -> {
          if ("getExecutionHistory".equals(method.getName()))
            return CompletableFuture.completedFuture(historyResponder.apply((GetExecutionHistoryRequest) args[0]));
          throw new UnsupportedOperationException("Method not supported in test proxy: " + method.getName());
        });
  }

  private static SfnAsyncClient getAsyncSfnClient() throws Exception {
    return (SfnAsyncClient) asyncSfnClientField().get(null);
  }

  private static void setAsyncSfnClient(SfnAsyncClient client) throws Exception {
    asyncSfnClientField().set(null, client);
  }

  private static Field asyncSfnClientField() throws Exception {
    Field field = AwsClientFactory.class.getDeclaredField("asyncSfnClient");
    field.setAccessible(true);
    return field;
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, SECONDS);
  }

  /**
   * A step that is always ready for the execution. It is stored as a {@link SimpleTestStep}, because a subtype that is registered
   * after a mapper of the fork deserialized steps already, could not be deserialized by that mapper.
   */
  @JsonTypeName("SimpleTestStep")
  public static class ReadyTestStep extends SimpleTestStep<ReadyTestStep> {
    @Override
    public boolean validate() {
      return true;
    }
  }

  /**
   * Compiles the test jobs of this class into {@link #STEP_COUNT} parallel steps.
   */
  public static class TestCompiler implements JobCompilationInterceptor {
    static final String DESCRIPTION = PREFIX + " test job";

    @Override
    public boolean chooseMe(Job job) {
      return DESCRIPTION.equals(job.getDescription());
    }

    @Override
    public CompilationStepGraph compile(Job job) {
      compilations.incrementAndGet();
      CyclicBarrier barrier = compilationBarrier;
      if (barrier != null)
        try {
          barrier.await(10, SECONDS);
        }
        catch (Exception e) {
          throw new RuntimeException("The concurrent compilation did not happen", e);
        }
      CompilationStepGraph graph = (CompilationStepGraph) new CompilationStepGraph().withParallel(true);
      for (int i = 0; i < STEP_COUNT; i++)
        graph.addExecution(new ReadyTestStep());
      return graph;
    }
  }
}

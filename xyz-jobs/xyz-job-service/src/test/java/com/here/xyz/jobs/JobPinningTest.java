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

package com.here.xyz.jobs;

import static com.here.xyz.jobs.RuntimeInfo.State.NOT_READY;
import static com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState.SchedulerRuntimeState.PAUSED;
import static com.here.xyz.util.Random.randomAlpha;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.config.InMemJobConfigClient;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.Datasets;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.datasets.StubHub;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.service.JobStatusWriteConflictsTest.ReadyTestStep;
import com.here.xyz.jobs.steps.CompilationStepGraph;
import com.here.xyz.jobs.steps.JobCompiler;
import com.here.xyz.jobs.steps.JobCompiler.CompilationError;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor;
import com.here.xyz.jobs.steps.execution.JobExecutor;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerStatePatch;
import com.here.xyz.jobs.steps.execution.fusion.SimpleTestStep;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The source versions of a job whose compiler supports to be compiled again right before the start are pinned at the first
 * compilation. The pin record is stored with the job, and the job's source keeps the submitted refs.
 */
public class JobPinningTest {
  private static final String PREFIX = JobPinningTest.class.getSimpleName() + "_" + randomAlpha(5);
  //Whether the steps of the compiled jobs are ready for the execution
  private static volatile boolean stepsReady;
  //Whether the opt-in compiler supports the replan
  private static volatile boolean optIn = true;
  //If set, the compilers throw it after they recorded the source refs
  private static volatile RuntimeException compilerFailure;
  //Job ID -> the refs of the source datasets of each compilation (dataset name -> ref)
  private static final Map<String, List<Map<String, String>>> compiledRefs = new ConcurrentHashMap<>();
  private static StubHub hub;
  private static String previousHubEndpoint;
  private static Object previousConfigClient;
  private static SchedulerState previousSchedulerState;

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
    JobCompiler.registerCompilationInterceptor(OptInCompiler.class);
    JobCompiler.registerCompilationInterceptor(PlainCompiler.class);
    previousSchedulerState = JobExecutor.loadSchedulerState().result();
  }

  @AfterAll
  public static void tearDown() throws Exception {
    JobCompiler.deregisterCompilationInterceptor(OptInCompiler.class);
    JobCompiler.deregisterCompilationInterceptor(PlainCompiler.class);
    configClientField().set(null, previousConfigClient);
    com.here.xyz.jobs.steps.Config.instance.HUB_ENDPOINT = previousHubEndpoint;
    hub.close();
  }

  @BeforeEach
  public void init() throws Exception {
    configClientField().set(null, new InMemJobConfigClient());
    //The scheduler is paused, so that submitted jobs stay PENDING
    JobExecutor.applySchedulerState(new SchedulerStatePatch(PAUSED, null, null, null));
    stepsReady = true;
    optIn = true;
    compilerFailure = null;
  }

  @AfterEach
  public void resetScheduler() {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(previousSchedulerState.state(),
        previousSchedulerState.singleJobAllowedPoliciesEnabled(), previousSchedulerState.singleJobPerResourceEnabled(),
        previousSchedulerState.versionAwareConflictCheckEnabled()));
  }

  @Test
  public void optInJobIsCompiledWithPinnedVersionsAndStoresThePinRecord() throws Exception {
    String roadId = PREFIX + "_a_road", laneId = PREFIX + "_a_lane", fixedId = PREFIX + "_a_fixed";
    hub.setHead(roadId, 10);
    hub.setTag(laneId, "t1", 5);
    Job job = newJob("_a", OptInCompiler.DESCRIPTION, Map.of("road", space(roadId, Ref.HEAD), "lane", space(laneId, "t1"),
        "fixed", space(fixedId, "3")));

    assertTrue(await(job.submit()));

    assertEquals(List.of(Map.of("road", "10", "lane", "5", "fixed", "3")), compiledRefs.get(job.getId()));
    Job storedJob = await(Job.load(job.getId()));
    assertEquals(Map.of(roadId, Map.of("HEAD", new Ref(10)), laneId, Map.of("t1", new Ref(5)), fixedId, Map.of("3", new Ref(3))),
        storedJob.getPinRecord().toMap());
    Map<String, String> submittedRefs = Map.of("road", "HEAD", "lane", "t1", "fixed", "3");
    assertEquals(submittedRefs, refs(storedJob.getSource()));
    assertEquals(submittedRefs, refs(job.getSource()));
    Map<String, Object> publicJob = storedJob.toMap(XyzSerializable.Public.class);
    assertFalse(publicJob.containsKey("pinRecord"));
    //HEAD is the default ref of a space, so the public view leaves it out
    assertEquals(submittedRefs, refs(XyzSerializable.fromMap((Map<String, Object>) publicJob.get("source"), Datasets.class)));
    assertTrue(storedJob.toMap(XyzSerializable.Static.class).containsKey("pinRecord"));
    //The admin jobs API serializes with the internal view, so an operator sees which jobs have a pin record
    assertTrue(XyzSerializable.serialize(storedJob, XyzSerializable.Internal.class).contains("\"pinRecord\":"));
  }

  @Test
  public void secondSubmissionReusesThePinRecord() throws Exception {
    String roadId = PREFIX + "_b_road", laneId = PREFIX + "_b_lane";
    hub.setHead(roadId, 10);
    hub.setTag(laneId, "t1", 5);
    Job job = newJob("_b", OptInCompiler.DESCRIPTION, Map.of("road", space(roadId, Ref.HEAD), "lane", space(laneId, "t1")));
    //The job waits for its inputs
    stepsReady = false;
    assertFalse(await(job.submit()));
    Map<String, Map<String, Ref>> firstPins = await(Job.load(job.getId())).getPinRecord().toMap();
    int tagRequests = hub.requests(laneId + "/tags/").size();

    hub.setHead(roadId, 11);
    hub.setTag(laneId, "t1", 6);
    stepsReady = true;
    assertTrue(await(await(Job.load(job.getId())).submit()));

    Map<String, String> pinnedRefs = Map.of("road", "10", "lane", "5");
    assertEquals(List.of(pinnedRefs, pinnedRefs), compiledRefs.get(job.getId()));
    assertEquals(firstPins, await(Job.load(job.getId())).getPinRecord().toMap());
    assertEquals(tagRequests, hub.requests(laneId + "/tags/").size());
  }

  @Test
  public void jobOfACompilerWithoutReplanSupportIsNotPinned() throws Exception {
    String roadId = PREFIX + "_c_road", laneId = PREFIX + "_c_lane";
    hub.setHead(roadId, 10);
    hub.setTag(laneId, "t1", 5);
    Job job = newJob("_c", PlainCompiler.DESCRIPTION, Map.of("road", space(roadId, Ref.HEAD), "lane", space(laneId, "t1")));

    assertTrue(await(job.submit()));

    assertEquals(List.of(Map.of("road", "HEAD", "lane", "t1")), compiledRefs.get(job.getId()));
    Job storedJob = await(Job.load(job.getId()));
    assertNull(storedJob.getPinRecord());
    assertFalse(storedJob.toMap(XyzSerializable.Static.class).containsKey("pinRecord"));
    assertTrue(hub.requests(roadId + "/statistics").isEmpty());
    assertTrue(hub.requests(laneId + "/tags/").isEmpty());
  }

  @Test
  public void jobCompiledBeforeWithoutPinRecordIsNotPinnedLater() throws Exception {
    String roadId = PREFIX + "_d_road";
    hub.setHead(roadId, 10);
    Job job = newJob("_d", OptInCompiler.DESCRIPTION, Map.of("road", space(roadId, Ref.HEAD)));
    //Compiled while the compiler did not support the replan yet, e.g., before a deployment
    optIn = false;
    stepsReady = false;
    assertFalse(await(job.submit()));
    Job storedJob = await(Job.load(job.getId()));
    assertEquals(NOT_READY, storedJob.getStatus().getState());
    assertNull(storedJob.getPinRecord());

    optIn = true;
    stepsReady = true;
    assertTrue(await(storedJob.submit()));

    assertEquals(List.of(Map.of("road", "HEAD"), Map.of("road", "HEAD")), compiledRefs.get(job.getId()));
    assertNull(await(Job.load(job.getId())).getPinRecord());
    assertTrue(hub.requests(roadId + "/statistics").isEmpty());
  }

  @Test
  public void missingTagFailsTheSubmission() throws Exception {
    String laneId = PREFIX + "_e_lane";
    Job job = newJob("_e", OptInCompiler.DESCRIPTION, Map.of("lane", space(laneId, "missing")));

    ExecutionException e = assertThrows(ExecutionException.class, () -> await(job.submit()));

    assertInstanceOf(CompilationError.class, e.getCause());
    assertNull(compiledRefs.get(job.getId()));
  }

  @Test
  public void failingCompilerLeavesTheSubmittedRefsInTheSource() throws Exception {
    String roadId = PREFIX + "_f_road", laneId = PREFIX + "_f_lane";
    hub.setHead(roadId, 10);
    hub.setTag(laneId, "t1", 5);
    Job job = newJob("_f", OptInCompiler.DESCRIPTION, Map.of("road", space(roadId, Ref.HEAD), "lane", space(laneId, "t1")));
    compilerFailure = new IllegalStateException("The compiler failed.");

    ExecutionException e = assertThrows(ExecutionException.class, () -> await(job.submit()));

    assertSame(compilerFailure, e.getCause());
    //The compiler failed behind the swap, it got the pinned source
    assertEquals(List.of(Map.of("road", "10", "lane", "5")), compiledRefs.get(job.getId()));
    assertEquals(Map.of("road", "HEAD", "lane", "t1"), refs(job.getSource()));
    assertEquals(Map.of(roadId, Map.of("HEAD", new Ref(10)), laneId, Map.of("t1", new Ref(5))), job.getPinRecord().toMap());
  }

  private static Job newJob(String idSuffix, String description, Map<String, DatasetDescription> datasets) {
    return new Job().withId(PREFIX + idSuffix).withDescription(description)
        .withSource(new Datasets().withDatasets(new LinkedHashMap<>(datasets))).withTarget(new Files<>()).create();
  }

  private static Space space(String spaceId, String ref) {
    return (Space) new Space<>().withId(spaceId).withVersionRef(new Ref(ref));
  }

  private static Map<String, String> refs(DatasetDescription source) {
    Map<String, String> refs = new LinkedHashMap<>();
    ((Datasets) source).getDatasets().forEach((name, dataset) -> refs.put(name, ((Space) dataset).getVersionRef().toString()));
    return refs;
  }

  private static Field configClientField() throws Exception {
    Field field = JobConfigClient.Provider.class.getDeclaredField("client");
    field.setAccessible(true);
    return field;
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, SECONDS);
  }

  private static CompilationStepGraph compileAndRecord(Job job) {
    compiledRefs.computeIfAbsent(job.getId(), id -> Collections.synchronizedList(new ArrayList<>())).add(refs(job.getSource()));
    if (compilerFailure != null)
      throw compilerFailure;
    return (CompilationStepGraph) new CompilationStepGraph()
        .addExecution(stepsReady ? new ReadyTestStep() : new SimpleTestStep<>("param"));
  }

  /**
   * Supports the replan (depending on {@link #optIn}) and records the source refs it compiles with.
   */
  public static class OptInCompiler implements JobCompilationInterceptor {
    static final String DESCRIPTION = PREFIX + " opt-in job";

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
      return optIn;
    }
  }

  /**
   * Does not support the replan and records the source refs it compiles with.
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
}

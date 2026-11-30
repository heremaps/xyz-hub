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

import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState.SchedulerRuntimeState.PAUSED;
import static com.here.xyz.util.Random.randomAlpha;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonTypeName;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.config.InMemJobConfigClient;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.CompilationStepGraph;
import com.here.xyz.jobs.steps.JobCompiler;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor;
import com.here.xyz.jobs.steps.execution.JobExecutor;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState;
import com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerStatePatch;
import com.here.xyz.jobs.steps.execution.fusion.SimpleTestStep;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The access plan a job gets in {@link Job#submit()}, checked against the {@link InMemJobConfigClient}. Submitting never fails because
 * of the plan: if a declared step throws while declaring its claims, the job is submitted and stored without a plan, and the scheduler
 * applies the resource-key rule to it.
 */
public class AccessPlanSubmitTest {
  private static final String PREFIX = AccessPlanSubmitTest.class.getSimpleName() + "_" + randomAlpha(5);
  private static final int STEP_COUNT = 3;
  private static final AtomicInteger failedDeclarations = new AtomicInteger();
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
  }

  @BeforeEach
  public void pauseScheduler() {
    //The scheduler is paused, so that submitted jobs stay PENDING
    JobExecutor.applySchedulerState(new SchedulerStatePatch(PAUSED, null, null, null));
  }

  @AfterEach
  public void resetScheduler() {
    JobExecutor.applySchedulerState(new SchedulerStatePatch(previousSchedulerState.state(),
        previousSchedulerState.singleJobAllowedPoliciesEnabled(), previousSchedulerState.singleJobPerResourceEnabled(),
        previousSchedulerState.versionAwareConflictCheckEnabled()));
  }

  @Test
  public void declaredStepsGiveTheJobAPlanAtSubmit() throws Exception {
    Job job = newJob(TestCompiler.DECLARING);
    assertTrue(await(job.submit()));

    Job storedJob = await(Job.load(job.getId()));
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertNotNull(storedJob.getAccessPlan(), "The stored job has no access plan");
    assertTrue(storedJob.getAccessPlan().isSupported());
    assertEquals(Map.of(), storedJob.getAccessPlan().getClaims());
  }

  @Test
  public void aFailingClaimDeclarationDoesNotFailTheSubmission() throws Exception {
    Job job = newJob(TestCompiler.FAILING);
    int failedDeclarationsBefore = failedDeclarations.get();

    assertTrue(await(job.submit()), "The job was not submitted");
    assertTrue(failedDeclarations.get() > failedDeclarationsBefore, "No claim declaration failed during the submission");
    assertNull(job.getAccessPlan());

    Job storedJob = await(Job.load(job.getId()));
    assertNotNull(storedJob, "The job was not stored");
    assertEquals(PENDING, storedJob.getStatus().getState());
    assertEquals(STEP_COUNT, storedJob.getSteps().stepStream().count());
    assertNull(storedJob.getAccessPlan(), "The stored job has an access plan");
  }

  private static Job newJob(String description) {
    return new Job().withId(PREFIX + "_" + randomAlpha(5)).withDescription(description).withSource(new Files<>())
        .withTarget(new Files<>()).create();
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
   * A step that is ready for the execution and declares no claims. It is stored as a {@link SimpleTestStep}, because a subtype that is
   * registered after a mapper of the fork deserialized steps already, could not be deserialized by that mapper.
   */
  @JsonTypeName("SimpleTestStep")
  public static class DeclaringTestStep extends SimpleTestStep<DeclaringTestStep> {
    @Override
    public boolean validate() {
      return true;
    }

    @Override
    public List<Claim> declareClaims() {
      return List.of();
    }
  }

  /**
   * A step that is ready for the execution and throws when it declares its claims. Stored as a {@link SimpleTestStep}, see
   * {@link DeclaringTestStep}.
   */
  @JsonTypeName("SimpleTestStep")
  public static class FailingClaimsTestStep extends SimpleTestStep<FailingClaimsTestStep> {
    @Override
    public boolean validate() {
      return true;
    }

    @Override
    public List<Claim> declareClaims() {
      failedDeclarations.incrementAndGet();
      throw new RuntimeException("Simulated failure of the claim declaration");
    }
  }

  /**
   * Compiles the test jobs of this class into {@link #STEP_COUNT} parallel steps: only {@link DeclaringTestStep}s, or the same with one
   * {@link FailingClaimsTestStep} instead of the last one.
   */
  public static class TestCompiler implements JobCompilationInterceptor {
    static final String DECLARING = PREFIX + " declaring job";
    static final String FAILING = PREFIX + " failing job";

    @Override
    public boolean chooseMe(Job job) {
      return DECLARING.equals(job.getDescription()) || FAILING.equals(job.getDescription());
    }

    @Override
    public CompilationStepGraph compile(Job job) {
      CompilationStepGraph graph = (CompilationStepGraph) new CompilationStepGraph().withParallel(true);
      for (int i = 0; i < STEP_COUNT - 1; i++)
        graph.addExecution(new DeclaringTestStep());
      graph.addExecution(FAILING.equals(job.getDescription()) ? new FailingClaimsTestStep() : new DeclaringTestStep());
      return graph;
    }
  }
}

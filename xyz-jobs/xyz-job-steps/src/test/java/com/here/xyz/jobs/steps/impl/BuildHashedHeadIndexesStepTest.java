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

package com.here.xyz.jobs.steps.impl;

import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.START_EXECUTION;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.SUCCESS_CALLBACK;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.hashedHeadLeafName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Step.Visibility;
import com.here.xyz.jobs.steps.execution.LambdaBasedStep;
import com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes;
import com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep;
import com.here.xyz.jobs.steps.outputs.HashedHeadIndexPlan;
import com.here.xyz.jobs.steps.outputs.Output;
import com.here.xyz.util.ARN;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.runtime.LambdaFunctionRuntime;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * The step BuildHashedHeadIndexes on the detached hash-partitioned head of a loaded space, with the deployed step lambda for the
 * progress of the tasks. The step runs in simulation, so the failure callback of a failing task reaches no lambda: the tests that
 * fail the step run its failure handling in the test JVM, with the status the failure callback of the duplicate id carries.
 */
public class BuildHashedHeadIndexesStepTest extends StepTest {
  //Fewer concurrent leaves than in production, so that the local lambda starts fewer containers
  private static final int TEST_THREAD_COUNT = 4;
  private static final int FEATURES = 64;
  private static final String ON_DEMAND_PROPERTY = "p";
  private static final long FAILED_TASK_WAIT_MILLIS = 300_000;
  //The timeout of the local step lambda, which runs the failure handling
  private static final long LAMBDA_TIMEOUT_MILLIS = 300_000;

  @Test
  public void buildsTheIndexesOfAllLeavesAndARerunBuildsNothing() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, FEATURES, null);
    BuildHashedHeadIndexes step = buildStep(List.of(new OnDemandIndex().withPropertyPath(ON_DEMAND_PROPERTY)));
    sendLambdaStepRequestBlock(step, true);

    Map<String, Long> indexes = leafIndexOids(table);
    assertEquals(expectedLeafIndexNames(table, List.of(ON_DEMAND_PROPERTY)), new TreeSet<>(indexes.keySet()));
    assertEquals(2 * HASHED_HEAD_LEAF_COUNT, leafConstraintOids(table).size(), "Each leaf has its unique constraint and primary key");
    assertEquals("p", headRelkind(DB_URL, table));
    assertFalse(headAttached(table), "The step does not attach the head");

    List<Output> plans = step.loadOutputs(Visibility.SYSTEM).stream().filter(HashedHeadIndexPlan.class::isInstance).toList();
    assertEquals(1, plans.size());
    HashedHeadIndexPlan plan = (HashedHeadIndexPlan) plans.get(0);
    assertEquals(List.of(SystemIndex.values()), plan.systemIndexList());
    assertEquals(List.of(ON_DEMAND_PROPERTY), List.copyOf(plan.getOnDemandDatatypes().keySet()));

    sendLambdaStepRequestBlock(step, true);
    assertEquals(indexes, leafIndexOids(table), "A rerun must not build any index again");
  }

  @Test
  public void aResumeBuildsOnlyTheMissingIndexes() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, FEATURES, null);
    BuildHashedHeadIndexes step = buildStep(List.of());
    try {
      //All tasks are finalized, the step itself is not: no success callback is sent
      sendLambdaStepRequest(step, START_EXECUTION, true);
      waitTillTaskItemsAreFinalized(step);

      //Rewind two leaves to the state of an attempt that was canceled after their constraints: the system indexes are missing
      String jobTable = "job_data_" + step.getId();
      List<String> rewoundLeaves = new ArrayList<>();
      for (int taskId : List.of(1, 2)) {
        String leaf = queryString("SELECT task_input->>'leaf' FROM public.\"" + jobTable + "\" WHERE task_id = " + taskId);
        rewoundLeaves.add(leaf);
        List<String> names = IndexHelper.leafIndexNames(leaf, List.of(SystemIndex.values()), List.of());
        for (String index : names.subList(2, names.size()))
          execute("DROP INDEX public.\"" + index + "\"");
        execute("UPDATE public.\"" + jobTable + "\" SET finalized = false, task_output = NULL, "
            + "committed_output = jsonb_set(committed_output, '{progress,endI}', '4') WHERE task_id = " + taskId);
      }
      Map<String, Long> kept = leafIndexOids(table);

      BuildHashedHeadIndexes resumedStep = XyzSerializable.fromMap(step.toMap(), BuildHashedHeadIndexes.class);
      runInProcess(resumedStep);
      resumedStep.execute(true);
      waitTillTaskItemsAreFinalized(resumedStep);
      sendLambdaStepRequest(resumedStep, SUCCESS_CALLBACK, true);

      Map<String, Long> indexes = leafIndexOids(table);
      assertEquals(expectedLeafIndexNames(table, List.of()), new TreeSet<>(indexes.keySet()));
      kept.forEach((index, oid) -> assertEquals(oid, indexes.get(index), "The index " + index + " must not have been built again"));
      for (String leaf : rewoundLeaves)
        for (String index : IndexHelper.leafIndexNames(leaf, List.of(SystemIndex.values()), List.of()).subList(2, 9))
          assertFalse(kept.containsKey(index), "The index " + index + " was dropped before the resume");
    }
    finally {
      deleteAllJobTables(List.of(step.getId()));
    }
  }

  @Test
  public void aDuplicateIdFailsNotRetryableAndDropsTheDetachedHead() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, FEATURES, "f1");
    String failingLeaf = leafOf(table, "f1");
    BuildHashedHeadIndexes step = buildStep(List.of());
    try {
      runUntilTheDuplicateFails(step, failingLeaf);

      BuildHashedHeadIndexes failedStep = failedByDuplicateId(step, failingLeaf);
      assertFalse(onAsyncFailure(failedStep), "A duplicate id is not retryable");

      String message = failedStep.getStatus().getErrorMessage();
      assertTrue(message.startsWith("Duplicate ids in leaf " + failingLeaf + ": 1 ids occur more than once. "
          + "First 1 in byte order: [\"f1\"]."), message);
      assertFalse(SQLQuery.isRunning(getDataSourceProvider(), false, "stepId", step.getId()),
          "No query of the step may be left running");
      assertEquals("r", headRelkind(DB_URL, table), "The detached head is replaced by an empty single head");
      assertTrue(headAttached(table));
      assertEquals("0", queryString("SELECT count(*) FROM public.\"" + table + "\""));
    }
    finally {
      deleteAllJobTables(List.of(step.getId()));
    }
  }

  @Test
  public void aLockedLeafKeepsTheDetachedHeadUntilTheSpaceIsDeleted() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, FEATURES, "f1");
    String failingLeaf = leafOf(table, "f1");
    BuildHashedHeadIndexes step = buildStep(List.of());
    try {
      runUntilTheDuplicateFails(step, failingLeaf);

      try (Connection lockHolder = getTestDatabaseConnection(); Statement lock = lockHolder.createStatement()) {
        lockHolder.setAutoCommit(false);
        //A session without the labels of the step, so the step does not terminate it
        lock.execute("LOCK TABLE public.\"" + hashedHeadLeafName(table, 0) + "\" IN SHARE MODE");

        BuildHashedHeadIndexes failedStep = failedByDuplicateId(step, failingLeaf);
        long failureStart = System.currentTimeMillis();
        assertFalse(onAsyncFailure(failedStep), "A duplicate id is not retryable");
        assertTrue(System.currentTimeMillis() - failureStart < LAMBDA_TIMEOUT_MILLIS, "The failure handling must end within the "
            + "timeout of the lambda");
        assertTrue(failedStep.getStatus().getErrorMessage().contains("1 ids occur more than once"),
            failedStep.getStatus().getErrorMessage());
        assertEquals("p", headRelkind(DB_URL, table), "The drop of the detached head must have given up on the lock");
        assertFalse(headAttached(table), "No empty head may have been created");
        lockHolder.rollback();
      }

      deleteSpace(SPACE_ID);
      assertEquals(0, relationCount(DB_URL, table), "The deletion of the space must drop the detached head as well");
    }
    finally {
      deleteAllJobTables(List.of(step.getId()));
    }
  }

  private BuildHashedHeadIndexes buildStep(List<OnDemandIndex> onDemandIndexes) {
    return new BuildHashedHeadIndexes()
        .withSpaceId(SPACE_ID)
        .withJobId(JOB_ID)
        .withOnDemandIndexes(onDemandIndexes)
        .withThreadCount(TEST_THREAD_COUNT);
  }

  private static TreeSet<String> expectedLeafIndexNames(String table, List<String> onDemandProperties) {
    TreeSet<String> names = new TreeSet<>();
    for (int remainder = 0; remainder < HASHED_HEAD_LEAF_COUNT; remainder++)
      names.addAll(IndexHelper.leafIndexNames(hashedHeadLeafName(table, remainder), List.of(SystemIndex.values()), onDemandProperties));
    return names;
  }

  /**
   * Starts the step and waits until every leaf but the one with the duplicate id has its indexes and no query of the step runs
   * anymore. The unique index of the failing leaf is missing: its build failed.
   */
  private void runUntilTheDuplicateFails(BuildHashedHeadIndexes step, String failingLeaf) throws Exception {
    sendLambdaStepRequest(step, START_EXECUTION, true);
    String jobTable = "job_data_" + step.getId();
    long deadline = System.currentTimeMillis() + FAILED_TASK_WAIT_MILLIS;
    while (!(queryString("SELECT count(*) FILTER (WHERE finalized) FROM public.\"" + jobTable + "\"")
        .equals(String.valueOf(HASHED_HEAD_LEAF_COUNT - 1)) && !SQLQuery.isRunning(getDataSourceProvider(), false, "stepId", step.getId()))) {
      assertTrue(System.currentTimeMillis() < deadline, "The leaves without duplicates were not built in time");
      Thread.sleep(500);
    }
    assertFalse(leafIndexOids(table(step)).containsKey(failingLeaf + "_unique"), "The unique index of the failing leaf must be missing");
  }

  private String table(BuildHashedHeadIndexes step) {
    return tableName(loadSpace(step.getSpaceId()));
  }

  /**
   * @return A copy of the step in the state of the failure callback of the leaf, which carries the SQL state and message of
   *     perform_statement_task()
   */
  private BuildHashedHeadIndexes failedByDuplicateId(BuildHashedHeadIndexes step, String leaf) throws Exception {
    BuildHashedHeadIndexes failedStep = XyzSerializable.fromMap(step.toMap(), BuildHashedHeadIndexes.class);
    runInProcess(failedStep);
    failedStep.getStatus().setErrorCode("XYZ54");
    failedStep.getStatus().setErrorMessage("Duplicate ids in leaf " + leaf + ": Key (id, next_version)=(f1, 9223372036854775807) is "
        + "duplicated.");
    return failedStep;
  }

  private static boolean onAsyncFailure(BuildHashedHeadIndexes step) throws Exception {
    Method onAsyncFailure = TaskedSpaceBasedStep.class.getDeclaredMethod("onAsyncFailure");
    onAsyncFailure.setAccessible(true);
    return (boolean) onAsyncFailure.invoke(step);
  }

  /**
   * Prepares the step for a call in the test JVM as LambdaBasedStep.LambdaBasedStepExecutor does for a simulated request.
   */
  private static void runInProcess(LambdaBasedStep step) throws ReflectiveOperationException {
    new LambdaFunctionRuntime(new SimulatedContext("localLambda", null), step.getGlobalStepId());
    setField(step, "ownLambdaArn", new ARN(LAMBDA_ARN));
    setField(step, "isSimulation", true);
  }

  private static void setField(LambdaBasedStep step, String fieldName, Object value) throws ReflectiveOperationException {
    Field field = LambdaBasedStep.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(step, value);
  }

  private String leafOf(String table, String id) throws SQLException {
    return queryString("SELECT c.relname FROM public.\"" + table + "_head\" h JOIN pg_class c ON c.oid = h.tableoid WHERE h.id = '"
        + id + "' LIMIT 1");
  }

  private String queryString(String sql) throws SQLException {
    try (Connection connection = getTestDatabaseConnection(); Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      return rs.next() ? rs.getString(1) : null;
    }
  }

  private void execute(String sql) throws SQLException {
    try (Connection connection = getTestDatabaseConnection(); Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }
}

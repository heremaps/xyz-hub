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

package com.here.xyz.jobs.steps.impl.transport;

import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.buildLeafTaskQuery;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.duplicateIdsMessage;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.failingLeaf;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.leafStatements;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.missingDuplicateIdsMessage;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.neededAcus;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.nextStatementNo;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.uniqueLeaf;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.leafMaintenanceWorkMem;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.hashedHeadLeafName;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.transport.tasks.TaskPayload;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.LeafIndexInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.LeafIndexOutput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.LeafIndexOutput.LeafIndexProgress;
import com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadIndexQueryBuilder;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper.HeadLayout;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class BuildHashedHeadIndexesTest {
  private static final String ROOT = "space_table";
  private static final List<String> LEAVES = IntStream.range(0, 16).mapToObj(i -> hashedHeadLeafName(ROOT, i)).toList();
  private static final String LEAF = LEAVES.get(3);
  private static final long GIB = 1024L * 1024 * 1024;
  private String previousWorkMem;
  private Integer previousWorkers;

  @BeforeEach
  void saveSettings() {
    if (Config.instance == null)
      new Config();
    previousWorkMem = Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM;
    previousWorkers = Config.instance.CREATE_INDEX_MAX_PARALLEL_MAINTENANCE_WORKERS;
  }

  @AfterEach
  void restoreSettings() {
    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = previousWorkMem;
    Config.instance.CREATE_INDEX_MAX_PARALLEL_MAINTENANCE_WORKERS = previousWorkers;
  }

  @Test
  void startsAfterTheLastCommittedStatement() {
    assertEquals(1, nextStatementNo(null, 11));
    assertEquals(1, nextStatementNo(new LeafIndexOutput(LEAF, null, 11), 11));
    assertEquals(4, nextStatementNo(output(3, 11), 11));
    //All committed, but the report got lost: the last statement once more, which builds nothing and finalizes the task
    assertEquals(11, nextStatementNo(output(11, 11), 11));
  }

  @Test
  void readsTheTaskOutputOfTheTaskFunctionAndKeepsTheTaskInput() throws Exception {
    //The output as perform_statement_task() builds it
    TaskPayload output = XyzSerializable.deserialize("{\"leaf\": \"" + LEAF + "\", \"type\": \"LeafIndexOutput\", \"total\": 11, "
        + "\"progress\": {\"endI\": 1}}", TaskPayload.class);
    assertEquals(output(1, 11), output);

    LeafIndexInput input = new LeafIndexInput(LEAF, 3, Map.of("p", "string"));
    assertEquals(input, XyzSerializable.deserialize(input.serialize(), TaskPayload.class));
  }

  @Test
  void aTaskIsFinalizedAfterItsLastStatement() {
    BuildHashedHeadIndexes step = new BuildHashedHeadIndexes();
    assertFalse(step.isTaskFinalized(1, output(10, 11)));
    assertTrue(step.isTaskFinalized(1, output(11, 11)));
    assertFalse(step.isTaskFinalized(1, new LeafIndexOutput(LEAF, null, 11)));
  }

  @Test
  void onlyTheStatementOfTheUniqueIndexReportsDuplicateIds() {
    List<String> statements = leafStatements("xyz", LEAF, Map.of("p", "string"));
    assertTrue(statements.get(0).startsWith("CREATE UNIQUE INDEX IF NOT EXISTS \"" + LEAF + "_unique\""), statements.get(0));
    LeafIndexInput input = new LeafIndexInput(LEAF, 3, Map.of("p", "string"));
    assertEquals(LEAF, uniqueLeaf(input, 1));
    for (int statementNo = 2; statementNo <= statements.size(); statementNo++)
      assertNull(uniqueLeaf(input, statementNo), "statement " + statementNo);
  }

  @Test
  void onlyADuplicateIdIsFatal() {
    BuildHashedHeadIndexes step = new BuildHashedHeadIndexes();
    step.getStatus().setErrorCode("XYZ54");
    assertFalse(step.isRetryableAsyncFailure());
    for (String code : new String[]{"23505", "57014", "08006", null}) {
      step.getStatus().setErrorCode(code);
      assertTrue(step.isRetryableAsyncFailure(), "error code " + code);
    }
  }

  @Test
  void allLeavesStartAtOnce() {
    assertEquals(16, new BuildHashedHeadIndexes().getCurrentMaxThreadCount(0));
  }

  @Test
  void findsTheFailingLeafInTheMessage() {
    assertEquals(LEAVES.get(3), failingLeaf("Duplicate ids in leaf " + LEAVES.get(3) + ": Key (id, next_version)=(a, 1) is duplicated.",
        LEAVES));
    assertEquals(LEAVES.get(13), failingLeaf("Duplicate ids in leaf " + LEAVES.get(13) + ": Key ...", LEAVES));
    assertEquals(LEAVES.get(1), failingLeaf("Duplicate ids in leaf " + LEAVES.get(1) + ": Key ...", LEAVES));
    assertNull(failingLeaf("canceling statement due to user request", LEAVES));
    assertNull(failingLeaf(null, LEAVES));
  }

  @Test
  void claimsTheAcusOfAllIndexesAtOnce() {
    List<OnDemandIndex> onDemandIndexes = List.of(new OnDemandIndex().withPropertyPath("a"),
        new OnDemandIndex().withPropertyPath("b"));
    assertEquals(22 + 2 * 2.5, neededAcus(5L * 1024 * GIB, onDemandIndexes), 1e-9);
    assertEquals(2.2 + 2 * 0.25, neededAcus(20 * GIB, onDemandIndexes), 1e-9);
  }

  @Test
  void theMessageListsTheDuplicateIds() {
    assertEquals("Duplicate ids in leaf " + LEAF + ": 3 ids occur more than once. First 3 in byte order: [\"a\\\"b\",\"c'd\",\"e,f\"]. "
        + "Other leaves may hold further duplicates, which are not listed.", duplicateIdsMessage(LEAF, 3, List.of("a\"b", "c'd", "e,f")));
    assertEquals("Duplicate ids in leaf " + LEAF + ": the list of duplicate ids is missing (57014). "
            + "Key (id, next_version)=(a'b, 1) is duplicated.",
        missingDuplicateIdsMessage(LEAF, "57014", "Duplicate ids in leaf " + LEAF + ": Key (id, next_version)=(a'b, 1) is duplicated."));
  }

  @Test
  void everyStatementRunsWithTheSessionSettings() {
    HashedHeadIndexQueryBuilder queryBuilder = new HashedHeadIndexQueryBuilder(new Space().withId("space"), null, "step", "xyz", ROOT,
        null);
    LeafIndexInput input = new LeafIndexInput(LEAF, 3, Map.of());
    List<String> statements = leafStatements("xyz", LEAF, Map.of());

    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = null;
    Config.instance.CREATE_INDEX_MAX_PARALLEL_MAINTENANCE_WORKERS = null;
    for (int statementNo = 1; statementNo <= statements.size(); statementNo++) {
      String text = withoutContext(taskQuery(queryBuilder, input, statements, statementNo).text());
      assertTrue(text.startsWith("SET LOCAL maintenance_work_mem = '1GB';"), text);
      assertFalse(text.contains("max_parallel_maintenance_workers"), text);
      assertTrue(text.contains("SELECT perform_statement_task("), text);
    }

    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = "512MB";
    Config.instance.CREATE_INDEX_MAX_PARALLEL_MAINTENANCE_WORKERS = 2;
    SQLQuery query = taskQuery(queryBuilder, input, statements, 2);
    String text = withoutContext(query.text());
    assertTrue(text.startsWith("SET LOCAL maintenance_work_mem = '512MB';"), text);
    assertTrue(text.indexOf("SET LOCAL max_parallel_maintenance_workers = 2;") < text.indexOf("perform_statement_task"), text);
    assertEquals("step", query.getContext().get("stepId"), "The task function reads the job table from the context");
  }

  /**
   * @return The text after the labels of the query and the statement that sets its context, which the query starts with
   */
  private static String withoutContext(String text) {
    String withoutLabels = text.replaceFirst("^/\\*labels\\(.*?\\)\\*/ ", "");
    String withoutContext = withoutLabels.replaceFirst("^SELECT context\\(.*?::JSONB\\); ", "");
    assertNotEquals(withoutLabels, withoutContext, text);
    return withoutContext;
  }

  private static SQLQuery taskQuery(HashedHeadIndexQueryBuilder queryBuilder, LeafIndexInput input, List<String> statements,
      int statementNo) {
    return buildLeafTaskQuery(queryBuilder, 4, input, statements, statementNo, "{}", "arn", "region", "PERFORM 1;",
        Config.instance.CREATE_INDEX_MAX_PARALLEL_MAINTENANCE_WORKERS, leafMaintenanceWorkMem()).substitute();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void anInvalidMaintenanceWorkMemFailsRetryableBeforeAnyDatabaseCall(boolean resume) {
    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = "1GB; DROP";
    HeadLayoutStep step = new HeadLayoutStep(attachedHead());
    StepException e = assertThrows(StepException.class, () -> step.prepareExecution(resume));
    assertTrue(e.isRetryable());
    assertEquals(0, step.headLayoutReads);

    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = "512MB";
    assertDoesNotThrow(() -> step.prepareExecution(resume));
    assertEquals(1, step.headLayoutReads);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aTransientErrorOfTheLayoutReadFailsRetryable(boolean resume) {
    HeadLayoutStep step = new HeadLayoutStep(null);
    step.failure = new SQLException("connection lost", "08006");
    assertTrue(assertThrows(StepException.class, () -> step.prepareExecution(resume)).isRetryable());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void aSpaceWithoutDetachedHashedHeadFailsNotRetryable(boolean resume) {
    for (HeadLayout layout : List.of(new HeadLayout(false, false, false, 0, List.of()), new HeadLayout(true, false, false, 0, List.of()))) {
      HeadLayoutStep step = new HeadLayoutStep(layout);
      assertFalse(assertThrows(StepException.class, () -> step.prepareExecution(resume)).isRetryable(), layout.toString());
    }
  }

  private static HeadLayout attachedHead() {
    return new HeadLayout(true, true, true, 16, LEAVES);
  }

  private static LeafIndexOutput output(long endI, int total) {
    return new LeafIndexOutput(LEAF, new LeafIndexProgress(endI), total);
  }

  /**
   * Reads the head layout from a seam instead of the database.
   */
  private static class HeadLayoutStep extends BuildHashedHeadIndexes {
    private final HeadLayout layout;
    private SQLException failure;
    int headLayoutReads;

    HeadLayoutStep(HeadLayout layout) {
      this.layout = layout;
      withSpaceId("space");
    }

    @Override
    protected HeadLayout readHeadLayout() throws SQLException {
      headLayoutReads++;
      if (failure != null)
        throw failure;
      return layout;
    }
  }
}

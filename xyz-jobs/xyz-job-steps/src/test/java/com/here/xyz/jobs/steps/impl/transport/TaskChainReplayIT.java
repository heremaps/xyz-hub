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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ImportInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.steps.outputs.FeatureStatistics;
import com.here.xyz.util.db.SQLQuery;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Runs the whole query chain of one import task, from the S3 file to the last batch, with an interruption and a restart, and compares
 * the result with a run without the interruption.
 *
 * <p>The chain is driven like the step drives it: the progress of a task query is stored by the statement of the step lambda and
 * starts the next one at {@code endI + 1} ({@code TaskedImportFilesToSpace.onTaskProgress}), and the task is finalized by the
 * progress with {@code tmpTableLoaded}. The interruption is either a lost progress (the task query committed, its report never
 * arrives) or a kill of the task query at its COMMIT, of phase 1 or of the second batch. The restart is a retry by the state check, a
 * resume, or a resume after a write into the target (which allocates a new target version). After the restart, the next task query
 * is decided as {@code TaskedImportFilesToSpace.buildTaskQuery} does it, from the output the restart restored.</p>
 *
 * <p>The reference run is the same task on a twin target without the interruption: the report of the last committed task query is
 * delivered, then the task is restarted in the same way. Both runs must end up with the same content and must have committed the same
 * task queries, i.e., no committed task query ran twice. The finalized tasks of both runs must count the same written features
 * (no batch counted twice, none missing), and a lost report which arrives late after the restart must be rejected.</p>
 *
 * <p>This simulates the step on SQL level, the step itself and its lambda are not involved. Needs postgres and localstack (S3).</p>
 */
class TaskChainReplayIT extends TaskReplayITBase {
  //About four features per batch, the second one is i = 5..8
  private static final double CHAIN_BATCH_SIZE_MB = 0.0005;
  private static final int MAX_TASK_QUERIES = 50;
  //The batch with the updates and deletions, whose progress gets lost at SECOND_BATCH
  private static final List<String> SECOND_BATCH_IDS = List.of("upd-1", "del-1", "never-existed", "upd-2");
  private static final List<String> THIRD_BATCH_IDS = List.of("new-5", "new-6", "new-7", "new-8");
  private static final List<String> LINES = lines();
  //What the import of LINES writes into the pre-state: new-1..8, upd-1 and upd-2, del-1; the deletion of never-existed is unchanged
  private static final String WRITTEN_COUNTS = "rows=12 inserted=8 updated=2 deleted=1 unchanged=1";

  enum Failure {
    //The task query committed, but its progress never arrives at the step
    LOST_PROGRESS,
    //The backend of the task query is terminated at its COMMIT
    KILL_BEFORE_COMMIT
  }

  enum Position {
    //Phase 1 (the S3 import into the temporary table)
    PHASE_1(0),
    //The second batch of phase 2
    SECOND_BATCH(2);

    //The position of the interrupted task query among all task queries of the task
    final int queryIndex;

    Position(int queryIndex) {
      this.queryIndex = queryIndex;
    }
  }

  /**
   * @param task The task of the run
   * @param targetVersion The target version the task was created with
   * @param restartedTargetVersion The target version the task continued with after the restart
   * @param reports The reports of all committed task queries
   * @param writtenCounts The counts of the statistics of the finalized task, see {@link #describeCounts(FeatureStatistics)}
   */
  private record ChainRun(ImportTask task, long targetVersion, long restartedTargetVersion, List<String> reports,
      String writtenCounts) {}

  private static List<String> lines() {
    //No features without ID: they get a random one in every run, so the two targets could not be compared by ID
    List<String> lines = new ArrayList<>();
    for (int i = 1; i <= 4; i++)
      lines.add(feature("new-" + i, "inserted", 40 + i));
    //The second batch: updates and deletions
    lines.add(feature("upd-1", "updated", 51));
    lines.add(deletedFeature("del-1"));
    lines.add(deletedFeature("never-existed"));
    lines.add(feature("upd-2", "updated", 52));
    for (int i = 5; i <= 8; i++)
      lines.add(feature("new-" + i, "inserted", 40 + i));
    return lines;
  }

  static Stream<Arguments> chains() {
    List<Arguments> chains = new ArrayList<>();
    for (Writer writer : List.of(Writer.EXPRESS, Writer.FEATURE_WRITER))
      for (boolean historyEnabled : new boolean[] {true, false})
        for (Failure failure : Failure.values())
          for (Position position : Position.values())
            for (Restart restart : Restart.values())
              chains.add(Arguments.of(writer, historyEnabled, failure, position, restart));
    return chains.stream();
  }

  @ParameterizedTest(name = "{0}, history={1}, {2} at {3}, {4}")
  @MethodSource("chains")
  void interruptedTaskEndsAsATaskWithoutLoss(Writer writer, boolean historyEnabled, Failure failure, Position position,
      Restart restart) throws Exception {
    String caseDescription = writer + ", history=" + historyEnabled + ", " + failure + " at " + position + ", " + restart;
    Target reference = createTarget(Layout.NON_COMPOSITE, historyEnabled);
    Target interrupted = createTarget(Layout.NON_COMPOSITE, historyEnabled);
    //The reference delivers the report of the last committed task query before it restarts
    int committedQueriesBeforeRestart = failure == Failure.LOST_PROGRESS ? position.queryIndex + 1 : position.queryIndex;
    ChainRun referenceRun = runChain(caseDescription, reference, writer, committedQueriesBeforeRestart, null, restart);
    ChainRun interruptedRun = runChain(caseDescription, interrupted, writer, position.queryIndex + 1, failure, restart);

    assertTrue(referenceRun.reports().size() > 4, caseDescription + ": the task must run more than four task queries, but ran "
        + referenceRun.reports());
    assertEquals(referenceRun.reports(), interruptedRun.reports(),
        caseDescription + ": the committed task queries differ from the ones of the run without loss.");
    assertTrue(interruptedRun.reports().get(2).startsWith("batch 5-8 "),
        caseDescription + ": the second batch must be the one with the updates and deletions, but was " + interruptedRun.reports());
    assertEquals(List.of(), failures(), caseDescription + ": a task query failed.");
    assertEquals(WRITTEN_COUNTS, referenceRun.writtenCounts(), caseDescription + ": unexpected counts of the run without loss.");
    assertEquals(referenceRun.writtenCounts(), interruptedRun.writtenCounts(),
        caseDescription + ": the counts of the written features differ from the ones of the run without loss.");

    List<String> differences = differences(comparableContent(reference), comparableContent(interrupted));
    assertTrue(differences.isEmpty(), caseDescription + ": the content after the interruption differs from the one without loss:\n  "
        + String.join("\n  ", differences));
    if (restart == Restart.RESUME_AFTER_WRITE && failure == Failure.LOST_PROGRESS && position == Position.SECOND_BATCH)
      assertCommittedBatchKeepsItsVersion(caseDescription, interruptedRun);
  }

  /**
   * Runs all task queries of one import task.
   *
   * @param queriesBeforeRestart The number of task queries before the restart (0: the restart happens before phase 1)
   * @param failure The interruption of the last of these task queries, {@code null} for none: then its report is delivered
   */
  private ChainRun runChain(String caseDescription, Target target, Writer writer, int queriesBeforeRestart, Failure failure,
      Restart restart) throws Exception {
    writePreState(target);
    ImportTask task = importTask(target, CHAIN_BATCH_SIZE_MB, writer);
    long targetVersion = allocateTargetVersion(task);
    //Creates the empty temporary table, as prepareTaskQuery() does before every start of the task
    stageInput(task, List.of());
    ImportInput input = uploadInputFile(LINES, targetVersion);
    createTaskTable(task, input);

    SQLQuery taskQuery = phase1Query(task, input);
    Report lostReport = null;
    for (int i = 0; i < queriesBeforeRestart; i++) {
      boolean interrupted = i == queriesBeforeRestart - 1 && failure != null;
      if (interrupted && failure == Failure.KILL_BEFORE_COMMIT) {
        killAtCommit(task, taskQuery);
        break;
      }
      Report report = runTaskQuery(taskQuery, 1).get(0);
      assertSentAfterCommit(report);
      if (interrupted) {
        //The data of the task query is committed, but its progress does not arrive before the restart
        lostReport = report;
        break;
      }
      ImportOutput output = report.importOutput();
      assertTrue(deliver(task, output), caseDescription + ": the step must accept the report " + report.taskOutput());
      assertFalse(finalizes(task, output), caseDescription + ": the task finished before the restart.");
      taskQuery = followUpQuery(task, output);
    }

    ImportInput restartedInput = restart(task, restart);
    if (lostReport != null)
      assertFalse(deliver(task, lostReport.importOutput()), caseDescription + ": the lost report, arriving after the restart, must be "
          + "rejected, as the restart restored its committed progress already.");
    taskQuery = nextTaskQuery(task, restartedInput).query();
    for (int i = 0; ; i++) {
      assertTrue(i < MAX_TASK_QUERIES, caseDescription + ": the task did not finish within " + MAX_TASK_QUERIES + " task queries.");
      Report report = runTaskQuery(taskQuery, 1).get(0);
      assertSentAfterCommit(report);
      ImportOutput output = report.importOutput();
      assertTrue(deliver(task, output), caseDescription + ": the step must accept the report " + report.taskOutput());
      if (finalizes(task, output))
        break;
      taskQuery = followUpQuery(task, output);
    }
    assertTrue(finalized(task), caseDescription + ": the task must be finalized.");
    return new ChainRun(task, targetVersion, restartedInput.targetVersion(), describeReports(task), describeCounts(statistics(task)));
  }

  /**
   * After the progress of the second batch got lost and a write allocated a new target version, the committed second batch keeps its
   * version and is not written again at the new one, the write of the hub stays as it is, and the rest is imported at the new version.
   */
  private void assertCommittedBatchKeepsItsVersion(String caseDescription, ChainRun run) throws Exception {
    String table = qualified(run.task().target().table());
    long newVersion = run.restartedTargetVersion();
    assertTrue(newVersion > run.targetVersion(), caseDescription + ": the write must have allocated a new target version.");
    for (String id : SECOND_BATCH_IDS)
      assertEquals(List.of(), queryStrings("SELECT id || ' ' || operation FROM " + table + " WHERE id = '" + id + "' AND version >= "
          + newVersion), caseDescription + ": the committed batch must not be written again at the new version, feature " + id);
    for (String id : List.of("upd-1", "upd-2"))
      assertEquals(List.of(String.valueOf(run.targetVersion())), queryStrings("SELECT version FROM " + table + " WHERE id = '" + id
          + "' AND next_version = " + MAX_BIGINT), caseDescription + ": " + id + " must keep the version of the committed batch.");
    assertEquals(List.of(HUB_AUTHOR + " " + (run.targetVersion() + 1)), queryStrings("SELECT author || ' ' || version FROM " + table
        + " WHERE id = '" + HUB_WRITE_ID + "'"), caseDescription + ": the write of the hub must stay as it is.");
    for (String id : THIRD_BATCH_IDS)
      assertEquals(List.of(String.valueOf(newVersion)), queryStrings("SELECT version FROM " + table + " WHERE id = '" + id
          + "' AND next_version = " + MAX_BIGINT), caseDescription + ": " + id + " must be imported at the new version.");
  }

  /**
   * The content of a target without what depends on the run: the timestamps of the namespace, the row number {@code i} and the
   * table names.
   */
  private Snapshot comparableContent(Target target) throws Exception {
    Snapshot snapshot = snapshot(List.of(target.table()), List.of());
    Map<String, Map<String, Object>> rows = new LinkedHashMap<>();
    for (Entry<String, Map<String, Object>> row : snapshot.tables().get(target.table()).entrySet()) {
      Map<String, Object> comparableRow = new LinkedHashMap<>(row.getValue());
      comparableRow.remove("i");
      JsonNode jsondata = ((JsonNode) comparableRow.get("jsondata")).deepCopy();
      JsonNode namespace = jsondata.path("properties").path("@ns:com:here:xyz");
      if (namespace instanceof ObjectNode namespaceObject)
        namespaceObject.remove(List.of("createdAt", "updatedAt"));
      comparableRow.put("jsondata", jsondata);
      rows.put(row.getKey(), comparableRow);
    }
    return new Snapshot(Map.of("target", rows), Map.of("version sequence", snapshot.sequences().get(target.table() + "_version_seq")),
        List.of(), List.of());
  }
}

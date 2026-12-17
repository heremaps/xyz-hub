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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput.WrittenFeatures;
import com.here.xyz.jobs.steps.impl.transport.tools.ExportQueryBuilder;
import com.here.xyz.jobs.steps.outputs.DownloadUrl;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.util.db.SQLQuery;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Checks that {@code report_task_progress()} reports the progress of a task only after the COMMIT of the task transaction, for all
 * kinds of callers: the reader-side steps (Count, Export), which store no committed progress, and the writer-side imports, which
 * store it in the same transaction ({@code committed_output}), with the counts of what their batches have written summed up.
 *
 * <p>The task queries are started with {@code asyncify()} like the steps start them, the lambda call ({@code send_task_progress}) is
 * replaced by the stub of {@link TaskReplayITBase}. Needs postgres and localstack (S3).</p>
 */
class DeferredTaskProgressIT extends TaskReplayITBase {
  //Contains a single quote, so that the report also checks the quoting of the deferred query
  private static final String QUOTING_STEP_PAYLOAD = "{\"step\":{\"description\":\"it's quoted\"}}";

  /**
   * The task query of CountSpace (buildCountSpaceQuery()), run in a read-only transaction as on the reader: one report with the
   * request body of the step lambda, and nothing written.
   */
  @Test
  void countReportsAfterTheCommitAndWritesNothing() throws Exception {
    ImportTask jobTableOwner = importTask(createTarget(Layout.NON_COMPOSITE, false), BATCH_SIZE_MB, Writer.FEATURE_WRITER);
    createTaskTable(jobTableOwner, committedFileInput(List.of(), 2));

    SQLQuery countQuery = new SQLQuery("""
          SET TRANSACTION READ ONLY;
          with idata as ( ${{contentQuery}} )
          select report_task_progress(
             #{lambda_function_arn},
             #{lambda_region},
             #{step_payload}::JSON->'step',
             #{taskId},
             jsonb_build_object(
                 'bytes', 0,
                 'rows', c.nr_features,
                 'files', 0,
                 'type', 'ExportOutput'
             )) from idata c
        """)
        .withNamedParameter("taskId", TASK_ID)
        .withNamedParameter("step_payload", QUOTING_STEP_PAYLOAD)
        .withNamedParameter("lambda_function_arn", LAMBDA_ARN)
        .withNamedParameter("lambda_region", LAMBDA_REGION)
        .withQueryFragment("contentQuery", "SELECT 3 AS nr_features");

    Report report = runTaskQuery(countQuery, 1).get(0);
    assertEquals(MAPPER.readTree("""
        {"type": "UPDATE_CALLBACK", "step": {"description": "it's quoted"}, "processUpdate": {"type": "SpaceBasedTaskUpdate",
          "taskId": 1, "taskOutput": {"bytes": 0, "rows": 3, "files": 0, "type": "ExportOutput"}}}"""), report.requestBody());
    assertEquals(LAMBDA_ARN, report.lambdaFunctionArn());
    assertEquals(LAMBDA_REGION, report.lambdaRegion());
    assertEquals(List.of(), failures());
    assertNull(committedOutput(jobTableOwner), "A reader-side task must not store a committed progress.");
    assertNull(storedOutput(jobTableOwner), "Only the step lambda stores the reported progress.");
  }

  /**
   * The task query of ExportSpaceToFiles (export_to_s3_perform()), exporting a small space to S3 in a read-only transaction as on the
   * reader: one report with the export statistics.
   */
  @Test
  void exportReportsAfterTheCommit() throws Exception {
    Target target = createTarget(Layout.NON_COMPOSITE, false);
    writePreState(target);
    String stepId = nextName("step");
    ExportQueryBuilder queryBuilder = new ExportQueryBuilder(target.space(), target.context(), stepId, schema, target.table(), null);
    usesS3();
    DownloadUrl downloadUrl = new DownloadUrl().withS3Bucket(Config.instance.JOBS_S3_BUCKET)
        .withS3Key(s3Prefix() + "/" + nextName("export") + ".geojson");
    SQLQuery exportQuery = queryBuilder.buildExportToS3PluginQuery(TASK_ID, downloadUrl, S3Client.getInstance().region(), STEP_PAYLOAD,
        LAMBDA_ARN, LAMBDA_REGION, "SELECT jsondata, geo FROM " + qualified(target.table()), failureCallback());

    //The step runs the query asynchronously, so its parameters get inlined
    String exportText = exportQuery.withAsync(true).substitute().text();
    Report report = runTaskQuery(new SQLQuery("SET TRANSACTION READ ONLY; " + exportText), 1).get(0);
    assertEquals(List.of(), failures());
    JsonNode output = report.taskOutput();
    assertEquals("ExportOutput", output.path("type").asText(), "Unexpected report " + output);
    assertEquals(4, output.path("rows").asLong(), "Unexpected report " + output);
    assertTrue(output.path("bytes").asLong() > 0, "Unexpected report " + output);
    assertEquals(stepId, report.stepId(), "The report must be sent with the context of the task query.");
    assertNull(report.seenCommittedOutput(), "The export has no job table of its own here.");
  }

  /**
   * A task function whose work fails after it registered the report: its EXCEPTION block rolls the work back, including the
   * registration, and runs the failure callback. No report is sent.
   */
  @Test
  void noReportAfterARollbackOfTheExceptionBlock() throws Exception {
    runTaskQuery(new SQLQuery("""
        DO $do$
        BEGIN
          PERFORM report_task_progress(#{lambdaFunctionArn}, #{lambdaRegion}, '{}'::JSON, 1, '{"type": "ExportOutput"}'::JSONB);
          RAISE EXCEPTION 'Failure after the report' USING ERRCODE = 'XYZ99';
        EXCEPTION WHEN OTHERS THEN
          INSERT INTO ${schema}.task_failures(task_id, sql_state, message) VALUES (1, SQLSTATE, SQLERRM);
        END
        $do$;
        """)
        .withVariable("schema", schema)
        .withNamedParameter("lambdaFunctionArn", LAMBDA_ARN)
        .withNamedParameter("lambdaRegion", LAMBDA_REGION), 0);
    assertEquals(List.of("XYZ99: Failure after the report"), failures());
  }

  /**
   * A task query which fails after it registered the report, without an EXCEPTION block: the transaction rolls back and no report is
   * sent.
   */
  @Test
  void noReportAfterARollbackOfTheTransaction() throws Exception {
    runTaskQuery(new SQLQuery("""
        SELECT report_task_progress(#{lambdaFunctionArn}, #{lambdaRegion}, '{}'::JSON, 1, '{"type": "ExportOutput"}'::JSONB);
        SELECT 1 / 0;
        """)
        .withNamedParameter("lambdaFunctionArn", LAMBDA_ARN)
        .withNamedParameter("lambdaRegion", LAMBDA_REGION), 0);
  }

  /**
   * The committed progress of a writer-side import (store_committed_output() before report_task_progress(), with the job table
   * resolved from the query context): merged into {@code committed_output} in the task transaction, never moving backwards, never
   * for a finalized task. Every call reports its output, whether it was stored or not.
   */
  @Test
  void committedProgressIsMergedAndNeverMovesBackwards() throws Exception {
    ImportTask task = importTask(createTarget(Layout.NON_COMPOSITE, false), BATCH_SIZE_MB, Writer.FEATURE_WRITER);
    createTaskTable(task, committedFileInput(List.of(), 2));
    String phase1 = """
        {"importStatistics": "4 rows imported", "fileBytes": 100, "targetVersion": 2, "type": "ImportOutput"}""";

    storeAndReport(task, phase1);
    assertEquals(MAPPER.readTree(phase1), committedOutput(task), "The output of phase 1 must be stored.");

    storeAndReport(task, batch(1, 4, 7));
    assertEquals(MAPPER.readTree("""
        {"importStatistics": "4 rows imported", "fileBytes": 100, "targetVersion": 2, "type": "ImportOutput",
          "progress": {"type": "ImportOutput$ImportProgress", "tmpTableLoaded": false, "startI": 1, "endI": 4}, "rows": 7}"""),
        committedOutput(task), "The progress of the batch must be merged into the output of phase 1.");
    JsonNode afterBatch = committedOutput(task);

    storeAndReport(task, batch(1, 2, 3));
    assertEquals(afterBatch, committedOutput(task), "A lower endI must not be stored.");

    storeAndReport(task, """
        {"progress": {"type": "ImportOutput$ImportProgress", "tmpTableLoaded": true}, "type": "ImportOutput"}""");
    assertEquals(afterBatch, committedOutput(task), "A progress without endI must not replace a stored endI.");

    storeAndReport(task, batch(1, 4, 8));
    assertEquals(8, committedOutput(task).path("rows").asLong(), "The same endI must be stored again.");

    execute("UPDATE " + qualified(task.jobTable()) + " SET finalized = true WHERE task_id = " + TASK_ID);
    JsonNode beforeFinalized = committedOutput(task);
    storeAndReport(task, batch(5, 8, 4));
    assertEquals(beforeFinalized, committedOutput(task), "The progress of a finalized task must not be stored.");

    assertEquals(6, reports(task).size(), "Every call must report its output.");
    assertEquals(List.of(), failures());
  }

  /**
   * The counts of what the batches have written ({@code written}) are summed up in {@code committed_output}, like the step lambda sums
   * them up in {@code task_output} (ImportQueryBuilder.buildTaskOutputMergeExpression()), so that a restore from
   * {@code committed_output} keeps the counts of all committed batches. A batch without counts adds nothing, and neither do the
   * reports which are not stored (a lower endI, the final report). A batch stored again with the same endI (two queries of the task
   * wrote the same batch) is counted once.
   */
  @Test
  void committedWrittenCountsAreSummedUpLikeTheStepSumsThem() throws Exception {
    ImportTask task = importTask(createTarget(Layout.NON_COMPOSITE, false), BATCH_SIZE_MB, Writer.FEATURE_WRITER);
    createTaskTable(task, committedFileInput(List.of(), 2));
    List<String> outputs = List.of(
        """
            {"importStatistics": "11 rows imported", "fileBytes": 100, "targetVersion": 2, "type": "ImportOutput"}""",
        batch(1, 3, 3, written(2, 1, 0, 3)),
        //A batch which did not count what it has written
        batch(4, 5, 2),
        batch(6, 9, 4, written(0, 1, 2, 4)),
        //Blank lines of the file
        batch(10, 11, 0, written(0, 0, 0, 2)),
        //The same batch again
        batch(10, 11, 0, written(0, 0, 0, 2)),
        batch(2, 3, 2, written(100, 100, 100, 2)),
        """
            {"progress": {"type": "ImportOutput$ImportProgress", "tmpTableLoaded": true}, "type": "ImportOutput"}""");
    //As the import task functions and the step do it: store and report in the task transaction, then the step merges the report
    for (String output : outputs) {
      storeAndReport(task, output);
      deliver(task, XyzSerializable.deserialize(output, ImportOutput.class));
    }

    assertEquals(MAPPER.readTree("""
        {"inserted": 2, "updated": 2, "deleted": 2, "rows": 9}"""), committedOutput(task).path("written"),
        "The committed output must sum up the counts of the stored batches.");
    assertTrue(finalized(task), "The final report must finalize the task.");
    assertEquals(new WrittenFeatures(2, 2, 2, 9), storedOutput(task).written(),
        "The step must sum up the same counts as the committed output.");
    assertEquals(List.of(), failures());
  }

  private static String written(long inserted, long updated, long deleted, long rows) {
    return """
        {"inserted": %d, "updated": %d, "deleted": %d, "rows": %d}""".formatted(inserted, updated, deleted, rows);
  }

  private static String batch(long startI, long endI, long rows, String written) {
    return """
        {"progress": {"type": "ImportOutput$ImportProgress", "tmpTableLoaded": false, "startI": %d, "endI": %d}, "rows": %d,
          "written": %s, "targetVersion": 2, "type": "ImportOutput"}""".formatted(startI, endI, rows, written);
  }

  private static String batch(long startI, long endI, long rows) {
    return """
        {"progress": {"type": "ImportOutput$ImportProgress", "tmpTableLoaded": false, "startI": %d, "endI": %d}, "rows": %d,
          "targetVersion": 2, "type": "ImportOutput"}""".formatted(startI, endI, rows);
  }

  //As the import task functions do it: both in the task transaction, with the query context of the import task queries
  private void storeAndReport(ImportTask task, String taskOutput) throws Exception {
    Report report = runTaskQuery(new SQLQuery("SELECT store_committed_output(#{taskId}, #{taskOutput}::JSONB); "
        + "SELECT report_task_progress(#{lambdaFunctionArn}, #{lambdaRegion}, '{}'::JSON, #{taskId}, #{taskOutput}::JSONB)")
        .withContext(Map.of("schema", schema, "stepId", task.stepId()))
        .withNamedParameter("lambdaFunctionArn", LAMBDA_ARN)
        .withNamedParameter("lambdaRegion", LAMBDA_REGION)
        .withNamedParameter("taskId", TASK_ID)
        .withNamedParameter("taskOutput", taskOutput), 1).get(0);
    assertEquals(MAPPER.readTree(taskOutput), report.taskOutput(), "The report must carry the given output.");
    assertEquals(committedOutput(task), report.seenCommittedOutput(), "The report must be sent after the COMMIT.");
  }
}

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

import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart.Kind.IMPORT_BATCH;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart.Kind.IMPORT_FILE;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart.Kind.RESEND_COMMITTED_OUTPUT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ImportInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.util.S3Client;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.postgresql.util.PSQLException;

/**
 * Interrupts phase 1 of a tasked import ({@code perform_import_from_s3_task}, the import of one S3 file) by a lost progress or by a
 * kill at its COMMIT and restarts the task by a retry or a resume. A committed import of the file must not run again, and an import
 * which was killed before its COMMIT must run once more.
 *
 * <p>Importing a committed file a second time is not idempotent for an import into an empty layer: features with an ID violate the
 * primary key, features without ID are inserted twice.</p>
 *
 * <p>Needs postgres and localstack (S3), but no step lambda.</p>
 */
class ImportFromS3TaskReplayIT extends TaskReplayITBase {
  //A row of the row format: POINT Z (8.5 50.5 0) in hex EWKB, file 1, row 1
  private static final String ROW = "a1\t{\"id\": \"a1\", \"type\": \"Feature\"}\t"
      + "01010000a0e6100000000000000000214000000000004049400000000000000000\t16777217";
  private static final List<String> TEMPORARY_TABLE_FILE = List.of(feature("new-1", "inserted", 11),
      feature(null, "inserted without id", 12), feature("upd-1", "updated", 13), deletedFeature("del-1"));

  /**
   * The files of an import into an empty layer.
   */
  enum EmptyLayerFile {
    WITH_IDS(List.of(feature("new-1", "inserted", 11), feature("new-2", "inserted", 12), deletedFeature("del-1"),
        feature(null, "inserted without id", 13))),
    WITHOUT_IDS(List.of(feature(null, "inserted without id", 11), feature(null, "inserted without id", 12)));

    final List<String> lines;

    EmptyLayerFile(List<String> lines) {
      this.lines = lines;
    }
  }

  static Stream<Arguments> emptyLayerFiles() {
    List<Arguments> arguments = new ArrayList<>();
    for (EmptyLayerFile file : EmptyLayerFile.values())
      for (Restart restart : List.of(Restart.RETRY, Restart.RESUME))
        arguments.add(Arguments.of(file, restart));
    return arguments.stream();
  }

  /**
   * An import into a non-empty layer loads the file into the temporary table of the task ({@code replace_target_contents = true}).
   * After its progress got lost, the restart continues with the first batch of phase 2. The temporary table contains the rows of the
   * file exactly once, numbered from 1 in the order of the file.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(value = Restart.class, names = {"RETRY", "RESUME"})
  void lostProgressOfTheImportIntoTheTemporaryTableContinuesWithPhase2(Restart restart) throws Exception {
    Target target = createTarget(Layout.NON_COMPOSITE, true);
    writePreState(target);
    ImportTask task = importTask(target, BATCH_SIZE_MB, Writer.FEATURE_WRITER);
    long targetVersion = allocateTargetVersion(task);
    String stagingTable = stageInput(task, List.of());
    ImportInput input = uploadInputFile(TEMPORARY_TABLE_FILE, targetVersion);
    createTaskTable(task, input);

    Report report = runTaskQuery(phase1Query(task, input), 1).get(0);
    assertSentAfterCommit(report);
    assertEquals(List.of(), failures(), "The import of the file failed.");

    //The progress of phase 1 gets lost: the step never stores it
    TaskStart start = nextTaskQuery(task, restart(task, restart)).start();
    assertEquals(new TaskStart(IMPORT_BATCH, 1), start, "The restart must continue with phase 2.");
    assertEquals(report.importOutput(), storedOutput(task), "The restart must start from the committed output of phase 1.");
    assertFileIsStagedOnce(stagingTable);
    assertEquals(1, reports(task).size(), "Phase 1 must have run once.");
  }

  /**
   * The same import as {@link #lostProgressOfTheImportIntoTheTemporaryTableContinuesWithPhase2(Restart)}, but killed at its COMMIT:
   * nothing is committed and nothing reported, so the restart imports the file again.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(value = Restart.class, names = {"RETRY", "RESUME"})
  void killedImportIntoTheTemporaryTableIsImportedAgain(Restart restart) throws Exception {
    Target target = createTarget(Layout.NON_COMPOSITE, true);
    writePreState(target);
    ImportTask task = importTask(target, BATCH_SIZE_MB, Writer.FEATURE_WRITER);
    long targetVersion = allocateTargetVersion(task);
    String stagingTable = stageInput(task, List.of());
    ImportInput input = uploadInputFile(TEMPORARY_TABLE_FILE, targetVersion);
    createTaskTable(task, input);

    killAtCommit(task, phase1Query(task, input));
    assertEquals(Map.of(), stagingRows(stagingTable), "The killed import must not leave rows in the temporary table.");
    assertNull(committedOutput(task), "The killed import must not leave a committed progress.");

    NextQuery next = nextTaskQuery(task, restart(task, restart));
    assertEquals(new TaskStart(IMPORT_FILE, 1), next.start(), "The restart must import the file again.");
    assertSentAfterCommit(runTaskQuery(next.query(), 1).get(0));
    assertEquals(List.of(), failures(), "The import of the file failed.");
    assertFileIsStagedOnce(stagingTable);
    assertEquals(1, reports(task).size(), "Only the committed import must have reported its progress.");
  }

  /**
   * An import into an empty layer loads the file directly into the space table ({@code replace_target_contents = false}), whose
   * insert trigger writes the features at the target version. After its progress got lost, the restart only reports the committed
   * output again, which finalizes the task. The finalization adds nothing to that output, so the statistics count the rows of the
   * file once as inserted, and the lost report, arriving late, is rejected.
   */
  @ParameterizedTest(name = "{0}, {1}")
  @MethodSource("emptyLayerFiles")
  void lostProgressOfTheImportIntoAnEmptyLayerIsOnlyReportedAgain(EmptyLayerFile file, Restart restart) throws Exception {
    Target target = createTarget(Layout.NON_COMPOSITE, true);
    ImportTask task = importTask(target, BATCH_SIZE_MB, Writer.EMPTY_LAYER);
    long targetVersion = allocateTargetVersion(task);
    createEmptyLayerTrigger(task, targetVersion);
    ImportInput input = uploadInputFile(file.lines, targetVersion);
    createTaskTable(task, input);

    Report report = runTaskQuery(phase1Query(task, input), 1).get(0);
    assertSentAfterCommit(report);
    assertEquals(List.of(), failures(), "The import of the file failed.");
    Snapshot committed = snapshot(target.tables(), List.of());

    //The progress gets lost: the step never stores it
    NextQuery next = nextTaskQuery(task, restart(task, restart));
    assertEquals(RESEND_COMMITTED_OUTPUT, next.start().kind(), "The restart must not import the file again.");
    //A re-import within the same millisecond would hide changed timestamps
    Thread.sleep(10);
    Report reportedAgain = runTaskQuery(next.query(), 1).get(0);
    assertSentAfterCommit(reportedAgain);

    List<String> differences = differences(committed, snapshot(target.tables(), List.of()));
    assertTrue(differences.isEmpty(), "The restart changed the target:\n  " + String.join("\n  ", differences));
    ImportOutput committedOutput = XyzSerializable.deserialize(committedOutput(task).toString(), ImportOutput.class);
    assertEquals(committedOutput, reportedAgain.importOutput(), "The restart must report the committed output.");
    assertEquals(report.importOutput(), reportedAgain.importOutput(), "The restart must report the output of the import.");
    assertTrue(deliver(task, reportedAgain.importOutput()), "The step must accept the report.");
    assertTrue(finalized(task), "The report must finalize the task.");
    assertEquals(report.importOutput(), storedOutput(task), "The finalized task must have the output of the import.");
    long rows = report.importOutput().extractRowCount();
    assertTrue(rows > 0, "The import must report its rows: " + report.taskOutput());
    assertEquals("rows=" + rows + " inserted=" + rows + " updated=0 deleted=0 unchanged=0", describeCounts(statistics(task)),
        "The rows of the file must be counted once.");
    assertFalse(deliver(task, report.importOutput()), "The lost report, arriving late, must be rejected.");
    assertEquals(report.importOutput(), storedOutput(task), "The late report must not change the output of the finalized task.");
  }

  /**
   * The same import as {@link #lostProgressOfTheImportIntoAnEmptyLayerIsOnlyReportedAgain(EmptyLayerFile, Restart)}, but killed at
   * its COMMIT: the layer stays empty, so the restart imports the file again, and each feature ends up exactly once at the target
   * version.
   */
  @ParameterizedTest(name = "{0}")
  @EnumSource(value = Restart.class, names = {"RETRY", "RESUME"})
  void killedImportIntoAnEmptyLayerIsImportedOnce(Restart restart) throws Exception {
    Target target = createTarget(Layout.NON_COMPOSITE, true);
    ImportTask task = importTask(target, BATCH_SIZE_MB, Writer.EMPTY_LAYER);
    long targetVersion = allocateTargetVersion(task);
    createEmptyLayerTrigger(task, targetVersion);
    List<String> lines = List.of(feature("new-1", "inserted", 11), feature("new-2", "inserted", 12),
        feature(null, "inserted without id", 13));
    ImportInput input = uploadInputFile(lines, targetVersion);
    createTaskTable(task, input);

    killAtCommit(task, phase1Query(task, input));
    assertEquals(0, queryLong("SELECT count(*) FROM " + qualified(target.table())), "The killed import must not leave features.");
    assertNull(committedOutput(task), "The killed import must not leave a committed progress.");

    NextQuery next = nextTaskQuery(task, restart(task, restart));
    assertEquals(new TaskStart(IMPORT_FILE, 1), next.start(), "The restart must import the file again.");
    assertSentAfterCommit(runTaskQuery(next.query(), 1).get(0));
    assertEquals(List.of(), failures(), "The import of the file failed.");

    List<String> rows = queryStrings("SELECT CASE WHEN id LIKE 'new-%' THEN id ELSE '<random id>' END || ' at version ' || version "
        + "FROM " + qualified(target.table())).stream().sorted().toList();
    assertEquals(List.of("<random id> at version " + targetVersion, "new-1 at version " + targetVersion,
        "new-2 at version " + targetVersion), rows, "Each feature of the file must have been imported once.");
    assertEquals(1, reports(task).size(), "Only the committed import must have reported its progress.");
  }

  /**
   * The row format loads the four columns of final rows with the text format of COPY, {@code \\N} being NULL.
   */
  @Test
  void importsTheFourColumnsOfARowFile() throws Exception {
    String table = createRowsTable();
    String key = uploadRowFile(ROW + "\n" + "a2\t{\"id\": \"a2\", \"type\": \"Feature\"}\t\\N\t16777218\n");

    execute(importRowFileStatement(table, key));

    assertEquals(List.of("a1 16777217 POINT Z (8.5 50.5 0)", "a2 16777218 null"), queryStrings("SELECT id || ' ' || i || ' ' "
        + "|| COALESCE(ST_AsText(geo), 'null') FROM " + qualified(table) + " ORDER BY i"));
  }

  /**
   * A row file never changes, so a row which the COPY rejects for its content fails at once with the object key, without the
   * retries the other formats make for these states.
   */
  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', value = {
      "22P04|a1\t{}\t\\N\t16777217\textra",
      "22P02|a1\t{}\t\\N\tnot-a-number"})
  void contentErrorOfTheRowFormatFailsAtOnceWithTheObjectKey(String sqlState, String line) throws Exception {
    String table = createRowsTable();
    String key = uploadRowFile(line + "\n");

    SQLException error = assertThrows(SQLException.class, () -> execute(importRowFileStatement(table, key)));

    assertEquals(sqlState, error.getSQLState());
    String message = ((PSQLException) error).getServerErrorMessage().getMessage();
    assertTrue(message.startsWith("Import of " + key + " failed: "), message);
    assertFalse(message.contains("attempts"), "The row file must not have been retried: " + message);
  }

  private String createRowsTable() throws SQLException {
    String table = nextName("rows");
    execute("CREATE TABLE " + qualified(table) + " (id TEXT NOT NULL, jsondata JSONB, geo geometry(GeometryZ, 4326), i BIGINT)");
    return table;
  }

  private String uploadRowFile(String content) throws Exception {
    String s3Key = s3Prefix() + "/" + nextName("rows") + "/rows-00000000001.tsv";
    usesS3();
    uploadFileToS3(s3Key, S3ContentType.TEXT_CSV, content.getBytes(UTF_8), false);
    return s3Key;
  }

  private String importRowFileStatement(String table, String s3Key) {
    return "SELECT execute_import_from_s3('" + schema + "', '" + qualified(table) + "'::REGCLASS, 'ROWS_JSONB_V1', '"
        + Config.instance.JOBS_S3_BUCKET + "', '" + s3Key + "', '" + S3Client.getInstance().region() + "')";
  }

  /**
   * As ensureDbResources() of the step does for an import into an empty layer.
   */
  private void createEmptyLayerTrigger(ImportTask task, long targetVersion) throws Exception {
    execute(task.queryBuilder().buildCreateImportTriggerForEmptyLayers(AUTHOR, targetVersion, false).substitute().text());
  }

  private void assertFileIsStagedOnce(String stagingTable) throws Exception {
    List<String> expectedRows = new ArrayList<>();
    for (int i = 0; i < TEMPORARY_TABLE_FILE.size(); i++)
      expectedRows.add((i + 1) + ":" + TEMPORARY_TABLE_FILE.get(i));
    List<String> actualRows = new ArrayList<>();
    for (Map<String, Object> row : stagingRows(stagingTable).values())
      actualRows.add(row.get("i") + ":" + row.get("jsondata"));
    assertEquals(expectedRows, actualRows, "The temporary table must contain the file exactly once, with i = 1..n.");
  }
}

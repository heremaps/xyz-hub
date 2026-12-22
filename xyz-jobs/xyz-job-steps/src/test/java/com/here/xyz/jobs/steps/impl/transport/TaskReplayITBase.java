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

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.EXTENSION;
import static com.here.xyz.events.UpdateStrategy.DEFAULT_UPDATE_STRATEGY;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.GEOJSON;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart.Kind.IMPORT_BATCH;
import static com.here.xyz.util.Random.randomAlpha;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.here.xyz.XyzSerializable;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.events.UpdateStrategy;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.TaskStart;
import com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep.SpaceBasedTaskUpdate;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ImportInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput.WrittenFeatures;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportQueryBuilder;
import com.here.xyz.jobs.steps.outputs.FeatureStatistics;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.jobs.util.test.StepTestBase;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Space.Extension;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;

/**
 * Base of the ITs which interrupt a task of a tasked import, restart it as the step does and check that it ends up exactly as a
 * run without the interruption. The interruptions are the ones which can lose data or execute committed work again:
 * <ul>
 *   <li>A lost progress: the task transaction committed, but its progress report never reached the step.</li>
 *   <li>A kill at the COMMIT: the backend of the task query is terminated ({@code pg_terminate_backend}, as on a cancel of the
 *   step) after all its work was done, but before its transaction committed.</li>
 * </ul>
 * The restarts are the retry by the state check of the step ({@code buildResetTaskForRetryStatement}) and the resume
 * ({@code buildResetTaskItemWhichAreNotFinalizedStatement}), optionally after a write into the target which makes the resume
 * allocate a new target version. Both restore {@code task_output} from the progress committed together with the data, and
 * {@link TaskStart} decides about the next task query, as {@code TaskedImportFilesToSpace.buildTaskQuery} does.
 *
 * <p>Every test class works in a schema of its own, into which {@code /jobs/transport.sql} is installed. The task queries are built by
 * {@link ImportQueryBuilder}, exactly as the step builds them, and are started with {@code asyncify()} like the step starts them, so
 * {@code report_task_progress} really defers its report to the thread which {@code asyncify()} starts after the COMMIT of the task
 * transaction. Two functions of the class schema are replaced by test doubles:</p>
 * <ul>
 *   <li>{@code send_task_progress}: the function which runs in that follow-up thread and invokes the step lambda. The stub records the
 *   report in the table {@code reported_progress} instead, together with the committed progress of the task. It writes and reads
 *   through a connection of its own: like a sent lambda event, a recorded report is not undone by a rollback of the sender, and the
 *   recorded progress is the one committed when the report was sent. So the tests see every report that would reach the step lambda,
 *   and whether it was sent before the COMMIT of its data.</li>
 *   <li>{@code wait_before_retry}: the same as the original, but without sleeping, so a retried S3 import fails within seconds instead
 *   of after the full backoff.</li>
 * </ul>
 * <p>The FeatureWriter and the other functions of the script schemas are used as they are installed by the data source. What the step
 * lambda does with a report, the merge into {@code task_output}, the finalization and the start of the follow-up query, is done by
 * {@link #deliver(ImportTask, ImportOutput)} and {@link #followUpQuery(ImportTask, ImportOutput)} with the statements of the step.</p>
 */
@TestInstance(Lifecycle.PER_CLASS)
abstract class TaskReplayITBase extends StepTestBase {
  protected static final String AUTHOR = "replay-author";
  protected static final String PRE_STATE_AUTHOR = "pre-state-author";
  protected static final String HUB_AUTHOR = "hub-author";
  protected static final String HUB_WRITE_ID = "hub-write";
  protected static final long PRE_STATE_VERSION = 1;
  protected static final long PRE_STATE_TIMESTAMP = 1_000;
  protected static final String LAMBDA_REGION = "us-east-1";
  //Only passed through to the progress report, which is recorded by the stub
  protected static final String STEP_PAYLOAD = "{\"step\":{}}";
  protected static final int TASK_ID = 1;
  protected static final double BATCH_SIZE_MB = 10;
  protected static final long MAX_BIGINT = Long.MAX_VALUE;
  protected static final ObjectMapper MAPPER = new ObjectMapper();
  //The label of the task queries, which is also carried by the thread asyncify() starts after the COMMIT
  private static final String RUN_LABEL = "replayRun";
  private static final long WAIT_TIMEOUT_MILLIS = 60_000;
  private static final long POLL_INTERVAL_MILLIS = 50;
  //The time a report which must not exist gets to show up nevertheless
  private static final long ABSENT_REPORT_GRACE_MILLIS = 1_000;
  private static final int BLOCK_LOCK_KEY_2 = 1;

  protected final String schema = getClass().getSimpleName().toLowerCase() + "_" + randomAlpha(5);
  //The advisory lock which holds a task transaction at its COMMIT, see killAtCommit()
  private final int blockLockKey1 = schema.hashCode() & Integer.MAX_VALUE;
  private DataSourceProvider dataSourceProvider;
  private Connection connection;
  private int resourceCounter;
  private int runCounter;
  private boolean uploadedFiles;

  /**
   * The table layouts of the import target.
   */
  enum Layout {
    NON_COMPOSITE(false, DEFAULT),
    //A composite whose base is visible to the import, i.e., it classifies deletions against the base
    COMPOSITE_DEFAULT(true, DEFAULT),
    //A composite whose import writes into the extension alone
    COMPOSITE_EXTENSION(true, EXTENSION);

    final boolean composite;
    final SpaceContext context;

    Layout(boolean composite, SpaceContext context) {
      this.composite = composite;
      this.context = context;
    }
  }

  /**
   * How the import writes into the target.
   */
  enum Writer {
    //Import into an empty layer: phase 1 imports the file directly into the space table (insert trigger), there is no phase 2
    EMPTY_LAYER,
    //Phase 1 into the temporary table of the task, phase 2 with the express writer (execute_express_import_batch)
    EXPRESS,
    //Phase 1 into the temporary table of the task, phase 2 with the FeatureWriter (write_features)
    FEATURE_WRITER
  }

  /**
   * How the step starts an interrupted task again.
   */
  enum Restart {
    //The state check finds the task query not running anymore: resetTaskForRetry(), then startTask()
    RETRY,
    //A resume of the step: resetTaskItems(), then startInitialTasks()
    RESUME,
    //A resume after a write into the target, for which prepareExecution(true) allocates a new target version
    RESUME_AFTER_WRITE
  }

  /**
   * @param table The table the import writes into
   * @param baseTable The table of the base space, or {@code null} for a non-composite target
   */
  protected record Target(String table, String baseTable, Space space, SpaceContext context, boolean historyEnabled) {
    List<String> tables() {
      return baseTable == null ? List.of(table) : List.of(baseTable, table);
    }
  }

  /**
   * One import task of a step, with its own job table.
   */
  protected record ImportTask(Target target, String stepId, ImportQueryBuilder queryBuilder, Writer writer,
      UpdateStrategy updateStrategy) {
    boolean useFeatureWriter() {
      return writer != Writer.EMPTY_LAYER;
    }

    String jobTable() {
      return "job_data_" + stepId;
    }
  }

  /**
   * A progress report as the step lambda would have received it.
   *
   * @param seenCommittedOutput The committed progress of the task, as the thread which sent the report saw it
   */
  protected record Report(long seq, String stepId, int taskId, JsonNode taskOutput, JsonNode requestBody, String lambdaFunctionArn,
      String lambdaRegion, JsonNode seenCommittedOutput) {
    ImportOutput importOutput() throws JsonProcessingException {
      return XyzSerializable.deserialize(taskOutput.toString(), ImportOutput.class);
    }
  }

  /**
   * The next task query of a task and the decision it was built from.
   */
  protected record NextQuery(TaskStart start, SQLQuery query) {}

  /**
   * A started task query.
   *
   * @param id The value of its {@link #RUN_LABEL}
   * @param reportsBefore The sequence number of the last report before the start
   */
  protected record TaskRun(String id, long reportsBefore) {}

  /**
   * The state of the tables a task touches, keyed by a readable name.
   */
  protected record Snapshot(Map<String, Map<String, Map<String, Object>>> tables, Map<String, Long> sequences,
      List<String> progress, List<String> failures) {}

  @BeforeAll
  void installTransportSql() throws Exception {
    dataSourceProvider = ExpressWriterDataSources.getDataSourceProvider();
    connection = dataSourceProvider.getWriter().getConnection();
    String searchPath = queryString("SHOW search_path");
    try (Statement statement = connection.createStatement()) {
      statement.execute("CREATE SCHEMA " + quote(schema));
      //transport.sql drops outdated overloads by their unqualified name, so it must not see the installed script schemas
      statement.execute("SET search_path TO " + quote(schema) + ", public");
      try (InputStream stream = getClass().getResourceAsStream("/jobs/transport.sql")) {
        statement.execute(new String(stream.readAllBytes(), UTF_8));
      }
      //The asyncify() threads of the task queries take this search_path over, so they also use the class schema first
      statement.execute("SET search_path TO " + quote(schema) + ", " + searchPath);
      statement.execute(testDoubles());
    }
  }

  /**
   * The tests of a class run one after the other, so every test starts with empty records of the test doubles.
   */
  @BeforeEach
  void clearRecords() throws SQLException {
    execute("TRUNCATE " + qualified("reported_progress") + ", " + qualified("task_failures"));
  }

  @AfterAll
  void dropSchema() throws Exception {
    try {
      //Only the classes which import from or export to S3 need localstack
      if (uploadedFiles)
        cleanS3Files(s3Prefix());
    }
    finally {
      dropSchemaAndClose();
    }
  }

  private void dropSchemaAndClose() throws Exception {
    try {
      if (connection != null)
        try (Statement statement = connection.createStatement()) {
          statement.execute("DROP SCHEMA IF EXISTS " + quote(schema) + " CASCADE");
        }
    }
    finally {
      if (connection != null)
        connection.close();
      if (dataSourceProvider != null)
        dataSourceProvider.close();
    }
  }

  private String testDoubles() {
    return """
        CREATE TABLE reported_progress(seq BIGSERIAL PRIMARY KEY, step_id TEXT, task_id INT, task_output JSONB, request_body JSONB,
            lambda_function_arn TEXT, lambda_region TEXT, seen_committed_output JSONB);
        CREATE TABLE task_failures(seq BIGSERIAL PRIMARY KEY, task_id INT, sql_state TEXT, message TEXT);

        --Runs in the thread which asyncify() starts after the COMMIT of the task transaction, see report_task_progress().
        --Records the report through a connection of its own, so that, like the event of the lambda invoke, it is not undone by a
        --rollback of the calling transaction. That connection also reads the committed progress of the task, so it only sees
        --what was committed when the report was sent.
        CREATE OR REPLACE FUNCTION send_task_progress(lambda_function_arn TEXT, lambda_region TEXT, request_body JSON) RETURNS VOID
            LANGUAGE plpgsql VOLATILE AS $body$
        DECLARE
          reported_task_id INT := (request_body->'processUpdate'->>'taskId')::INT;
          --Qualified, as the other connection does not have the search_path of this one
          job_table TEXT := quote_ident(context()->>'schema') || '.' || quote_ident('job_data_' || (context()->>'stepId'));
        BEGIN
          PERFORM dblink_exec('host = localhost dbname = ' || current_database() || ' user = ' || CURRENT_USER || ' password = '
              || current_setting('xyz.password'), format('INSERT INTO ${schema}.reported_progress(step_id, task_id, task_output, '
              || 'request_body, lambda_function_arn, lambda_region, seen_committed_output) '
              || 'VALUES (%L, %L::INT, %L::JSONB, %L::JSONB, %L, %L, %s)',
              context()->>'stepId', reported_task_id, request_body->'processUpdate'->'taskOutput', request_body, lambda_function_arn,
              lambda_region, CASE WHEN to_regclass(job_table) IS NULL THEN 'NULL'
                ELSE format('(SELECT committed_output FROM %s WHERE task_id = %L::INT)', job_table, reported_task_id) END));
        END
        $body$;

        CREATE OR REPLACE FUNCTION wait_before_retry(label TEXT, state TEXT, message TEXT, detail TEXT, attempts INT,
            max_attempts INT, base_delay_ms INT DEFAULT 10000, max_ms INT DEFAULT 600000) RETURNS VOID
            LANGUAGE plpgsql VOLATILE AS $body$
        BEGIN
          IF attempts >= max_attempts THEN
            RAISE EXCEPTION '% failed after % attempts. SQLSTATE: %, Message: %, Detail: %',
                label, max_attempts, state, message, COALESCE(NULLIF(detail, ''), '-') USING ERRCODE = state;
          END IF;
        END
        $body$;

        --Only active while killAtCommit() installs it as a deferred trigger on a job table: the COMMIT of a task transaction which
        --stored a committed progress waits for the advisory lock of the test
        CREATE OR REPLACE FUNCTION block_before_commit() RETURNS TRIGGER
            LANGUAGE plpgsql VOLATILE AS $body$
        BEGIN
          IF NEW.committed_output IS DISTINCT FROM OLD.committed_output THEN
            PERFORM pg_advisory_xact_lock_shared(${lockKey1}, ${lockKey2});
          END IF;
          RETURN NULL;
        END
        $body$;
        """
        .replace("${schema}", quote(schema))
        .replace("${lockKey1}", String.valueOf(blockLockKey1))
        .replace("${lockKey2}", String.valueOf(BLOCK_LOCK_KEY_2));
  }

  /**
   * The failure callback of the task queries. It records the error instead of failing the step.
   * The text is embedded into a string literal of the task query, like the step's callback, so it contains no single quotes.
   */
  protected String failureCallback() {
    return "INSERT INTO " + quote(schema) + ".task_failures(task_id, sql_state, message) VALUES (task_id, SQLSTATE, SQLERRM);";
  }

  protected String nextName(String prefix) {
    return prefix + "_" + ++resourceCounter;
  }

  protected String s3Prefix() {
    return "replay-its/" + schema;
  }

  /**
   * Marks that the test class wrote files to S3, which get removed after all tests.
   */
  protected void usesS3() {
    uploadedFiles = true;
  }

  /**
   * Uploads an input file with one GeoJSON feature per line to the local S3 bucket of the jobs.
   *
   * @return The task input of an import of that file
   */
  protected ImportInput uploadInputFile(List<String> lines, long targetVersion) throws Exception {
    byte[] content = fileContent(lines);
    String s3Key = s3Prefix() + "/" + nextName("input") + ".geojson";
    usesS3();
    uploadFileToS3(s3Key, S3ContentType.APPLICATION_JSON, content, false);
    return new ImportInput(Config.instance.JOBS_S3_BUCKET, s3Key, S3Client.getInstance().region(), content.length, targetVersion);
  }

  /**
   * @return The task input of a task whose file was imported into the temporary table already, so it is not read anymore
   */
  protected static ImportInput committedFileInput(List<String> lines, long targetVersion) {
    return new ImportInput("not-read", "imported-already.geojson", LAMBDA_REGION, fileContent(lines).length, targetVersion);
  }

  private static byte[] fileContent(List<String> lines) {
    return (String.join("\n", lines) + "\n").getBytes(UTF_8);
  }

  /**
   * Creates the space tables of a target with the DDL of real spaces.
   */
  protected Target createTarget(Layout layout, boolean historyEnabled) throws SQLException {
    String table = nextName("space");
    String baseTable = layout.composite ? table + "_base" : null;
    List<SQLQuery> queries = new ArrayList<>();
    if (baseTable != null)
      queries.addAll(XyzSpaceTableHelper.buildCreateSpaceTableQueriesForTests(schema, baseTable));
    queries.addAll(XyzSpaceTableHelper.buildCreateSpaceTableQueriesForTests(schema, table));
    SQLQuery.batchOf(queries).writeBatch(dataSourceProvider);

    Space space = new Space().withId(table).withVersionsToKeep(historyEnabled ? 1_000 : 1);
    if (baseTable != null)
      space.withExtension(new Extension().withSpaceId(baseTable));
    return new Target(table, baseTable, space, layout.context, historyEnabled);
  }

  /**
   * The kinds of input rows of a batch.
   */
  enum Kind {
    //New features, one of them without an ID
    INSERT,
    //Features which exist before the import (for a composite: in the base only, in both, in the extension only)
    UPDATE,
    //Deletions by the deleted flag of the namespace, of existing features and of one that never existed
    DELETE_FLAGGED,
    //Plain features with the IDs of DELETE_FLAGGED, to be deleted by the update strategy (onExists = DELETE)
    DELETE_PLAIN
  }

  private static final List<String> NON_COMPOSITE_PRE_STATE = List.of("upd-1", "upd-2", "del-1", "untouched");
  private static final List<String> BASE_PRE_STATE = List.of("base-upd", "base-del", "both-upd", "both-del");
  private static final List<String> EXTENSION_PRE_STATE = List.of("both-upd", "both-del", "ext-upd", "ext-del", "untouched");

  /**
   * Writes the state of the target before the import: for a non-composite target {@link #NON_COMPOSITE_PRE_STATE}, for a composite
   * {@link #BASE_PRE_STATE} into the base and {@link #EXTENSION_PRE_STATE} into the extension.
   */
  protected void writePreState(Target target) throws SQLException {
    double longitude = 1;
    if (target.baseTable() == null)
      for (String id : NON_COMPOSITE_PRE_STATE)
        writePreStateFeature(target.table(), id, longitude++);
    else {
      for (String id : BASE_PRE_STATE)
        writePreStateFeature(target.baseTable(), id, longitude++);
      for (String id : EXTENSION_PRE_STATE)
        writePreStateFeature(target.table(), id, longitude++);
      setVersionSequence(target.baseTable(), PRE_STATE_VERSION);
    }
    setVersionSequence(target.table(), PRE_STATE_VERSION);
  }

  /**
   * @return The input lines of one batch, matching the pre-state of {@link #writePreState(Target)}
   */
  protected static List<String> input(Layout layout, Kind kind) {
    List<String> deletedIds = layout.composite ? List.of("base-del", "both-del", "ext-del", "never-existed")
        : List.of("del-1", "never-existed");
    return switch (kind) {
      case INSERT -> List.of(feature("new-1", "inserted", 11), feature("new-2", "inserted", 12), feature(null, "inserted without id", 13));
      case UPDATE -> (layout.composite ? List.of("base-upd", "both-upd", "ext-upd") : List.of("upd-1", "upd-2")).stream()
          .map(id -> feature(id, "updated", 21)).toList();
      case DELETE_FLAGGED -> deletedIds.stream().map(TaskReplayITBase::deletedFeature).toList();
      case DELETE_PLAIN -> deletedIds.stream().map(id -> feature(id, "to be deleted", 31)).toList();
    };
  }

  /**
   * An import task with a new step ID, whose phase 2 uses the default update strategy.
   */
  protected ImportTask importTask(Target target, double batchSizeMb, Writer writer) {
    return importTask(target, batchSizeMb, writer, DEFAULT_UPDATE_STRATEGY);
  }

  /**
   * An import task with a new step ID.
   *
   * @param updateStrategy The update strategy of a FeatureWriter batch
   */
  protected ImportTask importTask(Target target, double batchSizeMb, Writer writer, UpdateStrategy updateStrategy) {
    String stepId = nextName("step");
    return new ImportTask(target, stepId, new ImportQueryBuilder(target.space(), target.context(), stepId, schema, target.table(),
        target.baseTable(), batchSizeMb), writer, updateStrategy);
  }

  /**
   * Writes a feature of the state before the import, at version {@link #PRE_STATE_VERSION}.
   */
  protected void writePreStateFeature(String table, String id, double longitude) throws SQLException {
    writeFeature(table, id, PRE_STATE_VERSION, PRE_STATE_AUTHOR, "before", longitude);
  }

  private void writeFeature(String table, String id, long version, String author, String name, double longitude)
      throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement("INSERT INTO " + qualified(table)
        + " (id, version, operation, author, jsondata, geo) VALUES (?, ?, 'I', ?, ?::JSONB, ST_Force3D(ST_GeomFromGeoJSON(?)))")) {
      statement.setString(1, id);
      statement.setLong(2, version);
      statement.setString(3, author);
      statement.setString(4, """
          {"type":"Feature","id":"%s","properties":{"name":"%s","@ns:com:here:xyz":{"createdAt":%d,"updatedAt":%d}}}"""
          .formatted(id, name, PRE_STATE_TIMESTAMP, PRE_STATE_TIMESTAMP));
      statement.setString(5, pointGeometry(longitude));
      statement.execute();
    }
  }

  /**
   * Moves the version sequence of a table behind the version of the pre-state, as the writes of that state would have done.
   */
  protected void setVersionSequence(String table, long lastVersion) throws SQLException {
    execute("SELECT setval('" + quote(schema) + "." + quote(table + "_version_seq") + "', " + lastVersion + ")");
  }

  /**
   * Allocates the target version of an import the way the step does it.
   */
  protected long allocateTargetVersion(ImportTask task) throws SQLException {
    return queryLong(task.queryBuilder().buildNextVersionQuery(task.target().table()).substitute().text());
  }

  /**
   * Creates the temporary table of a task (as prepareTaskQuery() does before every start of the task) and stages the given input
   * lines in it, as phase 1 of the import would.
   */
  protected String stageInput(ImportTask task, List<String> lines) throws SQLException {
    task.queryBuilder().buildTemporaryDataTableForImportQuery(TASK_ID).write(dataSourceProvider);
    String stagingTable = task.queryBuilder().getTemporaryDataTableName(TASK_ID);
    try (PreparedStatement statement = connection.prepareStatement("INSERT INTO " + qualified(stagingTable) + " (jsondata) VALUES (?)")) {
      for (String line : lines) {
        statement.setString(1, line);
        statement.addBatch();
      }
      statement.executeBatch();
    }
    return stagingTable;
  }

  /**
   * Creates the job table of the task with the statements of the step, inserts the task item and claims it, as startInitialTasks()
   * does.
   */
  protected void createTaskTable(ImportTask task, ImportInput input) throws SQLException {
    ImportQueryBuilder queryBuilder = task.queryBuilder();
    queryBuilder.buildTaskTableStatement().write(dataSourceProvider);
    queryBuilder.buildInsertTaskItemStatement(XyzSerializable.serialize(input)).write(dataSourceProvider);
    assertEquals(TASK_ID, claimTask(task).taskId(), "The task item must have been claimed.");
  }

  private record ClaimedTask(int taskId, String taskInput) {}

  private ClaimedTask claimTask(ImportTask task) throws SQLException {
    return task.queryBuilder().retrieveTaskItemAndStatisticsQuery().run(dataSourceProvider,
        rs -> rs.next() ? new ClaimedTask(rs.getInt("task_id"), rs.getString("task_input")) : null);
  }

  /**
   * Stores the output of a committed phase 1, as perform_import_from_s3_task() would have done in its transaction, and delivers it
   * to the task like the step lambda does.
   */
  protected void seedCommittedPhase1(ImportTask task, ImportOutput phase1Output) throws Exception {
    try (PreparedStatement statement = connection.prepareStatement("UPDATE " + qualified(task.jobTable())
        + " SET committed_output = ?::JSONB WHERE task_id = ?")) {
      statement.setString(1, XyzSerializable.serialize(phase1Output));
      statement.setInt(2, TASK_ID);
      assertEquals(1, statement.executeUpdate());
    }
    assertTrue(deliver(task, phase1Output), "The output of phase 1 must have been stored.");
  }

  /**
   * The first task query of a task, which imports its file (phase 1).
   */
  protected SQLQuery phase1Query(ImportTask task, ImportInput input) {
    return task.queryBuilder().buildImportTaskQuery(GEOJSON, TASK_ID, input, STEP_PAYLOAD, LAMBDA_ARN, LAMBDA_REGION,
        task.useFeatureWriter(), failureCallback());
  }

  /**
   * The task query of one batch of phase 2, see TaskedImportFilesToSpace.buildImportFromTmpTableTaskQuery().
   */
  protected SQLQuery batchQuery(ImportTask task, long rangeStart, long targetVersion) {
    ImportQueryBuilder queryBuilder = task.queryBuilder();
    return switch (task.writer()) {
      case EXPRESS -> queryBuilder.buildExpressImportFromTmpTableTaskQuery(TASK_ID, rangeStart, AUTHOR, targetVersion,
          task.target().historyEnabled(), STEP_PAYLOAD, LAMBDA_ARN, LAMBDA_REGION, failureCallback());
      case FEATURE_WRITER -> queryBuilder.buildImportFromTmpTableTaskQuery(TASK_ID, rangeStart, AUTHOR, targetVersion, false,
          task.updateStrategy(), STEP_PAYLOAD, LAMBDA_ARN, LAMBDA_REGION, failureCallback());
      case EMPTY_LAYER -> throw new IllegalArgumentException("An import into an empty layer has no phase 2.");
    };
  }

  /**
   * The task query which the step lambda starts after it stored a progress which does not finalize the task, see
   * TaskedImportFilesToSpace.onTaskProgress().
   */
  protected SQLQuery followUpQuery(ImportTask task, ImportOutput output) {
    return batchQuery(task, output.progress() == null ? 1 : output.progress().endI() + 1, output.targetVersion());
  }

  /**
   * @return Whether the output finalizes the task, see TaskedImportFilesToSpace.isTaskFinalized()
   */
  protected static boolean finalizes(ImportTask task, ImportOutput output) {
    return !task.useFeatureWriter() || output.progress() != null && output.progress().tmpTableLoaded();
  }

  /**
   * The task query the step starts for the task after a restart, see TaskedImportFilesToSpace.buildTaskQuery(): it loads the stored
   * output of the task and decides with {@link TaskStart}.
   *
   * @param input The task input as the restart returned it
   */
  protected NextQuery nextTaskQuery(ImportTask task, ImportInput input) throws Exception {
    ImportOutput stored = storedOutput(task);
    TaskStart start = TaskStart.of(task.useFeatureWriter(), stored);
    SQLQuery query = switch (start.kind()) {
      case IMPORT_FILE -> phase1Query(task, input);
      case IMPORT_BATCH -> batchQuery(task, start.rangeStart(), input.targetVersion());
      case RESEND_COMMITTED_OUTPUT -> task.queryBuilder().buildResendCommittedOutputQuery(TASK_ID, XyzSerializable.serialize(stored),
          STEP_PAYLOAD, LAMBDA_ARN, LAMBDA_REGION);
    };
    return new NextQuery(start, query);
  }

  /**
   * @return The output stored for the task, as TaskedSpaceBasedStep.loadTaskOutput() loads it
   */
  protected ImportOutput storedOutput(ImportTask task) throws Exception {
    String json = task.queryBuilder().buildLoadOutputsQuery(TASK_ID).run(dataSourceProvider,
        rs -> rs.next() ? rs.getString("task_output") : null);
    return json == null ? null : XyzSerializable.deserialize(json, ImportOutput.class);
  }

  /**
   * @return The progress which was committed together with the data of the task, {@code null} if none
   */
  protected JsonNode committedOutput(ImportTask task) throws Exception {
    String json = queryString("SELECT committed_output::TEXT FROM " + qualified(task.jobTable()) + " WHERE task_id = " + TASK_ID);
    return json == null ? null : MAPPER.readTree(json);
  }

  protected boolean finalized(ImportTask task) throws SQLException {
    return queryBoolean("SELECT finalized FROM " + qualified(task.jobTable()) + " WHERE task_id = " + TASK_ID);
  }

  /**
   * @return The statistics of the import after its task was finalized, with the counts of what it has written, as
   * TaskedImportFilesToSpace.processFinalizedTasks() computes them from the stored output of the task
   */
  protected FeatureStatistics statistics(ImportTask task) throws Exception {
    ImportOutput output = storedOutput(task);
    return TaskedImportFilesToSpace.withWrittenFeatures(new FeatureStatistics().withFeatureCount(output.extractRowCount()),
        List.of(output));
  }

  /**
   * @return The counts of the statistics, readable in an assertion
   */
  protected static String describeCounts(FeatureStatistics statistics) {
    return "rows=" + statistics.getFeatureCount() + " inserted=" + statistics.getInsertedCount() + " updated="
        + statistics.getUpdatedCount() + " deleted=" + statistics.getDeletedCount() + " unchanged=" + statistics.getUnchangedCount();
  }

  /**
   * Does what the step lambda does with a progress report (TaskedSpaceBasedStep.onAsyncUpdate()): merges a progress which does not
   * finalize the task into its {@code task_output}, or finalizes the task with it.
   *
   * @return Whether the step accepted the report
   */
  protected boolean deliver(ImportTask task, ImportOutput output) throws SQLException {
    SpaceBasedTaskUpdate<ImportOutput> update = new SpaceBasedTaskUpdate<>();
    update.taskId = TASK_ID;
    update.taskOutput = output;
    if (!finalizes(task, output))
      return task.queryBuilder().buildUpdateTaskItemOutputStatement(update).write(dataSourceProvider) > 0;
    return task.queryBuilder().buildRetrieveTaskItemAndStatisticsAfterUpdateQuery(update).run(dataSourceProvider,
        rs -> rs.next() && rs.getBoolean("update_applied"));
  }

  /**
   * Starts the task again as the step does after the interruption.
   *
   * @return The task input the step starts the task with
   */
  protected ImportInput restart(ImportTask task, Restart restart) throws Exception {
    return switch (restart) {
      case RETRY -> retry(task);
      case RESUME -> resume(task);
      case RESUME_AFTER_WRITE -> resumeAfterWrite(task);
    };
  }

  /**
   * TaskedSpaceBasedStep.resetTaskForRetry(): restores the committed progress of the task and returns its input.
   */
  private ImportInput retry(ImportTask task) throws Exception {
    String taskInput = task.queryBuilder().buildResetTaskForRetryStatement(TASK_ID).run(dataSourceProvider,
        rs -> rs.next() ? rs.getString("task_input") : null);
    assertNotNull(taskInput, "The task must have been reset for the retry.");
    return XyzSerializable.deserialize(taskInput, ImportInput.class);
  }

  /**
   * TaskedSpaceBasedStep.resetTaskItems() and startInitialTasks(): resets the task item which is not finalized (restoring its
   * committed progress) and claims it again.
   */
  private ImportInput resume(ImportTask task) throws Exception {
    ImportQueryBuilder queryBuilder = task.queryBuilder();
    queryBuilder.buildResetScalingStartStatement().write(dataSourceProvider);
    assertEquals(1, queryBuilder.buildResetTaskItemWhichAreNotFinalizedStatement().write(dataSourceProvider),
        "The task item must have been reset.");
    ClaimedTask claimed = claimTask(task);
    assertEquals(TASK_ID, claimed.taskId(), "The task item must have been claimed again.");
    return XyzSerializable.deserialize(claimed.taskInput(), ImportInput.class);
  }

  /**
   * A resume after a write into the target: writes the feature {@link #HUB_WRITE_ID} at the next version of the target, then does
   * what TaskedImportFilesToSpace.prepareExecution(true) does for an import with the FeatureWriter (the max version of the target is
   * higher than the target version of the task, so a new target version is allocated and stored in the task input) and resumes.
   */
  private ImportInput resumeAfterWrite(ImportTask task) throws Exception {
    assertTrue(task.useFeatureWriter(), "An empty layer is not writable during its import.");
    Target target = task.target();
    long hubVersion = allocateTargetVersion(task);
    writeFeature(target.table(), HUB_WRITE_ID, hubVersion, HUB_AUTHOR, "written by the hub", 99);

    ImportQueryBuilder queryBuilder = task.queryBuilder();
    long persistedVersion = queryBuilder.buildLoadTargetVersionFromTaskInputStatement().run(dataSourceProvider,
        rs -> rs.next() ? rs.getLong("target_version") : -1L);
    long maxVersion = queryLong("SELECT max(version) FROM " + qualified(target.table()));
    assertTrue(maxVersion > persistedVersion, "The write must make the target version of the task outdated.");
    long newTargetVersion = allocateTargetVersion(task);
    queryBuilder.buildUpdateTaskItemsTargetVersionStatement(newTargetVersion).write(dataSourceProvider);
    return resume(task);
  }

  /**
   * Starts a task query with {@code asyncify()} on the connection of the test, whose search_path starts with the class schema, as the
   * step starts it. The thread of the task query commits it and then starts the thread with the deferred progress report.
   */
  protected TaskRun startTaskQuery(SQLQuery taskQuery) throws SQLException {
    TaskRun run = new TaskRun(schema + "_run_" + ++runCounter, lastReportSeq());
    //Async queries get their parameters inlined, as the asyncify() thread receives them
    String text = taskQuery.withAsync(true).withLabel(RUN_LABEL, run.id()).substitute().text();
    try (PreparedStatement statement = connection.prepareStatement("SELECT asyncify(?, ?, false)")) {
      statement.setString(1, text);
      statement.setString(2, dataSourceProvider.getDatabaseSettings().getPassword());
      statement.execute();
    }
    return run;
  }

  /**
   * Starts a task query and waits for its reports.
   */
  protected List<Report> runTaskQuery(SQLQuery taskQuery, int expectedReports) throws Exception {
    return awaitReports(startTaskQuery(taskQuery), expectedReports);
  }

  /**
   * Waits until the task query and the threads it started are done and returns their reports.
   * For no expected report, a report which is sent nevertheless gets some more time to show up. A thread whose transaction
   * rolled back after a report was registered (e.g., by an EXCEPTION block) still starts an (empty) follow-up thread, as
   * {@code current_setting('xyz.next_thread', true)} returns an empty string and not NULL then. It carries the label of the task
   * query as well, so waiting for the label covers it.
   */
  protected List<Report> awaitReports(TaskRun run, int expectedReports) throws Exception {
    long deadline = System.currentTimeMillis() + WAIT_TIMEOUT_MILLIS;
    while (reportsSince(run.reportsBefore()).size() < expectedReports) {
      assertTrue(System.currentTimeMillis() < deadline, "Expected " + expectedReports + " progress reports after "
          + WAIT_TIMEOUT_MILLIS + "ms, but got " + reportsSince(run.reportsBefore()).size() + ". Task failures: " + failures());
      Thread.sleep(POLL_INTERVAL_MILLIS);
    }
    awaitNotRunning(run, deadline);
    if (expectedReports == 0) {
      Thread.sleep(ABSENT_REPORT_GRACE_MILLIS);
      awaitNotRunning(run, deadline);
    }
    List<Report> reports = reportsSince(run.reportsBefore());
    assertEquals(expectedReports, reports.size(), "Unexpected number of progress reports: " + reports);
    return reports;
  }

  private void awaitNotRunning(TaskRun run, long deadline) throws Exception {
    while (SQLQuery.isRunning(dataSourceProvider, false, RUN_LABEL, run.id())) {
      assertTrue(System.currentTimeMillis() < deadline, "Task query " + run.id() + " still running after " + WAIT_TIMEOUT_MILLIS + "ms");
      Thread.sleep(POLL_INTERVAL_MILLIS);
    }
  }

  /**
   * Starts the task query and terminates its backend at the COMMIT, after the task did all its work, as a cancel of the step does
   * ({@code SQLQuery.killByLabel()}, see DatabaseBasedStep.cancel()). The COMMIT is held by a deferred trigger on the job table,
   * which waits for an advisory lock of the test as soon as the transaction stored a committed progress.
   */
  protected void killAtCommit(ImportTask task, SQLQuery taskQuery) throws Exception {
    killAtCommit(task.jobTable(), taskQuery);
  }

  /**
   * @param jobTableName The name of the job table of the task
   * @see #killAtCommit(ImportTask, SQLQuery)
   */
  protected void killAtCommit(String jobTableName, SQLQuery taskQuery) throws Exception {
    String jobTable = qualified(jobTableName);
    String lockKeys = blockLockKey1 + ", " + BLOCK_LOCK_KEY_2;
    execute("CREATE CONSTRAINT TRIGGER block_before_commit AFTER UPDATE ON " + jobTable
        + " DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION " + qualified("block_before_commit") + "()");
    TaskRun run;
    execute("SELECT pg_advisory_lock(" + lockKeys + ")");
    try {
      run = startTaskQuery(taskQuery);
      int pid = awaitBlockedAtCommit();
      SQLQuery.killByLabel(RUN_LABEL, run.id(), dataSourceProvider, false);
      awaitTerminated(pid);
    }
    finally {
      execute("SELECT pg_advisory_unlock(" + lockKeys + ")");
      execute("DROP TRIGGER block_before_commit ON " + jobTable);
    }
    awaitReports(run, 0);
  }

  /**
   * @return The backend of the task query which waits at its COMMIT
   */
  private int awaitBlockedAtCommit() throws Exception {
    long deadline = System.currentTimeMillis() + WAIT_TIMEOUT_MILLIS;
    while (true) {
      try (Statement statement = connection.createStatement();
          ResultSet result = statement.executeQuery("SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
              + "AND classid = " + blockLockKey1 + " AND objid = " + BLOCK_LOCK_KEY_2 + " AND objsubid = 2")) {
        if (result.next())
          return result.getInt(1);
      }
      if (System.currentTimeMillis() > deadline)
        fail("The task query did not reach its COMMIT within " + WAIT_TIMEOUT_MILLIS + "ms. Task failures: " + failures());
      Thread.sleep(POLL_INTERVAL_MILLIS);
    }
  }

  private void awaitTerminated(int pid) throws Exception {
    long deadline = System.currentTimeMillis() + WAIT_TIMEOUT_MILLIS;
    while (queryLong("SELECT count(*) FROM pg_stat_activity WHERE pid = " + pid) > 0) {
      assertTrue(System.currentTimeMillis() < deadline, "The backend " + pid + " was not terminated.");
      Thread.sleep(POLL_INTERVAL_MILLIS);
    }
  }

  private long lastReportSeq() throws SQLException {
    return queryLong("SELECT COALESCE(max(seq), 0) FROM " + qualified("reported_progress"));
  }

  /**
   * @return The reports which were recorded after the specified one, in their order
   */
  protected List<Report> reportsSince(long seq) throws Exception {
    return loadReports("seq > " + seq);
  }

  /**
   * @return All reports of the task, in their order
   */
  protected List<Report> reports(ImportTask task) throws Exception {
    return loadReports("step_id = '" + task.stepId() + "'");
  }

  private List<Report> loadReports(String condition) throws Exception {
    List<Report> reports = new ArrayList<>();
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT seq, step_id, task_id, task_output::TEXT, request_body::TEXT, "
            + "lambda_function_arn, lambda_region, seen_committed_output::TEXT FROM " + qualified("reported_progress")
            + " WHERE " + condition + " ORDER BY seq")) {
      while (result.next())
        reports.add(new Report(result.getLong(1), result.getString(2), result.getInt(3), readTree(result.getString(4)),
            readTree(result.getString(5)), result.getString(6), result.getString(7), readTree(result.getString(8))));
    }
    return reports;
  }

  private static JsonNode readTree(String json) throws JsonProcessingException {
    return json == null ? null : MAPPER.readTree(json);
  }

  /**
   * Asserts that the report was sent after the COMMIT of its task transaction: the thread which sent it saw the committed progress
   * of the task as it was reported. Reports which finalize the task are not stored as committed progress, they are skipped.
   */
  protected void assertSentAfterCommit(Report report) throws Exception {
    ImportOutput output = report.importOutput();
    if (output.progress() != null && output.progress().tmpTableLoaded())
      return;
    assertNotNull(report.seenCommittedOutput(), "The report " + report.taskOutput() + " was sent before its progress was committed.");
    ImportOutput seen = XyzSerializable.deserialize(report.seenCommittedOutput().toString(), ImportOutput.class);
    if (output.progress() != null)
      assertEquals(output.progress().endI(), seen.progress() == null ? -1 : seen.progress().endI(),
          "The report " + report.taskOutput() + " was sent before its progress was committed, the sender saw " + seen);
    else
      assertEquals(output.fileBytes(), seen.fileBytes(),
          "The report " + report.taskOutput() + " was sent before its progress was committed, the sender saw " + seen);
  }

  /**
   * @return A readable description of every report of the task, in their order: {@code phase 1}, the range of a batch or
   * {@code final}, with the target version
   */
  protected List<String> describeReports(ImportTask task) throws Exception {
    List<String> descriptions = new ArrayList<>();
    for (Report report : reports(task)) {
      ImportOutput output = report.importOutput();
      if (output.progress() == null)
        descriptions.add("phase 1 at version " + output.targetVersion());
      else if (output.progress().tmpTableLoaded())
        descriptions.add("final");
      else
        descriptions.add("batch " + output.progress().startI() + "-" + output.progress().endI() + " at version " + output.targetVersion());
    }
    return descriptions;
  }

  /**
   * Interrupts a committed batch of phase 2 by a lost progress and restarts the task. Asserts that the step continues after the
   * committed batch and that the target ends up exactly as after the single run of the batch: all rows of the target (including
   * history rows, timestamps, sequence) and of the temporary table, no failure, and the reports [batch, final]. The lost report,
   * delivered late after the restart, is rejected, and the finalized task counts what the batch has written exactly once.
   */
  protected void assertCommittedBatchIsNotWrittenAgain(String caseDescription, ImportTask task, List<String> lines, Restart restart)
      throws Exception {
    long targetVersion = allocateTargetVersion(task);
    String stagingTable = stageInput(task, lines);
    createTaskTable(task, committedFileInput(lines, targetVersion));
    seedCommittedPhase1(task, new ImportOutput(lines.size() + " rows imported", fileContent(lines).length, targetVersion));

    //The first batch, started by the progress of phase 1
    Report batch = runTaskQuery(batchQuery(task, 1, targetVersion), 1).get(0);
    assertSentAfterCommit(batch);
    assertEquals(List.of(), failures(), caseDescription + ": the batch failed.");
    assertEquals("1-" + lines.size(), batch.importOutput().progress().startI() + "-" + batch.importOutput().progress().endI(),
        caseDescription + ": the batch must contain all rows.");
    Snapshot committed = snapshot(task.target().tables(), List.of(stagingTable));

    //The progress of the batch gets lost: the step does not store it before the restart
    ImportInput restartedInput = restart(task, restart);
    assertFalse(deliver(task, batch.importOutput()), caseDescription + ": the late report of the batch must be rejected after the "
        + "restart, which restored its committed progress already.");
    NextQuery next = nextTaskQuery(task, restartedInput);
    assertEquals(new TaskStart(IMPORT_BATCH, lines.size() + 1), next.start(),
        caseDescription + ": the restart must continue after the committed batch.");
    //A re-write within the same millisecond would hide changed timestamps
    Thread.sleep(10);
    Report afterRestart = runTaskQuery(next.query(), 1).get(0);
    assertTrue(finalizes(task, afterRestart.importOutput()), caseDescription + ": the task must be done after the restart.");
    assertTrue(deliver(task, afterRestart.importOutput()), caseDescription + ": the step must accept the final report.");
    assertWrittenOnce(caseDescription, task, lines.size(), batch.importOutput().written());

    List<String> differences = differences(committed, snapshot(task.target().tables(), List.of(stagingTable)));
    assertTrue(differences.isEmpty(), caseDescription + ": the restart wrote the committed batch again:\n  "
        + String.join("\n  ", differences));
    assertEquals(List.of("batch 1-" + lines.size() + " at version " + targetVersion, "final"), describeReports(task),
        caseDescription + ": unexpected progress reports.");
  }

  /**
   * Asserts that the finalized task counts what its batches have written exactly once, as a run without the interruption would have
   * counted it: its stored output has their sum, and the statistics of the step count all rows of the task.
   */
  private void assertWrittenOnce(String caseDescription, ImportTask task, int rows, WrittenFeatures expected) throws Exception {
    assertNotNull(expected, caseDescription + ": the batch must report what it has written.");
    assertEquals(rows, expected.rows(), caseDescription + ": the batch must report all rows.");
    assertEquals(expected, storedOutput(task).written(), caseDescription + ": the finalized task must count the batch once.");
    FeatureStatistics statistics = statistics(task);
    assertEquals("rows=" + rows + " inserted=" + expected.inserted() + " updated=" + expected.updated() + " deleted="
        + expected.deleted() + " unchanged=" + (rows - expected.total()), describeCounts(statistics),
        caseDescription + ": unexpected statistics.");
  }

  protected List<String> failures() throws SQLException {
    List<String> failures = new ArrayList<>();
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT sql_state || ': ' || message FROM " + qualified("task_failures")
            + " ORDER BY seq")) {
      while (result.next())
        failures.add(result.getString(1));
    }
    return failures;
  }

  /**
   * Takes a snapshot of all rows of the given tables (including the history partitions), the version sequences of the given space
   * tables, the reported task outputs and the recorded failures.
   */
  protected Snapshot snapshot(List<String> spaceTables, List<String> otherTables) throws Exception {
    Map<String, Map<String, Map<String, Object>>> tables = new LinkedHashMap<>();
    Map<String, Long> sequences = new LinkedHashMap<>();
    for (String table : spaceTables) {
      tables.put(table, spaceTableRows(table));
      sequences.put(table + "_version_seq", queryLong("SELECT last_value FROM " + qualified(table + "_version_seq")));
    }
    for (String table : otherTables)
      tables.put(table, stagingRows(table));
    List<String> progress = new ArrayList<>();
    for (Report report : reportsSince(0))
      progress.add(report.taskOutput().toString());
    return new Snapshot(tables, sequences, progress, failures());
  }

  private Map<String, Map<String, Object>> spaceTableRows(String table) throws Exception {
    Map<String, Map<String, Object>> rows = new TreeMap<>();
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT id, version, next_version, operation, author, jsondata::TEXT AS jsondata, "
            + "ST_AsEWKT(geo) AS geo, i FROM " + qualified(table) + " ORDER BY id, version, next_version")) {
      while (result.next()) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", result.getString("id"));
        row.put("version", result.getLong("version"));
        row.put("next_version", result.getLong("next_version"));
        row.put("operation", result.getString("operation"));
        row.put("author", result.getString("author"));
        row.put("jsondata", MAPPER.readTree(result.getString("jsondata")));
        row.put("geo", result.getString("geo"));
        row.put("i", result.getLong("i"));
        String key = "id=" + row.get("id") + " version=" + row.get("version");
        while (rows.containsKey(key))
          key += "'";
        rows.put(key, row);
      }
    }
    return rows;
  }

  /**
   * @return The rows of a temporary table of a task, keyed by {@code i}
   */
  protected Map<String, Map<String, Object>> stagingRows(String table) throws Exception {
    Map<String, Map<String, Object>> rows = new TreeMap<>();
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("SELECT i, jsondata FROM " + qualified(table) + " ORDER BY i")) {
      while (result.next()) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("i", result.getLong("i"));
        row.put("jsondata", result.getString("jsondata"));
        rows.put(String.format("i=%05d", result.getLong("i")), row);
      }
    }
    return rows;
  }

  /**
   * @return A readable description of every difference between the two snapshots, empty if there is none
   */
  protected static List<String> differences(Snapshot expected, Snapshot actual) {
    List<String> differences = new ArrayList<>();
    for (String table : union(expected.tables().keySet(), actual.tables().keySet())) {
      Map<String, Map<String, Object>> before = expected.tables().getOrDefault(table, Map.of());
      Map<String, Map<String, Object>> after = actual.tables().getOrDefault(table, Map.of());
      for (String key : union(before.keySet(), after.keySet())) {
        Map<String, Object> rowBefore = before.get(key);
        Map<String, Object> rowAfter = after.get(key);
        if (rowBefore == null)
          differences.add(table + ": additional row " + describe(rowAfter));
        else if (rowAfter == null)
          differences.add(table + ": missing row " + describe(rowBefore));
        else
          for (String column : rowBefore.keySet())
            if (!Objects.equals(rowBefore.get(column), rowAfter.get(column))) {
              if (rowBefore.get(column) instanceof JsonNode jsonBefore && rowAfter.get(column) instanceof JsonNode jsonAfter)
                jsonDifferences(jsonBefore, jsonAfter, column, differences, table + " [" + key + "] ");
              else
                differences.add(table + " [" + key + "] " + column + ": " + format(rowBefore.get(column)) + " -> "
                    + format(rowAfter.get(column)));
            }
      }
    }
    for (String sequence : union(expected.sequences().keySet(), actual.sequences().keySet()))
      if (!Objects.equals(expected.sequences().get(sequence), actual.sequences().get(sequence)))
        differences.add("sequence " + sequence + ": " + expected.sequences().get(sequence) + " -> "
            + actual.sequences().get(sequence));
    if (!actual.failures().equals(expected.failures()))
      differences.add("task failures: " + expected.failures() + " -> " + actual.failures());
    return differences;
  }

  private static void jsonDifferences(JsonNode before, JsonNode after, String path, List<String> differences, String prefix) {
    if (before.isObject() && after.isObject()) {
      TreeSet<String> fields = new TreeSet<>();
      before.fieldNames().forEachRemaining(fields::add);
      after.fieldNames().forEachRemaining(fields::add);
      for (String field : fields) {
        JsonNode fieldBefore = before.get(field);
        JsonNode fieldAfter = after.get(field);
        if (fieldBefore == null)
          differences.add(prefix + path + "." + field + ": <absent> -> " + fieldAfter);
        else if (fieldAfter == null)
          differences.add(prefix + path + "." + field + ": " + fieldBefore + " -> <absent>");
        else if (!fieldBefore.equals(fieldAfter))
          jsonDifferences(fieldBefore, fieldAfter, path + "." + field, differences, prefix);
      }
    }
    else if (!before.equals(after))
      differences.add(prefix + path + ": " + before + " -> " + after);
  }

  private static String describe(Map<String, Object> row) {
    StringBuilder description = new StringBuilder();
    for (Iterator<Entry<String, Object>> it = row.entrySet().iterator(); it.hasNext(); ) {
      Entry<String, Object> column = it.next();
      description.append(column.getKey()).append("=").append(format(column.getValue()));
      if (it.hasNext())
        description.append(" ");
    }
    return description.toString();
  }

  private static Object format(Object value) {
    return value instanceof Long l && l == MAX_BIGINT ? "MAX" : value;
  }

  private static TreeSet<String> union(Iterable<String> a, Iterable<String> b) {
    TreeSet<String> union = new TreeSet<>();
    a.forEach(union::add);
    b.forEach(union::add);
    return union;
  }

  protected static String pointGeometry(double longitude) {
    return "{\"type\":\"Point\",\"coordinates\":[" + longitude + ",50.1,0]}";
  }

  protected static String feature(String id, String name, double longitude) {
    return "{\"type\":\"Feature\"" + (id == null ? "" : ",\"id\":\"" + id + "\"") + ",\"geometry\":" + pointGeometry(longitude)
        + ",\"properties\":{\"name\":\"" + name + "\"}}";
  }

  protected static String deletedFeature(String id) {
    return "{\"type\":\"Feature\",\"id\":\"" + id + "\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":true}}}";
  }

  protected static String quote(String identifier) {
    return "\"" + identifier.replace("\"", "\"\"") + "\"";
  }

  protected String qualified(String table) {
    return quote(schema) + "." + quote(table);
  }

  protected void execute(String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  protected long queryLong(String sql) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(sql)) {
      result.next();
      return result.getLong(1);
    }
  }

  protected boolean queryBoolean(String sql) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(sql)) {
      result.next();
      return result.getBoolean(1);
    }
  }

  protected List<String> queryStrings(String sql) throws SQLException {
    List<String> values = new ArrayList<>();
    try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(sql)) {
      while (result.next())
        values.add(result.getString(1));
    }
    return values;
  }

  protected String queryString(String sql) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery(sql)) {
      result.next();
      return result.getString(1);
    }
  }
}

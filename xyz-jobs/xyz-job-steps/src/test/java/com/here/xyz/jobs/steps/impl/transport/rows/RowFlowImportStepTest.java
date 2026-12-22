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

package com.here.xyz.jobs.steps.impl.transport.rows;

import static com.here.xyz.jobs.steps.Step.InputSet.DEFAULT_SET_NAME;
import static com.here.xyz.jobs.steps.Step.InputSet.USER_INPUTS;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.START_EXECUTION;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.SUCCESS_CALLBACK;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.INDEX_PLAN;
import static com.here.xyz.util.Random.randomAlpha;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.Step.InputSet;
import com.here.xyz.jobs.steps.execution.LambdaBasedStep;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.AnalyzeSpaceTable;
import com.here.xyz.jobs.steps.impl.AttachHashedHead;
import com.here.xyz.jobs.steps.impl.CreateIndex;
import com.here.xyz.jobs.steps.impl.DropIndexes;
import com.here.xyz.jobs.steps.impl.StepTest;
import com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format;
import com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep;
import com.here.xyz.jobs.steps.impl.transport.rows.ConvertGeoJsonToRowsDriver.TestStep;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.models.geojson.implementation.Properties;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.ARN;
import com.here.xyz.util.runtime.LambdaFunctionRuntime;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The row flow of an import into an empty layer, step by step as the compiler orders it: {@link ConvertGeoJsonToRows} with its workers
 * in the deployed worker function {@code job-step-row-worker} (the coordinator runs in this JVM through
 * {@link ConvertGeoJsonToRowsDriver}), the import of the row files into the detached hash-partitioned head, {@link RemoveRowFiles},
 * {@link BuildHashedHeadIndexes} and {@link AttachHashedHead}, with the deployed step lambda for the task callbacks.
 * <p>
 * {@link DropIndexes} runs without the deactivation of the space, because a step test validates each step right before it runs, and
 * the import rejects an inactive target. A failure callback of a task is not sent in a step test; the failure handling then runs on
 * a copy of the step with the SQL state of the failure, as the step lambda would run it.
 * </p>
 */
public class RowFlowImportStepTest extends StepTest {
  private static final String WORKER_ARN = "arn:aws:lambda:us-east-1:000000000000:function:job-step-row-worker";
  //Fewer concurrent leaves than in production, so that the local lambda starts fewer containers
  private static final int TEST_THREAD_COUNT = 4;
  private static final int FEATURES_PER_FILE = 20;
  private static final long INTERVAL_MILLIS = 500;
  private static final long CONVERSION_TIMEOUT_MILLIS = 300_000;
  private static final long FAILED_TASK_WAIT_MILLIS = 300_000;
  private static final ObjectMapper JSON = new ObjectMapper();
  private final List<String> stepIds = new ArrayList<>();
  private Integer previousSlots;

  @BeforeEach
  public void configureConversion() {
    previousSlots = Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP;
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = 2;
  }

  @AfterEach
  public void cleanUpSteps() throws SQLException {
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = previousSlots;
    deleteAllJobTables(stepIds);
  }

  /**
   * The rows equal those of the trigger path for the same input, the layer has an attached head with 16 leaves and every index, the
   * row files are gone, and the Hub reads the layer by id, by bbox and its statistics.
   */
  @Test
  public void loadsTheSameRowsAsTheTriggerPath() throws Exception {
    uploadInputs(features("a", null), features("b", null));
    Space reference = createTestSpace(new Space().withId(SPACE_ID + "_trigger"));
    sendLambdaStepRequestBlock(track(new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withVersionRef(new Ref(Ref.HEAD))
        .withFormat(Format.GEOJSON)
        .withSpaceId(reference.getId())
        .withInputSets(List.of(USER_INPUTS.get()))), true);

    String table = runRowFlowUntilAttached(SPACE_ID);
    for (SystemIndex index : SystemIndex.values())
      sendLambdaStepRequestBlock(new CreateIndex().withIndex(index).withSpaceId(SPACE_ID).withJobId(JOB_ID), true);
    sendLambdaStepRequestBlock(new AnalyzeSpaceTable().withSpaceId(SPACE_ID).withJobId(JOB_ID), true);

    assertEquals(checksum(tableName(reference)), checksum(table), "The row flow must load the rows of the trigger path");
    assertEquals(2L * FEATURES_PER_FILE, count(table));
    assertTrue(headAttached(table));
    assertEquals("p", headRelkind(DB_URL, table));
    assertEquals(HASHED_HEAD_LEAF_COUNT, leafCount(table));
    assertTrue(getSystemIndices(table).containsAll(List.of(SystemIndex.values())), "The root must have every system index");
    assertTrue(loadSpace(SPACE_ID).isActive());
    assertTrue(S3Client.getInstance().scanFolder(JOB_ID + "/" + stepIds.get(1) + "/").isEmpty(), //The conversion step
        "RemoveRowFiles must have removed the row files");

    assertEquals(2L * FEATURES_PER_FILE, getStatistics(SPACE_ID).getCount().getValue());
    Feature byId = XyzSerializable.deserialize(sendHubRequest("GET", "/spaces/" + SPACE_ID + "/features/a-3", null).body(),
        Feature.class);
    Feature referenceById = XyzSerializable.deserialize(sendHubRequest("GET", "/spaces/" + reference.getId() + "/features/a-3", null)
        .body(), Feature.class);
    assertEquals(referenceById.getGeometry().getJTSGeometry(), byId.getGeometry().getJTSGeometry());
    assertEquals((Object) referenceById.getProperties().get("test"), byId.getProperties().get("test"));
    FeatureCollection inBbox = XyzSerializable.deserialize(sendHubRequest("GET", "/spaces/" + SPACE_ID
        + "/bbox?west=7&south=49&east=9.5&north=51&limit=100", null).body(), FeatureCollection.class);
    assertEquals(2 * FEATURES_PER_FILE, inBbox.getFeatures().size());
  }

  /**
   * A resume of the import after a task whose load was committed, but not reported: the file is not loaded again.
   */
  @Test
  public void aResumeLoadsNoFileTwice() throws Exception {
    uploadInputs(features("a", null), features("b", null));
    String table = prepareTable(SPACE_ID);
    ConvertGeoJsonToRows convert = convert();
    TaskedImportFilesToSpace load = rowsImport(SPACE_ID, convert);
    sendLambdaStepRequest(load, START_EXECUTION, true);
    waitTillTaskItemsAreFinalized(load);
    execute("UPDATE public.\"job_data_" + load.getId() + "\" SET finalized = false, task_output = NULL WHERE task_id = 1");

    TaskedImportFilesToSpace resumed = XyzSerializable.fromMap(load.toMap(), TaskedImportFilesToSpace.class);
    runInProcess(resumed);
    resumed.execute(true);
    waitTillTaskItemsAreFinalized(resumed);
    sendLambdaStepRequest(resumed, SUCCESS_CALLBACK, true);

    assertEquals(2L * FEATURES_PER_FILE, count(table), "The resumed import must load every file once");
    assertFalse(headAttached(table));
  }

  /**
   * A manifest that lists one row more for a file than it holds passes the manifest check, then the check after the load fails.
   */
  @Test
  public void aRowCountMismatchFailsNotRetryableAndEmptiesTheLayer() throws Exception {
    uploadInputs(features("a", null), features("b", null));
    String table = prepareTable(SPACE_ID);
    ConvertGeoJsonToRows convert = convert();
    ObjectNode manifest = manifest(convert);
    ObjectNode firstFile = (ObjectNode) manifest.get("files").get(0);
    firstFile.put("rows", firstFile.get("rows").asLong() + 1);
    manifest.put("rowCount", manifest.get("rowCount").asLong() + 1);
    putManifest(convert, manifest);

    RuntimeException e = assertThrows(RuntimeException.class, () -> sendLambdaStepRequestBlock(rowsImport(SPACE_ID, convert), true));

    StepException failure = stepException(e);
    assertNotNull(failure, "Expected a StepException as cause of " + e);
    assertFalse(failure.isRetryable());
    assertEquals("Loaded 40 rows, the manifest lists 41", failure.getMessage());
    assertEquals("r", headRelkind(DB_URL, table), "The detached head is replaced by an empty single head");
    assertEquals(0, count(table));
  }

  /**
   * A row that the COPY rejects for its content (five fields) fails the import not retryable and drops the detached head.
   */
  @Test
  public void aContentErrorOfTheCopyIsFatalAndEmptiesTheLayer() throws Exception {
    uploadInputs(features("a", null), features("b", null));
    String table = prepareTable(SPACE_ID);
    ConvertGeoJsonToRows convert = convert();
    ObjectNode manifest = manifest(convert);
    ObjectNode secondFile = (ObjectNode) manifest.get("files").get(1);
    String rowFile = RowConversionMarkers.rowsPrefix(prefix(convert)) + secondFile.get("name").asText();
    String content = new String(S3Client.getInstance().loadObjectContent(rowFile), UTF_8);
    String broken = content.substring(0, content.length() - 1) + "\textra\n";
    S3Client.getInstance().putObject(rowFile, "text/tab-separated-values", broken.getBytes(UTF_8));
    secondFile.put("uncompressedBytes", broken.getBytes(UTF_8).length);
    putManifest(convert, manifest);
    TaskedImportFilesToSpace load = rowsImport(SPACE_ID, convert);

    sendLambdaStepRequest(load, START_EXECUTION, true);
    awaitFailedTask("job_data_" + load.getId(), load.getId(), 1);
    TaskedImportFilesToSpace failed = failedCopy(load, TaskedImportFilesToSpace.class, "22P04", "Import of " + rowFile
        + " failed: extra data after last expected column");

    assertFalse(onAsyncFailure(failed), "A content error of the COPY is not retryable");
    assertEquals("r", headRelkind(DB_URL, table), "The detached head is replaced by an empty single head");
    assertEquals(0, count(table));
  }

  /**
   * Two features with the same id pass the conversion and the load; the unique index of their leaf fails, which names the leaf and
   * the id and empties the layer.
   */
  @Test
  public void duplicateIdsFailTheLeafBuildWithTheLeafAndTheIds() throws Exception {
    uploadInputs(features("a", "dup"), features("b", "dup"));
    String table = prepareTable(SPACE_ID);
    ConvertGeoJsonToRows convert = convert();
    sendLambdaStepRequestBlock(rowsImport(SPACE_ID, convert), true);
    String leaf = queryStrings("SELECT c.relname FROM public.\"" + table + "_head\" h JOIN pg_class c ON c.oid = h.tableoid "
        + "WHERE h.id = 'dup' LIMIT 1").get(0);
    BuildHashedHeadIndexes build = buildStep(SPACE_ID);

    sendLambdaStepRequest(build, START_EXECUTION, true);
    awaitFailedTask("job_data_" + build.getId(), build.getId(), HASHED_HEAD_LEAF_COUNT - 1);
    BuildHashedHeadIndexes failed = failedCopy(build, BuildHashedHeadIndexes.class, "XYZ54", "Duplicate ids in leaf " + leaf
        + ": Key (id, next_version)=(dup, 9223372036854775807) is duplicated.");

    assertFalse(onAsyncFailure(failed), "A duplicate id is not retryable");
    String message = failed.getStatus().getErrorMessage();
    assertTrue(message.startsWith("Duplicate ids in leaf " + leaf + ": 1 ids occur more than once.") && message.contains("\"dup\""),
        message);
    assertEquals("r", headRelkind(DB_URL, table));
    assertEquals(0, count(table));
  }

  /**
   * An input without rows gives no import task; the layer ends empty with an attached hashed head.
   */
  @Test
  public void anInputWithoutRowsGivesAnEmptyAttachedHead() throws Exception {
    uploadInputFile(JOB_ID, "{\"id\":\"d1\",\"type\":\"Feature\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":true}}}\n"
        .getBytes(UTF_8), S3ContentType.APPLICATION_JSON);

    String table = runRowFlowUntilAttached(SPACE_ID);

    assertEquals(0, count(table));
    assertTrue(headAttached(table));
    assertEquals(HASHED_HEAD_LEAF_COUNT, leafCount(table));
  }

  private String runRowFlowUntilAttached(String spaceId) throws Exception {
    String table = prepareTable(spaceId);
    ConvertGeoJsonToRows convert = convert();
    sendLambdaStepRequestBlock(rowsImport(spaceId, convert), true);
    sendLambdaStepRequestBlock(new RemoveRowFiles().withConversionStepId(convert.getId()).withJobId(JOB_ID), true);
    BuildHashedHeadIndexes build = buildStep(spaceId);
    sendLambdaStepRequestBlock(build, true);
    sendLambdaStepRequestBlock(new AttachHashedHead()
        .withSpaceId(spaceId)
        .withJobId(JOB_ID)
        .withInputSets(List.of(new InputSet(build.getOutputSet(INDEX_PLAN)))), true);
    return table;
  }

  private String prepareTable(String spaceId) throws Exception {
    sendLambdaStepRequestBlock(new DropIndexes().withSpaceId(spaceId).withJobId(JOB_ID).withSpaceDeactivation(false)
        .withMaterializeLazyTable(true), true);
    return tableName(loadSpace(spaceId));
  }

  private ConvertGeoJsonToRows convert() throws Exception {
    TestStep convert = new TestStep(new S3RowConversionStorage(S3Client::getInstance), new LambdaWorkerInvoker(),
        Config.instance.JOBS_S3_BUCKET) {
      @Override
      protected String workerArn() {
        return WORKER_ARN;
      }
    };
    convert.withJobId(JOB_ID);
    convert.inputs = () -> Input.loadInputs(JOB_ID, DEFAULT_SET_NAME);
    track(convert);
    assertEquals("SUCCEEDED", ConvertGeoJsonToRowsDriver.run(convert, false, INTERVAL_MILLIS, CONVERSION_TIMEOUT_MILLIS).state());
    return convert;
  }

  private TaskedImportFilesToSpace rowsImport(String spaceId, ConvertGeoJsonToRows convert) {
    return track(new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withVersionRef(new Ref(Ref.HEAD))
        .withFormat(Format.ROWS_JSONB_V1)
        .withSpaceId(spaceId)
        .withInputSets(List.of(new InputSet(convert.getOutputSet(ConvertGeoJsonToRows.ROWS)))));
  }

  private BuildHashedHeadIndexes buildStep(String spaceId) {
    return track(new BuildHashedHeadIndexes()
        .withSpaceId(spaceId)
        .withJobId(JOB_ID)
        .withOnDemandIndexes(List.of())
        .withThreadCount(TEST_THREAD_COUNT));
  }

  private <S extends LambdaBasedStep<?>> S track(S step) {
    stepIds.add(step.getId());
    return step;
  }

  /**
   * Uploads one GeoJSON input per feature collection.
   */
  private void uploadInputs(FeatureCollection... inputs) throws IOException {
    for (FeatureCollection input : inputs)
      uploadInputFile(JOB_ID, (input.getFeatures().stream().map(feature -> XyzSerializable.serialize(feature))
          .collect(Collectors.joining("\n")) + "\n").getBytes(UTF_8), S3ContentType.APPLICATION_JSON);
  }

  /**
   * @param sharedId The id of the first feature, or null for an id with the prefix
   */
  private static FeatureCollection features(String prefix, String sharedId) {
    return new FeatureCollection().withFeatures(IntStream.range(0, FEATURES_PER_FILE)
        .mapToObj(i -> new Feature()
            .withId(i == 0 && sharedId != null ? sharedId : prefix + "-" + i)
            .withGeometry(new Point().withCoordinates(new PointCoordinates(8 + i / 100d, 50 + i / 100d)))
            .withProperties(new Properties().with("test", prefix + "-" + i)))
        .toList());
  }

  private static String prefix(ConvertGeoJsonToRows convert) {
    return RowConversionMarkers.stepPrefix(convert.getJobId(), convert.getId());
  }

  private ObjectNode manifest(ConvertGeoJsonToRows convert) throws IOException {
    ObjectNode manifest = (ObjectNode) JSON.readTree(S3Client.getInstance().loadObjectContent(RowConversionMarkers.manifest(
        prefix(convert))));
    assertEquals(2, ((ArrayNode) manifest.get("files")).size(), "One row file per input");
    return manifest;
  }

  private void putManifest(ConvertGeoJsonToRows convert, ObjectNode manifest) throws IOException {
    S3Client.getInstance().putObject(RowConversionMarkers.manifest(prefix(convert)), "application/json",
        JSON.writeValueAsBytes(manifest));
  }

  /**
   * The checksum of the rows of the head, without the clock timestamps, see /sql/import_rows_checksum.sql.
   */
  private String checksum(String table) throws Exception {
    String schema = "rowflow_" + randomAlpha(6).toLowerCase();
    String function = new String(getClass().getResourceAsStream("/sql/import_rows_checksum.sql").readAllBytes(), StandardCharsets.UTF_8)
        .replace("FUNCTION import_rows_checksum", "FUNCTION " + schema + ".import_rows_checksum");
    try {
      execute("CREATE SCHEMA " + schema);
      execute(function);
      return String.join("/", queryStrings("SELECT row_count || '/' || checksum FROM " + schema + ".import_rows_checksum('public.\""
          + table + "_head\"'::REGCLASS, true)"));
    }
    finally {
      execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    }
  }

  /**
   * Waits until the given number of tasks is finalized and no query of the step runs anymore, after a task failed.
   */
  private void awaitFailedTask(String jobTable, String stepId, int finalizedTasks) throws Exception {
    long deadline = System.currentTimeMillis() + FAILED_TASK_WAIT_MILLIS;
    while (!(queryStrings("SELECT count(*) FILTER (WHERE finalized) FROM public.\"" + jobTable + "\"").get(0)
        .equals(String.valueOf(finalizedTasks)) && !SQLQuery.isRunning(getDataSourceProvider(), false, "stepId", stepId))) {
      assertTrue(System.currentTimeMillis() < deadline, "The tasks without failure did not end in time");
      Thread.sleep(500);
    }
  }

  /**
   * @return A copy of the step in the state of the failure callback of a task, which carries the SQL state and the message
   */
  private static <S extends LambdaBasedStep<?>> S failedCopy(S step, Class<S> type, String sqlState, String message)
      throws ReflectiveOperationException {
    S failed = XyzSerializable.fromMap(step.toMap(), type);
    runInProcess(failed);
    failed.getStatus().setErrorCode(sqlState);
    failed.getStatus().setErrorMessage(message);
    return failed;
  }

  private static boolean onAsyncFailure(TaskedSpaceBasedStep<?, ?, ?> step) throws Exception {
    Method onAsyncFailure = TaskedSpaceBasedStep.class.getDeclaredMethod("onAsyncFailure");
    onAsyncFailure.setAccessible(true);
    return (boolean) onAsyncFailure.invoke(step);
  }

  /**
   * Prepares the step for a call in the test JVM as LambdaBasedStep.LambdaBasedStepExecutor does for a simulated request.
   */
  private static void runInProcess(LambdaBasedStep<?> step) throws ReflectiveOperationException {
    new LambdaFunctionRuntime(new SimulatedContext("localLambda", null), step.getGlobalStepId());
    setField(step, "ownLambdaArn", new ARN(LAMBDA_ARN));
    setField(step, "isSimulation", true);
  }

  private static void setField(LambdaBasedStep<?> step, String fieldName, Object value) throws ReflectiveOperationException {
    Field field = LambdaBasedStep.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(step, value);
  }

  private static StepException stepException(Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause())
      if (cause instanceof StepException stepException)
        return stepException;
    return null;
  }

  private int leafCount(String table) throws SQLException {
    return Integer.parseInt(queryStrings("SELECT count(*) FROM pg_inherits WHERE inhparent = 'public.\"" + table + "_head\"'::REGCLASS")
        .get(0));
  }

  /**
   * @return The rows in the head of the table, also if it is detached
   */
  private long count(String table) throws SQLException {
    return Long.parseLong(queryStrings("SELECT count(*) FROM public.\"" + table + "_head\"").get(0));
  }

  private List<String> queryStrings(String sql) throws SQLException {
    try (Connection connection = getTestDatabaseConnection(); Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      List<String> values = new ArrayList<>();
      while (rs.next())
        values.add(rs.getString(1));
      return values;
    }
  }

  private void execute(String sql) throws SQLException {
    try (Connection connection = getTestDatabaseConnection(); Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }
}

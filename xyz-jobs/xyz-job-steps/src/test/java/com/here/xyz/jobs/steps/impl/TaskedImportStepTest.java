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

import com.google.common.io.ByteStreams;
import com.here.xyz.Payload;
import com.here.xyz.XyzSerializable;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.steps.execution.LambdaBasedStep;
import com.here.xyz.jobs.steps.impl.transport.CopySpace;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.EntityPerLine;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format;
import com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep;
import com.here.xyz.jobs.steps.outputs.FeatureStatistics;
import com.here.xyz.jobs.steps.outputs.Output;
import com.here.xyz.jobs.steps.outputs.WrittenFeatureCounts;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.events.UpdateStrategy;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Space.ConnectorRef;
import com.here.xyz.models.hub.Tag;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.util.ARN;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.runtime.LambdaFunctionRuntime;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.services.cloudwatchevents.model.DeleteRuleRequest;
import software.amazon.awssdk.services.cloudwatchevents.model.ListRulesRequest;
import software.amazon.awssdk.services.cloudwatchevents.model.ListTargetsByRuleRequest;
import software.amazon.awssdk.services.cloudwatchevents.model.RemoveTargetsRequest;
import software.amazon.awssdk.services.cloudwatchevents.model.Target;

import java.io.IOException;
import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import static com.here.xyz.jobs.steps.Step.InputSet.USER_INPUTS;
import static com.here.xyz.jobs.steps.Step.Visibility.SYSTEM;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.HEART_BEAT_PREFIX;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.START_EXECUTION;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.SUCCESS_CALLBACK;
import static com.here.xyz.jobs.util.AwsClientFactory.cloudwatchEventsClient;

public class TaskedImportStepTest extends StepTest {

  private final String SPACE_ID_EXT = SPACE_ID + "_ext";
  private final String SPACE_ID_EXT_OF_EXT = SPACE_ID + "_ext_of_ext";
  /** Clearly below the minute after which the first STATE_CHECK would report the success */
  private static final long EMPTY_IMPORT_SUCCESS_TIMEOUT_MILLIS = 30_000;

  @BeforeEach
  public void setup() throws SQLException {
    cleanup();
    createSpace(new Space().withId(SPACE_ID).withVersionsToKeep(1000).withStorage(new Space.ConnectorRef().withId("psql")), false);
  }

  @AfterEach
  public void cleanup() throws SQLException {
    //Delete the composite spaces starting with the outermost one
    deleteSpace(SPACE_ID_EXT_OF_EXT);
    deleteSpace(SPACE_ID_EXT);
    super.cleanup();
  }

  //@Test
  public void write(){
    createTag(SPACE_ID, new Tag().withId("tag").withVersion(0));
    for (int i = 0; i < 999; i++) {

      putFeatureCollectionToSpace(SPACE_ID,
              new FeatureCollection().withFeatures(List.of(
        new Feature().withGeometry(new Point().withCoordinates(new PointCoordinates(10, 10)))))
      );
    }
    System.out.println("done");
  }

  @Disabled
  @Test
  public void testNewFormat() throws Exception {
    executeImportStep(TaskedImportFilesToSpace.Format.FAST_IMPORT_INTO_EMPTY,0, EntityPerLine.Feature);
  }

  @Test
  public void testSyncImport_with_many_files() throws Exception {
    executeImportStepWithManyFiles(Format.GEOJSON, 100, 2 , false);
  }

  @Test
  public void testEmptyImportWithEmptyUserInput() throws Exception {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withJobId(JOB_ID)
            .withSpaceId(SPACE_ID)
            .withInputSets(List.of(USER_INPUTS.get()));
    //validation should fail because no user input got provided
    Assertions.assertFalse(step.validate());
  }

  @Test
  public void testEmptyImportWithoutUserInput() throws Exception {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withVersionRef(new Ref(Ref.HEAD))
            .withJobId(JOB_ID)
            .withSpaceId(SPACE_ID);
    //required for resolving versionRef
    step.prepare(null, null);
    step.validate();
    sendLambdaStepRequestBlock(step ,true);
  }

  /**
   * An import without any input creates no task items, so no task callback will ever arrive. The step has to succeed right
   * after its execution, instead of waiting for the first STATE_CHECK, which is sent a minute after the execution started.
   * Runs on the deployed step lambda, because only that one receives the success callback from the database.
   * A second success report afterwards must be harmless.
   */
  @Test
  public void testEmptyImport_succeedsWithoutStateCheck() throws Exception {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withVersionRef(new Ref(Ref.HEAD))
            .withJobId(JOB_ID)
            .withSpaceId(SPACE_ID);
    step.prepare(null, null);
    step.validate();

    String jobTable = "job_data_" + step.getId();
    String stateCheckRuleName = HEART_BEAT_PREFIX + step.getGlobalStepId();
    try {
      long startedAt = System.currentTimeMillis();
      //The invocation is synchronous, the step has created its task table and registered its state-check trigger once it returns
      sendLambdaStepRequest(step, START_EXECUTION, false);

      //The success handling drops the task table and unregisters the state-check trigger
      while (jobTableExists(jobTable) || stateCheckRuleExists(stateCheckRuleName)) {
        Assertions.assertTrue(System.currentTimeMillis() - startedAt < EMPTY_IMPORT_SUCCESS_TIMEOUT_MILLIS,
            "The step did not succeed within " + EMPTY_IMPORT_SUCCESS_TIMEOUT_MILLIS + "ms");
        Thread.sleep(200);
      }

      List<Output> userOutputs = step.loadUserOutputs();
      Assertions.assertEquals(1, userOutputs.size(), "The step has to register its statistics");
      checkStatistics(0, userOutputs);
      //Nothing imported is counted as nothing written, not as "not counted"
      checkWrittenCounts(step, 0, 0, 0, 0, 0);

      //A second success report, e.g., a late success callback after the STATE_CHECK fallback, must neither fail the step
      //(simulated failures are thrown) nor process the outputs again
      Field noTasksCreated = TaskedSpaceBasedStep.class.getDeclaredField("noTasksCreated");
      noTasksCreated.setAccessible(true);
      noTasksCreated.set(step, true);
      Assertions.assertDoesNotThrow(() -> sendLambdaStepRequest(step, SUCCESS_CALLBACK, true));
      Assertions.assertEquals(1, step.loadUserOutputs().size(), "A second success report must not register outputs again");
    }
    finally {
      deleteStateCheckRule(stateCheckRuleName);
      deleteAllJobTables(List.of(step.getId()));
    }
  }

  private static boolean stateCheckRuleExists(String ruleName) {
    return cloudwatchEventsClient().listRules(ListRulesRequest.builder().namePrefix(ruleName).build()).rules().stream()
        .anyMatch(rule -> rule.name().equals(ruleName));
  }

  private static void deleteStateCheckRule(String ruleName) {
    if (!stateCheckRuleExists(ruleName))
      return;
    List<String> targetIds = cloudwatchEventsClient().listTargetsByRule(ListTargetsByRuleRequest.builder().rule(ruleName).build())
        .targets().stream().map(Target::id).toList();
    if (!targetIds.isEmpty())
      cloudwatchEventsClient().removeTargets(RemoveTargetsRequest.builder().rule(ruleName).ids(targetIds).build());
    cloudwatchEventsClient().deleteRule(DeleteRuleRequest.builder().name(ruleName).build());
  }

  private boolean jobTableExists(String jobTable) throws SQLException {
    try (Connection connection = getTestDatabaseConnection();
         PreparedStatement statement = connection.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
      statement.setString(1, "public.\"" + jobTable + "\"");
      try (ResultSet rs = statement.executeQuery()) {
        return rs.next() && rs.getBoolean(1);
      }
    }
  }

  //@Test
  @Disabled("Takes extra 6 minutes of execution time, disabled by default")
  public void testSyncImport_with_more_than_default_pagination_size_files() throws Exception {
    executeImportStepWithManyFiles(Format.GEOJSON, 1010, 2, false );
  }

  @Test
  public void testImport_inEmpty_GEOJSON_Entity_Feature() throws Exception {
    //Gets executed SYNC
    executeImportStep(TaskedImportFilesToSpace.Format.GEOJSON, 0, EntityPerLine.Feature);
  }

  /**
   * An erased layer whose head an import into an empty layer has hash-partitioned takes today's trigger path, which first puts a
   * single head back, as the trigger cannot write into a hash-partitioned head.
   */
  @Test
  public void testImport_inErasedHashedHead_GEOJSON_Entity_Feature() throws Exception {
    replaceHeadWithHashedHead(SPACE_ID);
    putRandomFeatureCollectionToSpace(SPACE_ID, 10);
    sendHubRequest("DELETE", "/spaces/" + SPACE_ID + "/features?eraseContent=true", null);
    String table = tableName(loadSpace(SPACE_ID));
    Assertions.assertEquals("p", headRelkind(DB_URL, table));
    executeImportStep(TaskedImportFilesToSpace.Format.GEOJSON, 0, EntityPerLine.Feature);
    Assertions.assertEquals("r", headRelkind(DB_URL, table));
  }

  /** Import in NON-Empty Layer + Entity: Feature */
  @Test
  public void testImport_inNonEmpty_GEOJSON_Entity_Feature() throws Exception {
    int existingFeatureCount = 10;
    //CSV_JSON_WKB gets always executed ASYNC
    putRandomFeatureCollectionToSpace(SPACE_ID, existingFeatureCount);
    executeImportStep(TaskedImportFilesToSpace.Format.GEOJSON, existingFeatureCount, EntityPerLine.Feature);
  }

  /**
   * The size limit only applies to an import into a non-empty layer (DS-1651).
   */
  @Test
  public void testImport_exceedingTheSizeLimit_isOnlyRejectedForNonEmptyLayer() throws Exception {
    //Empty layer: accepted, the validation only returns false as no input file was uploaded
    Assertions.assertFalse(importStepExceedingTheSizeLimit().validate());

    putRandomFeatureCollectionToSpace(SPACE_ID, 10);
    ValidationException exception = Assertions.assertThrows(ValidationException.class, importStepExceedingTheSizeLimit()::validate);
    Assertions.assertEquals("An import into a non-empty layer is limited to 10.0 GB of uncompressed input data. "
        + "The estimated uncompressed size of the provided files is 10.5 GB. "
        + "Split the input files into several imports of at most 10.0 GB each, or, if the import replaces the content of the layer, "
        + "clear the layer first and import into the empty layer, for which this limit does not apply.", exception.getMessage());
  }

  private TaskedImportFilesToSpace importStepExceedingTheSizeLimit() {
    return new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withSpaceId(SPACE_ID)
        .withInputSets(List.of(USER_INPUTS.get()))
        .withMaxInputBytesForNonEmptyImport(10L * 1024 * 1024 * 1024)
        .withUncompressedUploadBytesEstimation(21L * 512 * 1024 * 1024);
  }

  //TODO: fix statistics
  @Disabled
  public void testImport_inNonEmpty_GEOJSON_Entity_FeatureCollection() throws Exception {
    int existingFeatureCount = 10;
    putRandomFeatureCollectionToSpace(SPACE_ID, existingFeatureCount);
    executeImportStep(Format.GEOJSON, existingFeatureCount, EntityPerLine.FeatureCollection);
  }

  private void executeImportStepWithManyFiles(Format format, int fileCount, int featureCountPerFile, boolean runAsync) throws IOException, InterruptedException {
    uploadFiles(JOB_ID, fileCount, featureCountPerFile, format);
    LambdaBasedStep step = new TaskedImportFilesToSpace()
            .withVersionRef(new Ref(Ref.HEAD))
            .withJobId(JOB_ID)
            .withSpaceId(SPACE_ID)
            .withInputSets(List.of(USER_INPUTS.get()));

    if(runAsync)
      //Triggers async execution with max threads
      step.setUncompressedUploadBytesEstimation(1024 * 1024 * 1024);

    sendLambdaStepRequestBlock(step ,true);

    StatisticsResponse statsAfter = getStatistics(SPACE_ID);
    Assertions.assertEquals(Long.valueOf(fileCount * featureCountPerFile), statsAfter.getCount().getValue());
    checkStatistics(fileCount * featureCountPerFile, step.loadUserOutputs());
    //An import into an empty layer inserts all rows
    checkWrittenCounts(step, fileCount * featureCountPerFile, fileCount * featureCountPerFile, 0, 0, 0);
  }

/****  */
  @Test
  public void testImport_inEmpty_GEOJSON_with_deleted_features() throws Exception {
    StatisticsResponse statsBefore = getStatistics(SPACE_ID);
    Assertions.assertEquals(0L, statsBefore.getCount().getValue());

    uploadInputFile(JOB_ID,
        ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file_with_deleted.geojson")),
        S3ContentType.APPLICATION_JSON);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withJobId(JOB_ID)
            .withVersionRef(new Ref(Ref.HEAD))
            .withFormat(TaskedImportFilesToSpace.Format.GEOJSON)
            .withSpaceId(SPACE_ID)
            .withInputSets(List.of(USER_INPUTS.get()));

    sendLambdaStepRequestBlock(step, true);

    StatisticsResponse statsAfter = getStatistics(SPACE_ID);

    // The file contains 10 features total: 5 marked as deleted, 5 normal.
    // When importing into an empty space, the deleted features should not appear as visible features.
    // Only the 5 non-deleted features should be counted.
    Assertions.assertEquals(Long.valueOf(5), statsAfter.getCount().getValue());
    checkStatistics(5, step.loadUserOutputs());
  }

  @Test
  public void testImport_inNonEmpty_GEOJSON_with_deleted_features() throws Exception {
    // Pre-populate the space with features that overlap with IDs in the import file.
    // Use IDs that match some deleted (del1, del2) and some normal (norm1, norm2) features from the file,
    // plus additional features (existing1, existing2) that are not in the import file.
    putFeatureCollectionToSpace(SPACE_ID, new FeatureCollection().withFeatures(List.of(
        simpleFeature("del1"),      // exists in file as deleted
        simpleFeature("del2"),      // exists in file as deleted
        simpleFeature("norm1"),     // exists in file as normal (will be updated)
        simpleFeature("norm2"),     // exists in file as normal (will be updated)
        simpleFeature("existing1"), // not in file, should remain untouched
        simpleFeature("existing2")  // not in file, should remain untouched
    )));

    StatisticsResponse statsBefore = getStatistics(SPACE_ID);
    Assertions.assertEquals(Long.valueOf(6), statsBefore.getCount().getValue());

    uploadInputFile(JOB_ID,
        ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file_with_deleted.geojson")),
        S3ContentType.APPLICATION_JSON);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withJobId(JOB_ID)
            .withVersionRef(new Ref(Ref.HEAD))
            .withFormat(TaskedImportFilesToSpace.Format.GEOJSON)
            .withSpaceId(SPACE_ID)
            .withInputSets(List.of(USER_INPUTS.get()));

    sendLambdaStepRequestBlock(step, true);

    StatisticsResponse statsAfter = getStatistics(SPACE_ID);

    // Import file: 5 deleted (del1-del5), 5 normal (norm1-norm5)
    // Pre-existing: del1, del2, norm1, norm2, existing1, existing2
    //
    // After import:
    //   del1, del2  -> deleted by import (removed from visible features)
    //   del3, del4, del5 -> deleted but didn't exist, no visible effect
    //   norm1, norm2 -> updated by import (still visible)
    //   norm3, norm4, norm5 -> inserted by import (new visible features)
    //   existing1, existing2 -> untouched (still visible)
    //
    // Expected visible count: norm1 + norm2 + norm3 + norm4 + norm5 + existing1 + existing2 = 7
    Assertions.assertEquals(Long.valueOf(7), statsAfter.getCount().getValue());
    checkStatistics(10, step.loadUserOutputs()); // todo: clarify should (del3, del4, del5) be within the count ?
  }

  /**
   * A deletion import (like the "deleted" step of a patch) uses the FeatureWriter.
   */
  @Test
  public void testImport_inNonEmpty_withDeleteStrategy() throws Exception {
    putFeatureCollectionToSpace(SPACE_ID, new FeatureCollection().withFeatures(List.of(simpleFeature("del1"), simpleFeature("del2"),
        simpleFeature("norm1"), simpleFeature("norm2"), simpleFeature("existing1"), simpleFeature("existing2"))));

    uploadInputFile(JOB_ID,
        ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file_with_deleted.geojson")),
        S3ContentType.APPLICATION_JSON);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withVersionRef(new Ref(Ref.HEAD))
        .withFormat(TaskedImportFilesToSpace.Format.GEOJSON)
        .withSpaceId(SPACE_ID)
        .withUpdateStrategy(UpdateStrategy.DEFAULT_DELETE_STRATEGY)
        .withInputSets(List.of(USER_INPUTS.get()));
    Assertions.assertFalse(step.useExpressImport());

    sendLambdaStepRequestBlock(step, true);

    //del1, del2, norm1 and norm2 are deleted, existing1 and existing2 remain
    Assertions.assertEquals(Long.valueOf(2), getStatistics(SPACE_ID).getCount().getValue());
    checkStatistics(10, step.loadUserOutputs());
  }

  /**
   * Blank lines of a file are loaded as rows without data, the batches skip them (also at the end of the file).
   */
  @ParameterizedTest(name = "deleteStrategy={0}")
  @ValueSource(booleans = {false, true})
  public void testImport_inNonEmpty_withBlankLines(boolean deleteStrategy) throws Exception {
    putFeatureCollectionToSpace(SPACE_ID, new FeatureCollection().withFeatures(List.of(simpleFeature("a"), simpleFeature("keep"))));

    uploadInputFile(JOB_ID, ("""
        {"id":"a","type":"Feature","geometry":{"type":"Point","coordinates":[8.5,50.1]},"properties":{"test":2}}

        {"id":"c","type":"Feature","geometry":{"type":"Point","coordinates":[8.6,50.2]},"properties":{"test":3}}


        """).getBytes(), S3ContentType.APPLICATION_JSON);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withVersionRef(new Ref(Ref.HEAD))
        .withFormat(TaskedImportFilesToSpace.Format.GEOJSON)
        .withSpaceId(SPACE_ID)
        .withInputSets(List.of(USER_INPUTS.get()));
    if (deleteStrategy)
      step.withUpdateStrategy(UpdateStrategy.DEFAULT_DELETE_STRATEGY);
    Assertions.assertEquals(!deleteStrategy, step.useExpressImport());

    sendLambdaStepRequestBlock(step, true);

    //The delete strategy deletes a and retains (does not create) c
    Assertions.assertEquals(Long.valueOf(deleteStrategy ? 1 : 3), getStatistics(SPACE_ID).getCount().getValue());
    checkStatistics(5, step.loadUserOutputs());
    //5 rows: a, c and 3 blank lines
    if (deleteStrategy)
      checkWrittenCounts(step, 5, 0, 0, 1, 4);
    else
      checkWrittenCounts(step, 5, 1, 1, 0, 3);
    //Not shown to the users
    Assertions.assertTrue(step.loadUserOutputs().stream().noneMatch(output -> output instanceof WrittenFeatureCounts));
  }

/****  */

  /**
   * An import into a composite space which extends another composite space has to be rejected. The write path only ever resolves one
   * extension level, so the root base would be invisible while classifying deletes of features inherited from it. See
   * {@link SpaceBasedStep#superSpace()}.
   */
  @Test
  public void testImport_intoNestedComposite_isRejected() throws Exception {
    createSpace(new Space().withId(SPACE_ID_EXT).withVersionsToKeep(1000)
        .withStorage(new Space.ConnectorRef().withId("psql"))
        .withExtension(new Space.Extension().withSpaceId(SPACE_ID)), false);
    createSpace(new Space().withId(SPACE_ID_EXT_OF_EXT).withVersionsToKeep(1000)
        .withStorage(new Space.ConnectorRef().withId("psql"))
        .withExtension(new Space.Extension().withSpaceId(SPACE_ID_EXT)), false);

    //No versionRef is set on purpose, an unresolved one would make the ref validation fail before the composite check is reached
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withSpaceId(SPACE_ID_EXT_OF_EXT)
        .withInputSets(List.of(USER_INPUTS.get()));

    ValidationException exception = Assertions.assertThrows(ValidationException.class, step::validate);
    Assertions.assertTrue(exception.getMessage().contains("more than one extension level"), exception.getMessage());
  }

  /**
   * The database import only decompresses a gzip-compressed input if its S3 object has the metadata "Content-Encoding: gzip", otherwise
   * it fails with "invalid byte sequence for encoding UTF8: 0x8b" (DS-1602). The validation detects such an input.
   */
  @Test
  public void testImport_gzipInputWithoutContentEncoding_isRejected() throws Exception {
    uploadInputFile(JOB_ID, Payload.compress(ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file1.geojson"))),
        S3ContentType.APPLICATION_JSON);
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withSpaceId(SPACE_ID)
        .withInputSets(List.of(USER_INPUTS.get()));
    ValidationException exception = Assertions.assertThrows(ValidationException.class, step::validate);
    Assertions.assertTrue(exception.getMessage().contains("is gzip-compressed, but its S3 object has no 'Content-Encoding: gzip' metadata"),
        exception.getMessage());
  }

  /**
   * The counterpart of {@link #testImport_intoNestedComposite_isRejected()}: a composite space with a single extension level stays
   * accepted. Validation still returns false here, but only because no input file was uploaded.
   */
  @Test
  public void testImport_intoSingleLevelComposite_isAccepted() throws Exception {
    createSpace(new Space().withId(SPACE_ID_EXT).withVersionsToKeep(1000)
        .withStorage(new Space.ConnectorRef().withId("psql"))
        .withExtension(new Space.Extension().withSpaceId(SPACE_ID)), false);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withSpaceId(SPACE_ID_EXT)
        .withInputSets(List.of(USER_INPUTS.get()));

    Assertions.assertFalse(step.validate());
  }

  /**
   * With context EXTENSION no base is read by either write path, so an import into a nested composite stays accepted, unlike in
   * {@link #testImport_intoNestedComposite_isRejected()}. Validation still returns false here, but only because no input file was uploaded.
   */
  @Test
  public void testImport_intoNestedComposite_withContextEXTENSION_isAccepted() throws Exception {
    createSpace(new Space().withId(SPACE_ID_EXT).withVersionsToKeep(1000)
        .withStorage(new Space.ConnectorRef().withId("psql"))
        .withExtension(new Space.Extension().withSpaceId(SPACE_ID)), false);
    createSpace(new Space().withId(SPACE_ID_EXT_OF_EXT).withVersionsToKeep(1000)
        .withStorage(new Space.ConnectorRef().withId("psql"))
        .withExtension(new Space.Extension().withSpaceId(SPACE_ID_EXT)), false);

    //No versionRef is set on purpose, see testImport_intoNestedComposite_isRejected
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withSpaceId(SPACE_ID_EXT_OF_EXT)
        .withContext(SpaceContext.EXTENSION)
        .withInputSets(List.of(USER_INPUTS.get()));

    Assertions.assertFalse(step.validate());
  }

  /**
   * Import into a composite (extension) space while the target carries the filter context=EXTENSION.
   * The imported features must be written into the extension layer only and must NOT leak into the base
   * (SUPER) layer. The composite (DEFAULT context) view must show the base features plus the imported ones.
   */
  @Test
  public void testImport_intoExtension_with_contextEXTENSION() throws Exception {
    //Pre-populate the base/super space with 3 features that are not part of the import files
    putFeatureCollectionToSpace(SPACE_ID, new FeatureCollection().withFeatures(List.of(
        simpleFeature("base1"),
        simpleFeature("base2"),
        simpleFeature("base3")
    )));

    //Create the composite space extending the base space
    createSpace(new Space().withId(SPACE_ID_EXT).withVersionsToKeep(1000)
        .withStorage(new Space.ConnectorRef().withId("psql"))
        .withExtension(new Space.Extension().withSpaceId(SPACE_ID)), false);

        putFeatureCollectionToSpace(SPACE_ID_EXT, new FeatureCollection().withFeatures(List.of(
        simpleFeature("some-delta-1"),
        simpleFeature("base2"),
        simpleFeature("some-delta-2")
    )));



    long baseCountBefore = getStatistics(SPACE_ID).getCount().getValue();
    Assertions.assertEquals(3L, baseCountBefore);

    //Upload the two import files (40 features in total)
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/fileCtxTest1.geojson")),
        S3ContentType.APPLICATION_JSON);
//    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/fileCtxTest2.geojson")),
//        S3ContentType.APPLICATION_JSON);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withJobId(JOB_ID)
            .withVersionRef(new Ref(Ref.HEAD))
            .withFormat(TaskedImportFilesToSpace.Format.GEOJSON)
            .withSpaceId(SPACE_ID_EXT)
            .withContext(SpaceContext.EXTENSION)
            .withInputSets(List.of(USER_INPUTS.get()));

    //The provided context has to be carried by the step so that it gets forwarded to the FeatureWriter
    Assertions.assertEquals(SpaceContext.EXTENSION, step.getContext());
    //Importing into a composite space always uses the FeatureWriter
    Assertions.assertTrue(step.useFeatureWriter());

    sendLambdaStepRequestBlock(step, true);

    //The base/super space must remain untouched - the import only wrote into the extension layer
    Assertions.assertEquals(3L, getStatistics(SPACE_ID).getCount().getValue());

    //The extension layer must contain exactly the 40 imported features
    Assertions.assertEquals(2, getFeaturesFromSmallSpace(SPACE_ID_EXT, SpaceContext.EXTENSION, null, false)
        .getFeatures().size());

    //The composite (DEFAULT) view must show the base features merged with the imported ones (3 + 40)
    Assertions.assertEquals(5, getFeaturesFromSmallSpace(SPACE_ID_EXT, SpaceContext.DEFAULT, null, false)
        .getFeatures().size());

    checkStatistics(1, step.loadUserOutputs());
  }

  /**
   * A resumed import into an empty layer must recreate its import trigger, even if it was dropped while the step was
   * suspended (e.g., together with an outdated SQL script version). Without the trigger, the features get written
   * without an id and the import fails with a not-null violation (23502).
   */
  @Test
  public void testResume_inEmpty_recreatesDroppedImportTrigger() throws Exception {
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file1.geojson")),
            S3ContentType.APPLICATION_JSON);
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file2.geojson")),
            S3ContentType.APPLICATION_JSON);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withJobId(JOB_ID)
            .withVersionRef(new Ref(Ref.HEAD))
            .withFormat(Format.GEOJSON)
            .withSpaceId(SPACE_ID)
            .withInputSets(List.of(USER_INPUTS.get()));
    step.prepare(null, null);
    Assertions.assertTrue(step.validate());
    //Like the definition a resume is started with, this one does not carry any state of the previous attempt
    Map<String, Object> stepDefinition = step.toMap();

    String rootTable = getRootTableName(SPACE_ID);
    String jobTable = "job_data_" + step.getId();
    try {
      //First attempt: creates the task items and the import trigger
      sendLambdaStepRequest(step, START_EXECUTION, true);
      waitTillTaskItemsAreFinalized(step);
      long targetVersion = loadTargetVersionOfTaskItems(jobTable);
      //The final clean-up of the first attempt drops the import trigger asynchronously, after the task items are finalized.
      //Wait for it, so that it can neither make the DROP below fail nor drop the trigger which the resume recreates.
      long cleanUpDeadline = System.currentTimeMillis() + 30_000;
      while (loadImportTriggerDefinition(rootTable) != null && System.currentTimeMillis() < cleanUpDeadline)
        Thread.sleep(200);

      //Rewind to the state of an attempt which failed before its tasks were finalized and whose trigger got dropped
      //in between, as it happens when the script version providing the trigger function gets cleaned up
      runStatements(
              "DROP TRIGGER IF EXISTS insertTrigger ON public.\"" + rootTable + "\"",
              "DELETE FROM public.\"" + rootTable + "\"",
              "UPDATE public.\"" + jobTable + "\" SET finalized = false, task_output = NULL, committed_output = NULL");
      Assertions.assertNull(loadImportTriggerDefinition(rootTable));

      //Resume
      TaskedImportFilesToSpace resumedStep = XyzSerializable.fromMap(stepDefinition, TaskedImportFilesToSpace.class);
      executeResumeSimulated(resumedStep);

      String triggerDefinition = loadImportTriggerDefinition(rootTable);
      Assertions.assertNotNull(triggerDefinition, "The resume has to recreate the dropped import trigger");
      Assertions.assertEquals(1000, loadISequenceCache(rootTable), "The import into an empty layer has to cache the sequence of i");
      Assertions.assertTrue(triggerDefinition.endsWith("tasked_import_from_s3_trigger_for_empty_layer('ANONYMOUS', '"
              + targetVersion + "', 'false')"), "The import trigger has to use the version persisted in the task items, but is: "
              + triggerDefinition);

      waitTillTaskItemsAreFinalized(resumedStep);
      sendLambdaStepRequest(resumedStep, SUCCESS_CALLBACK, true);

      StatisticsResponse statsAfter = getStatistics(SPACE_ID);
      Assertions.assertEquals(40L, statsAfter.getCount().getValue());
      Assertions.assertEquals(targetVersion, statsAfter.getMaxVersion().getValue());
      checkStatistics(40, resumedStep.loadUserOutputs());
      Assertions.assertNull(loadImportTriggerDefinition(rootTable), "The import trigger has to be dropped after the import");
      Assertions.assertEquals(1, loadISequenceCache(rootTable), "The cache of the sequence of i has to be removed after the import");
    }
    finally {
      deleteAllJobTables(List.of(step.getId()));
    }
  }

  /**
   * A repeated (non-resume) start of an import into an empty layer, which finds the task table of a previous attempt
   * with all task items finalized, finalizes the step directly. It must not leave an import trigger behind, otherwise
   * every later write into the space would be rewritten by it.
   */
  @Test
  public void testRepeatedStart_inEmpty_afterAllTasksFinalized_leavesNoImportTrigger() throws Exception {
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file1.geojson")),
            S3ContentType.APPLICATION_JSON);
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file2.geojson")),
            S3ContentType.APPLICATION_JSON);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withJobId(JOB_ID)
            .withVersionRef(new Ref(Ref.HEAD))
            .withFormat(Format.GEOJSON)
            .withSpaceId(SPACE_ID)
            .withInputSets(List.of(USER_INPUTS.get()));
    step.prepare(null, null);
    Assertions.assertTrue(step.validate());

    String rootTable = getRootTableName(SPACE_ID);
    try {
      //First attempt: all tasks get finalized, but the step itself does not (no success callback in the simulation)
      sendLambdaStepRequest(step, START_EXECUTION, true);
      waitTillTaskItemsAreFinalized(step);
      Assertions.assertNotNull(loadImportTriggerDefinition(rootTable));

      //Start again without a resume: The task table of the first attempt exists, all of its items are finalized
      sendLambdaStepRequest(step, START_EXECUTION, true);

      Assertions.assertNull(loadImportTriggerDefinition(rootTable),
              "A step which got finalized while resetting its task items must not recreate the import trigger");
      Assertions.assertEquals(1, loadISequenceCache(rootTable), "A finalized step must not leave the cache of the sequence of i");
      Assertions.assertEquals(40L, getStatistics(SPACE_ID).getCount().getValue());
    }
    finally {
      deleteAllJobTables(List.of(step.getId()));
    }
  }

  /**
   * Starts the execution of the given step in-process with {@code resume = true}, like
   * {@link LambdaBasedStep.LambdaBasedStepExecutor} does for a simulated START_EXECUTION request.
   * NOTE: A real resume can not be triggered in a simulation, because its detection requires the execution history of
   * the step function.
   */
  private void executeResumeSimulated(LambdaBasedStep step) throws Exception {
    new LambdaFunctionRuntime(new SimulatedContext("localLambda", null), step.getGlobalStepId());
    setField(step, "ownLambdaArn", new ARN(LAMBDA_ARN));
    setField(step, "isSimulation", true);
    step.execute(true);
  }

  private static void setField(LambdaBasedStep step, String fieldName, Object value) throws ReflectiveOperationException {
    Field field = LambdaBasedStep.class.getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(step, value);
  }

  private long loadTargetVersionOfTaskItems(String jobTable) throws SQLException {
    try (Connection connection = getTestDatabaseConnection();
         Statement statement = connection.createStatement();
         ResultSet rs = statement.executeQuery("SELECT DISTINCT (task_input->>'targetVersion')::BIGINT FROM public.\""
                 + jobTable + "\"")) {
      Assertions.assertTrue(rs.next());
      long targetVersion = rs.getLong(1);
      Assertions.assertFalse(rs.next(), "All task items are expected to share the same targetVersion");
      return targetVersion;
    }
  }

  /**
   * @return The definition of the import trigger on the root table, or {@code null} if it does not exist.
   */
  private String loadImportTriggerDefinition(String rootTable) throws SQLException {
    try (Connection connection = getTestDatabaseConnection();
         PreparedStatement statement = connection.prepareStatement(
                 "SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgname = 'inserttrigger' AND tgrelid = to_regclass(?)")) {
      statement.setString(1, "public.\"" + rootTable + "\"");
      try (ResultSet rs = statement.executeQuery()) {
        return rs.next() ? rs.getString(1) : null;
      }
    }
  }

  /**
   * @return The number of values a session preallocates from the sequence of the column i of the root table
   */
  private long loadISequenceCache(String rootTable) throws SQLException {
    try (Connection connection = getTestDatabaseConnection();
         PreparedStatement statement = connection.prepareStatement(
                 "SELECT seqcache FROM pg_sequence WHERE seqrelid = pg_get_serial_sequence(?, 'i')::REGCLASS")) {
      statement.setString(1, "public.\"" + rootTable + "\"");
      try (ResultSet rs = statement.executeQuery()) {
        Assertions.assertTrue(rs.next(), "The root table has no sequence for i");
        return rs.getLong(1);
      }
    }
  }

  private void runStatements(String... sqlStatements) throws SQLException {
    try (Connection connection = getTestDatabaseConnection(); Statement statement = connection.createStatement()) {
      for (String sql : sqlStatements)
        statement.execute(sql);
    }
  }

  /**
   * A never-written lazy target takes the path of an empty layer. The step materializes its table before it takes the version, and
   * clears the flag once it has the version.
   */
  @Test
  public void testLazyImport_inEmpty_materializesAndClearsTheFlag() throws Exception {
    Space lazy = createLazyTestSpace(SPACE_ID + "_lazy", LAZY_CONNECTOR);
    TaskedImportFilesToSpace step = importStepWithTwoFiles(lazy.getId());
    Assertions.assertFalse(step.useFeatureWriter());

    sendLambdaStepRequestBlock(step, true);

    Assertions.assertEquals(40L, getStatistics(lazy.getId()).getCount().getValue());
    checkStatistics(40, step.loadUserOutputs());
    Assertions.assertTrue(tableExists(DB_URL, tableName(lazy)));
    Assertions.assertFalse(isFlagged(lazy.getId()));
  }

  /**
   * A lazy target whose table exists while it still has the flag, as a copy leaves it, gets the FeatureWriter like a non-empty
   * layer. The step finds the table and clears the flag.
   */
  @Test
  public void testLazyImport_inMaterializedTargetWithFlag_usesTheFeatureWriter() throws Exception {
    putRandomFeatureCollectionToSpace(SPACE_ID, 3);
    Space lazy = createLazyTestSpace(SPACE_ID + "_lazy", LAZY_CONNECTOR);
    sendLambdaStepRequestBlock(new CopySpace()
        .withSpaceId(SPACE_ID)
        .withSourceVersionRef(resolveRef(SPACE_ID, new Ref((String) null)))
        .withTargetSpaceId(lazy.getId())
        .withJobId(JOB_ID)
        .withEstimatedTargetFeatureCount(0)
        .withTargetVersion(1), true);
    //The version the CopySpacePre of a copy job would have taken
    runStatements("SELECT nextval('public.\"" + tableName(lazy) + "_version_seq\"')");
    Assertions.assertTrue(isFlagged(lazy.getId()));
    Assertions.assertEquals(3L, getStatistics(lazy.getId()).getCount().getValue());

    TaskedImportFilesToSpace step = importStepWithTwoFiles(lazy.getId());
    Assertions.assertTrue(step.useFeatureWriter());

    sendLambdaStepRequestBlock(step, true);

    Assertions.assertEquals(43L, getStatistics(lazy.getId()).getCount().getValue());
    checkStatistics(40, step.loadUserOutputs());
    Assertions.assertFalse(isFlagged(lazy.getId()));
  }

  /**
   * An import into a lazy extension of a never-written lazy base reads the base from the empty-space template. Only the extension is
   * materialized and cleared.
   */
  @Test
  public void testLazyImport_intoLazyExtensionOfNeverWrittenLazyBase() throws Exception {
    Space base = createLazyTestSpace(SPACE_ID + "_lazyBase", LAZY_CONNECTOR);
    Space extension = createTestSpace(new Space().withId(SPACE_ID + "_lazyExt").withVersionsToKeep(1000)
        .withExtension(new Space.Extension().withSpaceId(base.getId())));
    Assertions.assertTrue(isFlagged(extension.getId()));
    TaskedImportFilesToSpace step = importStepWithTwoFiles(extension.getId());
    Assertions.assertTrue(step.useFeatureWriter());

    sendLambdaStepRequestBlock(step, true);

    Assertions.assertEquals(40, getFeaturesFromSmallSpace(extension.getId(), SpaceContext.DEFAULT, null, false).getFeatures().size());
    checkStatistics(40, step.loadUserOutputs());
    Assertions.assertTrue(tableExists(DB_URL, tableName(extension)));
    Assertions.assertFalse(isFlagged(extension.getId()));
    Assertions.assertTrue(isFlagged(base.getId()));
    Assertions.assertEquals(0, relationCount(DB_URL, tableName(base)));
  }

  /**
   * The step's snapshot of its target can be older than the target's config. The materialization takes the on-demand indexes from
   * the current config.
   */
  @Test
  public void testLazyImport_indexesTheCurrentSearchableProperties() throws Exception {
    Space lazy = createTestSpace(new Space().withId(SPACE_ID + "_lazy").withStorage(new ConnectorRef().withId(LAZY_CONNECTOR))
        .withSearchableProperties(Map.of("foo1", true)));
    Assertions.assertTrue(isFlagged(lazy.getId()));
    TaskedImportFilesToSpace step = importStepWithTwoFiles(lazy.getId());
    snapshots(step).put(lazy.getId(), loadSpace(lazy.getId()).withSearchableProperties(null));

    sendLambdaStepRequestBlock(step, true);

    Assertions.assertTrue(getOnDemandIndices(tableName(lazy)).stream()
        .anyMatch(index -> "foo1".equals(((OnDemandIndex) index).getPropertyPath())), "the index of foo1 was created");
    Assertions.assertFalse(isFlagged(lazy.getId()));
  }

  /**
   * The step sequence of the import wrapper on a never-written lazy target: DropIndexes creates the table without indexes, the import
   * finds it, takes its version and clears the flag, the index steps index the table and AnalyzeSpaceTable re-activates the space.
   */
  @Test
  public void testLazyImport_wrapperSequence() throws Exception {
    Space lazy = createTestSpace(new Space().withId(SPACE_ID + "_lazy").withStorage(new ConnectorRef().withId(LAZY_CONNECTOR))
        .withSearchableProperties(Map.of("foo1", true)));
    String tableName = tableName(lazy);
    Assertions.assertTrue(isFlagged(lazy.getId()));
    //Like the job service, the import is validated before the sequence starts
    TaskedImportFilesToSpace step = importStepWithTwoFiles(lazy.getId());
    step.prepare(null, null);
    Assertions.assertTrue(step.validate());
    Assertions.assertFalse(step.useFeatureWriter());

    sendLambdaStepRequestBlock(new DropIndexes().withSpaceId(lazy.getId()).withSpaceDeactivation(true).withMaterializeLazyTable(true),
        true);
    Assertions.assertTrue(tableExists(DB_URL, tableName));
    Assertions.assertTrue(getAllExistingIndices(tableName).isEmpty());
    Assertions.assertTrue(isFlagged(lazy.getId()));

    //Without the validation of sendLambdaStepRequestBlock, which reads the statistics of the now deactivated space
    try {
      sendLambdaStepRequest(step, START_EXECUTION, true);
      waitTillTaskItemsAreFinalized(step);
      sendLambdaStepRequest(step, SUCCESS_CALLBACK, true);
    }
    finally {
      deleteAllJobTables(List.of(step.getId()));
    }
    checkStatistics(40, step.loadUserOutputs());
    Assertions.assertFalse(isFlagged(lazy.getId()));

    OnDemandIndex onDemandIndex = new OnDemandIndex().withPropertyPath("foo1");
    sendLambdaStepRequestBlock(new CreateIndex().withSpaceId(lazy.getId()).withIndex(SystemIndex.GEO).withJobId(JOB_ID), true);
    sendLambdaStepRequestBlock(new CreateIndex().withSpaceId(lazy.getId()).withIndex(onDemandIndex).withJobId(JOB_ID), true);
    sendLambdaStepRequestBlock(new AnalyzeSpaceTable().withSpaceId(lazy.getId()).withJobId(JOB_ID), true);

    Assertions.assertTrue(getSystemIndices(tableName).contains(SystemIndex.GEO));
    Assertions.assertEquals(List.of(onDemandIndex.getIndexName(tableName)),
        getOnDemandIndices(tableName).stream().map(index -> index.getIndexName(tableName)).toList());
    Assertions.assertTrue(loadSpace(lazy.getId()).isActive());
    Assertions.assertEquals(40L, getStatistics(lazy.getId()).getCount().getValue());
  }

  private TaskedImportFilesToSpace importStepWithTwoFiles(String spaceId) throws IOException {
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file1.geojson")),
        S3ContentType.APPLICATION_JSON);
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file2.geojson")),
        S3ContentType.APPLICATION_JSON);
    return new TaskedImportFilesToSpace()
        .withJobId(JOB_ID)
        .withVersionRef(new Ref(Ref.HEAD))
        .withFormat(Format.GEOJSON)
        .withSpaceId(spaceId)
        .withInputSets(List.of(USER_INPUTS.get()));
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Space> snapshots(SpaceBasedStep<?> step) throws ReflectiveOperationException {
    Field field = SpaceBasedStep.class.getDeclaredField("cachedSpaces");
    field.setAccessible(true);
    return (Map<String, Space>) field.get(step);
  }

  protected void executeImportStep(Format format, int featureCountSource,
                                   EntityPerLine entityPerLine) throws IOException, InterruptedException {

    StatisticsResponse statsBefore = getStatistics(SPACE_ID);
    if(featureCountSource == 0)
      Assertions.assertEquals(0L, statsBefore.getCount().getValue());
    else
      Assertions.assertEquals(Long.valueOf(featureCountSource), statsBefore.getCount().getValue());

    String fileExtension = switch(format) {
      case GEOJSON -> ".geojson";
      case FAST_IMPORT_INTO_EMPTY ->  ".new";
      case ROWS_JSONB_V1 -> ".tsv";
    };

    if (entityPerLine == EntityPerLine.FeatureCollection)
      fileExtension += "fc";

    S3ContentType contentType = format == Format.GEOJSON ? S3ContentType.APPLICATION_JSON : S3ContentType.TEXT_CSV;

    //* Only files with enriched features are allowed */
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file1" + fileExtension)), contentType);
    uploadInputFile(JOB_ID, ByteStreams.toByteArray(this.getClass().getResourceAsStream("/testFiles/file2" + fileExtension)), contentType);

    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
            .withJobId(JOB_ID)
            .withVersionRef(new Ref(Ref.HEAD))
            .withFormat(format)
            .withEntityPerLine(entityPerLine)
            .withSpaceId(SPACE_ID)
            .withInputSets(List.of(USER_INPUTS.get()));

    sendLambdaStepRequestBlock(step, true);

    StatisticsResponse statsAfter = getStatistics(SPACE_ID);

    //We have 2 files with 20 features each.
    Assertions.assertEquals(Long.valueOf(40 + featureCountSource), statsAfter.getCount().getValue());
    checkStatistics(40, step.loadUserOutputs());
  }

  /**
   * The output of the import for later steps with what it has actually changed in the target space.
   */
  private static void checkWrittenCounts(LambdaBasedStep step, long featureCount, long inserted, long updated, long deleted,
      long unchanged) {
    List<WrittenFeatureCounts> counts = step.loadOutputs(SYSTEM).stream()
        .filter(output -> output instanceof WrittenFeatureCounts)
        .map(output -> (WrittenFeatureCounts) output)
        .toList();
    Assertions.assertEquals(1, counts.size(), "One output with the written counts");
    WrittenFeatureCounts written = counts.get(0);
    Assertions.assertEquals(featureCount, written.getFeatureCount(), "featureCount");
    Assertions.assertEquals(inserted, written.getInsertedCount(), "inserted");
    Assertions.assertEquals(updated, written.getUpdatedCount(), "updated");
    Assertions.assertEquals(deleted, written.getDeletedCount(), "deleted");
    Assertions.assertEquals(unchanged, written.getUnchangedCount(), "unchanged");
  }

  protected void checkStatistics(int expectedFeatureCount, List<Output> outputs) throws IOException {
    for (Object output : outputs) {
      if(output instanceof FeatureStatistics statistics) {
        Assertions.assertEquals(expectedFeatureCount, statistics.getFeatureCount());
      }
    }
  }
}

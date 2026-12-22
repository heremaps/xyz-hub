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

import static com.here.xyz.events.UpdateStrategy.DEFAULT_UPDATE_STRATEGY;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.EXTENSION;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.SUPER;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.X;
import static com.here.xyz.events.UpdateStrategy.OnExists.RETAIN;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.EntityPerLine.Feature;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.EntityPerLine.FeatureCollection;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.FAST_IMPORT_INTO_EMPTY;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.GEOJSON;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.ROWS_JSONB_V1;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.NEW_LAYOUT;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.OLD_LAYOUT;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.events.UpdateStrategy;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.S3DataFile;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep.FinalizedTaskItem;
import com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest;
import com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest.RowsFile;
import com.here.xyz.jobs.steps.impl.transport.tasks.TaskPayload;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ImportInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportFilesQuickValidator.RowsFileHead;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import software.amazon.awssdk.core.exception.SdkClientException;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TaskedImportWriterModeTest {

  /**
   * Step validation reads the config. Do not rely on another test class in the same JVM having created it, the test
   * classes are distributed over several forks.
   */
  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  void recognizesDefaultUpdateStrategyByValue() {
    UpdateStrategy equivalentDefault = new UpdateStrategy(
        DEFAULT_UPDATE_STRATEGY.onExists(),
        DEFAULT_UPDATE_STRATEGY.onNotExists(),
        null,
        null
    );

    assertTrue(TaskedImportFilesToSpace.isDefaultUpdateStrategy(equivalentDefault));
  }

  @Test
  void rejectsNonDefaultUpdateStrategy() {
    UpdateStrategy customStrategy = new UpdateStrategy(
        RETAIN,
        DEFAULT_UPDATE_STRATEGY.onNotExists(),
        null,
        null
    );

    assertFalse(TaskedImportFilesToSpace.isDefaultUpdateStrategy(customStrategy));
    assertFalse(TaskedImportFilesToSpace.isDefaultUpdateStrategy(null));
  }

  @Test
  void enablesExpressImportOnlyForSupportedStagedImports() {
    assertTrue(TaskedImportFilesToSpace.supportsExpressImport(
        true, Feature, DEFAULT_UPDATE_STRATEGY, OLD_LAYOUT, DEFAULT));
    assertTrue(TaskedImportFilesToSpace.supportsExpressImport(
        true, Feature, DEFAULT_UPDATE_STRATEGY, null, EXTENSION));
    assertTrue(TaskedImportFilesToSpace.supportsExpressImport(
        true, Feature, DEFAULT_UPDATE_STRATEGY, OLD_LAYOUT, null));

    assertFalse(TaskedImportFilesToSpace.supportsExpressImport(
        false, Feature, DEFAULT_UPDATE_STRATEGY, OLD_LAYOUT, DEFAULT));
    assertFalse(TaskedImportFilesToSpace.supportsExpressImport(
        true, FeatureCollection, DEFAULT_UPDATE_STRATEGY, OLD_LAYOUT, DEFAULT));
    assertFalse(TaskedImportFilesToSpace.supportsExpressImport(
        true, Feature, DEFAULT_UPDATE_STRATEGY, NEW_LAYOUT, DEFAULT));
    assertFalse(TaskedImportFilesToSpace.supportsExpressImport(
        true, Feature, DEFAULT_UPDATE_STRATEGY, OLD_LAYOUT, X));
    assertFalse(TaskedImportFilesToSpace.supportsExpressImport(
        true, Feature, DEFAULT_UPDATE_STRATEGY, OLD_LAYOUT, SUPER));
  }

  @Test
  void qualifiesForTheRowFlowOnlyAsAGeoJsonImportIntoAnEmptyRootOfTheOldLayout() {
    assertTrue(TaskedImportFilesToSpace.qualifiesForRowFlow(GEOJSON, false, OLD_LAYOUT, 0));
    assertTrue(TaskedImportFilesToSpace.qualifiesForRowFlow(GEOJSON, false, null, 0));
    assertFalse(TaskedImportFilesToSpace.qualifiesForRowFlow(FAST_IMPORT_INTO_EMPTY, false, OLD_LAYOUT, 0));
    assertFalse(TaskedImportFilesToSpace.qualifiesForRowFlow(ROWS_JSONB_V1, false, OLD_LAYOUT, 0));
    //Features in the head, or a composite layer
    assertFalse(TaskedImportFilesToSpace.qualifiesForRowFlow(GEOJSON, true, OLD_LAYOUT, 0));
    assertFalse(TaskedImportFilesToSpace.qualifiesForRowFlow(GEOJSON, false, NEW_LAYOUT, 0));
    //An empty head whose root still holds rows, e.g. after deletions
    assertFalse(TaskedImportFilesToSpace.qualifiesForRowFlow(GEOJSON, false, OLD_LAYOUT, 1));
  }

  @Test
  void rejectsSuperContextDuringValidationRegardlessOfWriterMode() {
    for (Boolean expressImport : new Boolean[] {null, false, true}) {
      TaskedImportFilesToSpace step = new TaskedImportFilesToSpace().withContext(SUPER);
      step.setExpressImport(expressImport);

      ValidationException exception = assertThrows(ValidationException.class, step::validate);
      assertEquals("Importing data with context SUPER is not supported.", exception.getMessage());
    }
  }

  @Test
  void rejectsSuperContextEvenWithPersistedWriterMode() {
    for (Boolean expressImport : new Boolean[] {null, false, true}) {
      TaskedImportFilesToSpace step = new TaskedImportFilesToSpace().withContext(SUPER);
      step.setExpressImport(expressImport);

      assertThrows(StepException.class, step::useExpressImport);
    }
  }
  @Test
  void theRowFormatUsesTheFeatureWriterOnlyForACompositeLayer() {
    assertFalse(TaskedImportFilesToSpace.usesFeatureWriter(ROWS_JSONB_V1, 0, false));
    //The rows already loaded into the detached head must not switch a resumed load to the FeatureWriter
    assertFalse(TaskedImportFilesToSpace.usesFeatureWriter(ROWS_JSONB_V1, 10, false));
    assertTrue(TaskedImportFilesToSpace.usesFeatureWriter(ROWS_JSONB_V1, 0, true));
    assertTrue(TaskedImportFilesToSpace.usesFeatureWriter(GEOJSON, 10, false));
    assertFalse(TaskedImportFilesToSpace.usesFeatureWriter(GEOJSON, 0, false));
    //The writer capacity and the task count of an import into an empty layer apply to the row format as well
    assertTrue(TaskedImportFilesToSpace.requestsWriterCapacity(TaskedImportFilesToSpace.usesFeatureWriter(ROWS_JSONB_V1, 0, false),
        2L << 30, 1L << 30));
  }

  @ParameterizedTest
  @ValueSource(strings = {"22P04", "22P02", "22003", "22023", "22021", "23502"})
  void aContentErrorOfTheCopyIsFatalOnlyForTheRowFormat(String sqlState) {
    assertFalse(TaskedImportFilesToSpace.isRetryableFailure(ROWS_JSONB_V1, sqlState));
    assertTrue(TaskedImportFilesToSpace.isRetryableFailure(GEOJSON, sqlState));
    assertTrue(TaskedImportFilesToSpace.isRetryableFailure(FAST_IMPORT_INTO_EMPTY, sqlState));
  }

  @Test
  void otherFailuresOfTheRowFormatStayRetryable() {
    for (String sqlState : new String[] {"08006", "38000", "XX000", null})
      assertTrue(TaskedImportFilesToSpace.isRetryableFailure(ROWS_JSONB_V1, sqlState), sqlState);
  }

  @Test
  void theLoadedRowsMustMatchTheManifest() {
    TaskedImportFilesToSpace.checkLoadedRowCount(List.of());
    TaskedImportFilesToSpace.checkLoadedRowCount(List.of(item(3L, 3), item(2L, 2)));
    StepException mismatch = assertThrows(StepException.class,
        () -> TaskedImportFilesToSpace.checkLoadedRowCount(List.of(item(3L, 3), item(3L, 2))));
    assertFalse(mismatch.isRetryable());
    assertEquals("Loaded 5 rows, the manifest lists 6", mismatch.getMessage());
    assertFalse(assertThrows(StepException.class, () -> TaskedImportFilesToSpace.checkLoadedRowCount(List.of(item(null, 2))))
        .isRetryable());
  }

  @Test
  void aTaskItemWithoutRowCountDeserializesWithNull() throws Exception {
    TaskPayload input = XyzSerializable.deserialize("{\"type\":\"ImportInput\",\"s3Bucket\":\"b\",\"s3Key\":\"k\","
        + "\"s3Region\":\"r\",\"fileByteSize\":1,\"targetVersion\":2}", TaskPayload.class);
    assertEquals(new ImportInput("b", "k", "r", 1, 2, null), input);
  }

  @Test
  void parsesTheVersionDefaultOfTheDetachedHead() {
    assertEquals(5, TaskedImportFilesToSpace.parseVersionDefault("5"));
    assertEquals(5, TaskedImportFilesToSpace.parseVersionDefault("'5'::bigint"));
    assertThrows(StepException.class, () -> TaskedImportFilesToSpace.parseVersionDefault("nextval('x')"));
  }

  @Test
  void aValidManifestAndFirstLinePass() {
    ManifestStep step = new ManifestStep(manifest(2, file(1, 2)), "a\t{}\t\\N\t1\n");
    assertEquals(2L, step.loadAndValidateManifest(true).rowCount());
    assertEquals(1, step.firstLineReads);
    step.loadAndValidateManifest(false);
    assertEquals(1, step.firstLineReads, "A resume does not read the first line again");
  }

  @Test
  void aManifestWithoutRowsReadsNoFile() {
    ManifestStep step = new ManifestStep(manifest(0), List.of(), null);
    assertEquals(List.of(), step.loadAndValidateManifest(true).files());
    assertEquals(0, step.firstLineReads);
  }

  @Test
  void brokenInputsAreContentErrors() {
    ManifestStep noManifest = new ManifestStep(manifest(2, file(1, 2)), "a\t{}\t\\N\t1\n");
    noManifest.inputs.remove(0);
    assertContentError(noManifest, "_manifest.json");
    assertContentError(new ManifestStep("{".getBytes(StandardCharsets.UTF_8), List.of(), null), "is invalid");
    //rowCount differs from the sum of the files
    assertContentError(new ManifestStep(manifest(3, file(1, 2)), "a\t{}\t\\N\t1\n"), "is invalid");
    //A first line with three fields
    assertContentError(new ManifestStep(manifest(2, file(1, 2)), "a\t{}\t1\n"), RowsManifest.fileName(1));
  }

  @Test
  void failedReadsAreRetryable() {
    ManifestStep failingRead = new ManifestStep(manifest(2, file(1, 2)), null);
    failingRead.readFailure = new IOException("Connection reset");
    assertTrue(assertThrows(StepException.class, () -> failingRead.loadAndValidateManifest(true)).isRetryable());
    ManifestStep failingListing = new ManifestStep(manifest(2, file(1, 2)), null);
    failingListing.listingFailure = SdkClientException.create("Unable to connect");
    assertTrue(assertThrows(StepException.class, () -> failingListing.loadAndValidateManifest(true)).isRetryable());
  }

  private static void assertContentError(ManifestStep step, String expectedInMessage) {
    StepException e = assertThrows(StepException.class, () -> step.loadAndValidateManifest(true));
    assertFalse(e.isRetryable(), e.getMessage());
    assertTrue(e.getMessage().contains(expectedInMessage), e.getMessage());
  }

  private static FinalizedTaskItem<ImportInput, ImportOutput> item(Long expectedRows, long loadedRows) {
    return new FinalizedTaskItem<>(1, new ImportInput("b", "k", "r", 1, 1, expectedRows),
        new ImportOutput(loadedRows + " rows imported", 1, 1));
  }

  private static RowsFile file(long fileNo, long rows) {
    return new RowsFile(RowsManifest.fileName(fileNo), fileNo, rows, 10L);
  }

  private static byte[] manifest(long rowCount, RowsFile... files) {
    return new RowsManifest(RowsManifest.FORMAT, 1, "test", 1L, false, rowCount, 0L, 0L, null, List.of(files)).toJson();
  }

  /**
   * An import of row files whose listing, manifest and first line come from memory.
   */
  private static class ManifestStep extends TaskedImportFilesToSpace {
    private static final String PREFIX = "job/convert/outputs/rows/";
    final List<Input> inputs = new ArrayList<>();
    final byte[] manifest;
    final String firstLine;
    int firstLineReads;
    IOException readFailure;
    RuntimeException listingFailure;

    ManifestStep(byte[] manifest, String firstLine) {
      this(manifest, List.of(file(1, 2)), firstLine);
    }

    ManifestStep(byte[] manifest, List<RowsFile> files, String firstLine) {
      this.manifest = manifest;
      this.firstLine = firstLine;
      withFormat(ROWS_JSONB_V1);
      inputs.add(new UploadUrl().withS3Bucket("bucket").withS3Key(PREFIX + RowsManifest.MANIFEST_NAME).withByteSize(manifest.length));
      for (RowsFile file : files)
        inputs.add(new UploadUrl().withS3Bucket("bucket").withS3Key(PREFIX + file.name()).withByteSize(file.uncompressedBytes()));
    }

    @Override
    protected List<Input> loadRowsInputs() {
      if (listingFailure != null)
        throw listingFailure;
      return inputs;
    }

    @Override
    protected byte[] loadManifestContent(String bucket, String key) {
      return manifest;
    }

    @Override
    protected RowsFileHead readFirstRowsLine(S3DataFile file) throws IOException {
      firstLineReads++;
      if (readFailure != null)
        throw readFailure;
      return new RowsFileHead(firstLine.getBytes(StandardCharsets.UTF_8), true, null);
    }
  }
}

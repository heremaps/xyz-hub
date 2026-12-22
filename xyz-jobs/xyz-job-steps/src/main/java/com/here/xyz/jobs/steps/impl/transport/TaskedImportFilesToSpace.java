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

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.EXTENSION;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.SUPER;
import static com.here.xyz.events.UpdateStrategy.DEFAULT_UPDATE_STRATEGY;
import static com.here.xyz.jobs.steps.Step.Visibility.SYSTEM;
import static com.here.xyz.jobs.steps.Step.Visibility.USER;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.JOB_EXECUTOR;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.JOB_VALIDATE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_EXECUTE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_ASYNC_SUCCESS;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.FAST_IMPORT_INTO_EMPTY;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.GEOJSON;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.ROWS_JSONB_V1;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.checkLeafMaintenanceWorkMem;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.isValidLeafMaintenanceWorkMem;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.leafMaintenanceWorkMem;
import static com.here.xyz.util.db.pg.LazySpaceTables.Profile.FULL;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HISTORY_PARTITION_LOCK_TIMEOUT;
import static com.here.xyz.util.web.XyzWebClient.WebClientException;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.XyzSerializable;
import com.here.xyz.events.ContextAwareEvent;
import com.here.xyz.events.UpdateStrategy;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.S3DataFile;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.execution.db.WriterCapacityMetric;
import com.here.xyz.jobs.steps.impl.tools.ResourceAndTimeCalculator;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ImportInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ImportOutput.WrittenFeatures;
import com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest;
import com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest.RowsFile;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportFilesQuickValidator;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportFilesQuickValidator.RowsFileHead;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportQueryBuilder;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.steps.inputs.InputFromOutput;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import com.here.xyz.jobs.steps.outputs.CreatedVersion;
import com.here.xyz.jobs.steps.outputs.FeatureStatistics;
import com.here.xyz.jobs.steps.outputs.WrittenFeatureCounts;
import com.here.xyz.jobs.steps.resources.IOResource;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.models.hub.Space;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.util.db.ConnectorParameters;
import com.here.xyz.util.db.ConnectorParameters.TableLayout;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.SQLError;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.service.Core;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.DoubleSupplier;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

/**
 * This step imports a set of user provided inputs and imports their data into a specified space. This step produces exactly one output of
 * type {@link FeatureStatistics}.
 */
public class TaskedImportFilesToSpace extends TaskedSpaceBasedStep<TaskedImportFilesToSpace, ImportInput, ImportOutput> {
  private static final long MAX_INPUT_BYTES_FOR_KEEP_INDICES = 1l * 1024 * 1024 * 1024;
  private static final int MIN_FEATURE_COUNT_IN_TARGET_TABLE_FOR_KEEP_INDICES = 5_000_000;
  //Values of the sequence of i which each session of an import into an empty layer preallocates
  private static final int EMPTY_LAYER_IMPORT_I_SEQUENCE_CACHE = 1000;
  private static final boolean EXPRESS_IMPORT_ENABLED =
      !"false".equalsIgnoreCase(System.getenv("EXPRESS_IMPORT_ENABLED"));

  public static final String STATISTICS = "statistics";
  /**
   * What the import has actually changed in the target space ({@link WrittenFeatureCounts}), for later steps (e.g., a reporter), not for
   * the users.
   */
  public static final String WRITTEN_COUNTS = "writtenCounts";
  /**
   * The SQL states of a COPY of a row file that the content of the file causes ({@code execute_import_from_s3()} raises them at
   * once for the row format). The file never changes, so a retry fails the same way: the failure is not retryable.
   */
  static final Set<String> ROWS_CONTENT_ERROR_STATES = Set.of("22P04", "22P02", "22003", "22023", "22021", "23502");
  //The version of the row format this import reads
  static final int ROWS_FORMAT_VERSION = 1;

  {
    //Use 25 Threads as default for import tasks
    threadCount = 25;
    addOutputSets(List.of(new OutputSet(STATISTICS, USER, true), new OutputSet(WRITTEN_COUNTS, SYSTEM, true)));
  }

  /**
   * The format of the input files.
   * <ul>
   *   <li>{@link #GEOJSON}: one GeoJSON feature or feature collection per line.</li>
   *   <li>{@link #FAST_IMPORT_INTO_EMPTY}: CSV rows with all columns of the space table.</li>
   *   <li>{@link #ROWS_JSONB_V1}: the final rows of an import into an empty layer, as written by the conversion of GeoJSON inputs
   *   (row format version 1). PostgreSQL COPY text format in UTF-8, one row per line ending with {@code \n}, no header, the
   *   tab-separated columns {@code id}, {@code jsondata}, {@code geo} (hex EWKB or {@code \N}) and {@code i}. The files are
   *   uncompressed and are loaded into the head partition of the space table, which provides {@code version}, {@code author} and
   *   {@code operation} by column defaults. The input set holds the data files {@code rows-<fileNo, 11 digits>.tsv} and the
   *   manifest {@code _manifest.json} ({@link com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest}).</li>
   * </ul>
   */
  public enum Format {
    GEOJSON, FAST_IMPORT_INTO_EMPTY, ROWS_JSONB_V1
  }

  @JsonView({Internal.class, Static.class})
  private EntityPerLine entityPerLine = EntityPerLine.Feature;

  private ImportQueryBuilder importQueryBuilder;

  @JsonView({Internal.class, Static.class})
  private Format format = GEOJSON;

  @JsonView({Internal.class, Static.class})
  private int fileCount = -1;

  @JsonView({Internal.class, Static.class})
  private long targetTableFeatureCount = -1;

  @JsonView({Internal.class, Static.class})
  private UpdateStrategy updateStrategy = DEFAULT_UPDATE_STRATEGY;

  @JsonView({Internal.class, Static.class})
  private boolean retainMetadata = false;

  @JsonView({Internal.class, Static.class})
  private int estimatedSeconds = -1;

  @JsonView({Internal.class, Static.class})
  private long targetVersion = -1;

  @JsonView({Internal.class, Static.class})
  private double featureWriterBatchSizeInMb = 37;
  /**
   * The maximum number of features per batch of a FeatureWriter import, in addition to featureWriterBatchSizeInMb.
   * Small features (e.g., the deletions of a changeset) would otherwise make batches of several 100,000 features, whose
   * memory in PLV8 and transaction size grow with the number of features rather than with the bytes.
   */
  @JsonView({Internal.class, Static.class})
  private int featureWriterBatchMaxFeatures = ImportQueryBuilder.DEFAULT_FEATURE_WRITER_BATCH_MAX_FEATURES;

  @JsonView({Internal.class, Static.class})
  private Boolean expressImport;

  /**
   * Whether this import requests the raised minimum capacity of its database writer, see {@link #decideWriterCapacityRequest()}.
   * The job service reads it from the job store.
   */
  @JsonView({Internal.class, Static.class})
  private boolean writerCapacityRequested;

  //When the import has requested the raised writer capacity (epoch ms), 0 if it did not request it.
  //NOTE: status.startedAt can not be used instead, it gets reset by every RUNNING heartbeat of a STATE_CHECK.
  @JsonView({Internal.class, Static.class})
  private long writerCapacityRequestedAt = 0;

  @JsonView({Internal.class, Static.class})
  private String writerClusterId;

  @JsonView({Internal.class, Static.class})
  private long inputByteSize = -1;

  @JsonView({Internal.class, Static.class})
  private int inputFileCount = -1;

  @JsonIgnore
  private boolean writerCapacityReachedLogged;
  //The manifest of the row files, loaded by prepareExecution() for createTaskItems() of the same invocation
  @JsonIgnore
  private RowsManifest rowsManifest;

  //Compilers can decide max allowed import size. Set default to 200G for normal use-case
  @JsonIgnore
  private long maxInputBytesForNonEmptyImport = 200l * 1024 * 1024 * 1024;

  public UpdateStrategy getUpdateStrategy() {
    return updateStrategy;
  }

  public void setUpdateStrategy(UpdateStrategy updateStrategy) {
    this.updateStrategy = updateStrategy;
  }

  public TaskedImportFilesToSpace withUpdateStrategy(UpdateStrategy updateStrategy) {
    setUpdateStrategy(updateStrategy);
    return this;
  }

  public boolean isRetainMetadata() {
    return retainMetadata;
  }

  public void setRetainMetadata(boolean retainMetadata) {
    this.retainMetadata = retainMetadata;
  }

  public TaskedImportFilesToSpace withRetainMetadata(boolean retainMetadata) {
    setRetainMetadata(retainMetadata);
    return this;
  }

  public void setFormat(Format format) {
    this.format = format;
  }

  public Format getFormat() {
    return format;
  }

  public TaskedImportFilesToSpace withFormat(Format format) {
    setFormat(format);
    return this;
  }

  public void setFileCount(int fileCount) {
    this.fileCount = fileCount;
  }

  public int getFileCount() {
    return fileCount;
  }

  //TODO: Adjust resource calculation to not rely on user provided file count
  public TaskedImportFilesToSpace withFileCount(int fileCount) {
    setFileCount(fileCount);
    return this;
  }

  public long getMaxInputBytesForNonEmptyImport() {
    return maxInputBytesForNonEmptyImport;
  }

  public void setMaxInputBytesForNonEmptyImport(long maxInputBytesForNonEmptyImport) {
    this.maxInputBytesForNonEmptyImport = maxInputBytesForNonEmptyImport;
  }

  public TaskedImportFilesToSpace withMaxInputBytesForNonEmptyImport(long maxInputBytesForNonEmptyImport) {
    setMaxInputBytesForNonEmptyImport(maxInputBytesForNonEmptyImport);
    return this;
  }

  public EntityPerLine getEntityPerLine() {
    return entityPerLine;
  }

  public void setEntityPerLine(EntityPerLine entityPerLine) {
    this.entityPerLine = entityPerLine;
  }

  public TaskedImportFilesToSpace withEntityPerLine(EntityPerLine entityPerLine) {
    setEntityPerLine(entityPerLine);
    return this;
  }

  public void setFeatureWriterBatchSizeInMb(double featureWriterBatchSizeInMb) {
    this.featureWriterBatchSizeInMb = featureWriterBatchSizeInMb;
  }

  public double getFeatureWriterBatchSizeInMb() {
    return featureWriterBatchSizeInMb;
  }

  public TaskedImportFilesToSpace withFeatureWriterBatchSizeInMb(double featureWriterBatchSizeInMb) {
    setFeatureWriterBatchSizeInMb(featureWriterBatchSizeInMb);
    return this;
  }

  public void setFeatureWriterBatchMaxFeatures(int featureWriterBatchMaxFeatures) {
    if (featureWriterBatchMaxFeatures <= 0)
      throw new IllegalArgumentException("featureWriterBatchMaxFeatures must be > 0, but was " + featureWriterBatchMaxFeatures);
    this.featureWriterBatchMaxFeatures = featureWriterBatchMaxFeatures;
  }

  public int getFeatureWriterBatchMaxFeatures() {
    return featureWriterBatchMaxFeatures;
  }

  public TaskedImportFilesToSpace withFeatureWriterBatchMaxFeatures(int featureWriterBatchMaxFeatures) {
    setFeatureWriterBatchMaxFeatures(featureWriterBatchMaxFeatures);
    return this;
  }

  public Boolean getExpressImport() {
    return expressImport;
  }

  public void setExpressImport(Boolean expressImport) {
    this.expressImport = expressImport;
  }

  @Override
  protected boolean queryRunsOnWriter(){
    return true;
  }

  /**
   * Only an import that writes with the FeatureWriter (PLV8) has a database limit
   * ({@link Config#FEATURE_WRITER_IMPORT_MAX_TASKS_PER_DB}). Its task queries need much more memory and CPU than those of a plain
   * import into an empty layer or of an express import.
   */
  @Override
  protected Integer getMaxTasksPerDatabase() throws WebClientException {
    Integer limit = Config.instance == null ? null : Config.instance.FEATURE_WRITER_IMPORT_MAX_TASKS_PER_DB;
    return limit != null && limit > 0 && useFeatureWriter() && !useExpressImport() ? limit : null;
  }

  public boolean isWriterCapacityRequested() {
    return writerCapacityRequested;
  }

  public void setWriterCapacityRequested(boolean writerCapacityRequested) {
    this.writerCapacityRequested = writerCapacityRequested;
  }

  public TaskedImportFilesToSpace withWriterCapacityRequested(boolean writerCapacityRequested) {
    setWriterCapacityRequested(writerCapacityRequested);
    return this;
  }

  public long getWriterCapacityRequestedAt() {
    return writerCapacityRequestedAt;
  }

  public void setWriterCapacityRequestedAt(long writerCapacityRequestedAt) {
    this.writerCapacityRequestedAt = writerCapacityRequestedAt;
  }

  public TaskedImportFilesToSpace withWriterCapacityRequestedAt(long writerCapacityRequestedAt) {
    setWriterCapacityRequestedAt(writerCapacityRequestedAt);
    return this;
  }

  public String getWriterClusterId() {
    return writerClusterId;
  }

  public void setWriterClusterId(String writerClusterId) {
    this.writerClusterId = writerClusterId;
  }

  public TaskedImportFilesToSpace withWriterClusterId(String writerClusterId) {
    setWriterClusterId(writerClusterId);
    return this;
  }

  public long getInputByteSize() {
    return inputByteSize;
  }

  public void setInputByteSize(long inputByteSize) {
    this.inputByteSize = inputByteSize;
  }

  public TaskedImportFilesToSpace withInputByteSize(long inputByteSize) {
    setInputByteSize(inputByteSize);
    return this;
  }

  public int getInputFileCount() {
    return inputFileCount;
  }

  public void setInputFileCount(int inputFileCount) {
    this.inputFileCount = inputFileCount;
  }

  public TaskedImportFilesToSpace withInputFileCount(int inputFileCount) {
    setInputFileCount(inputFileCount);
    return this;
  }

  /**
   * Decides whether this import requests the raised minimum capacity of its database writer and records the decision together with
   * the input size and the writer's cluster. The job service raises the writer's minimum capacity while such an import (and the index
   * steps of its layer) runs, see {@link Config#WRITER_CAPACITY_MIN_INPUT_BYTES}.
   * The size is taken from the actual inputs, not from {@link #getUncompressedUploadBytesEstimation()}, which returns the estimation
   * a compiler may have set instead.
   * A resume makes the decision again.
   */
  private void decideWriterCapacityRequest() throws WebClientException {
    List<Input> inputs = loadInputs(UploadUrl.class);
    Long minInputBytes = Config.instance == null ? null : Config.instance.WRITER_CAPACITY_MIN_INPUT_BYTES;
    inputByteSize = estimatedUncompressedInputBytes(inputs);
    inputFileCount = inputs.size();
    writerCapacityRequested = requestsWriterCapacity(useFeatureWriter(), inputByteSize, minInputBytes);
    writerClusterId = writerCapacityRequested ? dbWriter().getClusterId() : null;
    writerCapacityRequestedAt = writerCapacityRequested ? Core.currentTimeMillis() : 0;
    infoLog(STEP_EXECUTE, "Writer capacity request: requested=" + writerCapacityRequested + " inputBytes=" + inputByteSize
        + " files=" + inputFileCount + " threshold=" + minInputBytes + " cluster=" + writerClusterId);
  }

  /**
   * @return The estimated uncompressed size of all {@link UploadUrl} inputs, see {@link UploadUrl#getEstimatedUncompressedByteSize()}
   */
  static long estimatedUncompressedInputBytes(List<? extends Input> inputs) {
    return inputs.stream()
        .filter(input -> input instanceof UploadUrl)
        .mapToLong(input -> ((UploadUrl) input).getEstimatedUncompressedByteSize())
        .sum();
  }

  /**
   * An import into an empty layer (not written with the FeatureWriter) requests the raised writer capacity if its estimated
   * uncompressed input has at least the configured size.
   *
   * @param featureWriter Whether the import writes with the FeatureWriter, i.e., into a layer with data or into a composite layer
   * @param inputBytes The estimated uncompressed size of the inputs
   * @param minInputBytes The configured minimum size, null or a value {@code <= 0} if no import requests it
   */
  static boolean requestsWriterCapacity(boolean featureWriter, long inputBytes, Long minInputBytes) {
    return !featureWriter && minInputBytes != null && minInputBytes > 0 && inputBytes >= minInputBytes;
  }

  /**
   * The hard limit of {@link Config#EMPTY_LAYER_IMPORT_THREAD_COUNT}. A higher limit needs a change of the task claim path, which holds
   * the step lock until the claim's commit.
   */
  static final int MAX_EMPTY_LAYER_IMPORT_THREAD_COUNT = 64;

  /**
   * The concurrency limits of an import.
   *
   * @param maxThreadCount The limit the ramp-up grows to
   * @param initialThreadCount The limit at the start of the ramp-up
   * @param writerCapacityReached Whether the import runs with the task count for a writer with the raised capacity
   */
  record EmptyLayerConcurrency(int maxThreadCount, int initialThreadCount, boolean writerCapacityReached) {}

  /**
   * An import that has requested the raised writer capacity runs with {@link Config#EMPTY_LAYER_IMPORT_THREAD_COUNT} tasks (at most
   * {@link #MAX_EMPTY_LAYER_IMPORT_THREAD_COUNT}), and without ramp-up if {@link Config#EMPTY_LAYER_IMPORT_NO_RAMP_UP} is set, once the
   * minimum capacity and the current capacity of its writer are at least {@link Config#EMPTY_LAYER_IMPORT_MIN_WRITER_ACU}.
   * Otherwise, it keeps the default limits. The current capacity is only read if all other conditions are met.
   *
   * @param leased Whether the import has requested the raised writer capacity for a known cluster
   * @param writerMinUnits The minimum capacity of the writer's cluster
   * @param writerCurrentUnits Reads the current capacity of the writer, -1 if it is unknown
   * @param threadCount The setting {@link Config#EMPTY_LAYER_IMPORT_THREAD_COUNT}
   * @param noRampUp The setting {@link Config#EMPTY_LAYER_IMPORT_NO_RAMP_UP}
   * @param minWriterAcu The setting {@link Config#EMPTY_LAYER_IMPORT_MIN_WRITER_ACU}
   * @param defaultMax The default limit the ramp-up grows to
   * @param defaultInitial The default limit at the start of the ramp-up
   */
  static EmptyLayerConcurrency emptyLayerConcurrency(boolean leased, double writerMinUnits, DoubleSupplier writerCurrentUnits,
      Integer threadCount, Boolean noRampUp, Integer minWriterAcu, int defaultMax, int defaultInitial) {
    boolean writerCapacityReached = leased
        && threadCount != null && threadCount > 0
        && minWriterAcu != null && minWriterAcu > 0
        && writerMinUnits >= minWriterAcu
        && writerCurrentUnits.getAsDouble() >= minWriterAcu;
    if (!writerCapacityReached)
      return new EmptyLayerConcurrency(defaultMax, defaultInitial, false);
    int maxThreadCount = Math.min(threadCount, MAX_EMPTY_LAYER_IMPORT_THREAD_COUNT);
    return new EmptyLayerConcurrency(maxThreadCount, Boolean.TRUE.equals(noRampUp) ? maxThreadCount : defaultInitial, true);
  }

  @Override
  protected int getMaxThreadCount() {
    return currentConcurrency().maxThreadCount();
  }

  @Override
  protected int getInitialThreadCount() {
    return currentConcurrency().initialThreadCount();
  }

  /**
   * The concurrency limits valid right now, see {@link #emptyLayerConcurrency(boolean, double, DoubleSupplier, Integer, Boolean, Integer,
   * int, int)}. Evaluated on every call, so that the limits follow the writer's capacity.
   */
  private EmptyLayerConcurrency currentConcurrency() {
    int defaultMax = super.getMaxThreadCount();
    int defaultInitial = super.getInitialThreadCount();
    EmptyLayerConcurrency defaults = new EmptyLayerConcurrency(defaultMax, defaultInitial, false);
    if (!writerCapacityRequested || writerClusterId == null || Config.instance == null)
      return defaults;
    try {
      Config config = Config.instance;
      double writerMinUnits = dbWriter().getMinUnits();
      EmptyLayerConcurrency concurrency = emptyLayerConcurrency(true, writerMinUnits,
          () -> WriterCapacityMetric.currentWriterUnits(writerClusterId), config.EMPTY_LAYER_IMPORT_THREAD_COUNT,
          config.EMPTY_LAYER_IMPORT_NO_RAMP_UP, config.EMPTY_LAYER_IMPORT_MIN_WRITER_ACU, defaultMax, defaultInitial);
      if (concurrency.writerCapacityReached() && !writerCapacityReachedLogged) {
        writerCapacityReachedLogged = true;
        infoLog(STEP_EXECUTE, "Writer capacity reached: cluster=" + writerClusterId + " minCapacity=" + writerMinUnits
            + " maxThreadCount=" + concurrency.maxThreadCount() + " initialThreadCount=" + concurrency.initialThreadCount());
      }
      return concurrency;
    }
    catch (WebClientException e) {
      warnLog(STEP_EXECUTE, "Could not check the writer capacity, keeping the default concurrency. Reason: " + e.getMessage());
      return defaults;
    }
  }

  @Override
  protected void prepareLazyTables() throws WebClientException, TooManyResourcesClaimed {
    materializeTablesOrFail(space(), FULL);
  }

  @Override
  protected void prepareExecution(boolean resume) throws SQLException, TooManyResourcesClaimed, WebClientException {
    if (format == ROWS_JSONB_V1) {
      prepareRowsExecution(resume);
      return;
    }
    decideWriterCapacityRequest();
    if (!resume) {
      //Fresh execution => retrieve a new version
      targetVersion = getOrIncreaseVersionSequence();
      //The version was taken from the target's version sequence, here or by a step before
      clearLazyTableFlag(space());
      return;
    }

    //NOTE: On a resume, the targetVersion field is not part of the step's request payload anymore, so the version
    //always has to be restored from the task items which are not finalized yet.
    long persistedVersion = loadTargetVersionFromTaskInput();

    //If we are not using the featureWriter, we are disabling the space before we start the import.
    //In case of a resume the space is still inactive - so nobody is able to write in between => keep the version.
    if (!useFeatureWriter()) {
      targetVersion = persistedVersion;
      infoLog(STEP_EXECUTE, "prepareExecution - resume: reusing persisted targetVersion " + targetVersion
              + " for the import into an empty layer.");
      clearLazyTableFlag(space());
      return;
    }

    long maxVersion = loadSpaceMaxVersion();
    //check if the targetVersion is outdated
    boolean versionIsOutdated = maxVersion > persistedVersion;

    if (versionIsOutdated) {
      //we need to get a new version to ensure consistency
      targetVersion = increaseVersionSequence();
      infoLog(STEP_EXECUTE, "prepareExecution - resume: maxVersion (" + maxVersion + ") is higher than persisted "
              + "targetVersion (" + persistedVersion + "). Allocated new targetVersion " + targetVersion
              + " and resetting the task inputs.");
      runWriteQuerySync(getQueryBuilder().buildUpdateTaskItemsTargetVersionStatement(targetVersion), db(), 0);
    }
    else {
      targetVersion = persistedVersion;
      infoLog(STEP_EXECUTE, "prepareExecution - resume: reusing persisted targetVersion " + targetVersion
              + " (maxVersion=" + maxVersion + ").");
    }
    clearLazyTableFlag(space());
  }

  /**
   * The preparation of an import of row files ({@link Format#ROWS_JSONB_V1}). A fresh start checks the manifest and the first line of
   * the first file before it requests the raised writer capacity, so that a broken input fails before a raise is recorded. A resume
   * requests it first: the files cannot have changed, and the resumed load needs it. A transient error is retryable, because the
   * rows that are loaded already stay in the detached head.
   */
  private void prepareRowsExecution(boolean resume) throws SQLException, TooManyResourcesClaimed, WebClientException {
    checkRowsImportSettings();
    try {
      if (!resume) {
        rowsManifest = loadAndValidateManifest(true);
        decideWriterCapacityRequest();
        targetVersion = loadVersionOfFreshRowsRun();
      }
      else {
        decideWriterCapacityRequest();
        rowsManifest = loadAndValidateManifest(false);
        long persistedVersion = loadTargetVersionFromTaskInput();
        //Without task items (no rows), no version was persisted
        targetVersion = persistedVersion >= 0 ? persistedVersion : loadVersionOfFreshRowsRun();
      }
      clearLazyTableFlag(space());
    }
    catch (Exception e) {
      StepException transientFailure = toRetryableIfTransient("Unable to prepare the import of the row files into space "
          + getSpaceId(), e);
      if (transientFailure != null)
        throw transientFailure;
      throw e;
    }
  }

  /**
   * Fails before the load if the setting of the later leaf index builds is invalid. Without a detached head no row was loaded, so the
   * failure is not retryable; a detached head may hold rows of an earlier attempt, then it is retryable and the head is kept.
   */
  void checkRowsImportSettings() throws WebClientException, SQLException, TooManyResourcesClaimed {
    String value = leafMaintenanceWorkMem();
    if (isValidLeafMaintenanceWorkMem(value))
      return;
    checkLeafMaintenanceWorkMem(value, isDetachedHashedHead(loadHeadLayout()));
  }

  /**
   * A fresh run after an earlier attempt reuses the version of the detached head that attempt prepared, which its rows carry as the
   * column default. Otherwise, the version is taken as for the other formats.
   */
  private long loadVersionOfFreshRowsRun() throws SQLException, TooManyResourcesClaimed, WebClientException {
    if (isDetachedHashedHead(loadHeadLayout())) {
      String versionDefault = runReadQuerySync(ImportQueryBuilder.buildLoadImportVersionDefaultQuery(getSchema(db()),
          getRootTableName(space()) + HEAD_TABLE_SUFFIX), db(), 0, rs -> rs.next() ? rs.getString(1) : null);
      if (versionDefault != null) {
        long version = parseVersionDefault(versionDefault);
        infoLog(STEP_EXECUTE, "Reusing the version " + version + " of the detached head of an earlier attempt.");
        return version;
      }
    }
    return getOrIncreaseVersionSequence();
  }

  /**
   * @param versionDefault The text of the default of the column version, e.g. {@code 5} or {@code '5'::bigint}
   */
  static long parseVersionDefault(String versionDefault) {
    String text = versionDefault.trim();
    if (text.endsWith("::bigint"))
      text = text.substring(0, text.length() - "::bigint".length());
    if (text.length() > 1 && text.startsWith("'") && text.endsWith("'"))
      text = text.substring(1, text.length() - 1);
    try {
      return Long.parseLong(text);
    }
    catch (NumberFormatException e) {
      throw new StepException("Unexpected default of the column version of the detached head: " + versionDefault).withRetryable(false);
    }
  }

  /**
   * Loads and checks the manifest of the row files against the listing of the input set and, if requested, the first line of the
   * first file. A broken input is a content error, which is not retryable; a failed read is retryable.
   */
  RowsManifest loadAndValidateManifest(boolean checkFirstLine) {
    List<Input> inputs;
    try {
      inputs = loadRowsInputs();
    }
    catch (SdkException e) {
      throw retryableStepFailure("Unable to list the row files", e);
    }
    Input manifestInput = inputs.stream()
        .filter(input -> input.getS3Key().endsWith("/" + RowsManifest.MANIFEST_NAME))
        .findFirst()
        .orElseThrow(() -> rowsContentError("The manifest " + RowsManifest.MANIFEST_NAME + " of the row files is missing."));
    String manifestKey = manifestInput.getS3Key();
    String prefix = manifestKey.substring(0, manifestKey.length() - RowsManifest.MANIFEST_NAME.length());
    byte[] content;
    try {
      content = loadManifestContent(manifestInput.getS3Bucket(), manifestKey);
    }
    catch (NoSuchKeyException e) {
      throw rowsContentError("The manifest " + manifestKey + " was listed, but does not exist.");
    }
    catch (IOException | SdkException e) {
      throw retryableStepFailure("Unable to read the manifest " + manifestKey, e);
    }
    Map<String, Long> objectSizes = new HashMap<>();
    for (Input input : inputs)
      if (input.getS3Key().startsWith(prefix))
        objectSizes.put(input.getS3Key().substring(prefix.length()), input.getByteSize());
    RowsManifest manifest;
    List<String> messages;
    try {
      manifest = RowsManifest.parse(content);
      messages = manifest.validate(objectSizes, retainMetadata, ROWS_FORMAT_VERSION);
    }
    catch (RuntimeException e) {
      throw rowsContentError("The manifest " + manifestKey + " is invalid: " + e.getMessage());
    }
    if (!messages.isEmpty())
      throw rowsContentError("The manifest " + manifestKey + " is invalid: " + String.join(" ", messages));
    if (checkFirstLine && !manifest.files().isEmpty()) {
      RowsFile first = manifest.files().stream().min(Comparator.comparing(RowsFile::fileNo)).get();
      Input firstInput = inputs.stream()
          .filter(input -> input.getS3Key().equals(prefix + first.name()))
          .findFirst()
          .orElseThrow(() -> rowsContentError("The row file " + prefix + first.name() + " of the manifest is missing."));
      RowsFileHead head;
      try {
        head = readFirstRowsLine((S3DataFile) firstInput);
      }
      catch (IOException | SdkException e) {
        throw retryableStepFailure("Unable to read the row file " + firstInput.getS3Key(), e);
      }
      List<String> lineMessages = ImportFilesQuickValidator.checkRowsFileHead(firstInput.getS3Key(), head);
      if (!lineMessages.isEmpty())
        throw rowsContentError(String.join(" ", lineMessages));
    }
    return manifest;
  }

  private StepException rowsContentError(String message) {
    errorLog(STEP_EXECUTE, null, message);
    return new StepException(message).withRetryable(false);
  }

  protected List<Input> loadRowsInputs() {
    return loadInputs(UploadUrl.class);
  }

  protected byte[] loadManifestContent(String bucket, String key) throws IOException {
    return S3Client.getInstance(bucket).loadObjectContent(key);
  }

  protected RowsFileHead readFirstRowsLine(S3DataFile file) throws IOException {
    return ImportFilesQuickValidator.readRowsFileHead(file);
  }

  /**
   * Replaces the empty head of the space table by a detached head with {@link XyzSpaceTableHelper#HASHED_HEAD_LEAF_COUNT} leaves and
   * sets the defaults of the columns the row files do not contain, in one transaction. Both are idempotent, so a resume runs them
   * again. A space table with rows fails not retryable.
   */
  private void prepareDetachedHashedHead() throws SQLException, TooManyResourcesClaimed, WebClientException {
    try {
      String schema = getSchema(db());
      String rootTable = getRootTableName(space());
      infoLog(STEP_EXECUTE, "ensureDbResources - Import of row files: preparing the detached head with " + HASHED_HEAD_LEAF_COUNT
          + " leaves and version " + targetVersion + ".");
      runBatchWriteQuerySync(SQLQuery.batchOf(
          XyzSpaceTableHelper.buildPrepareDetachedHashedHeadQuery(schema, rootTable, HASHED_HEAD_LEAF_COUNT),
          ImportQueryBuilder.buildSetImportColumnDefaultsQuery(schema, rootTable + HEAD_TABLE_SUFFIX, targetVersion, space().getOwner())
      ), db(), 0);
    }
    catch (Exception e) {
      if (e instanceof SQLException sqlException && hasSqlState(sqlException, SQLError.IMPORT_TARGET_NOT_EMPTY.errorCode))
        throw new StepException("The target layer " + getSpaceId() + " is not empty, the import of the row files cannot load it.", e)
            .withRetryable(false);
      StepException transientFailure = toRetryableIfTransient("Unable to prepare the detached head of space " + getSpaceId(), e);
      if (transientFailure != null)
        throw transientFailure;
      throw e;
    }
  }

  private static boolean hasSqlState(SQLException e, String sqlState) {
    for (SQLException current = e; current != null; current = current.getNextException())
      if (sqlState.equals(current.getSQLState()))
        return true;
    return e.getCause() instanceof SQLException cause && cause != e && hasSqlState(cause, sqlState);
  }

  @Override
  protected void ensureDbResources() throws SQLException, TooManyResourcesClaimed, WebClientException {
    if (targetVersion < 0)
      throw new StepException("Invalid targetVersion: " + targetVersion + "! Can not prepare the import resources.");

    if (useFeatureWriter()) {
      infoLog(STEP_EXECUTE, "ensureDbResources - Using "
              + (useExpressImport() ? "express writer" : "FeatureWriter") + " for import!");
      //Pre-create two spare history partitions to avoid concurrency issue with hub requests. (also for resumes)
      createSpareHistoryPartitions(targetVersion);
    }
    else {
      //Import into an empty layer: only the import tasks write, each loading its file in one transaction, so their values of i
      //interleave and commit out of order anyway. With a cache, they do not all lock the one sequence page for every row.
      //finalCleanUp() removes the cache, so that the writes after the import get values of i in their insert order again.
      runWriteQuerySync(buildSetISequenceCacheQuery(EMPTY_LAYER_IMPORT_I_SEQUENCE_CACHE), db(), 0);

      if (format == ROWS_JSONB_V1)
        //The row files hold final rows, which the COPY loads into the detached hash-partitioned head without a trigger
        prepareDetachedHashedHead();
      else if (!format.equals(FAST_IMPORT_INTO_EMPTY)) {
        //Import into an empty, non-composite, layer - the targetVersion gets persisted in the trigger.
        //NOTE: The trigger is (re)created on every resume as well, because it might have been dropped in between,
        //e.g., together with the outdated script version its trigger function belongs to.
        infoLog(STEP_EXECUTE, "ensureDbResources - Import into empty layer detected! Create Trigger with targetVersion "
                + targetVersion + ".");
        //The trigger cannot write into a hash-partitioned head, which an empty layer has if an import into an empty layer loaded
        //it and it was erased since. Such a head gets replaced by today's single head. On a single head this only reads the catalog.
        runWriteQuerySync(XyzSpaceTableHelper.buildReplaceEmptyHashedHeadWithSingleHeadQuery(getSchema(db()),
                getRootTableName(space())), db(), 0);
        runWriteQuerySync(getQueryBuilder().buildCreateImportTriggerForEmptyLayers(space().getOwner(), targetVersion, retainMetadata),
                db(), 0);
      }
    }
  }

  private SQLQuery buildSetISequenceCacheQuery(int cache) throws WebClientException {
    return XyzSpaceTableHelper.buildSetISequenceCacheQuery(getSchema(db()), getRootTableName(space()), cache);
  }

  private void createSpareHistoryPartitions(long version) throws SQLException, TooManyResourcesClaimed, WebClientException {
    long currentPartitionNo = Math.floorDiv(version, XyzSpaceTableHelper.PARTITION_SIZE);

    String schema = getSchema(db());
    String rootTable = getRootTableName(space());

    runBatchWriteQuerySync(SQLQuery.batchOf(
        XyzSpaceTableHelper.buildCreateHistoryPartitionQuery(schema, rootTable, currentPartitionNo, HISTORY_PARTITION_LOCK_TIMEOUT, false),
        XyzSpaceTableHelper.buildCreateHistoryPartitionQuery(schema, rootTable, currentPartitionNo + 1, HISTORY_PARTITION_LOCK_TIMEOUT,
            true),
        XyzSpaceTableHelper.buildCreateHistoryPartitionQuery(schema, rootTable, currentPartitionNo + 2, HISTORY_PARTITION_LOCK_TIMEOUT,
            true)
    ), db(), 0);
  }

  @Override
  protected void finalCleanUp(boolean noTasksCreated) throws WebClientException, SQLException, TooManyResourcesClaimed {
    if(!useFeatureWriter()) {
      //Before the trigger, so that a missing trigger also means that the cache is removed
      runWriteQuerySync(buildSetISequenceCacheQuery(1), db(), 0);
      runWriteQuerySync(getQueryBuilder().buildTriggerCleanUpStatement(), db(), 0);
    }

    //Currently the temporary tables are only used for the import into non-empty layers (feature writer).
    //Only for failed steps there will be remaining tmp_tables. We keep the tables for a possible resume of the job.
    //TODO: use the implementation below once the framework supports proper resource cleanups on jobDeletions
    //else
    //  runBatchWriteQuerySync(getQueryBuilder().buildDropAllTemporaryTablesByTaskItemCount(taskItemCount), db(), 0);
  }

  @Override
  protected List<ImportInput> createTaskItems() {
    List<?> inputs = loadInputs(UploadUrl.class);
    if (isUserInputsExpected() && inputs.isEmpty()) {
      throw new StepException("No valid inputs of type 'UploadUrl' found.");
    }
    if (format == ROWS_JSONB_V1)
      return createRowsTaskItems((List<Input>) inputs);

    List<ImportInput> taskItems = new ArrayList<>();
    for (Input input : (List<Input>) inputs) {
      if (input instanceof S3DataFile) {
        taskItems.add(
                new ImportInput(input.getS3Bucket(), input.getS3Key(), bucketRegion(input.getS3Bucket()),
                        input.getByteSize(), targetVersion)
        );
      }
    }
    return taskItems;
  }

  /**
   * One task per row file, which carries the rows of the file from the manifest for the check after the load. The manifest is no task.
   */
  private List<ImportInput> createRowsTaskItems(List<Input> inputs) {
    if (rowsManifest == null)
      throw new StepException("The manifest of the row files was not loaded.").withRetryable(false);
    Map<String, Long> rowsByName = new HashMap<>();
    for (RowsFile file : rowsManifest.files())
      rowsByName.put(file.name(), file.rows());
    List<ImportInput> taskItems = new ArrayList<>();
    for (Input input : inputs) {
      String name = input.getS3Key().substring(input.getS3Key().lastIndexOf('/') + 1);
      if (!(input instanceof S3DataFile) || RowsManifest.MANIFEST_NAME.equals(name))
        continue;
      taskItems.add(new ImportInput(input.getS3Bucket(), input.getS3Key(), bucketRegion(input.getS3Bucket()), input.getByteSize(),
          targetVersion, rowsByName.get(name)));
    }
    return taskItems;
  }

  /**
   * Compares the rows the tasks have loaded with the rows the manifest lists for their files.
   *
   * @throws StepException not retryable, on a difference or if a task item carries no row count
   */
  static void checkLoadedRowCount(List<FinalizedTaskItem<ImportInput, ImportOutput>> items) {
    if (items.stream().anyMatch(item -> item.input().expectedRows() == null))
      throw new StepException("The task items carry no row counts, the loaded rows cannot be checked.").withRetryable(false);
    long expected = items.stream().mapToLong(item -> item.input().expectedRows()).sum();
    long loaded = items.stream().mapToLong(item -> item.output().extractRowCount()).sum();
    if (expected != loaded)
      throw new StepException("Loaded " + loaded + " rows, the manifest lists " + expected).withRetryable(false);
  }

  /**
   * A COPY of a row file that fails for its content fails the same way on every attempt.
   */
  @Override
  protected boolean isRetryableAsyncFailure() {
    return isRetryableFailure(format, getStatus().getErrorCode());
  }

  static boolean isRetryableFailure(Format format, String sqlState) {
    return format != ROWS_JSONB_V1 || sqlState == null || !ROWS_CONTENT_ERROR_STATES.contains(sqlState);
  }

  /**
   * A row import that fails for good drops the detached head with the rows loaded so far, so the layer is empty again.
   */
  @Override
  protected void onFatalAsyncFailure() {
    if (format == ROWS_JSONB_V1)
      dropDetachedHashedHead();
  }

  @Override
  public List<Load> getNeededResources() {
    try {
      //Calculate estimation for ACUs for all parallel running threads
      double overallNeededAcus = calculateOverallNeededACUs();
      return List.of(new Load().withResource(db()).withEstimatedVirtualUnits(overallNeededAcus),
              new Load().withResource(IOResource.getInstance()).withEstimatedVirtualUnits(getUncompressedUploadBytesEstimation()));
    }
    catch (WebClientException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  protected double calculateOverallNeededACUs(){
    double neededACUs;

    neededACUs = ResourceAndTimeCalculator.getInstance().calculateNeededImportAcus(
            getUncompressedUploadBytesEstimation(), countFiles(), threadCount);
    neededACUs /= 4d; //TODO: Remove workaround once GraphSequentializer was implemented

    infoLog(JOB_EXECUTOR,  "Calculated ACUS: expectedMemoryConsumption: "
            + getUncompressedUploadBytesEstimation() + " => neededACUs:" + neededACUs);
    return neededACUs;
  }

  private int countFiles() {
    return fileCount = fileCount != -1 ? fileCount : currentInputsCount(UploadUrl.class);
  }

  @Override
  public int getTimeoutSeconds() {
    return 3 * 24 * 3600;
  }

  @Override
  public String getDescription() {
    return "ImportsV2 the data to space " + getSpaceId();
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    if (estimatedSeconds == -1 && getSpaceId() != null) {
      estimatedSeconds = ResourceAndTimeCalculator.getInstance()
              .calculateImportTimeInSeconds(getSpaceId(), getUncompressedUploadBytesEstimation(), getExecutionMode());
      infoLog(JOB_EXECUTOR,  "Calculated estimatedSeconds: "+estimatedSeconds );
    }
    return estimatedSeconds;
  }

  /**
   * An import with the feature writer (also in express mode) writes versions above H, the HEAD of the target at submit
   * (WRITE_ABOVE@H, or STRUCTURAL for a lazy target or a target without history). An import into an empty layer is STRUCTURAL.
   * A composite target with context DEFAULT also reads its base: READ_SNAPSHOT at the bound base version, or READ_HEAD if the base is
   * not bound.
   * With context EXTENSION, no base is read. Nested composites get no claims.
   */
  @Override
  public List<Claim> declareClaims() {
    try {
      if (isNestedComposite())
        return null;
      if (maxSpaceVersion < 0)
        throw new IllegalStateException("The max version of " + getSpaceId() + " is unknown.");

      List<Claim> claims = new ArrayList<>();
      claims.add(useFeatureWriter() ? writeClaim(space(), maxSpaceVersion) : Claim.structural(getSpaceId()));
      if (space().getExtension() != null && getContext() != EXTENSION) {
        Space base = superSpace();
        claims.add(boundBaseVersion != null
            ? Claim.readSnapshot(base.getId(), boundBaseVersion, base.getVersionsToKeep())
            : Claim.readHead(base.getId()));
      }
      return claims;
    }
    catch (WebClientException e) {
      throw new IllegalStateException("Unable to declare the claims of the import into " + getSpaceId(), e);
    }
  }

  @Override
  public boolean validate() throws ValidationException {
    if (getContext() == SUPER)
      throw new ValidationException("Importing data with context SUPER is not supported.");

    super.validate();
    try {
      infoLog(JOB_VALIDATE);
      //Check if the space is actually existing
      Space space = space();
      if (!space.isActive())
        throw new ValidationException("Data can not be written to target " + space.getId() + " as it is inactive.");

      if (space.isReadOnly())
        throw new ValidationException("Data can not be written to target " + space.getId() + " as it is in read-only mode.");

      //Both execution modes only know the directly extended space, so the root base of a nested composite would be ignored
      //while classifying deletes. With context EXTENSION no base is read at all. See SpaceBasedStep#superSpace for the details.
      if (getContext() != EXTENSION && isNestedComposite())
        throw new ValidationException("Data can not be written to target " + space.getId()
                + " as it is a composite space with more than one extension level, which is not supported for imports.");

      //Only the target's own features count (context EXTENSION), not the ones of a base space
      if (loadTargetSpaceFeatureCount() > 0 && getUncompressedUploadBytesEstimation() > getMaxInputBytesForNonEmptyImport()) {
        String limit = toGigabytes(getMaxInputBytesForNonEmptyImport());
        throw new ValidationException("An import into a non-empty layer is limited to " + limit + " of uncompressed input data. "
                + "The estimated uncompressed size of the provided files is " + toGigabytes(getUncompressedUploadBytesEstimation()) + ". "
                + "Split the input files into several imports of at most " + limit + " each, or, if the import replaces the content "
                + "of the layer, clear the layer first and import into the empty layer, for which this limit does not apply.");
      }
    }
    catch (WebClientException e) {
      throw new ValidationException("Error loading resource " + getSpaceId(), e);
    }

    if (!isUserInputsExpected())
      return true;
    if (!isUserInputsPresent(UploadUrl.class))
      return false;
    //Detect a gzip-compressed input without the S3 metadata needed by the database import, check the first input found
    for (UploadUrl input : loadInputsSample(1, UploadUrl.class))
      ImportFilesQuickValidator.validateCompression(input);
    return true;
  }

  @Override
  protected void onTaskProgress(int taskId, ImportOutput output) throws WebClientException, SQLException, TooManyResourcesClaimed {
    long rangeStart = output.progress() == null ? 1 : output.progress().endI() + 1;
    String failureCallback = buildFailureCallbackQuery().substitute().text().replaceAll("'", "''");
    runReadQueryAsync(
            withTaskIdLabel(buildImportFromTmpTableTaskQuery(taskId, rangeStart,
                    output.targetVersion(), failureCallback), taskId),
            dbWriter(), 0, false);
  }

  @Override
  protected boolean isTaskFinalized(int taskId, ImportOutput output) throws WebClientException {
    if(useFeatureWriter() && (output.progress() == null || !output.progress().tmpTableLoaded())) {
      infoLog(STEP_EXECUTE, "Task "+taskId+" is not finalized yet! " + output.progress());
      return false;
    }
    return true;
  }

  @Override
  protected void prepareTaskQuery(int taskId) throws WebClientException,
          SQLException, TooManyResourcesClaimed {
    if(useFeatureWriter()) {
      //create tmp table for each file
      runWriteQuerySync(getQueryBuilder().buildTemporaryDataTableForImportQuery(taskId), db(), 0);
    }
  }

  @Override
  protected void finalizeTaskQuery(int taskId) throws WebClientException,
          SQLException, TooManyResourcesClaimed {
    if(useFeatureWriter()) {
      //drop tmp table for loaded file
      runWriteQuerySync(getQueryBuilder().dropTemporaryDataTableForImportQuery(taskId), db(), 0);
    }
  }

  /**
   * The decision which work a task query starts with, based on the output stored for the task.
   * <p>
   * A retry or resume of the task restores the stored output from the progress which was committed together with the data
   * (see {@link com.here.xyz.jobs.steps.impl.transport.tools.ImportQueryBuilder}), so a stored output always describes
   * committed work, even if its progress report got lost:
   * <ul>
   *   <li>No stored output: the file was not imported yet, import it ({@link Kind#IMPORT_FILE}).</li>
   *   <li>FeatureWriter import: phase 1 (S3 into the temporary table) is committed, continue phase 2 after the last committed
   *   batch ({@link Kind#IMPORT_BATCH}).</li>
   *   <li>Import into an empty layer: the file was imported already, only resend the committed output, so that the task gets
   *   finalized ({@link Kind#RESEND_COMMITTED_OUTPUT}). Importing the file again is not idempotent. The output is resent through
   *   a task query (and not handled directly here), so that the regular progress callback finalizes the task: that keeps
   *   {@code onAsyncUpdate()} the only place which finalizes tasks and starts the next ones.</li>
   * </ul>
   *
   * @param kind The work to start with
   * @param rangeStart The first i of the temporary table to import (only relevant for {@link Kind#IMPORT_BATCH})
   */
  record TaskStart(TaskStart.Kind kind, long rangeStart) {
    enum Kind {
      IMPORT_FILE, IMPORT_BATCH, RESEND_COMMITTED_OUTPUT
    }

    static TaskStart of(boolean useFeatureWriter, ImportOutput storedOutput) {
      if (storedOutput == null)
        return new TaskStart(Kind.IMPORT_FILE, 1);
      if (useFeatureWriter)
        return new TaskStart(Kind.IMPORT_BATCH, storedOutput.progress() != null && storedOutput.progress().endI() > 0
            ? storedOutput.progress().endI() + 1 : 1);
      return new TaskStart(Kind.RESEND_COMMITTED_OUTPUT, 1);
    }
  }

  @Override
  protected SQLQuery buildTaskQuery(Integer taskId, ImportInput taskInput, String failureCallback)
          throws WebClientException {

    //Resume support: if the task already has a (committed) task output, phase 1 or the import into the empty layer was
    //committed already, see TaskStart
    ImportOutput stored;
    try {
      stored = loadTaskOutput(taskId);
    }
    catch (SQLException | TooManyResourcesClaimed e) {
      errorLog(STEP_EXECUTE, e, "Resume detection failed for task " + taskId + " - falling back to fresh start. " + e.getMessage());
      throw new StepException("Resume detection failed for task " + taskId + " - falling back to fresh start. " + e.getMessage(), e);
    }

    TaskStart start = TaskStart.of(useFeatureWriter(), stored);
    switch (start.kind()) {
      case IMPORT_BATCH -> {
        infoLog(STEP_EXECUTE, "Resume task " + taskId + " - skipping phase 1, " +
                "starting phase 2 at startI=" + start.rangeStart() + " with targetVersion "+taskInput.targetVersion());

        return buildImportFromTmpTableTaskQuery(taskId, start.rangeStart(), taskInput.targetVersion(), failureCallback);
      }
      case RESEND_COMMITTED_OUTPUT -> {
        infoLog(STEP_EXECUTE, "Resume task " + taskId + " - the file was imported already, resending the committed output "
            + "through a task query, so that the regular callback finalizes the task.");

        return getQueryBuilder().buildResendCommittedOutputQuery(taskId, XyzSerializable.serialize(stored),
            new LambdaStepRequest().withStep(this).serialize(), getwOwnLambdaArn().toString(), getwOwnLambdaArn().getRegion());
      }
      default -> {
        return getQueryBuilder().buildImportTaskQuery(format, taskId, taskInput, new LambdaStepRequest().withStep(this).serialize(),
                        getwOwnLambdaArn().toString(), getwOwnLambdaArn().getRegion(),
                        useFeatureWriter(), failureCallback);
      }
    }
  }

  private SQLQuery buildImportFromTmpTableTaskQuery(int taskId, long rangeStart, long targetVersion, String failureCallback)
          throws WebClientException {

    if(targetVersion < 0)
      throw new StepException("Invalid targetVersion: " + targetVersion + "!");

    if (useExpressImport())
      return getQueryBuilder().buildExpressImportFromTmpTableTaskQuery(
              taskId,
              rangeStart,
              space().getOwner(),
              targetVersion,
              space().getVersionsToKeep() > 1,
              new LambdaStepRequest().withStep(this).serialize(),
              getwOwnLambdaArn().toString(),
              getwOwnLambdaArn().getRegion(),
              failureCallback);

    return getQueryBuilder().buildImportFromTmpTableTaskQuery(
            taskId,
            rangeStart,
            space().getOwner(),
            targetVersion,
            false,
            updateStrategy,
            new LambdaStepRequest().withStep(this).serialize(),
            getwOwnLambdaArn().toString(),
            getwOwnLambdaArn().getRegion(),
            failureCallback);
  }

  @Override
  protected void processFinalizedTasks(List<FinalizedTaskItem<ImportInput, ImportOutput>> finalizedTaskItems)throws IOException, WebClientException {
    if (format == ROWS_JSONB_V1) {
      try {
        checkLoadedRowCount(finalizedTaskItems);
      }
      catch (StepException e) {
        errorLog(STEP_ON_ASYNC_SUCCESS, e, e.getMessage());
        dropDetachedHashedHead();
        throw e;
      }
    }

    //Nothing to import (e.g., an empty category of a patch): nothing written, so all counts are 0
    FeatureStatistics statistics = withWrittenFeatures(new FeatureStatistics(), List.of());

    if(!finalizedTaskItems.isEmpty()){
      long totalImportedRows = finalizedTaskItems.stream().mapToLong(item -> item.output().extractRowCount()).sum();
      long totalImportedBytes = finalizedTaskItems.stream().mapToLong(item -> item.output().fileBytes()).sum();

      statistics = withWrittenFeatures(new FeatureStatistics()
              .withFeatureCount(totalImportedRows)
              .withByteSize(totalImportedBytes), finalizedTaskItems.stream().map(FinalizedTaskItem::output).toList());
      statistics.withFileName(STATISTICS + ".json");
    }

    if (!finalizedTaskItems.isEmpty() && statistics.getInsertedCount() == null)
      infoLog(STEP_ON_ASYNC_SUCCESS, "The written features were not reported for all rows, so they are not counted.");

    //Not expected, the count is kept (not clamped), so that it is visible
    if (statistics.getUnchangedCount() != null && statistics.getUnchangedCount() < 0)
      warnLog(STEP_ON_ASYNC_SUCCESS, "More features were written than requested: rows=" + statistics.getFeatureCount()
          + " written=" + (statistics.getFeatureCount() - statistics.getUnchangedCount()));

    infoLog(STEP_ON_ASYNC_SUCCESS, "Job Statistics: bytes=" + statistics.getByteSize() + " rows=" + statistics.getFeatureCount()
        + " inserted=" + statistics.getInsertedCount() + " updated=" + statistics.getUpdatedCount()
        + " deleted=" + statistics.getDeletedCount() + " unchanged=" + statistics.getUnchangedCount());
    registerOutputs(List.of(statistics), STATISTICS);
    registerWrittenCounts(statistics);

    infoLog(STEP_ON_ASYNC_SUCCESS, "Set contentUpdatedAt on target space");
    hubWebClient().patchSpace(getSpaceId(), Map.of("contentUpdatedAt", Core.currentTimeMillis()));
  }

  /**
   * Registers the counts of the statistics as the output {@link #WRITTEN_COUNTS}, if the import has counted all its rows.
   * NOTE: A step which was compiled by a previous version has no such output set, then the counts are only logged.
   */
  private void registerWrittenCounts(FeatureStatistics statistics) throws IOException {
    WrittenFeatureCounts counts = WrittenFeatureCounts.of(statistics);
    if (counts == null)
      return;
    OutputSet outputSet = getOutputSetOrNull(WRITTEN_COUNTS);
    if (outputSet == null) {
      infoLog(STEP_ON_ASYNC_SUCCESS, "The step has no output set " + WRITTEN_COUNTS + ", the written counts are not registered.");
      return;
    }
    registerOutputs(List.of(counts.withFileName(WRITTEN_COUNTS + ".json")), outputSet);
  }

  /**
   * Adds how the features were written: An import into an empty layer inserts all rows. Otherwise, the batches report what they have
   * written, the rest is unchanged. The counts stay null if the batches of a task did not report all of its rows (e.g., some ran
   * with a previous version).
   * NOTE: If a batch has written, but its report got lost, a retry or resume does not write it again: it restores the task output
   * committed with the batch, which contains its counts already (see store_committed_output() in transport.sql).
   * NOTE: #useFeatureWriter() can not tell the kind of import anymore, as the target has changed by now.
   */
  static FeatureStatistics withWrittenFeatures(FeatureStatistics statistics, List<ImportOutput> taskOutputs) {
    boolean batched = taskOutputs.stream().anyMatch(output -> output.progress() != null || output.written() != null);
    if (!batched)
      return statistics
          .withInsertedCount(statistics.getFeatureCount())
          .withUpdatedCount(0L)
          .withDeletedCount(0L)
          .withUnchangedCount(0L);

    if (taskOutputs.stream().anyMatch(output -> (output.written() == null ? 0 : output.written().rows()) != output.extractRowCount()))
      return statistics;

    WrittenFeatures written = taskOutputs.stream()
        .map(ImportOutput::written)
        .reduce(WrittenFeatures.NONE, WrittenFeatures::plus);
    return statistics
        .withInsertedCount(written.inserted())
        .withUpdatedCount(written.updated())
        .withDeletedCount(written.deleted())
        .withUnchangedCount(statistics.getFeatureCount() - written.total());
  }

  protected String bucketRegion(String bucketName) {
    return S3Client.getInstance(bucketName).region();
  }

  public boolean keepIndices() {
    /*
     * The targetSpace needs to have more than MIN_FEATURE_COUNT_IN_TARGET_TABLE_FOR_KEEP_INDICES features
     * Reason: For tables with not that many records in its always faster to remove and recreate indices
     * +
     * Incoming bytes have to be smaller than MAX_INPUT_BYTES_FOR_KEEP_INDICES
     * Reason: if we write not that much, it's also with indices fast enough
     */
    return loadTargetSpaceFeatureCount() > MIN_FEATURE_COUNT_IN_TARGET_TABLE_FOR_KEEP_INDICES
            || getUncompressedUploadBytesEstimation() < MAX_INPUT_BYTES_FOR_KEEP_INDICES;
  }

  /**
   * This method returns the next space version in either of two ways:
   * <ol><li>By Fetching the next version from {@link CreatedVersion} provided as step input</li>
   * <li>By Incrementing the space version sequence</li></ol>
   */
  private long getOrIncreaseVersionSequence() throws SQLException, TooManyResourcesClaimed, WebClientException {

    Optional<Input> versionInput = loadInputs(InputFromOutput.class)
            .stream()
            .filter(input -> ((InputFromOutput) input).getDelegate() instanceof CreatedVersion)
            .findFirst();

    if(versionInput.isPresent()) {
      CreatedVersion version = (CreatedVersion) ((InputFromOutput) versionInput.get()).getDelegate();
      infoLog(STEP_EXECUTE, "Using provided version from input: " + version.getVersion());
      return version.getVersion();
    }

    return increaseVersionSequence();
  }

  private long increaseVersionSequence() throws SQLException, TooManyResourcesClaimed, WebClientException {
    return runReadQuerySync(getQueryBuilder().buildNextVersionQuery(getRootTableName(space())), db(), 0, rs -> {
      rs.next();
      return rs.getLong(1);
    });
  }

  private long loadTargetVersionFromTaskInput() throws SQLException, TooManyResourcesClaimed, WebClientException {
    return runReadQuerySync(getQueryBuilder().buildLoadTargetVersionFromTaskInputStatement(), db(), 0, rs -> {
      if (!rs.next())
        return -1L;
      long version = rs.getLong(1);
      return rs.wasNull() ? -1L : version;
    });
  }

  private long loadSpaceMaxVersion() throws WebClientException {
    StatisticsResponse statistics = loadSpaceStatistics(getSpaceId(), EXTENSION, true);
    return statistics.getMaxVersion() != null && statistics.getMaxVersion().getValue() != null
            ? statistics.getMaxVersion().getValue() : -1;
  }

  public boolean useFeatureWriter() throws WebClientException {
    //The row format reads no statistics: a resumed load must not see the rows already in the detached head as data of the layer
    return usesFeatureWriter(format, format == ROWS_JSONB_V1 ? 0 : loadTargetSpaceFeatureCount(), space().getExtension() != null);
  }

  /**
   * @return Whether an import writes with the FeatureWriter: into a composite layer, and for the formats other than
   *     {@link Format#ROWS_JSONB_V1} into a layer with features. The emptiness of the layer of a row import is checked when the job is
   *     compiled and, under a lock, when the detached head is prepared.
   */
  static boolean usesFeatureWriter(Format format, long featureCount, boolean hasExtension) {
    return hasExtension || format != ROWS_JSONB_V1 && featureCount > 0;
  }

  public boolean useExpressImport() throws WebClientException {
    if (getContext() == SUPER)
      throw new StepException("Importing data with context SUPER is not supported.");

    if (expressImport == null) {
      TableLayout tableLayout = ConnectorParameters.fromMap(loadConnector(space()).params).getTableLayout();
      expressImport = EXPRESS_IMPORT_ENABLED && supportsExpressImport(
          useFeatureWriter(), entityPerLine, updateStrategy, tableLayout, getContext());
    }
    return expressImport;
  }

  static boolean supportsExpressImport(boolean stagedImport, EntityPerLine entityPerLine,
                                       UpdateStrategy updateStrategy, TableLayout tableLayout,
                                       ContextAwareEvent.SpaceContext context) {
    ContextAwareEvent.SpaceContext effectiveContext = context == null ? DEFAULT : context;
    return stagedImport
        && entityPerLine == EntityPerLine.Feature
        && isDefaultUpdateStrategy(updateStrategy)
        && (effectiveContext == DEFAULT || effectiveContext == EXTENSION)
        && (tableLayout == null || tableLayout == TableLayout.OLD_LAYOUT);
  }


  /**
   * Whether this import qualifies for the row flow, which converts the inputs into final rows and loads them without the trigger.
   * It reads the same feature count and extension as {@link #useFeatureWriter()}, but does not call it. The full statistics of the
   * root table are loaded only if all other conditions hold.
   *
   * @see #qualifiesForRowFlow(Format, boolean, TableLayout, long)
   */
  /**
   * Computes the estimates of the input size and the file count from the current input sets and keeps them, so that a compiler can
   * replace the input sets, e.g., by the row files of a conversion, and the step keeps the estimates of its original inputs. A value
   * that was set before stays.
   */
  public void freezeInputEstimates() {
    getUncompressedUploadBytesEstimation();
    countFiles();
  }

  public boolean qualifiesForRowFlow() throws WebClientException {
    boolean hasDataOrExtension = loadTargetSpaceFeatureCount() > 0 || space().getExtension() != null;
    TableLayout tableLayout = ConnectorParameters.fromMap(loadConnector(space()).params).getTableLayout();
    return qualifiesForRowFlow(format, hasDataOrExtension, tableLayout, 0)
        && qualifiesForRowFlow(format, hasDataOrExtension, tableLayout, loadRootMaxVersion());
  }

  /**
   * @param hasDataOrExtension Whether the target has features in its head or is a composite layer
   * @param rootMaxVersion The highest version over the whole root table, including the history; 0 if it holds no row
   * @return true exactly for a GeoJSON import into a layer of the old table layout (or none) whose root table holds no row and which
   *  is no composite layer. A layer whose root holds rows while its head is empty does not qualify.
   */
  static boolean qualifiesForRowFlow(Format format, boolean hasDataOrExtension, TableLayout tableLayout, long rootMaxVersion) {
    return format == GEOJSON
        && !hasDataOrExtension
        && (tableLayout == null || tableLayout == TableLayout.OLD_LAYOUT)
        && rootMaxVersion <= 0;
  }

  /**
   * @return The highest version over the whole root table, including the history, from the full statistics (the fast statistics
   *  read only the head); 0 if the root holds no row, as versions start at 1. An unknown version is returned as
   *  {@link Long#MAX_VALUE}, which does not qualify for the row flow.
   */
  private long loadRootMaxVersion() throws WebClientException {
    StatisticsResponse statistics = loadSpaceStatistics(getSpaceId(), EXTENSION, false);
    return statistics.getMaxVersion() != null && statistics.getMaxVersion().getValue() != null
        ? statistics.getMaxVersion().getValue() : Long.MAX_VALUE;
  }

  static boolean isDefaultUpdateStrategy(UpdateStrategy updateStrategy) {
    return updateStrategy != null
        && updateStrategy.onExists() == DEFAULT_UPDATE_STRATEGY.onExists()
        && updateStrategy.onNotExists() == DEFAULT_UPDATE_STRATEGY.onNotExists()
        && updateStrategy.onVersionConflict() == null
        && updateStrategy.onMergeConflict() == null;
  }

  private static String toGigabytes(long bytes) {
    return String.format(Locale.ROOT, "%.1f GB", bytes / (1024d * 1024 * 1024));
  }

  private long loadTargetSpaceFeatureCount() {
    if (targetTableFeatureCount == -1 && getSpaceId() != null) {
      StatisticsResponse statistics;
      try {
        statistics = loadSpaceStatistics(getSpaceId(), EXTENSION, true);
        targetTableFeatureCount = statistics.getCount().getValue();
      }
      catch (WebClientException e) {
        throw new RuntimeException(e);
      }
    }
    return targetTableFeatureCount;
  }

  @Override
  protected ImportQueryBuilder createTaskQueryBuilder() {
    return getQueryBuilder();
  }

  private ImportQueryBuilder getQueryBuilder() {
    if (importQueryBuilder == null)
      importQueryBuilder = initQueryBuilder((space, context, stepId, schema, rootTable, superRootTable) ->
              new ImportQueryBuilder(space, context, stepId, schema, rootTable, superRootTable, featureWriterBatchSizeInMb,
                  featureWriterBatchMaxFeatures));
    return importQueryBuilder;
  }

  public enum EntityPerLine {
    Feature,
    FeatureCollection
  }
}

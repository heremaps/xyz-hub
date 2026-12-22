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

import static com.here.xyz.jobs.steps.Step.Visibility.SYSTEM;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.ExecutionMode.ASYNC;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.MAX_SLOTS;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PLAN_FORMAT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PROTOCOL_VERSION;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.fromJson;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.toJson;

import com.amazonaws.AmazonClientException;
import com.amazonaws.AmazonServiceException;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.LambdaBasedStep;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.EntityPerLine;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Entry;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Inflated;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Marker;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Payload;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Result;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RoundOpen;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Settings;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.SkipList;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.Plan;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.PlanB;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.Decision;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionScheduler.Dispatch;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionStorage.Listing;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionStorage.StoredObject;
import com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest.RowsFile;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import com.here.xyz.jobs.steps.S3DataFile;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.util.db.pg.rows.RowEncoder;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * Converts GeoJSON inputs into the row files of an import into an empty layer (row format version 1), the output set
 * {@value #ROWS} with one file per part with rows and the manifest {@code _manifest.json}.
 *
 * <p>An ASYNC step: {@link #execute(boolean)} plans the conversion and dispatches the first batch of each worker slot to the worker
 * function ({@link RowConversionWorker}); the workers hand their slots on to the next batches themselves. On every
 * {@code STATE_CHECK} the step reads what the current round left in S3 and lets {@link RowConversionScheduler} decide: it dispatches
 * the runs that are due, plans stage B once every gzip input is inflated, fails the step with the rule of the first fatal outcome,
 * or writes the manifest and succeeds. The workers never call the step. The step configuration keeps only what
 * {@code execute(false)} fixes once: {@code producedAt}, the workers per step and the part size; everything that changes during the
 * conversion is derived from S3.</p>
 *
 * <p>A resume ({@code execute(true)}) opens a new round with a skip list of what earlier rounds converted, so it converts only the
 * rest, with the same {@code fileNo}s.</p>
 */
public class ConvertGeoJsonToRows extends LambdaBasedStep<ConvertGeoJsonToRows> {
  public static final String ROWS = RowConversionMarkers.ROWS_OUTPUT_SET;
  static final int HEARTBEAT_TIMEOUT_SECONDS = 900;
  static final int PARALLEL_CALLS = 32;
  private static final Logger logger = LogManager.getLogger();

  @JsonView({Internal.class, Static.class})
  private boolean retainMetadata;
  @JsonView({Internal.class, Static.class})
  private EntityPerLine entityPerLine = EntityPerLine.Feature;
  @JsonView({Internal.class, Static.class})
  private long producedAt;
  @JsonView({Internal.class, Static.class})
  private int slots;
  @JsonView({Internal.class, Static.class})
  private long partBytes;
  @JsonIgnore
  private AsyncExecutionState executionState = AsyncExecutionState.RUNNING;
  @JsonIgnore
  private RowConversionStorage storage;

  {
    addOutputSets(List.of(new OutputSet(ROWS, SYSTEM, ".tsv")));
  }

  public ConvertGeoJsonToRows() {
    //An execute() of a large plan or a slow evaluation must not let the default heartbeat timeout of 3 minutes end the step
    setStepExecutionHeartBeatTimeoutOverride(HEARTBEAT_TIMEOUT_SECONDS);
  }

  public boolean isRetainMetadata() {
    return retainMetadata;
  }

  public void setRetainMetadata(boolean retainMetadata) {
    this.retainMetadata = retainMetadata;
  }

  public ConvertGeoJsonToRows withRetainMetadata(boolean retainMetadata) {
    setRetainMetadata(retainMetadata);
    return this;
  }

  public EntityPerLine getEntityPerLine() {
    return entityPerLine;
  }

  public void setEntityPerLine(EntityPerLine entityPerLine) {
    this.entityPerLine = entityPerLine;
  }

  public ConvertGeoJsonToRows withEntityPerLine(EntityPerLine entityPerLine) {
    setEntityPerLine(entityPerLine);
    return this;
  }

  public long getProducedAt() {
    return producedAt;
  }

  public void setProducedAt(long producedAt) {
    this.producedAt = producedAt;
  }

  public int getSlots() {
    return slots;
  }

  public void setSlots(int slots) {
    this.slots = slots;
  }

  public long getPartBytes() {
    return partBytes;
  }

  public void setPartBytes(long partBytes) {
    this.partBytes = partBytes;
  }

  @Override
  public List<Load> getNeededResources() {
    return List.of();
  }

  @Override
  public List<Claim> declareClaims() {
    //The step reads its inputs and writes only under its own prefix of the jobs bucket
    return List.of();
  }

  @Override
  public int getTimeoutSeconds() {
    return 12 * 3600;
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    //At about 60 MB per second and worker, the lower rate of the converter, with the default number of workers
    long bytes = getUncompressedUploadBytesEstimation();
    return (int) Math.min(getTimeoutSeconds(), 120 + Math.max(0, bytes) / (60_000_000L * RowConversionPlan.DEFAULT_SLOTS));
  }

  @Override
  public String getDescription() {
    return "Converts the GeoJSON inputs into the rows of an import into an empty layer";
  }

  @Override
  public ExecutionMode getExecutionMode() {
    return ASYNC;
  }

  @Override
  public boolean validate() throws ValidationException {
    if (entityPerLine == null)
      throw new ValidationException("entityPerLine must be Feature or FeatureCollection.");
    if (!isUserInputsExpected())
      //An empty output set of a prior step is valid, it gives no rows
      return true;
    return isUserInputsPresent(UploadUrl.class);
  }

  @Override
  public AsyncExecutionState getExecutionState() throws UnknownStateException {
    return executionState;
  }

  @Override
  public void execute(boolean resume) throws Exception {
    String workerArn = workerArn();
    if (resume)
      resume(workerArn);
    else
      start(workerArn);
  }

  private void start(String workerArn) {
    slots = configuredSlots();
    partBytes = configuredPartBytes();
    producedAt = now();
    Plan plan = RowConversionPlan.plan(loadConversionInputs(), slots, partBytes, producedAt);
    RowConversionPlan conversion = conversion(plan, null);
    s3("writing the conversion plan", () -> {
      writeStageA(conversion);
      openRound(0);
    });
    dispatchFirstBatches(workerArn, conversion, 0, RowEncoder.ENCODER_RULES_VERSION);
    logger.info("[{}] Planned {} inputs into {} batches of stage A with {} parts, {} gzip inputs; {} workers, parts of {} bytes",
        getGlobalStepId(), plan.inputs().size(), conversion.stageABatches(), conversion.stageAParts(), conversion.gzipInputs().size(),
        slots, partBytes);
  }

  private void resume(String workerArn) {
    Plan plan = s3("reading the conversion plan", () -> readOrNull(RowConversionMarkers.plan(prefix()), Plan.class));
    List<RowConversionPlan.Input> inputs = loadConversionInputs();
    if (plan == null) {
      //The first execute() failed before it wrote the plan: planning again gives the same plan and batch objects
      if (producedAt <= 0)
        producedAt = now();
      if (slots <= 0)
        slots = configuredSlots();
      if (partBytes <= 0)
        partBytes = configuredPartBytes();
      plan = RowConversionPlan.plan(inputs, slots, partBytes, producedAt);
      RowConversionPlan replanned = conversion(plan, null);
      s3("writing the conversion plan", () -> writeStageA(replanned));
    }
    else if (!sameInputs(plan, inputs))
      throw new StepException("The input set changed since the conversion started.").withCode("ROWS_INPUT").withRetryable(false);
    else {
      producedAt = plan.producedAt();
      slots = plan.slots();
      partBytes = plan.partBytes();
    }
    Plan finalPlan = plan;
    PlanB planB = s3("reading the stage B plan", () -> readOrNull(RowConversionMarkers.planB(prefix()), PlanB.class));
    RowConversionPlan conversion = conversion(finalPlan, planB);

    int previous = s3("finding the previous round", () -> currentRound(storage().listShallow(jobsBucket(),
        RowConversionMarkers.work(prefix()))));
    SkipList skipList = previous < 0 ? null : s3("reading the previous round", () -> nextSkipList(previous));
    int round = previous + 1;
    if (skipList != null)
      s3("writing the skip list", () -> storage().write(jobsBucket(), RowConversionMarkers.skipList(prefix(), round), toJson(skipList)));
    getStatus().setEstimatedProgress((float) (skipList == null ? 0 : RowConversionScheduler.progress(conversion,
        Set.copyOf(skipList.fileNos()), skipList.inflated().stream().map(Inflated::inputNo).collect(Collectors.toSet()))));
    s3("opening the round", () -> openRound(round));
    dispatchFirstBatches(workerArn, conversion, round, RowEncoder.ENCODER_RULES_VERSION);
    logger.info("[{}] Resumed the conversion in round {}{}", getGlobalStepId(), round, skipList == null ? "" : ", skipping "
        + skipList.fileNos().size() + " converted parts and " + skipList.inflated().size() + " inflated inputs");
  }

  /**
   * The skip list of the round after {@code previous}: what that round and the ones before converted. Parts count only if the
   * round had the deployed encoder rules version; otherwise the row files are deleted and every part is converted again, while the
   * inflated inputs are kept.
   */
  private SkipList nextSkipList(int previous) throws Exception {
    String bucket = jobsBucket();
    RoundOpen open = fromJson(storage().read(bucket, RowConversionMarkers.open(prefix(), previous)), RoundOpen.class);
    SkipList before = previous == 0 ? new SkipList(List.of(), List.of())
        : fromJson(storage().read(bucket, RowConversionMarkers.skipList(prefix(), previous)), SkipList.class);
    String roundPrefix = RowConversionMarkers.round(prefix(), previous);
    List<StoredObject> objects = relative(storage().list(bucket, roundPrefix), roundPrefix);
    Map<String, Result> results = readResults(roundPrefix, objects, marker -> true);
    boolean sameRules = Objects.equals(open.rulesVersion(), RowEncoder.ENCODER_RULES_VERSION);

    TreeSet<Long> fileNos = new TreeSet<>();
    TreeMap<Integer, Inflated> inflated = new TreeMap<>();
    if (before.inflated() != null)
      before.inflated().forEach(entry -> inflated.put(entry.inputNo(), entry));
    if (sameRules && before.fileNos() != null)
      fileNos.addAll(before.fileNos());
    for (Result result : results.values()) {
      if (result.entries() == null)
        continue;
      for (Entry entry : result.entries()) {
        if (entry.outcome() != Outcome.OK)
          continue;
        if (entry.inputNo() != null)
          inflated.putIfAbsent(entry.inputNo(), new Inflated(entry.inputNo(), entry.inflatedBytes(), entry.etag()));
        else if (entry.fileNo() != null && sameRules && Objects.equals(result.rulesVersion(), open.rulesVersion()))
          fileNos.add(entry.fileNo());
      }
    }
    if (!sameRules) {
      Map<String, Boolean> withResult = new HashMap<>();
      long youngestStart = 0;
      for (StoredObject object : objects) {
        Marker marker = Marker.parse(object.key());
        if (marker != null && marker.type() == Marker.Type.RESULT)
          withResult.put(marker.run() + "." + marker.attempt(), true);
      }
      for (StoredObject object : objects) {
        Marker marker = Marker.parse(object.key());
        if (marker != null && marker.type() == Marker.Type.STARTED && !withResult.containsKey(marker.run() + "." + marker.attempt()))
          youngestStart = Math.max(youngestStart, object.lastModified());
      }
      if (youngestStart > 0 && now() - youngestStart < RowConversionScheduler.DEAD_AFTER_MILLIS)
        throw new StepException("Workers of the previous attempt may still be running; resume again after "
            + Instant.ofEpochMilli(youngestStart + RowConversionScheduler.DEAD_AFTER_MILLIS) + ".").withRetryable(true);
      //Row files of another encoder version must not be mixed with new ones
      String rows = RowConversionMarkers.rowsPrefix(prefix());
      storage().deleteFolder(bucket, rows);
      int aborted = storage().abortMultipartUploads(bucket, rows);
      logger.info("[{}] The encoder rules version changed from {} to {}: deleted the row files and aborted {} open uploads",
          getGlobalStepId(), open.rulesVersion(), RowEncoder.ENCODER_RULES_VERSION, aborted);
      fileNos.clear();
    }
    return new SkipList(new ArrayList<>(fileNos), new ArrayList<>(inflated.values()));
  }

  @Override
  protected void onStateCheck() {
    executionState = evaluate();
  }

  private AsyncExecutionState evaluate() {
    String bucket = jobsBucket();
    String prefix = prefix();
    int round;
    Plan plan;
    PlanB planB;
    RoundOpen open;
    SkipList skipList = null;
    List<StoredObject> objects;
    Map<String, Result> results;
    RowConversionPlan conversion;
    String roundPrefix;
    try {
      Listing work = storage().listShallow(bucket, RowConversionMarkers.work(prefix));
      round = currentRound(work);
      if (round < 0)
        throw new UnknownStateException("The conversion has not opened a round yet.");
      plan = fromJson(storage().read(bucket, RowConversionMarkers.plan(prefix)), Plan.class);
      String planBKey = RowConversionMarkers.planB(prefix);
      planB = work.objects().stream().anyMatch(object -> object.key().equals(planBKey)) ? fromJson(storage().read(bucket, planBKey),
          PlanB.class) : null;
      open = fromJson(storage().read(bucket, RowConversionMarkers.open(prefix, round)), RoundOpen.class);
      if (round > 0) {
        if (!storage().exists(bucket, RowConversionMarkers.skipList(prefix, round)))
          throw new IllegalStateException("The skip list of round " + round + " is missing.");
        skipList = fromJson(storage().read(bucket, RowConversionMarkers.skipList(prefix, round)), SkipList.class);
      }
      roundPrefix = RowConversionMarkers.round(prefix, round);
      objects = relative(storage().list(bucket, roundPrefix), roundPrefix);
      if (objects.stream().anyMatch(object -> object.key().equals("done")))
        //Another evaluation finished the step
        return AsyncExecutionState.SUCCEEDED;
      conversion = conversion(plan, planB);
      RowConversionPlan forResults = conversion;
      results = readResults(roundPrefix, objects, marker -> !marker.ok()
          || (forResults.planB() == null && forResults.isInflateBatch(marker.run().batch())));
    }
    catch (IllegalStateException | UnknownStateException e) {
      throw e;
    }
    catch (Exception e) {
      throw new UnknownStateException("Reading the state of the conversion failed.", e);
    }

    Decision decision = RowConversionScheduler.decide(new RowConversionScheduler.Input(conversion, open, skipList, objects, results,
        now()));
    if (decision.stageB() != null) {
      RowConversionPlan withStageB = conversion(plan, decision.stageB());
      try {
        writeStageB(withStageB);
      }
      catch (Exception e) {
        throw new UnknownStateException("Writing the stage B plan failed.", e);
      }
      logger.info("[{}] Planned stage B with {} parts in {} batches", getGlobalStepId(), withStageB.stageBParts(),
          decision.stageB().batches());
      decision = RowConversionScheduler.decide(new RowConversionScheduler.Input(withStageB, open, skipList, objects, results, now()));
      conversion = withStageB;
    }

    switch (decision.state()) {
      case RUNNING -> {
        if (isTaskActiveInSfn()) {
          dispatch(workerArn(), conversion.plan(), round, open.rulesVersion(), decision.dispatches());
          getStatus().setEstimatedProgress((float) decision.progress());
          return AsyncExecutionState.RUNNING;
        }
        //The task is gone: a concurrent evaluation may have just succeeded, otherwise the framework cancels the step
        try {
          return storage().exists(bucket, RowConversionMarkers.done(prefix, round)) ? AsyncExecutionState.SUCCEEDED
              : AsyncExecutionState.RUNNING;
        }
        catch (RuntimeException e) {
          return AsyncExecutionState.RUNNING;
        }
      }
      case SUCCEEDED -> {
        String[] failure;
        try {
          failure = writeManifest(round, open.rulesVersion(), conversion);
          if (failure == null)
            storage().write(bucket, RowConversionMarkers.done(prefix, round), toJson(Map.of("at", now())));
        }
        catch (Exception e) {
          throw new UnknownStateException("Writing the manifest of the conversion failed.", e);
        }
        if (failure != null)
          return fail(round, failure[0], failure[1], false);
        getStatus().setEstimatedProgress(1);
        logger.info("[{}] The conversion succeeded in round {}", getGlobalStepId(), round);
        return AsyncExecutionState.SUCCEEDED;
      }
      default -> {
        return fail(round, decision.message(), decision.code(), decision.retryable());
      }
    }
  }

  private AsyncExecutionState fail(int round, String message, String code, boolean retryable) {
    try {
      storage().write(jobsBucket(), RowConversionMarkers.cancelled(prefix(), round), toJson(Map.of("at", now(), "code", code)));
    }
    catch (Exception e) {
      logger.warn("[{}] Could not write the cancelled marker of round {}", getGlobalStepId(), round, e);
    }
    logger.error("[{}] The conversion failed ({}retryable, {}): {}", getGlobalStepId(), retryable ? "" : "not ", code, message);
    getStatus().withErrorMessage(message).withErrorCode(code);
    getStatus().setFailedRetryable(retryable);
    return AsyncExecutionState.FAILED;
  }

  /**
   * Checks the row files against the results of every round of the current encoder rules version and writes the manifest.
   *
   * @return null if the manifest was written, otherwise the message and the code of the failure, which is not retryable
   */
  private String[] writeManifest(int round, int rulesVersion, RowConversionPlan conversion) throws Exception {
    String bucket = jobsBucket();
    String prefix = prefix();
    TreeMap<Long, Entry> converted = new TreeMap<>();
    long skippedDeleted = 0, generatedIds = 0, invalidGeometries = 0;
    for (int m = 0; m <= round; m++) {
      RoundOpen open = readOrNull(RowConversionMarkers.open(prefix, m), RoundOpen.class);
      if (open == null || !Objects.equals(open.rulesVersion(), rulesVersion))
        continue;
      String roundPrefix = RowConversionMarkers.round(prefix, m);
      for (Result result : readResults(roundPrefix, relative(storage().list(bucket, roundPrefix + "r/"), roundPrefix),
          marker -> true).values()) {
        if (result.entries() == null)
          continue;
        for (Entry entry : result.entries()) {
          if (entry.outcome() != Outcome.OK || entry.fileNo() == null)
            continue;
          Entry other = converted.putIfAbsent(entry.fileNo(), entry);
          if (other != null && (!Objects.equals(other.rows(), entry.rows()) || !Objects.equals(other.bytes(), entry.bytes())
              || !Objects.equals(unquote(other.etag()), unquote(entry.etag()))))
            return new String[] {"The converter is not deterministic: part " + entry.fileNo() + " has two results with different rows, "
                + "sizes or ETags.", "ROWS_MANIFEST"};
        }
      }
    }
    String rowsPrefix = RowConversionMarkers.rowsPrefix(prefix);
    Map<String, StoredObject> objects = new TreeMap<>();
    for (StoredObject object : storage().list(bucket, rowsPrefix))
      objects.put(object.key().substring(rowsPrefix.length()), object);
    objects.remove(RowsManifest.MANIFEST_NAME);
    List<RowsFile> files = new ArrayList<>();
    long rowCount = 0;
    for (Entry entry : converted.values()) {
      skippedDeleted += value(entry.skippedDeleted());
      generatedIds += value(entry.generatedIds());
      invalidGeometries += value(entry.invalidGeometries());
      if (value(entry.rows()) == 0)
        continue;
      String name = RowsManifest.fileName(entry.fileNo());
      StoredObject object = objects.remove(name);
      if (object == null)
        return new String[] {"The row file " + name + " is missing.", "ROWS_MANIFEST"};
      if (object.size() != value(entry.bytes()) || !Objects.equals(unquote(object.eTag()), unquote(entry.etag())))
        return new String[] {"The row file " + name + " does not match the result of its part (size or ETag); it was written by another "
            + "converter.", "ROWS_MANIFEST"};
      files.add(new RowsFile(name, entry.fileNo(), entry.rows(), entry.bytes()));
      rowCount += entry.rows();
    }
    if (!objects.isEmpty())
      return new String[] {"The output holds the object " + objects.keySet().iterator().next() + ", which no result of the conversion "
          + "lists.", "ROWS_MANIFEST"};
    byte[] manifest = new RowsManifest(RowsManifest.FORMAT, 1, "xyz-job-steps ConvertGeoJsonToRows rules " + rulesVersion,
        conversion.plan().producedAt(), retainMetadata, rowCount, skippedDeleted, generatedIds, invalidGeometries, files).toJson();
    if (manifest.length > RowsManifest.MAX_MANIFEST_BYTES)
      return new String[] {"The manifest of " + files.size() + " row files exceeds " + RowsManifest.MAX_MANIFEST_BYTES + " bytes; split "
          + "the import into smaller ones.", "ROWS_MANIFEST_LIMIT"};
    storage().write(bucket, RowConversionMarkers.manifest(prefix), manifest);
    logger.info("[{}] Wrote the manifest of {} row files with {} rows", getGlobalStepId(), files.size(), rowCount);
    return null;
  }

  @Override
  public void cancel() throws Exception {
    try {
      int round = currentRound(storage().listShallow(jobsBucket(), RowConversionMarkers.work(prefix())));
      if (round >= 0)
        storage().write(jobsBucket(), RowConversionMarkers.cancelled(prefix(), round), toJson(Map.of("at", now(), "code", "CANCELLED")));
    }
    catch (Exception e) {
      logger.warn("[{}] Could not write the cancelled marker", getGlobalStepId(), e);
    }
  }

  /**
   * The only listing of the inputs. A transient error (a network or client error, S3 throttling or a server error) fails the step as
   * retryable, every other error as before.
   */
  protected List<RowConversionPlan.Input> loadConversionInputs() {
    List<Input> inputs;
    try {
      inputs = loadInputs(UploadUrl.class);
    }
    catch (StepException e) {
      throw e;
    }
    catch (RuntimeException e) {
      if (isTransient(e))
        throw new StepException("Listing the inputs of the conversion failed: " + e.getMessage(), e).withRetryable(true);
      throw e;
    }
    List<RowConversionPlan.Input> result = new ArrayList<>();
    for (Input input : inputs)
      if (input instanceof S3DataFile)
        result.add(new RowConversionPlan.Input(input.getS3Bucket(), input.getS3Key(), input.getByteSize(),
            input.isCompressed() || input.getS3Key().endsWith(".gz")));
    if (isUserInputsExpected() && result.isEmpty())
      throw new StepException("No valid inputs of type 'UploadUrl' found.");
    return result;
  }

  static boolean isTransient(Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
      if (cause instanceof S3Exception s3Exception && (s3Exception.statusCode() >= 500 || s3Exception.statusCode() == 429))
        return true;
      if (cause instanceof IOException || cause instanceof SdkClientException)
        return true;
      if (cause instanceof AmazonClientException && !(cause instanceof AmazonServiceException))
        return true;
    }
    return false;
  }

  /**
   * @return The workers per step, ROW_CONVERSION_MAX_WORKERS_PER_STEP
   * @throws StepException If the value is invalid, retryable
   */
  static int configuredSlots() {
    Integer value = Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP;
    if (value == null)
      return RowConversionPlan.DEFAULT_SLOTS;
    if (value < 1 || value > MAX_SLOTS)
      throw configurationError("ROW_CONVERSION_MAX_WORKERS_PER_STEP is " + value + ", it must be between 1 and " + MAX_SLOTS + ".");
    return value;
  }

  /**
   * @return The part size, ROW_CONVERSION_PART_BYTES
   * @throws StepException If the value is invalid, retryable
   */
  static long configuredPartBytes() {
    Long value = Config.instance.ROW_CONVERSION_PART_BYTES;
    if (value == null)
      return RowConversionPlan.MAX_PART_BYTES;
    if (value < RowConversionPlan.MIN_PART_BYTES || value > RowConversionPlan.MAX_PART_BYTES)
      throw configurationError("ROW_CONVERSION_PART_BYTES is " + value + ", it must be between " + RowConversionPlan.MIN_PART_BYTES
          + " and " + RowConversionPlan.MAX_PART_BYTES + ".");
    return value;
  }

  private static StepException configurationError(String message) {
    logger.error("Invalid configuration of the row conversion: {}", message);
    return new StepException("Invalid configuration of the row conversion: " + message).withCode("ROWS_CONFIGURATION")
        .withRetryable(true);
  }

  /**
   * @return The ARN of the worker function, ROW_CONVERSION_WORKER_ARN
   */
  @JsonIgnore
  protected String workerArn() {
    String arn = Config.instance.ROW_CONVERSION_WORKER_ARN;
    if (arn == null || arn.isBlank())
      throw configurationError("ROW_CONVERSION_WORKER_ARN is not set.");
    return arn;
  }

  protected RowConversionStorage storage() {
    if (storage == null)
      storage = new S3RowConversionStorage(com.here.xyz.jobs.util.S3Client::getInstance);
    return storage;
  }

  protected WorkerInvoker workerInvoker() {
    return new LambdaWorkerInvoker();
  }

  protected long now() {
    return System.currentTimeMillis();
  }

  protected String jobsBucket() {
    return Config.instance.JOBS_S3_BUCKET;
  }

  private String prefix() {
    return RowConversionMarkers.stepPrefix(getJobId(), getId());
  }

  private RowConversionPlan conversion(Plan plan, PlanB planB) {
    return new RowConversionPlan(plan, planB, prefix(), jobsBucket());
  }

  private boolean sameInputs(Plan plan, List<RowConversionPlan.Input> inputs) {
    List<String> planned = plan.inputs().stream().map(input -> input.bucket() + "/" + input.key() + ":" + input.size()).sorted().toList();
    List<String> listed = inputs.stream().map(input -> input.bucket() + "/" + input.key() + ":" + input.size()).sorted().toList();
    return planned.equals(listed);
  }

  //The batch objects of stage A first, then the plan: a plan object implies that all batch objects of its stage exist
  private void writeStageA(RowConversionPlan conversion) throws Exception {
    List<Integer> batches = new ArrayList<>();
    for (int k = 0; k < conversion.stageABatches(); k++)
      batches.add(k);
    parallel(batches, k -> storage().write(jobsBucket(), RowConversionMarkers.batch(prefix(), k), toJson(conversion.batch(k))));
    storage().write(jobsBucket(), RowConversionMarkers.plan(prefix()), toJson(conversion.plan()));
  }

  private void writeStageB(RowConversionPlan conversion) throws Exception {
    List<Integer> batches = new ArrayList<>();
    for (int k = conversion.stageABatches(); k < conversion.batches(); k++)
      batches.add(k);
    parallel(batches, k -> storage().write(jobsBucket(), RowConversionMarkers.batch(prefix(), k), toJson(conversion.batch(k))));
    storage().write(jobsBucket(), RowConversionMarkers.planB(prefix()), toJson(conversion.planB()));
  }

  private void openRound(int round) throws IOException {
    storage().write(jobsBucket(), RowConversionMarkers.open(prefix(), round), toJson(new RoundOpen(RowEncoder.ENCODER_RULES_VERSION,
        PROTOCOL_VERSION, now())));
  }

  private void dispatchFirstBatches(String workerArn, RowConversionPlan conversion, int round, int rulesVersion) {
    List<Dispatch> dispatches = new ArrayList<>();
    for (int k = 0; k < Math.min(conversion.plan().slots(), conversion.batches()); k++)
      dispatches.add(new Dispatch(RunId.batch(k), 0, null));
    dispatch(workerArn, conversion.plan(), round, rulesVersion, dispatches);
  }

  /**
   * Invokes the worker for each run, then writes its dispatched marker, at most 32 at a time. A failed
   * invocation writes no marker, so the next evaluation dispatches the run again; a failed marker only risks a second dispatch.
   */
  private void dispatch(String workerArn, Plan plan, int round, int rulesVersion, List<Dispatch> dispatches) {
    if (dispatches.isEmpty())
      return;
    WorkerInvoker invoker = workerInvoker();
    Settings settings = new Settings(retainMetadata, plan.producedAt(), entityPerLine.name());
    try {
      parallel(dispatches, dispatch -> {
        Payload payload = new Payload(PROTOCOL_VERSION, getJobId(), getId(), jobsBucket(), round, rulesVersion, dispatch.run().toString(),
            dispatch.run().batch(), dispatch.attempt(), plan.slots(), dispatch.subset(), settings);
        try {
          invoker.invoke(workerArn, toJson(payload));
        }
        catch (Exception e) {
          logger.warn("[{}] Could not invoke run {}.{} of round {}", getGlobalStepId(), dispatch.run(), dispatch.attempt(), round, e);
          return;
        }
        try {
          storage().write(jobsBucket(), RowConversionMarkers.dispatched(prefix(), round, dispatch.run(), dispatch.attempt()),
              toJson(Map.of("at", now())));
        }
        catch (Exception e) {
          logger.warn("[{}] Could not write the dispatched marker of run {}.{}", getGlobalStepId(), dispatch.run(), dispatch.attempt(), e);
        }
      });
    }
    catch (Exception e) {
      logger.warn("[{}] Dispatching the runs of round {} failed", getGlobalStepId(), round, e);
    }
  }

  /**
   * Reads the results of a round whose markers match, at most 32 at a time.
   *
   * @return The results by their keys relative to the round prefix
   */
  private Map<String, Result> readResults(String roundPrefix, List<StoredObject> objects, Predicate<Marker> read) throws Exception {
    List<String> keys = new ArrayList<>();
    for (StoredObject object : objects) {
      Marker marker = Marker.parse(object.key());
      if (marker != null && marker.type() == Marker.Type.RESULT && read.test(marker))
        keys.add(object.key());
    }
    Map<String, Result> results = new ConcurrentHashMap<>();
    parallel(keys, key -> results.put(key, fromJson(storage().read(jobsBucket(), roundPrefix + key), Result.class)));
    return results;
  }

  /**
   * @return The current round, the highest {@code n} with {@code work/r<n>/open}, or -1
   */
  private int currentRound(Listing work) {
    String workPrefix = RowConversionMarkers.work(prefix());
    List<Integer> rounds = work.prefixes().stream().map(prefix -> RowConversionMarkers.roundOf(prefix.substring(workPrefix.length())))
        .filter(round -> round >= 0).sorted(Comparator.reverseOrder()).toList();
    for (int round : rounds)
      if (storage().exists(jobsBucket(), RowConversionMarkers.open(prefix(), round)))
        return round;
    return -1;
  }

  private <T> T readOrNull(String key, Class<T> type) throws IOException {
    byte[] content;
    try {
      content = storage().read(jobsBucket(), key);
    }
    catch (S3Exception e) {
      if (e.statusCode() == 404)
        return null;
      throw e;
    }
    if (type == Plan.class || type == PlanB.class) {
      T plan;
      try {
        plan = fromJson(content, type);
      }
      catch (IOException e) {
        throw incompatiblePlan();
      }
      Integer format = plan instanceof Plan p ? p.planFormat() : ((PlanB) plan).planFormat();
      if (!Integer.valueOf(PLAN_FORMAT).equals(format))
        throw incompatiblePlan();
      return plan;
    }
    return fromJson(content, type);
  }

  private static StepException incompatiblePlan() {
    return new StepException("The conversion plan was written by an incompatible version; start a new job.").withCode("ROWS_PLAN")
        .withRetryable(false);
  }

  private static List<StoredObject> relative(List<StoredObject> objects, String prefix) {
    return objects.stream().map(object -> new StoredObject(object.key().substring(prefix.length()), object.size(), object.eTag(),
        object.lastModified())).toList();
  }

  private static String unquote(String eTag) {
    return eTag == null ? null : eTag.replace("\"", "");
  }

  private static long value(Long value) {
    return value == null ? 0 : value;
  }

  @FunctionalInterface
  private interface Call<T> {
    T call() throws Exception;
  }

  @FunctionalInterface
  private interface Action {
    void run() throws Exception;
  }

  @FunctionalInterface
  private interface ItemAction<T> {
    void run(T item) throws Exception;
  }

  //The S3 work of execute(): any failure but a StepException is transient, so the step fails as retryable
  private <T> T s3(String what, Call<T> call) {
    try {
      return call.call();
    }
    catch (StepException e) {
      throw e;
    }
    catch (Exception e) {
      throw new StepException("The conversion failed " + what + ": " + e.getMessage(), e).withRetryable(true);
    }
  }

  private void s3(String what, Action action) {
    s3(what, () -> {
      action.run();
      return null;
    });
  }

  private static <T> void parallel(List<T> items, ItemAction<T> action) throws Exception {
    if (items.isEmpty())
      return;
    ExecutorService executor = Executors.newFixedThreadPool(Math.min(PARALLEL_CALLS, items.size()));
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (T item : items)
        futures.add(executor.submit(() -> {
          action.run(item);
          return null;
        }));
      for (Future<?> future : futures)
        try {
          future.get();
        }
        catch (java.util.concurrent.ExecutionException e) {
          throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }
    finally {
      executor.shutdownNow();
    }
  }
}

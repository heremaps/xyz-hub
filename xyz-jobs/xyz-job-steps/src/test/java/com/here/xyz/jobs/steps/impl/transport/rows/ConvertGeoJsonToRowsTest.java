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

import static com.here.xyz.jobs.steps.impl.transport.rows.InMemoryRowConversionStorage.s3Error;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.CONTENT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.OK;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.VERSION;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.fromJson;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.toJson;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.transport.rows.ConvertGeoJsonToRowsDriver.TestStep;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Entry;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Inflated;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Payload;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Result;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RoundOpen;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.SkipList;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.Plan;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * The coordinator step against a storage in memory, an invoker that records the dispatches without running them, and a fake
 * clock.
 */
public class ConvertGeoJsonToRowsTest {
  private static final String JOBS = "jobs-bucket";
  private static final String INPUTS = "input-bucket";
  private static final long MIB = 1024 * 1024;
  private final AtomicLong now = new AtomicLong(1_000_000_000L);
  private final InMemoryRowConversionStorage storage = new InMemoryRowConversionStorage(now::get);
  private final List<Payload> invocations = Collections.synchronizedList(new ArrayList<>());
  private final AtomicInteger concurrentInvocations = new AtomicInteger();
  private final AtomicInteger maxConcurrentInvocations = new AtomicInteger();
  private Integer previousSlots;
  private Long previousPartBytes;

  @BeforeAll
  public static void config() {
    if (Config.instance == null)
      new Config();
  }

  @BeforeEach
  public void saveConfig() {
    previousSlots = Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP;
    previousPartBytes = Config.instance.ROW_CONVERSION_PART_BYTES;
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = 2;
    Config.instance.ROW_CONVERSION_PART_BYTES = 16 * MIB;
  }

  @AfterEach
  public void restoreConfig() {
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = previousSlots;
    Config.instance.ROW_CONVERSION_PART_BYTES = previousPartBytes;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void failureIsReportedWithMessageCodeAndRetryableBeforeFailed(boolean retryable) throws Exception {
    TestStep step = step(input("in/a.geojsonl", MIB, false));
    step.execute(false);
    Entry entry = retryable ? entry(1L, null, VERSION, null, null)
        : new Entry(1L, null, CONTENT, null, null, null, null, null, null, null, 1d, "INVALID_JSON", "in/a.geojsonl", 77L, 3L, 0L,
            "the line is not valid JSON");
    writeResult(step, 0, "0", 0, false, entry);

    assertEquals("FAILED", step.evaluate());
    assertEquals(retryable, step.getStatus().isFailedRetryable());
    assertEquals(retryable ? "ROWS_VERSION" : "ROWS_CONTENT", step.getStatus().getErrorCode());
    assertTrue(retryable || step.getStatus().getErrorMessage().contains("in/a.geojsonl, byte offset 77"),
        step.getStatus().getErrorMessage());
    assertTrue(storage.has(JOBS, RowConversionMarkers.cancelled(prefix(step), 0)), "The workers must be told to stop");
  }

  @Test
  public void refusedHeartbeatSucceedsIfAnotherEvaluationIsDoneAndCancelsOtherwise() throws Exception {
    TestStep step = step(input("in/a.geojsonl", 40 * MIB, false));
    step.execute(false);
    int dispatched = invocations.size();
    step.taskActive = false;

    assertEquals("RUNNING", step.evaluate(), "Without done the framework cancels the step");
    assertEquals(dispatched, invocations.size(), "No dispatch after a refused heartbeat");

    step.onRefusedHeartbeat = () -> storage.put(JOBS, RowConversionMarkers.done(prefix(step), 0), "{}");
    assertEquals("SUCCEEDED", step.evaluate());
    assertFalse(storage.has(JOBS, RowConversionMarkers.cancelled(prefix(step), 0)));
  }

  @Test
  public void evaluationAfterDoneWritesNoManifest() throws Exception {
    TestStep step = step(input("in/a.geojsonl", MIB, false));
    step.execute(false);
    storage.put(JOBS, RowConversionMarkers.done(prefix(step), 0), "{}");

    assertEquals("SUCCEEDED", step.evaluate());
    assertFalse(storage.has(JOBS, RowConversionMarkers.manifest(prefix(step))));
    assertEquals(0, step.heartbeats.get());
  }

  @Test
  public void readErrorsAreUnknownBeforeAnyHeartbeat() throws Exception {
    TestStep step = step(input("in/a.geojsonl", 40 * MIB, false));
    step.execute(false);
    storage.fail("listShallow", JOBS, RowConversionMarkers.work(prefix(step)), 1, () -> s3Error(503));
    assertTrue(step.evaluationIsUnknown());

    String key = writeResult(step, 0, "0", 0, false, entry(1L, null, OK, 1L, "\"e\""));
    storage.fail("read", JOBS, key, 1, () -> s3Error(500));
    assertTrue(step.evaluationIsUnknown());
    assertEquals(0, step.heartbeats.get());
  }

  @Test
  public void okResultsOfPartRunsAreNotRead() throws Exception {
    TestStep step = step(input("in/a.geojsonl", 40 * MIB, false));
    step.execute(false);
    String key = writeResult(step, 0, "0", 0, true, entry(1L, null, OK, 1L, "\"e\""));

    assertEquals("RUNNING", step.evaluate());
    assertFalse(storage.called("read", JOBS, key));
  }

  @Test
  public void executeOfAPlanOf186000PartsIsBounded() throws Exception {
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = 100;
    List<Input> inputs = new ArrayList<>();
    for (int i = 0; i < 186_000; i++)
      inputs.add(new UploadUrl().withS3Bucket(INPUTS).withS3Key(String.format("in/%06d.geojsonl", i)).withByteSize(MIB));
    TestStep step = step(() -> inputs);
    long writesBefore = storage.count("write");

    step.execute(false);

    RowConversionPlan conversion = new RowConversionPlan(fromJson(storage.content(JOBS, RowConversionMarkers.plan(prefix(step))),
        Plan.class), null, prefix(step), JOBS);
    int stageABatches = conversion.stageABatches();
    assertEquals(5_813, stageABatches, "32 parts per batch");
    assertEquals(100, invocations.size());
    long markers = storage.calls.stream().filter(call -> call.startsWith("write ") && call.contains("/d/")).count();
    assertEquals(100, markers);
    assertEquals(stageABatches + 2 + markers, storage.count("write") - writesBefore);
    assertTrue(storage.maxConcurrentWrites.get() <= ConvertGeoJsonToRows.PARALLEL_CALLS);
    assertTrue(maxConcurrentInvocations.get() <= ConvertGeoJsonToRows.PARALLEL_CALLS);
    assertEquals(900, step.getStepExecutionHeartBeatTimeoutOverride());
  }

  @Test
  public void manyGzipInputsDispatchAtMostWRuns() throws Exception {
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = 50;
    List<Input> inputs = new ArrayList<>();
    for (int i = 0; i < 2_000; i++)
      inputs.add(input("in/" + i + ".geojsonl.gz", MIB, true));
    TestStep step = step(() -> inputs);

    step.execute(false);

    assertEquals(50, invocations.size());
  }

  @Test
  public void resumeWithAPlanButNoRoundOpensRoundZero() throws Exception {
    TestStep step = step(input("in/a.geojsonl", 40 * MIB, false));
    step.execute(false);
    for (String key : storage.keys(JOBS, RowConversionMarkers.round(prefix(step), 0)))
      storage.objects.remove(JOBS + "/" + key);
    invocations.clear();

    step.execute(true);

    assertTrue(storage.has(JOBS, RowConversionMarkers.open(prefix(step), 0)));
    assertFalse(storage.has(JOBS, RowConversionMarkers.skipList(prefix(step), 0)));
    assertFalse(storage.has(JOBS, RowConversionMarkers.open(prefix(step), 1)));
    assertEquals(List.of("0", "1"), invocations.stream().map(Payload::run).sorted().toList());
  }

  @Test
  public void resumeWithAnotherRulesVersionConvertsTheRowsAgainAndKeepsTheInflatedInputs() throws Exception {
    TestStep step = step(input("in/a.geojsonl", 20 * MIB, false), input("in/z.geojsonl.gz", MIB, true));
    step.execute(false);
    String prefix = prefix(step);
    storage.put(JOBS, RowConversionMarkers.open(prefix, 0), toJson(new RoundOpen(99, 1, now.get())));
    //Batch 0 inflated the gzip input, batch 1 converted part 1
    writeResult(step, 0, "0", 0, true, entry(null, 2, OK, null, "\"inflated\""));
    writeResult(step, 0, "1", 0, true, entry(1L, null, OK, 3L, "\"rows\""));
    storage.put(JOBS, RowConversionMarkers.rowFile(prefix, 1), "row\n");
    storage.upload(JOBS, RowConversionMarkers.rowFile(prefix, 2), 1, 1);
    now.addAndGet(RowConversionScheduler.DEAD_AFTER_MILLIS + 1_000);

    step.execute(true);

    SkipList skipList = fromJson(storage.content(JOBS, RowConversionMarkers.skipList(prefix, 1)), SkipList.class);
    assertEquals(List.of(), skipList.fileNos());
    assertEquals(List.of(new Inflated(2, 5L, "\"inflated\"")), skipList.inflated());
    assertFalse(storage.has(JOBS, RowConversionMarkers.rowFile(prefix, 1)), "The row files of another encoder version are deleted");
    assertTrue(storage.openUploads.isEmpty(), "Their open uploads are aborted");
    assertTrue(storage.has(JOBS, RowConversionMarkers.open(prefix, 1)));
  }

  @Test
  public void resumeWithAnotherRulesVersionWaitsForRunningWorkers() throws Exception {
    TestStep step = step(input("in/a.geojsonl", 20 * MIB, false));
    step.execute(false);
    storage.put(JOBS, RowConversionMarkers.open(prefix(step), 0), toJson(new RoundOpen(99, 1, now.get())));
    storage.put(JOBS, RowConversionMarkers.started(prefix(step), 0, RunId.batch(0), 0), "{}");
    now.addAndGet(10_000);

    StepException e = assertThrows(StepException.class, () -> step.execute(true));
    assertTrue(e.isRetryable());
    assertTrue(e.getMessage().contains("resume again after"), e.getMessage());
  }

  @Test
  public void resumeWithTheSameRulesVersionSkipsTheConvertedPartsAndSetsTheProgress() throws Exception {
    TestStep step = step(input("in/a.geojsonl", 40 * MIB, false));
    step.execute(false);
    writeResult(step, 0, "0", 0, true, entry(1L, null, OK, 3L, "\"rows\""));

    step.execute(true);

    SkipList skipList = fromJson(storage.content(JOBS, RowConversionMarkers.skipList(prefix(step), 1)), SkipList.class);
    assertEquals(List.of(1L), skipList.fileNos());
    RowConversionPlan conversion = new RowConversionPlan(fromJson(storage.content(JOBS, RowConversionMarkers.plan(prefix(step))),
        Plan.class), null, prefix(step), JOBS);
    assertEquals((float) RowConversionScheduler.progress(conversion, Set.of(1L), Set.of()), step.getStatus().getEstimatedProgress());
    assertEquals(0.4f, step.getStatus().getEstimatedProgress(), 1e-6);
  }

  @Test
  public void resumeFailsForAnUnknownPlanFormatOrChangedInputs() throws Exception {
    TestStep step = step(input("in/a.geojsonl", MIB, false));
    step.execute(false);
    step.inputs = () -> List.of(input("in/a.geojsonl", 2 * MIB, false));
    StepException changed = assertThrows(StepException.class, () -> step.execute(true));
    assertFalse(changed.isRetryable());
    assertEquals("The input set changed since the conversion started.", changed.getMessage());

    storage.put(JOBS, RowConversionMarkers.plan(prefix(step)), "{\"planFormat\":2,\"inputs\":[]}");
    StepException incompatible = assertThrows(StepException.class, () -> step.execute(true));
    assertFalse(incompatible.isRetryable());
    assertTrue(incompatible.getMessage().contains("incompatible version"), incompatible.getMessage());
  }

  @Test
  public void transientListingErrorsAreRetryable() {
    for (RuntimeException error : List.of(new RuntimeException(new IOException("reset")), SdkClientException.create("timeout"),
        s3Error(503), new RuntimeException(new UncheckedIOException(new IOException("broken"))))) {
      TestStep step = step(() -> {
        throw error;
      });
      StepException e = assertThrows(StepException.class, step::conversionInputs, error.toString());
      assertTrue(e.isRetryable(), error.toString());
    }
  }

  @Test
  public void otherListingErrorsAreNotChanged() {
    for (RuntimeException error : List.<RuntimeException>of(new IllegalArgumentException("Unable to access the bucket resources."),
        s3Error(403))) {
      TestStep step = step(() -> {
        throw error;
      });
      assertSame(error, assertThrows(RuntimeException.class, step::conversionInputs));
    }
  }

  @Test
  public void noValidUserInputs() {
    TestStep step = step(List::of);
    step.userInputsExpected = true;

    StepException e = assertThrows(StepException.class, () -> step.execute(false));
    assertTrue(e.getMessage().contains("No valid inputs"), e.getMessage());
  }

  @Test
  public void invalidConfigurationFailsTheStartRetryable() {
    Config.instance.ROW_CONVERSION_PART_BYTES = 512 * MIB;
    StepException e = assertThrows(StepException.class, () -> step(input("in/a.geojsonl", MIB, false)).execute(false));
    assertTrue(e.isRetryable());
    assertTrue(e.getMessage().contains("ROW_CONVERSION_PART_BYTES"), e.getMessage());

    Config.instance.ROW_CONVERSION_PART_BYTES = null;
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = 0;
    e = assertThrows(StepException.class, ConvertGeoJsonToRows::configuredSlots);
    assertTrue(e.isRetryable() && e.getMessage().contains("ROW_CONVERSION_MAX_WORKERS_PER_STEP"), e.getMessage());

    String previousArn = Config.instance.ROW_CONVERSION_WORKER_ARN;
    try {
      Config.instance.ROW_CONVERSION_WORKER_ARN = null;
      e = assertThrows(StepException.class, () -> new ConvertGeoJsonToRows().workerArn());
      assertTrue(e.isRetryable() && e.getMessage().contains("ROW_CONVERSION_WORKER_ARN"), e.getMessage());
    }
    finally {
      Config.instance.ROW_CONVERSION_WORKER_ARN = previousArn;
    }
  }

  @Test
  public void emptyPriorStepOutputGivesAnEmptyManifest() throws Exception {
    TestStep step = step(List::of);

    step.execute(false);
    assertTrue(invocations.isEmpty());
    assertEquals("SUCCEEDED", step.evaluate());

    RowsManifest manifest = RowsManifest.parse(storage.content(JOBS, RowConversionMarkers.manifest(prefix(step))));
    assertEquals(List.of(), manifest.files());
    assertEquals(0L, manifest.rowCount());
    assertTrue(manifest.validate(java.util.Map.of(), false, 1).isEmpty(), manifest.validate(java.util.Map.of(), false, 1).toString());
  }

  @Test
  public void stepRoundTripsThroughJson() throws Exception {
    ConvertGeoJsonToRows step = new ConvertGeoJsonToRows().withRetainMetadata(true).withJobId("job");

    Step<?> read = XyzSerializable.deserialize(step.serialize(XyzSerializable.Internal.class), Step.class);

    assertTrue(read instanceof ConvertGeoJsonToRows);
    assertTrue(((ConvertGeoJsonToRows) read).isRetainMetadata());
    assertEquals(900, ((ConvertGeoJsonToRows) read).getStepExecutionHeartBeatTimeoutOverride());
    assertEquals(List.of(ConvertGeoJsonToRows.ROWS), read.getOutputSets().stream().map(set -> set.name).toList());
    assertEquals(List.of(), read.declareClaims());
  }

  private TestStep step(Input... inputs) {
    return step(() -> List.of(inputs));
  }

  private TestStep step(Supplier<List<Input>> inputs) {
    TestStep step = new TestStep(storage, (arn, payload) -> {
      maxConcurrentInvocations.accumulateAndGet(concurrentInvocations.incrementAndGet(), Math::max);
      try {
        invocations.add(fromJson(payload, Payload.class));
      }
      finally {
        concurrentInvocations.decrementAndGet();
      }
    }, JOBS);
    step.withJobId("job_" + System.nanoTime());
    step.clock = now::get;
    step.inputs = inputs;
    return step;
  }

  private static Input input(String key, long size, boolean gzip) {
    return new UploadUrl().withS3Bucket(INPUTS).withS3Key(key).withByteSize(size).withCompressed(gzip);
  }

  private static String prefix(TestStep step) {
    return RowConversionMarkers.stepPrefix(step.getJobId(), step.getId());
  }

  private String writeResult(TestStep step, int round, String run, int attempt, boolean ok, Entry... entries) {
    String key = RowConversionMarkers.result(prefix(step), round, RunId.parse(run), attempt, ok);
    storage.put(JOBS, key, toJson(new Result(1, 1, run, attempt, now.get(), now.get(), List.of(entries))));
    return key;
  }

  private static Entry entry(Long fileNo, Integer inputNo, RowConversionMarkers.Outcome outcome, Long rows, String etag) {
    return new Entry(fileNo, inputNo, outcome, rows, rows == null ? null : rows * 10, etag, inputNo == null ? null : 5L, 0L, 0L, 0L, 1d,
        null, null, null, null, null, null);
  }
}

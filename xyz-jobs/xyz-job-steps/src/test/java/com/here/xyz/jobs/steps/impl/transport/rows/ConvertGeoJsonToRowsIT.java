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

import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.fromJson;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.transport.rows.ConvertGeoJsonToRowsDriver.Outcome;
import com.here.xyz.jobs.steps.impl.transport.rows.ConvertGeoJsonToRowsDriver.TestStep;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Entry;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Payload;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Result;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId;
import com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest.RowsFile;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.jobs.util.test.StepTestBase;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * The conversion end to end on the local S3 (localstack), with the workers in this JVM ({@link InProcessWorkerInvoker}) and the
 * evaluations of the {@code STATE_CHECK}s run by {@link ConvertGeoJsonToRowsDriver}.
 */
public class ConvertGeoJsonToRowsIT extends StepTestBase {
  private static final long MIB = 1024 * 1024;
  private static final long INTERVAL_MILLIS = 150;
  private static final long TIMEOUT_MILLIS = 120_000;
  private final String bucket = Config.instance.JOBS_S3_BUCKET;
  private final S3Client s3 = S3Client.getInstance();
  private final AtomicLong clockOffset = new AtomicLong();
  private final List<TestStep> steps = new ArrayList<>();
  private final List<InProcessWorkerInvoker> invokers = new ArrayList<>();
  private Integer previousSlots;
  private Long previousPartBytes;

  @BeforeEach
  public void configure() {
    previousSlots = Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP;
    previousPartBytes = Config.instance.ROW_CONVERSION_PART_BYTES;
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = 4;
    Config.instance.ROW_CONVERSION_PART_BYTES = 16 * MIB;
  }

  @AfterEach
  public void cleanUp() throws Exception {
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = previousSlots;
    Config.instance.ROW_CONVERSION_PART_BYTES = previousPartBytes;
    for (InProcessWorkerInvoker invoker : invokers)
      invoker.close();
    cleanS3Files(JOB_ID + "/");
  }

  @Test
  public void inputOfThreePartsIsConverted() throws Exception {
    StringBuilder content = new StringBuilder();
    int features = 0;
    while (content.length() < 40 * MIB)
      content.append(feature("f" + features++, "x".repeat(150 + features % 50))).append('\n');
    TestStep step = step(storage(), input("big.geojsonl", content.toString().getBytes(UTF_8)));

    Outcome outcome = ConvertGeoJsonToRowsDriver.run(step, false, INTERVAL_MILLIS, TIMEOUT_MILLIS);

    assertEquals("SUCCEEDED", outcome.state());
    RowsManifest manifest = manifest(step);
    assertEquals(List.of(1L, 2L, 3L), manifest.files().stream().map(RowsFile::fileNo).toList());
    assertEquals((long) features, manifest.rowCount());
    assertEquals(List.of(), manifest.validate(rowObjects(step), false, 1));
  }

  @Test
  public void gzipAndUncompressedInputsTogether() throws Exception {
    TestStep step = step(storage(), input("a.geojsonl", lines("a", 3)), input("b.geojsonl.gz", gzip(lines("b", 5))));

    assertEquals("SUCCEEDED", ConvertGeoJsonToRowsDriver.run(step, false, INTERVAL_MILLIS, TIMEOUT_MILLIS).state());

    assertTrue(s3.isFolder(RowConversionMarkers.work(prefix(step)) + "inflated"));
    assertTrue(exists(RowConversionMarkers.planB(prefix(step))));
    RowsManifest manifest = manifest(step);
    assertEquals(8L, manifest.rowCount());
    assertEquals(List.of(1L, 2L), manifest.files().stream().map(RowsFile::fileNo).toList(), "The inflated input's part follows stage A");
    assertEquals(List.of(), manifest.validate(rowObjects(step), false, 1));
  }

  @Test
  public void droppedRunIsDispatchedAgain() throws Exception {
    RowConversionStorage storage = storage();
    InProcessWorkerInvoker workers = workers(storage);
    AtomicBoolean dropped = new AtomicBoolean();
    TestStep step = step(storage, input("a.geojsonl", lines("a", 2)), input("b.geojsonl", lines("b", 2)));
    step.invoker = (arn, payload) -> {
      if (fromJson(payload, Payload.class).run().equals("1") && dropped.compareAndSet(false, true))
        //Lambda accepted the event and never ran it
        return;
      workers.invoke(arn, payload);
    };

    step.execute(false);
    assertTrue(workers.awaitIdle(TIMEOUT_MILLIS));
    assertEquals("RUNNING", step.evaluate());
    clockOffset.addAndGet(RowConversionScheduler.LOST_AFTER_MILLIS + 60_000);

    assertEquals("SUCCEEDED", ConvertGeoJsonToRowsDriver.evaluateUntilFinal(step, INTERVAL_MILLIS, TIMEOUT_MILLIS).state());
    assertTrue(exists(RowConversionMarkers.dispatched(prefix(step), 0, RunId.batch(1), 1)));
    assertEquals(4L, manifest(step).rowCount());
  }

  @Test
  public void resumeConvertsOnlyTheMissingPartsWithTheSameFileNos() throws Exception {
    RowConversionStorage storage = storage();
    InProcessWorkerInvoker workers = workers(storage);
    TestStep step = step(storage, input("a.geojsonl", lines("a", 2)), input("b.geojsonl", lines("b", 3)),
        input("c.geojsonl", lines("c", 4)));
    Config.instance.ROW_CONVERSION_MAX_WORKERS_PER_STEP = 3;
    //The first attempt runs batch 0 only, then the step fails without a content error
    step.invoker = (arn, payload) -> {
      if (!fromJson(payload, Payload.class).run().equals("0"))
        throw new IllegalStateException("Throttled");
      workers.invoke(arn, payload);
    };
    step.execute(false);
    assertTrue(workers.awaitIdle(TIMEOUT_MILLIS));
    String firstFileETag = s3.loadMetadata(RowConversionMarkers.rowFile(prefix(step), 1)).eTag();

    step.invoker = workers;
    step.execute(true);
    assertEquals("SUCCEEDED", ConvertGeoJsonToRowsDriver.evaluateUntilFinal(step, INTERVAL_MILLIS, TIMEOUT_MILLIS).state());

    Result batch0 = result(step, 1, "0");
    assertEquals(RowConversionMarkers.Outcome.SKIPPED, batch0.entries().get(0).outcome(), "Converted parts are not converted again");
    RowsManifest manifest = manifest(step);
    assertEquals(List.of(1L, 2L, 3L), manifest.files().stream().map(RowsFile::fileNo).toList());
    assertEquals(List.of(2L, 3L, 4L), manifest.files().stream().map(RowsFile::rows).toList());
    assertEquals(firstFileETag, s3.loadMetadata(RowConversionMarkers.rowFile(prefix(step), 1)).eTag());
  }

  @Test
  public void contentErrorFailsNotRetryable() throws Exception {
    byte[] content = (feature("ok", "") + "\n{\"id\":\"broken\",\"properties\":\n").getBytes(UTF_8);
    TestStep step = step(storage(), input("broken.geojsonl", content));

    Outcome outcome = ConvertGeoJsonToRowsDriver.run(step, false, INTERVAL_MILLIS, TIMEOUT_MILLIS);

    assertEquals("FAILED", outcome.state());
    assertFalse(outcome.status().isFailedRetryable());
    assertEquals("ROWS_CONTENT", outcome.status().getErrorCode());
    assertTrue(outcome.status().getErrorMessage().contains("broken.geojsonl, byte offset " + (feature("ok", "").length() + 1)),
        outcome.status().getErrorMessage());
    assertFalse(exists(RowConversionMarkers.manifest(prefix(step))));
  }

  @Test
  public void transientGzipInputFailsRetryableAndTheResumeInflatesOnlyIt() throws Exception {
    AtomicBoolean failing = new AtomicBoolean(true);
    RowConversionStorage storage = new FailingInputStorage(storage(), "z-2.geojsonl.gz", failing);
    TestStep step = step(storage, input("z-1.geojsonl.gz", gzip(lines("a", 2))), input("z-2.geojsonl.gz", gzip(lines("b", 3))),
        input("z-3.geojsonl.gz", gzip(lines("c", 1))));

    Outcome failed = ConvertGeoJsonToRowsDriver.run(step, false, INTERVAL_MILLIS, TIMEOUT_MILLIS);
    assertEquals("FAILED", failed.state());
    assertTrue(failed.status().isFailedRetryable(), failed.status().getErrorMessage());
    assertFalse(exists(RowConversionMarkers.planB(prefix(step))));

    failing.set(false);
    assertEquals("SUCCEEDED", ConvertGeoJsonToRowsDriver.run(step, true, INTERVAL_MILLIS, TIMEOUT_MILLIS).state());
    Result inflate = result(step, 1, "0");
    assertEquals(List.of(RowConversionMarkers.Outcome.SKIPPED, RowConversionMarkers.Outcome.OK, RowConversionMarkers.Outcome.SKIPPED),
        inflate.entries().stream().map(Entry::outcome).toList(), "Only the input that failed is inflated again");

    //The same inputs without the failure give the same files
    TestStep uninterrupted = step(storage(), input("z-1.geojsonl.gz", gzip(lines("a", 2))), input("z-2.geojsonl.gz",
        gzip(lines("b", 3))), input("z-3.geojsonl.gz", gzip(lines("c", 1))));
    assertEquals("SUCCEEDED", ConvertGeoJsonToRowsDriver.run(uninterrupted, false, INTERVAL_MILLIS, TIMEOUT_MILLIS).state());
    assertEquals(fileList(manifest(uninterrupted)), fileList(manifest(step)));
  }

  @Test
  public void cancelStopsTheWorkers() throws Exception {
    RowConversionStorage storage = storage();
    InProcessWorkerInvoker workers = workers(storage);
    List<byte[]> held = Collections.synchronizedList(new ArrayList<>());
    TestStep step = step(storage, input("a.geojsonl", lines("a", 2)), input("b.geojsonl", lines("b", 2)));
    step.invoker = (arn, payload) -> held.add(payload);

    step.execute(false);
    step.cancel();
    for (byte[] payload : held)
      workers.invoke(InProcessWorkerInvoker.FUNCTION_ARN, payload);
    assertTrue(workers.awaitIdle(TIMEOUT_MILLIS));

    assertEquals(2, held.size());
    assertEquals(RowConversionMarkers.Outcome.STOPPED, result(step, 0, "0").entries().get(0).outcome());
    assertTrue(s3.listObjects(RowConversionMarkers.rowsPrefix(prefix(step))).isEmpty(), "No row file after the cancel");
  }

  @Test
  public void inputsWithoutRowsGiveAnEmptyManifest() throws Exception {
    String deleted = "{\"id\":\"d1\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":true}}}\n"
        + "{\"id\":\"d2\",\"properties\":{\"@ns:com:here:xyz\":{\"deleted\":\"yes\"}}}\n";
    TestStep onlyDeleted = step(storage(), input("deleted.geojsonl", deleted.getBytes(UTF_8)));
    TestStep noInputs = step(storage());

    for (TestStep step : List.of(onlyDeleted, noInputs)) {
      assertEquals("SUCCEEDED", ConvertGeoJsonToRowsDriver.run(step, false, INTERVAL_MILLIS, TIMEOUT_MILLIS).state());
      RowsManifest manifest = manifest(step);
      assertEquals(List.of(), manifest.files());
      assertEquals(0L, manifest.rowCount());
    }
    assertEquals(2L, manifest(onlyDeleted).skippedDeleted());
  }

  @Test
  public void emptyUserInputSetFails() {
    TestStep step = step(storage());
    step.userInputsExpected = true;

    StepException e = org.junit.jupiter.api.Assertions.assertThrows(StepException.class, () -> step.execute(false));
    assertTrue(e.getMessage().contains("No valid inputs"), e.getMessage());
  }

  private RowConversionStorage storage() {
    return new S3RowConversionStorage(S3Client::getInstance);
  }

  private InProcessWorkerInvoker workers(RowConversionStorage storage) {
    InProcessWorkerInvoker workers = new InProcessWorkerInvoker(storage, this::now, 4, millis -> {});
    invokers.add(workers);
    return workers;
  }

  private long now() {
    return System.currentTimeMillis() + clockOffset.get();
  }

  private TestStep step(RowConversionStorage storage, Input... inputs) {
    TestStep step = new TestStep(storage, workers(storage), bucket);
    step.withJobId(JOB_ID);
    step.clock = this::now;
    step.inputs = () -> List.of(inputs);
    steps.add(step);
    return step;
  }

  private Input input(String name, byte[] content) throws IOException {
    String key = JOB_ID + "/inputs-" + steps.size() + "-" + name;
    s3.putObject(key, "application/octet-stream", content);
    return new UploadUrl().withS3Bucket(bucket).withS3Key(key).withByteSize(content.length).withCompressed(name.endsWith(".gz"));
  }

  private static String prefix(TestStep step) {
    return RowConversionMarkers.stepPrefix(step.getJobId(), step.getId());
  }

  private boolean exists(String key) {
    try {
      s3.loadMetadata(key);
      return true;
    }
    catch (S3Exception e) {
      return false;
    }
  }

  private RowsManifest manifest(TestStep step) throws IOException {
    return RowsManifest.parse(s3.loadObjectContent(RowConversionMarkers.manifest(prefix(step))));
  }

  private Map<String, Long> rowObjects(TestStep step) {
    String rows = RowConversionMarkers.rowsPrefix(prefix(step));
    Map<String, Long> sizes = new HashMap<>();
    s3.scanFolder(rows).forEach(object -> sizes.put(object.key().substring(rows.length()), object.size()));
    return sizes;
  }

  private Result result(TestStep step, int round, String run) throws IOException {
    String okKey = RowConversionMarkers.result(prefix(step), round, RunId.parse(run), 0, true);
    String key = exists(okKey) ? okKey : RowConversionMarkers.result(prefix(step), round, RunId.parse(run), 0, false);
    return fromJson(s3.loadObjectContent(key), Result.class);
  }

  private static List<String> fileList(RowsManifest manifest) {
    return manifest.files().stream().map(file -> file.fileNo() + ":" + file.rows() + ":" + file.uncompressedBytes()).toList();
  }

  private static String feature(String id, String padding) {
    return "{\"id\":\"" + id + "\",\"type\":\"Feature\",\"geometry\":{\"type\":\"Point\",\"coordinates\":[8.5,50.5]},"
        + "\"properties\":{\"p\":\"" + padding + "\"}}";
  }

  private static byte[] lines(String prefix, int count) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < count; i++)
      sb.append(feature(prefix + i, "")).append('\n');
    return sb.toString().getBytes(UTF_8);
  }

  private static byte[] gzip(byte[] content) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
      gzip.write(content);
    }
    return out.toByteArray();
  }

  /**
   * Answers every read of one input with HTTP 503 while the flag is set.
   */
  private record FailingInputStorage(RowConversionStorage delegate, String failingName, AtomicBoolean failing)
      implements RowConversionStorage {
    @Override
    public byte[] read(String bucket, String key) throws IOException {
      return delegate.read(bucket, key);
    }

    @Override
    public boolean exists(String bucket, String key) {
      return delegate.exists(bucket, key);
    }

    @Override
    public void write(String bucket, String key, byte[] content) throws IOException {
      delegate.write(bucket, key, content);
    }

    @Override
    public InputStream readFrom(String bucket, String key, long offset) throws IOException {
      if (failing.get() && key.endsWith(failingName))
        throw S3Exception.builder().statusCode(503).message("Slow Down").build();
      return delegate.readFrom(bucket, key, offset);
    }

    @Override
    public Upload upload(String bucket, String key, int partBytes, int partsInFlight) {
      return delegate.upload(bucket, key, partBytes, partsInFlight);
    }

    @Override
    public List<StoredObject> list(String bucket, String prefix) {
      return delegate.list(bucket, prefix);
    }

    @Override
    public Listing listShallow(String bucket, String prefix) {
      return delegate.listShallow(bucket, prefix);
    }

    @Override
    public void deleteFolder(String bucket, String prefix) {
      delegate.deleteFolder(bucket, prefix);
    }

    @Override
    public int abortMultipartUploads(String bucket, String prefix) {
      return delegate.abortMultipartUploads(bucket, prefix);
    }
  }
}

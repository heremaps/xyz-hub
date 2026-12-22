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
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.INPUT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.LIMIT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.NOT_RUN;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.OK;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.PROTOCOL;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.SKIPPED;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.STOPPED;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.VERSION;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PLAN_FORMAT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.fromJson;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.toJson;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Batch;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Entry;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.ItemDescriptor;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PartDescriptor;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Payload;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Result;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Settings;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionStorage.Upload;
import com.here.xyz.util.db.pg.rows.RowSink;
import com.here.xyz.util.service.BaseConfig;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;

/**
 * The worker of the row conversion against a storage in memory, a recording invoker and a fake clock.
 */
public class RowConversionWorkerTest {
  private static final String JOBS = "jobs-bucket";
  private static final String INPUTS = "input-bucket";
  private static final String JOB = "job1";
  private static final String STEP = "s_conv";
  private static final String PREFIX = RowConversionMarkers.stepPrefix(JOB, STEP);
  private static final String OWN_ARN = "arn:aws:lambda:us-east-1:000000000000:function:worker:live";
  private static final Settings SETTINGS = new Settings(false, 1_765_843_200_000L, "Feature");
  private static final ObjectMapper JSON = new ObjectMapper();
  private final AtomicLong now = new AtomicLong(1_000_000);
  private final InMemoryRowConversionStorage storage = new InMemoryRowConversionStorage(now::get);
  private final List<Invocation> invocations = Collections.synchronizedList(new ArrayList<>());
  private final List<Long> sleeps = Collections.synchronizedList(new ArrayList<>());
  private RowConversionWorker worker = new RowConversionWorker(storage, (arn, payload) -> invocations.add(
      new Invocation(arn, fromJson(payload, Payload.class))), now::get, sleeps::add);

  private record Invocation(String arn, Payload payload) {}

  @Test
  public void batchEndToEnd() throws Exception {
    //Part 0 holds the long line, part 1 has no line start, part 2 the short line
    String content = feature("long", "p".repeat(220)) + "\n" + feature("short", "") + "\n";
    writePartsBatch(0, "in/a.geojsonl", content, 100, 1);

    run(payload("0", 0, 1, null));

    Result result = result("0", 0, true);
    assertEquals(List.of(OK, OK, OK), outcomes(result));
    assertEquals(List.of(1L, 0L, 1L), result.entries().stream().map(Entry::rows).toList());
    Entry first = result.entries().get(0);
    assertEquals(InMemoryRowConversionStorage.eTag(storage.content(JOBS, RowConversionMarkers.rowFile(PREFIX, 1))), first.etag());
    assertEquals((long) storage.content(JOBS, RowConversionMarkers.rowFile(PREFIX, 1)).length, first.bytes());
    assertTrue(storage.text(JOBS, RowConversionMarkers.rowFile(PREFIX, 1)).startsWith("long\t"));
    assertFalse(storage.has(JOBS, RowConversionMarkers.rowFile(PREFIX, 2)), "A part without rows writes no file");
    assertNull(result.entries().get(1).etag());
    assertTrue(storage.text(JOBS, RowConversionMarkers.rowFile(PREFIX, 3)).endsWith("\t" + ((3L << 24) + 1) + "\n"));
    assertTrue(storage.has(JOBS, RowConversionMarkers.started(PREFIX, 0, RunId.batch(0), 0)));
    assertTrue(invocations.isEmpty(), "The slot's next batch does not exist");
  }

  @Test
  public void timeBudgetLeavesTheRestNotRunAndChainsTheContinuation() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(4), lineBytes(), 1);
    writePartsBatch(1, "in/b.geojsonl", lines(1), lineBytes(), 5);
    storage.onUploadClose = key -> now.addAndGet(RowConversionWorker.NO_NEW_PART_AFTER_MILLIS + 1_000);

    run(payload("0", 0, 1, null));

    Result result = result("0", 0, false);
    List<Long> notRun = result.entries().stream().filter(entry -> entry.outcome() == NOT_RUN).map(Entry::fileNo).toList();
    assertTrue(notRun.containsAll(List.of(3L, 4L)), "Parts started after the budget must not run: " + outcomes(result));
    assertEquals(1, invocations.size());
    Payload continuation = invocations.get(0).payload();
    assertEquals("0c1", continuation.run(), "The continuation runs first, not the slot's next batch");
    assertEquals(notRun, continuation.subset());
    assertEquals(0, continuation.attempt());
    assertTrue(storage.has(JOBS, RowConversionMarkers.dispatched(PREFIX, 0, RunId.parse("0c1"), 0)));
  }

  @Test
  public void transientErrorIsRetried() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    storage.fail("readFrom", INPUTS, "in/a.geojsonl", 1, () -> s3Error(503));

    run(payload("0", 0, 1, null));

    assertEquals(List.of(OK), outcomes(result("0", 0, true)));
    assertEquals(List.of(RowConversionWorker.RETRY_BACKOFF_MILLIS[0]), sleeps);
  }

  @Test
  public void persistentTransientErrorGivesTransient() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    storage.fail("readFrom", INPUTS, "in/a.geojsonl", 10, () -> s3Error(503));

    run(payload("0", 0, 1, null));

    assertEquals(List.of(Outcome.TRANSIENT), outcomes(result("0", 0, false)));
    assertEquals(RowConversionWorker.RETRY_BACKOFF_MILLIS.length, sleeps.size());
    assertFalse(storage.has(JOBS, RowConversionMarkers.cancelled(PREFIX, 0)));
  }

  @Test
  public void contentErrorFailsWritesCancelledAndDoesNotChain() throws Exception {
    String valid = feature("a", "");
    writePartsBatch(0, "in/a.geojsonl", valid + "\n{\"id\":\"x\",\"properties\":\n", 1_000, 1);
    writePartsBatch(1, "in/b.geojsonl", lines(1), 1_000, 2);

    run(payload("0", 0, 1, null));

    Entry entry = result("0", 0, false).entries().get(0);
    assertEquals(CONTENT, entry.outcome());
    assertEquals("INVALID_JSON", entry.rule());
    assertEquals("in/a.geojsonl", entry.inputKey());
    assertEquals(valid.length() + 1L, entry.byteOffset());
    assertEquals(2L, entry.lineNo());
    assertFalse(entry.message().contains("properties"), "No feature content in the message: " + entry.message());
    assertTrue(storage.has(JOBS, RowConversionMarkers.cancelled(PREFIX, 0)));
    assertFalse(storage.has(JOBS, RowConversionMarkers.rowFile(PREFIX, 1)));
    assertTrue(invocations.isEmpty());
  }

  @Test
  public void rowLimitGivesLimit() throws Exception {
    worker = new RowConversionWorker(storage, (arn, payload) -> invocations.add(new Invocation(arn, fromJson(payload, Payload.class))),
        now::get, sleeps::add) {
      @Override
      RowSink rowSink(Upload target) {
        //A file whose next row is its 16,777,215th
        return new RowSink(RowSink.MAX_ROWS - 1) {
          @Override
          protected void writeRow(byte[] row, int offset, int length) throws IOException {
            target.write(row, offset, length);
          }
        };
      }
    };
    writePartsBatch(0, "in/a.geojsonl", lines(2), 1_000, 1);

    run(payload("0", 0, 1, null));

    Entry entry = result("0", 0, false).entries().get(0);
    assertEquals(LIMIT, entry.outcome());
    assertEquals("ROWS_PART_LIMIT", entry.rule());
    assertTrue(entry.message().contains("split this input into files of at most 16777215 features"), entry.message());
    assertTrue(storage.has(JOBS, RowConversionMarkers.cancelled(PREFIX, 0)));
  }

  @Test
  public void missingInputIsInputAtOnce() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    storage.objects.remove(INPUTS + "/in/a.geojsonl");

    run(payload("0", 0, 1, null));

    Entry entry = result("0", 0, false).entries().get(0);
    assertEquals(INPUT, entry.outcome());
    assertTrue(entry.message().contains("HTTP 404"), entry.message());
    assertTrue(sleeps.isEmpty());
    assertTrue(storage.has(JOBS, RowConversionMarkers.cancelled(PREFIX, 0)));
  }

  @Test
  public void otherRulesVersionConvertsNothing() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(2), lineBytes(), 1);
    Payload payload = payload("0", 0, 1, null);

    run(new Payload(payload.protocolVersion(), JOB, STEP, JOBS, 0, 2, "0", 0, 0, 1, null, SETTINGS));

    assertEquals(List.of(VERSION, VERSION), outcomes(result("0", 0, false)));
    assertEquals(0, storage.count("readFrom"));
  }

  @Test
  public void otherProtocolVersionConvertsNothingAndDoesNotChain() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(2), lineBytes(), 1);
    writePartsBatch(1, "in/b.geojsonl", lines(1), lineBytes(), 3);

    run(new Payload(2, JOB, STEP, JOBS, 0, 1, "0", 0, 0, 1, null, SETTINGS));

    Result result = result("0", 0, false);
    assertEquals(List.of(VERSION, VERSION), outcomes(result));
    assertEquals(RowConversionMarkers.PROTOCOL_VERSION, result.protocolVersion());
    assertEquals(0, storage.count("readFrom"));
    assertTrue(invocations.isEmpty());
  }

  @Test
  public void unknownPayloadFieldIsAccepted() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    ObjectMapper mapper = new ObjectMapper();
    com.fasterxml.jackson.databind.node.ObjectNode payload = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(
        toJson(payload("0", 0, 1, null)));
    payload.put("addedByALaterBuild", 7);

    worker.handle(mapper.writeValueAsBytes(payload), OWN_ARN, "request");

    assertEquals(List.of(OK), outcomes(result("0", 0, true)));
  }

  @Test
  public void frozenFieldsOfProtocolVersion1() throws Exception {
    byte[] payloadJson = resource("/rows/protocol-v1-payload.json");
    Payload payload = fromJson(payloadJson, Payload.class);
    assertEquals(List.of(1, "job-v1", "s_v1", "jobs-bucket", 2, "7c2", 7, 1), List.of(payload.protocolVersion(), payload.jobId(),
        payload.stepId(), payload.bucket(), payload.round(), payload.run(), payload.batch(), payload.attempt()));
    assertEquals(List.of(41L, 42L), payload.subset());
    //The payload of this build has the same field names as the fixed version 1 payload
    JsonNode written = JSON.readTree(toJson(payload));
    JsonNode fixed = JSON.readTree(payloadJson);
    fixed.fieldNames().forEachRemaining(name -> assertTrue(name.equals("addedByALaterBuild") || written.has(name), name));

    Result result = fromJson(resource("/rows/protocol-v1-result.json"), Result.class);
    assertEquals(1, result.protocolVersion());
    assertEquals(1, result.rulesVersion());
    Entry ok = result.entries().get(0);
    assertEquals(List.of(12L, OK, 60_000L, 250_000_000L, "\"0123456789abcdef0123456789abcdef-4\""), List.of(ok.fileNo(),
        ok.outcome(), ok.rows(), ok.bytes(), ok.etag()));
    Entry inflated = result.entries().get(2);
    assertEquals(List.of(4, OK, 1_234_567_890L), List.of(inflated.inputNo(), inflated.outcome(), inflated.inflatedBytes()));
    assertEquals(NOT_RUN, result.entries().get(3).outcome());
  }

  @Test
  public void skipListGivesSkippedAndAnOkResult() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(2), lineBytes(), 1);
    storage.put(JOBS, RowConversionMarkers.skipList(PREFIX, 1), "{\"fileNos\":[1,2],\"inflated\":[],\"addedLater\":{}}");

    run(new Payload(1, JOB, STEP, JOBS, 1, 1, "0", 0, 0, 1, null, SETTINGS));

    assertEquals(List.of(SKIPPED, SKIPPED), outcomes(result(1, "0", 0, true)));
    assertEquals(0, storage.count("readFrom"));
  }

  @Test
  public void doneStopsTheRestAndDoesNotChain() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(3), lineBytes(), 1);
    writePartsBatch(1, "in/b.geojsonl", lines(1), lineBytes(), 4);
    //done appears while the first parts are written, and before any of them completes
    AtomicBoolean first = new AtomicBoolean(true);
    java.util.concurrent.CountDownLatch written = new java.util.concurrent.CountDownLatch(1);
    storage.onUploadWrite = (key, bytes) -> {
      if (first.getAndSet(false)) {
        storage.put(JOBS, RowConversionMarkers.done(PREFIX, 0), "{}");
        written.countDown();
      }
      try {
        written.await();
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };

    run(payload("0", 0, 1, null));

    Result result = result("0", 0, false);
    assertEquals(STOPPED, result.entries().get(2).outcome(), "outcomes " + outcomes(result));
    assertTrue(invocations.isEmpty());
  }

  @Test
  public void chainsToTheNextBatchOfTheSlot() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    writePartsBatch(3, "in/b.geojsonl", lines(1), 1_000, 2);

    run(payload("0", 0, 3, null));

    assertEquals(1, invocations.size());
    Invocation invocation = invocations.get(0);
    assertEquals(OWN_ARN, invocation.arn());
    assertEquals(List.of("3", 3, 0, 3, 0), List.of(invocation.payload().run(), invocation.payload().batch(),
        invocation.payload().attempt(), invocation.payload().slots(), invocation.payload().round()));
    assertEquals(SETTINGS, invocation.payload().settings());
    assertTrue(storage.has(JOBS, RowConversionMarkers.dispatched(PREFIX, 0, RunId.batch(3), 0)));
  }

  @Test
  public void noChainingWhenTheSuccessorWasDispatchedOrDoesNotExist() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    writePartsBatch(3, "in/b.geojsonl", lines(1), 1_000, 2);
    storage.put(JOBS, RowConversionMarkers.dispatched(PREFIX, 0, RunId.batch(3), 0), "{}");
    run(payload("0", 0, 3, null));

    run(payload("0", 1, 5, null));

    assertTrue(invocations.isEmpty());
  }

  @Test
  public void noChainingAfterARetryRun() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    writePartsBatch(1, "in/b.geojsonl", lines(1), 1_000, 2);

    run(payload("0x1", 1, 1, List.of(1L)));

    assertEquals(List.of(OK), outcomes(result("0x1", 1, true)));
    assertTrue(invocations.isEmpty());
  }

  @Test
  public void inflateBatch() throws Exception {
    List<String> contents = List.of(lines(3), lines(1), "");
    writeInflateBatch(0, contents);

    run(payload("0", 0, 1, null));

    Result result = result("0", 0, true);
    for (int i = 0; i < contents.size(); i++) {
      Entry entry = result.entries().get(i);
      assertEquals(i + 1, entry.inputNo());
      assertEquals((long) contents.get(i).length(), entry.inflatedBytes());
      if (contents.get(i).isEmpty()) {
        //An input that inflates to nothing writes no object
        assertFalse(storage.has(JOBS, RowConversionMarkers.inflated(PREFIX, i + 1)));
        assertNull(entry.etag());
      }
      else {
        assertEquals(contents.get(i), storage.text(JOBS, RowConversionMarkers.inflated(PREFIX, i + 1)));
        assertEquals(InMemoryRowConversionStorage.eTag(contents.get(i).getBytes(UTF_8)), entry.etag());
      }
    }
  }

  @Test
  public void inflateItemThatStartedWithTheInvocationIsCutAsLimit() throws Exception {
    writeInflateBatch(0, List.of(lines(2)));
    storage.onUploadWrite = (key, bytes) -> now.addAndGet(RowConversionWorker.INFLATE_CUTOFF_MILLIS + 1_000);

    run(payload("0", 0, 1, null));

    Entry entry = result("0", 0, false).entries().get(0);
    assertEquals(LIMIT, entry.outcome());
    assertEquals("ROWS_GZIP_LIMIT", entry.rule());
    assertFalse(storage.has(JOBS, RowConversionMarkers.inflated(PREFIX, 1)));
    assertTrue(storage.has(JOBS, RowConversionMarkers.cancelled(PREFIX, 0)));
  }

  @Test
  public void inflateItemThatStartedLaterIsCutAsNotRun() throws Exception {
    writeInflateBatch(0, List.of(lines(1), lines(1), lines(1)));
    String inflated1 = RowConversionMarkers.inflated(PREFIX, 1);
    String inflated3 = RowConversionMarkers.inflated(PREFIX, 3);
    storage.onUploadWrite = (key, bytes) -> {
      if (key.equals(inflated1))
        //The second thread takes item 2 as its first item, so item 3 is a second item of one of the threads
        awaitCall("upload " + JOBS + "/" + RowConversionMarkers.inflated(PREFIX, 2));
      if (key.equals(inflated3)) {
        //Only once items 1 and 2 are complete, so that the cut reaches item 3 alone
        awaitObject(inflated1);
        awaitObject(RowConversionMarkers.inflated(PREFIX, 2));
        now.addAndGet(RowConversionWorker.INFLATE_CUTOFF_MILLIS + 1_000);
      }
    };

    run(payload("0", 0, 1, null));

    Result result = result("0", 0, false);
    assertEquals(List.of(OK, OK, NOT_RUN), outcomes(result));
    assertEquals("0c1", invocations.get(0).payload().run());
    assertEquals(List.of(3L), invocations.get(0).payload().subset());
  }

  @Test
  public void inflateInALaterRoundSkipsTheInflatedItems() throws Exception {
    writeInflateBatch(0, List.of(lines(1), lines(2), lines(1)));
    storage.put(JOBS, RowConversionMarkers.skipList(PREFIX, 1),
        "{\"fileNos\":[],\"inflated\":[{\"inputNo\":2,\"inflatedBytes\":10,\"etag\":\"\\\"x\\\"\",\"addedLater\":1}]}");

    run(new Payload(1, JOB, STEP, JOBS, 1, 1, "0", 0, 0, 1, null, SETTINGS));

    Result result = result(1, "0", 0, true);
    assertEquals(List.of(OK, SKIPPED, OK), outcomes(result));
    assertNull(result.entries().get(1).inflatedBytes());
    assertFalse(storage.called("readFrom", INPUTS, "in/2.geojsonl.gz"));
    assertTrue(storage.called("readFrom", INPUTS, "in/3.geojsonl.gz"));
  }

  @Test
  public void malformedPayloadOrBatchOfTheOwnProtocolGivesProtocol() throws Exception {
    writePartsBatch(0, "in/a.geojsonl", lines(1), 1_000, 1);
    run(payload("0", 0, 0, null));
    assertEquals(PROTOCOL, result("0", 0, false).entries().get(0).outcome());

    storage.put(JOBS, RowConversionMarkers.batch(PREFIX, 1), toJson(new Batch(PLAN_FORMAT, 1, "A", Batch.PARTS, 1_000L,
        List.of(new PartDescriptor(INPUTS, "in/a.geojsonl", 0L, 10L, 5L, 0L, 0L)), null)));
    run(new Payload(1, JOB, STEP, JOBS, 0, 1, "1", 1, 0, 1, null, SETTINGS));
    assertEquals(PROTOCOL, result("1", 0, false).entries().get(0).outcome());

    run(new Payload(1, JOB, STEP, JOBS, 0, 1, "2", 2, 0, 1, null, SETTINGS));
    assertEquals(PROTOCOL, result("2", 0, false).entries().get(0).outcome(), "A missing batch object");

    assertTrue(invocations.isEmpty(), "Nothing but the worker invoker may be called, and it was not");
    assertEquals(0, storage.count("readFrom"));
  }

  @Test
  public void configFromTheEnvironmentNeedsOnlyTheRegion() {
    Config previous = Config.instance;
    BaseConfig previousBase = BaseConfig.instance;
    try {
      Config config = RowConversionWorker.initConfig(Map.of("AWS_REGION", "eu-west-1", "LOCALSTACK_ENDPOINT", "http://localstack:4566"));
      assertEquals("eu-west-1", config.AWS_REGION);
      assertEquals("http://localstack:4566", config.LOCALSTACK_ENDPOINT.toString());
      assertNull(config.JOBS_S3_BUCKET);
    }
    finally {
      Config.instance = previous;
      BaseConfig.instance = previousBase;
    }
  }

  private void awaitCall(String call) {
    long deadline = System.currentTimeMillis() + 5_000;
    while (!storage.calls.contains(call) && System.currentTimeMillis() < deadline)
      Thread.onSpinWait();
  }

  private void awaitObject(String key) {
    long deadline = System.currentTimeMillis() + 5_000;
    while (!storage.has(JOBS, key) && System.currentTimeMillis() < deadline)
      Thread.onSpinWait();
  }

  private void run(Payload payload) {
    worker.handle(toJson(payload), OWN_ARN, "request");
  }

  private Result result(String run, int attempt, boolean ok) throws IOException {
    return result(0, run, attempt, ok);
  }

  private Result result(int round, String run, int attempt, boolean ok) throws IOException {
    byte[] json = storage.content(JOBS, RowConversionMarkers.result(PREFIX, round, RunId.parse(run), attempt, ok));
    assertNotNull(json, "No " + (ok ? "ok" : "fail") + " result of run " + run + "." + attempt + ", the keys are "
        + storage.keys(JOBS, RowConversionMarkers.round(PREFIX, round)));
    return fromJson(json, Result.class);
  }

  private static List<Outcome> outcomes(Result result) {
    return result.entries().stream().map(Entry::outcome).toList();
  }

  private static Payload payload(String run, int attempt, int slots, List<Long> subset) {
    return new Payload(RowConversionMarkers.PROTOCOL_VERSION, JOB, STEP, JOBS, 0, 1, run, RunId.parse(run).batch(), attempt, slots,
        subset, SETTINGS);
  }

  private static String feature(String id, String padding) {
    return "{\"id\":\"" + id + "\",\"properties\":{\"p\":\"" + padding + "\"}}";
  }

  private static long lineBytes() {
    return feature("f-00", "").length() + 1;
  }

  //Lines of equal length, ids f-00, f-01, ...
  private static String lines(int count) {
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < count; i++)
      sb.append(feature(String.format("f-%02d", i), "")).append('\n');
    return sb.toString();
  }

  private void writePartsBatch(int k, String key, String content, long partBytes, long firstFileNo) {
    byte[] bytes = content.getBytes(UTF_8);
    storage.put(INPUTS, key, bytes);
    List<PartDescriptor> parts = new ArrayList<>();
    for (long j = 0; j * partBytes < bytes.length; j++)
      parts.add(new PartDescriptor(INPUTS, key, j * partBytes, Math.min(partBytes, bytes.length - j * partBytes), (long) bytes.length,
          firstFileNo + j, j));
    storage.put(JOBS, RowConversionMarkers.batch(PREFIX, k), toJson(new Batch(PLAN_FORMAT, k, "A", Batch.PARTS, partBytes, parts,
        null)));
  }

  private void writeInflateBatch(int k, List<String> contents) throws IOException {
    List<ItemDescriptor> items = new ArrayList<>();
    for (int i = 0; i < contents.size(); i++) {
      ByteArrayOutputStream gzip = new ByteArrayOutputStream();
      try (GZIPOutputStream out = new GZIPOutputStream(gzip)) {
        out.write(contents.get(i).getBytes(UTF_8));
      }
      String key = "in/" + (i + 1) + ".geojsonl.gz";
      storage.put(INPUTS, key, gzip.toByteArray());
      items.add(new ItemDescriptor(INPUTS, key, i + 1, (long) gzip.size()));
    }
    storage.put(JOBS, RowConversionMarkers.batch(PREFIX, k), toJson(new Batch(PLAN_FORMAT, k, "A", Batch.INFLATE, null, null, items)));
  }

  private static byte[] resource(String path) throws IOException {
    try (InputStream stream = RowConversionWorkerTest.class.getResourceAsStream(path)) {
      return stream.readAllBytes();
    }
  }
}

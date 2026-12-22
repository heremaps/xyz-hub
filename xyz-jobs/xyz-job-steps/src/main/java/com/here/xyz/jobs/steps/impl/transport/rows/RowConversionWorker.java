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

import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.MAX_BATCH_SIZE;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.MAX_SLOTS;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.CONTENT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.INPUT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.LIMIT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.NOT_RUN;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.OK;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.PROTOCOL;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.SKIPPED;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.STOPPED;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.TRANSIENT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.VERSION;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PLAN_FORMAT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PROTOCOL_VERSION;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.fromJson;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.toJson;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestStreamHandler;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Batch;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Entry;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Inflated;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.ItemDescriptor;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PartDescriptor;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Payload;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Result;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId.Kind;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Settings;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.SkipList;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionStorage.Upload;
import com.here.xyz.util.db.pg.rows.EncodeSettings;
import com.here.xyz.util.db.pg.rows.EncodeSettings.EntityPerLine;
import com.here.xyz.util.db.pg.rows.RowEncoder;
import com.here.xyz.util.db.pg.rows.RowEncodingException;
import com.here.xyz.util.db.pg.rows.RowLimitExceededException;
import com.here.xyz.util.db.pg.rows.RowSink;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3.model.S3Exception;

/**
 * The handler of the row conversion's worker function. One invocation runs one run of a batch of the conversion plan: the parts of
 * an input into row files, or the gzip inputs of an inflate batch into inflated objects. It writes a started marker and a result,
 * hands its slot on to the next run of the slot, and sends nothing to the step: the coordinator ({@link ConvertGeoJsonToRows})
 * decides from S3 alone.
 *
 * <p>The parts or items run on two threads. A part on the skip list is {@code SKIPPED}; before each part the
 * worker looks for {@code cancelled} and {@code done} of the round and stops ({@code STOPPED}) if one exists; after
 * 600 s it starts no new part ({@code NOT_RUN}), its continuation runs them. Transient errors
 * restart a part up to three times, after 1, 2 and 4 s. Logs carry keys, offsets, counts and rule ids, never
 * feature content.</p>
 *
 * <p>The worker reads no step configuration: the region comes from the Lambda environment, the function to chain to from the
 * invocation context, everything else from the payload.</p>
 */
public class RowConversionWorker implements RequestStreamHandler {
  static final int THREADS = 2;
  static final long NO_NEW_PART_AFTER_MILLIS = 600_000;
  static final long INFLATE_CUTOFF_MILLIS = 780_000;
  static final int UPLOAD_PART_BYTES = 64 * 1024 * 1024;
  static final int ROW_UPLOAD_PARTS_IN_FLIGHT = 2;
  static final int INFLATE_UPLOAD_PARTS_IN_FLIGHT = 4;
  static final long[] RETRY_BACKOFF_MILLIS = {1_000, 2_000, 4_000};
  private static final Logger logger = LogManager.getLogger();
  private static final String INVOKE_SUCCESS = "{\"status\": \"OK\"}";
  private RowConversionStorage storage;
  private WorkerInvoker invoker;
  private final LongSupplier clock;
  private final Sleeper sleeper;

  @FunctionalInterface
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  /**
   * The constructor of the Lambda runtime: S3 and the Lambda API.
   */
  public RowConversionWorker() {
    this(null, null, System::currentTimeMillis, Thread::sleep);
  }

  RowConversionWorker(RowConversionStorage storage, WorkerInvoker invoker, LongSupplier clock, Sleeper sleeper) {
    this.storage = storage;
    this.invoker = invoker;
    this.clock = clock;
    this.sleeper = sleeper;
  }

  @Override
  public void handleRequest(InputStream input, OutputStream output, Context context) throws IOException {
    if (Config.instance == null)
      initConfig(System.getenv());
    if (storage == null)
      storage = new S3RowConversionStorage(com.here.xyz.util.service.aws.s3.S3Client::getInstance);
    if (invoker == null)
      invoker = new LambdaWorkerInvoker();
    handle(input.readAllBytes(), context.getInvokedFunctionArn(), context.getAwsRequestId());
    output.write(INVOKE_SUCCESS.getBytes());
  }

  /**
   * Builds the step configuration from the environment, as the step Lambda does. The worker needs only the region (and the local
   * endpoint in local runs) of it, for the S3 clients.
   */
  static Config initConfig(Map<String, String> environment) {
    return XyzSerializable.fromMap(Map.copyOf(environment), Config.class);
  }

  /**
   * Runs one run.
   *
   * @param ownArn The ARN this function was invoked with, used to invoke the slot's next run
   */
  void handle(byte[] payloadJson, String ownArn, String requestId) {
    long invocationStart = clock.getAsLong();
    Payload payload;
    try {
      payload = fromJson(payloadJson, Payload.class);
    }
    catch (IOException e) {
      logger.error("The payload of the row conversion worker cannot be parsed, nothing is run.");
      return;
    }
    RunId run = RunId.parse(payload.run());
    if (isBlank(payload.jobId()) || isBlank(payload.stepId()) || isBlank(payload.bucket()) || payload.round() == null
        || payload.round() < 0 || run == null || payload.attempt() == null || payload.attempt() < 0) {
      logger.error("The payload of the row conversion worker does not name its step, round and run, nothing is run: job {}, step {}, "
          + "round {}, run {}, attempt {}", payload.jobId(), payload.stepId(), payload.round(), payload.run(), payload.attempt());
      return;
    }
    new Run(payload, run, ownArn, requestId, invocationStart).execute();
  }

  private class Run {
    private final Payload payload;
    private final RunId run;
    private final String ownArn;
    private final String requestId;
    private final long invocationStart;
    private final String prefix;
    private final String bucket;
    private final int round;
    private final AtomicBoolean stopped = new AtomicBoolean();

    Run(Payload payload, RunId run, String ownArn, String requestId, long invocationStart) {
      this.payload = payload;
      this.run = run;
      this.ownArn = ownArn;
      this.requestId = requestId;
      this.invocationStart = invocationStart;
      this.prefix = RowConversionMarkers.stepPrefix(payload.jobId(), payload.stepId());
      this.bucket = payload.bucket();
      this.round = payload.round();
    }

    void execute() {
      try {
        storage.write(bucket, RowConversionMarkers.started(prefix, round, run, payload.attempt()),
            toJson(Map.of("at", invocationStart, "requestId", String.valueOf(requestId))));
      }
      catch (Exception e) {
        logger.warn("[{}] Could not write the started marker of run {}.{}", prefix, run, payload.attempt(), e);
      }

      if (!Integer.valueOf(PROTOCOL_VERSION).equals(payload.protocolVersion())) {
        //The payload of another protocol version is not trusted beyond its frozen fields, so the run does not chain either
        logger.warn("[{}] Run {} has protocol version {}, the worker {}; nothing is converted.", prefix, run, payload.protocolVersion(),
            PROTOCOL_VERSION);
        finish(allEntries(readBatchLeniently(), VERSION, "the protocol version of the payload is " + payload.protocolVersion()
            + ", the worker's is " + PROTOCOL_VERSION), false);
        return;
      }
      String problem = validatePayload();
      if (problem != null) {
        protocolFailure(problem);
        return;
      }

      Batch batch;
      try {
        batch = fromJson(readWithRetries(RowConversionMarkers.batch(prefix, payload.batch())), Batch.class);
      }
      catch (MissingObjectException e) {
        protocolFailure("the batch object " + payload.batch() + " does not exist");
        return;
      }
      catch (IOException e) {
        protocolFailure("the batch object " + payload.batch() + " cannot be parsed");
        return;
      }
      problem = validateBatch(batch);
      if (problem != null) {
        protocolFailure(problem);
        return;
      }

      SkipList skipList = new SkipList(List.of(), List.of());
      if (round > 0) {
        try {
          skipList = fromJson(readWithRetries(RowConversionMarkers.skipList(prefix, round)), SkipList.class);
        }
        catch (MissingObjectException e) {
          protocolFailure("the skip list of round " + round + " does not exist");
          return;
        }
        catch (IOException e) {
          protocolFailure("the skip list of round " + round + " cannot be parsed");
          return;
        }
        problem = validateSkipList(skipList);
        if (problem != null) {
          protocolFailure(problem);
          return;
        }
      }

      List<Object> items = selectedItems(batch);
      if (payload.rulesVersion() != RowEncoder.ENCODER_RULES_VERSION) {
        logger.warn("[{}] Run {} has the encoder rules version {}, the worker {}; nothing is converted.", prefix, run,
            payload.rulesVersion(), RowEncoder.ENCODER_RULES_VERSION);
        finish(entries(items, VERSION, "the encoder rules version of the round is " + payload.rulesVersion() + ", the worker's is "
            + RowEncoder.ENCODER_RULES_VERSION), true);
        return;
      }
      finish(convertAll(batch, items, skipList), true);
    }

    private void protocolFailure(String problem) {
      logger.error("[{}] Run {}.{} is malformed: {}", prefix, run, payload.attempt(), problem);
      finish(List.of(Entry.outcome(null, null, PROTOCOL, problem)), false);
    }

    private List<Entry> convertAll(Batch batch, List<Object> items, SkipList skipList) {
      Set<Long> skippedParts = new HashSet<>(skipList.fileNos() == null ? List.of() : skipList.fileNos());
      Set<Integer> skippedItems = new HashSet<>();
      if (skipList.inflated() != null)
        for (Inflated inflated : skipList.inflated())
          skippedItems.add(inflated.inputNo());
      Entry[] entries = new Entry[items.size()];
      AtomicInteger next = new AtomicInteger();
      ExecutorService threads = Executors.newFixedThreadPool(THREADS);
      try {
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < THREADS; t++)
          futures.add(threads.submit(() -> {
            boolean firstOfThread = true;
            for (int i; (i = next.getAndIncrement()) < items.size(); firstOfThread = false)
              entries[i] = items.get(i) instanceof PartDescriptor part
                  ? convertOrSkip(part, skippedParts.contains(part.fileNo()), batch.partBytes())
                  : inflateOrSkip((ItemDescriptor) items.get(i), skippedItems.contains(((ItemDescriptor) items.get(i)).inputNo()),
                      firstOfThread);
          }));
        for (Future<?> future : futures)
          future.get();
      }
      catch (Exception e) {
        throw new IllegalStateException("A thread of run " + run + " failed", e);
      }
      finally {
        threads.shutdownNow();
      }
      return List.of(entries);
    }

    private Entry convertOrSkip(PartDescriptor part, boolean skipped, Long partBytes) {
      Outcome pre = before(skipped);
      return pre != null ? Entry.outcome(part.fileNo(), null, pre, null) : convertPart(part, partBytes);
    }

    private Entry inflateOrSkip(ItemDescriptor item, boolean skipped, boolean firstOfThread) {
      Outcome pre = before(skipped);
      return pre != null ? Entry.outcome(null, item.inputNo(), pre, null) : inflate(item, firstOfThread);
    }

    //What a part or an item gets without being run, null if it is to be run
    private Outcome before(boolean skipped) {
      if (skipped)
        return SKIPPED;
      if (stopped.get())
        return STOPPED;
      if (clock.getAsLong() - invocationStart >= NO_NEW_PART_AFTER_MILLIS)
        return NOT_RUN;
      if (roundEnded()) {
        stopped.set(true);
        return STOPPED;
      }
      return null;
    }

    private boolean roundEnded() {
      try {
        return storage.exists(bucket, RowConversionMarkers.cancelled(prefix, round))
            || storage.exists(bucket, RowConversionMarkers.done(prefix, round));
      }
      catch (RuntimeException e) {
        logger.warn("[{}] Could not check whether round {} has ended", prefix, round, e);
        return false;
      }
    }

    private Entry convertPart(PartDescriptor part, Long partBytes) {
      long started = clock.getAsLong();
      Settings settings = payload.settings();
      EncodeSettings encodeSettings = new EncodeSettings(settings.retainMetadata(), settings.producedAt(),
          EntityPerLine.valueOf(settings.entityPerLine()), part.fileNo());
      for (int attempt = 0; ; attempt++) {
        Upload upload = null;
        RowPartReader reader = null;
        Exception transientError;
        try {
          reader = new RowPartReader(openInput(part.bucket(), part.key(), part.offset() > 0 ? part.offset() - 1 : 0), part.offset(),
              part.length(), true);
          upload = storage.upload(bucket, RowConversionMarkers.rowFile(prefix, part.fileNo()), UPLOAD_PART_BYTES,
              ROW_UPLOAD_PARTS_IN_FLIGHT);
          RowSink sink = rowSink(upload);
          RowEncoder encoder = new RowEncoder();
          while (reader.next())
            encoder.encodeLine(reader.line(), 0, reader.lineLength(), encodeSettings, sink);
          reader.close();
          reader = null;
          if (sink.rows() > 0)
            upload.close();
          else
            //A part without rows writes no file
            upload.abort();
          return new Entry(part.fileNo(), null, OK, sink.rows(), upload.bytesWritten(), upload.eTag(), null, sink.skippedDeleted(),
              sink.generatedIds(), sink.invalidGeometries(), seconds(started), null, null, null, null, part.part(), null);
        }
        catch (RowEncodingException e) {
          abort(upload);
          logger.error("[{}] Content error in part {} of {}, line {} at byte {}: {}", prefix, part.part(), part.key(),
              reader == null ? 0 : reader.lineNumber(), reader == null ? part.offset() : reader.lineOffset(), e.getRule());
          return new Entry(part.fileNo(), null, CONTENT, null, null, null, null, null, null, null, seconds(started), e.getRule().name(),
              part.key(), reader == null || reader.lineOffset() < 0 ? part.offset() : reader.lineOffset(),
              reader == null ? 0 : reader.lineNumber(), part.part(), e.getMessage());
        }
        catch (RowLimitExceededException e) {
          abort(upload);
          long size = partBytes == null ? part.length() : partBytes;
          String message = "more than " + RowSink.MAX_ROWS + " features in part " + part.part() + " of " + part.key() + " (bytes "
              + part.offset() + " to " + (part.offset() + part.length()) + "); the conversion splits inputs into parts of " + size
              + " bytes and allows at most " + RowSink.MAX_ROWS + " features per part, so features here average less than "
              + (size / RowSink.MAX_ROWS) + " bytes; split this input into files of at most " + RowSink.MAX_ROWS + " features each";
          logger.error("[{}] {}", prefix, message);
          return new Entry(part.fileNo(), null, LIMIT, null, null, null, null, null, null, null, seconds(started), "ROWS_PART_LIMIT",
              part.key(), part.offset(), null, part.part(), message);
        }
        catch (InputFailure e) {
          abort(upload);
          Integer status = inputStatus(e);
          if (status != null)
            return inputEntry(part.fileNo(), null, part.key(), status, started);
          transientError = e;
        }
        catch (Exception e) {
          abort(upload);
          transientError = e;
        }
        finally {
          closeQuietly(reader);
        }
        Entry exhausted = retryOrGiveUp(attempt, transientError, part.fileNo(), null, part.key(), started);
        if (exhausted != null)
          return exhausted;
      }
    }

    private Entry inflate(ItemDescriptor item, boolean firstOfThread) {
      long started = clock.getAsLong();
      for (int attempt = 0; ; attempt++) {
        Upload upload = null;
        InputStream input = null;
        Exception transientError;
        try {
          input = openInput(item.bucket(), item.key(), 0);
          GZIPInputStream inflating = new GZIPInputStream(input, 1 << 16);
          upload = storage.upload(bucket, RowConversionMarkers.inflated(prefix, item.inputNo()), UPLOAD_PART_BYTES,
              INFLATE_UPLOAD_PARTS_IN_FLIGHT);
          byte[] buffer = new byte[1 << 20];
          for (int n; (n = inflating.read(buffer)) >= 0; ) {
            upload.write(buffer, 0, n);
            if (clock.getAsLong() - invocationStart > INFLATE_CUTOFF_MILLIS) {
              upload.abort();
              if (!firstOfThread)
                return Entry.outcome(null, item.inputNo(), NOT_RUN, null);
              String message = "gzip input " + item.key() + " inflates to more than " + upload.bytesWritten() / 1_000_000_000L
                  + " GB, more than one task can inflate; upload it uncompressed or split it";
              logger.error("[{}] {}", prefix, message);
              return new Entry(null, item.inputNo(), LIMIT, null, null, null, null, null, null, null, seconds(started),
                  "ROWS_GZIP_LIMIT", item.key(), null, null, null, message);
            }
          }
          inflating.close();
          input = null;
          upload.close();
          return new Entry(null, item.inputNo(), OK, null, null, upload.eTag(), upload.bytesWritten(), null, null, null,
              seconds(started), null, null, null, null, null, null);
        }
        catch (InputFailure e) {
          abort(upload);
          Integer status = inputStatus(e);
          if (status != null)
            return inputEntry(null, item.inputNo(), item.key(), status, started);
          transientError = e;
        }
        catch (ZipException | EOFException e) {
          abort(upload);
          logger.error("[{}] The gzip stream of input {} is corrupt", prefix, item.key());
          return new Entry(null, item.inputNo(), CONTENT, null, null, null, null, null, null, null, seconds(started), "CORRUPT_GZIP",
              item.key(), null, null, null, "the gzip stream of the input is corrupt");
        }
        catch (Exception e) {
          abort(upload);
          transientError = e;
        }
        finally {
          closeQuietly(input);
        }
        Entry exhausted = retryOrGiveUp(attempt, transientError, null, item.inputNo(), item.key(), started);
        if (exhausted != null)
          return exhausted;
      }
    }

    //null to retry
    private Entry retryOrGiveUp(int attempt, Exception error, Long fileNo, Integer inputNo, String key, long started) {
      if (attempt < RETRY_BACKOFF_MILLIS.length) {
        logger.warn("[{}] Transient error converting {} (attempt {}), retrying: {}", prefix, key, attempt + 1, describe(error));
        try {
          sleeper.sleep(RETRY_BACKOFF_MILLIS[attempt]);
          return null;
        }
        catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      logger.error("[{}] Transient errors converting {} in {} attempts: {}", prefix, key, attempt + 1, describe(error));
      return new Entry(fileNo, inputNo, TRANSIENT, null, null, null, null, null, null, null, seconds(started), null, key, null, null,
          null, describe(error));
    }

    private Entry inputEntry(Long fileNo, Integer inputNo, String key, int status, long started) {
      String message = "input " + key + " cannot be read (HTTP " + status + "); it was removed or its access changed after the "
          + "conversion started";
      logger.error("[{}] {}", prefix, message);
      return new Entry(fileNo, inputNo, INPUT, null, null, null, null, null, null, null, seconds(started), "INPUT", key, null, null,
          null, message);
    }

    private void finish(List<Entry> entries, boolean chain) {
      boolean ok = !entries.isEmpty() && entries.stream().allMatch(entry -> entry.outcome() == OK || entry.outcome() == SKIPPED);
      Result result = new Result(PROTOCOL_VERSION, RowEncoder.ENCODER_RULES_VERSION, run.toString(), payload.attempt(),
          invocationStart, clock.getAsLong(), entries);
      try {
        writeWithRetries(RowConversionMarkers.result(prefix, round, run, payload.attempt(), ok), toJson(result));
      }
      catch (Exception e) {
        //Without a result the coordinator takes the run for dead after a while and runs its parts again
        logger.error("[{}] Could not write the result of run {}.{}", prefix, run, payload.attempt(), e);
        return;
      }
      logger.info("[{}] Run {}.{} of round {} ended {}: {}", prefix, run, payload.attempt(), round, ok ? "ok" : "with failures",
          entries.stream().map(entry -> String.valueOf(entry.outcome())).toList());

      if (entries.stream().anyMatch(entry -> entry.outcome() == CONTENT || entry.outcome() == LIMIT || entry.outcome() == INPUT)) {
        try {
          storage.write(bucket, RowConversionMarkers.cancelled(prefix, round), toJson(Map.of("at", clock.getAsLong(), "run",
              run.toString())));
        }
        catch (Exception e) {
          logger.warn("[{}] Could not write the cancelled marker of round {}", prefix, round, e);
        }
        return;
      }
      if (chain && run.isSlotRun())
        chain(entries);
    }

    private void chain(List<Entry> entries) {
      if (roundEnded())
        return;
      List<Long> notRun = entries.stream().filter(entry -> entry.outcome() == NOT_RUN)
          .map(entry -> entry.fileNo() != null ? entry.fileNo() : (long) entry.inputNo()).toList();
      RunId next;
      List<Long> subset = null;
      try {
        if (!notRun.isEmpty()) {
          next = new RunId(run.batch(), Kind.CONTINUATION, run.kind() == Kind.CONTINUATION ? run.number() + 1 : 1);
          subset = notRun;
        }
        else {
          next = RunId.batch(run.batch() + payload.slots());
          if (!storage.exists(bucket, RowConversionMarkers.batch(prefix, next.batch()))
              || storage.exists(bucket, RowConversionMarkers.dispatched(prefix, round, next, 0)))
            return;
        }
      }
      catch (RuntimeException e) {
        logger.warn("[{}] Could not check the next run of the slot of batch {}, the coordinator dispatches it", prefix, run.batch(), e);
        return;
      }
      Payload successor = new Payload(PROTOCOL_VERSION, payload.jobId(), payload.stepId(), bucket, round, payload.rulesVersion(),
          next.toString(), next.batch(), 0, payload.slots(), subset, payload.settings());
      try {
        invoker.invoke(ownArn, toJson(successor));
      }
      catch (Exception e) {
        logger.warn("[{}] Could not invoke run {} of round {}, the coordinator dispatches it", prefix, next, round, e);
        return;
      }
      try {
        storage.write(bucket, RowConversionMarkers.dispatched(prefix, round, next, 0), toJson(Map.of("at", clock.getAsLong())));
      }
      catch (Exception e) {
        logger.warn("[{}] Could not write the dispatched marker of run {} of round {}", prefix, next, round, e);
      }
    }

    private String validatePayload() {
      if (payload.rulesVersion() == null || payload.rulesVersion() <= 0)
        return "rulesVersion is missing or not positive";
      if (payload.batch() == null || payload.batch() != run.batch())
        return "the batch " + payload.batch() + " does not match the run " + run;
      if (payload.slots() == null || payload.slots() < 1 || payload.slots() > MAX_SLOTS)
        return "the slot stride " + payload.slots() + " is not between 1 and " + MAX_SLOTS;
      Settings settings = payload.settings();
      if (settings == null || settings.retainMetadata() == null || settings.producedAt() == null || settings.producedAt() <= 0)
        return "the settings are missing or incomplete";
      if (!"Feature".equals(settings.entityPerLine()) && !"FeatureCollection".equals(settings.entityPerLine()))
        return "entityPerLine " + settings.entityPerLine() + " is unknown";
      List<Long> subset = payload.subset();
      switch (run.kind()) {
        case BATCH -> {
          if (subset != null && !subset.isEmpty())
            return "a batch run has no subset";
        }
        case CONTINUATION -> {
          if (subset == null || subset.isEmpty() || new HashSet<>(subset).size() != subset.size())
            return "the subset of a continuation is missing or not unique";
        }
        default -> {
          if (subset == null || subset.size() != 1 || subset.get(0) != run.number())
            return "the subset of a retry run must be its number " + run.number();
        }
      }
      return null;
    }

    private String validateBatch(Batch batch) {
      if (!Integer.valueOf(PLAN_FORMAT).equals(batch.planFormat()))
        return "the batch object has the unknown planFormat " + batch.planFormat();
      if (batch.batch() == null || batch.batch() != run.batch())
        return "the batch object is batch " + batch.batch() + ", not " + run.batch();
      Set<Long> numbers = new HashSet<>();
      if (Batch.PARTS.equals(batch.kind())) {
        if (run.kind() == Kind.ITEM_RETRY)
          return "an item retry of a batch of parts";
        if (batch.parts() == null || batch.parts().isEmpty() || batch.parts().size() > MAX_BATCH_SIZE)
          return "the batch has no parts or more than " + MAX_BATCH_SIZE;
        for (PartDescriptor part : batch.parts()) {
          if (part == null || isBlank(part.bucket()) || isBlank(part.key()) || part.offset() == null || part.offset() < 0
              || part.length() == null || part.length() <= 0 || part.objectSize() == null || part.offset() + part.length() > part.objectSize()
              || part.fileNo() == null || part.fileNo() < 1 || part.fileNo() > EncodeSettings.MAX_FILE_NO || part.part() == null
              || !numbers.add(part.fileNo()))
            return "a part of the batch is malformed";
        }
      }
      else if (Batch.INFLATE.equals(batch.kind())) {
        if (run.kind() == Kind.PART_RETRY)
          return "a part retry of an inflate batch";
        if (batch.items() == null || batch.items().isEmpty() || batch.items().size() > MAX_BATCH_SIZE)
          return "the batch has no items or more than " + MAX_BATCH_SIZE;
        for (ItemDescriptor item : batch.items())
          if (item == null || isBlank(item.bucket()) || isBlank(item.key()) || item.inputNo() == null || item.inputNo() < 1
              || !numbers.add((long) item.inputNo()))
            return "an item of the batch is malformed";
      }
      else
        return "the batch kind " + batch.kind() + " is unknown";
      if (payload.subset() != null && !numbers.containsAll(payload.subset()))
        return "the subset is not part of the batch";
      return null;
    }

    private String validateSkipList(SkipList skipList) {
      Set<Long> fileNos = new HashSet<>();
      if (skipList.fileNos() != null)
        for (Long fileNo : skipList.fileNos())
          if (fileNo == null || fileNo < 1 || fileNo > EncodeSettings.MAX_FILE_NO || !fileNos.add(fileNo))
            return "the skip list holds an invalid or repeated fileNo";
      Set<Integer> inputNos = new HashSet<>();
      if (skipList.inflated() != null)
        for (Inflated inflated : skipList.inflated())
          if (inflated == null || inflated.inputNo() == null || inflated.inputNo() < 1 || !inputNos.add(inflated.inputNo())
              || inflated.inflatedBytes() == null || inflated.inflatedBytes() < 0)
            return "the skip list holds an invalid or repeated inflated input";
      return null;
    }

    private List<Object> selectedItems(Batch batch) {
      List<Object> items = new ArrayList<>();
      Set<Long> subset = payload.subset() == null || payload.subset().isEmpty() ? null : new HashSet<>(payload.subset());
      if (batch.parts() != null)
        for (PartDescriptor part : batch.parts())
          if (subset == null || subset.contains(part.fileNo()))
            items.add(part);
      if (batch.items() != null)
        for (ItemDescriptor item : batch.items())
          if (subset == null || subset.contains((long) item.inputNo()))
            items.add(item);
      return items;
    }

    private Batch readBatchLeniently() {
      try {
        return payload.batch() == null ? null : fromJson(storage.read(bucket, RowConversionMarkers.batch(prefix, payload.batch())),
            Batch.class);
      }
      catch (Exception e) {
        return null;
      }
    }

    private List<Entry> allEntries(Batch batch, Outcome outcome, String message) {
      return batch == null ? List.of(Entry.outcome(null, null, outcome, message)) : entries(selectedItems(batch), outcome, message);
    }

    private List<Entry> entries(List<Object> items, Outcome outcome, String message) {
      return items.stream().map(item -> item instanceof PartDescriptor part ? Entry.outcome(part.fileNo(), null, outcome, message)
          : Entry.outcome(null, ((ItemDescriptor) item).inputNo(), outcome, message)).toList();
    }

    private byte[] readWithRetries(String key) throws IOException {
      for (int attempt = 0; ; attempt++) {
        try {
          return storage.read(bucket, key);
        }
        catch (S3Exception e) {
          if (e.statusCode() == 404)
            throw new MissingObjectException();
          if (!isTransient(e) || attempt >= RETRY_BACKOFF_MILLIS.length)
            throw e;
        }
        catch (IOException | SdkClientException e) {
          if (attempt >= RETRY_BACKOFF_MILLIS.length)
            throw e;
        }
        pause(attempt);
      }
    }

    private void writeWithRetries(String key, byte[] content) throws IOException {
      for (int attempt = 0; ; attempt++) {
        try {
          storage.write(bucket, key, content);
          return;
        }
        catch (IOException | RuntimeException e) {
          if (attempt >= RETRY_BACKOFF_MILLIS.length)
            throw e;
        }
        pause(attempt);
      }
    }

    private void pause(int attempt) throws IOException {
      try {
        sleeper.sleep(RETRY_BACKOFF_MILLIS[attempt]);
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted", e);
      }
    }

    private double seconds(long started) {
      return (clock.getAsLong() - started) / 1000d;
    }
  }

  /**
   * @return The sink of the rows of one part, which writes them into the upload of its row file
   */
  RowSink rowSink(Upload target) {
    return new RowSink() {
      @Override
      protected void writeRow(byte[] row, int offset, int length) throws IOException {
        target.write(row, offset, length);
      }
    };
  }

  private InputStream openInput(String inputBucket, String key, long offset) throws InputFailure {
    InputStream input;
    try {
      input = storage.readFrom(inputBucket, key, offset);
    }
    catch (IOException | RuntimeException e) {
      throw new InputFailure(e);
    }
    return new FilterInputStream(input) {
      @Override
      public int read() throws IOException {
        try {
          return super.read();
        }
        catch (IOException | RuntimeException e) {
          throw new InputFailure(e);
        }
      }

      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        try {
          return super.read(b, off, len);
        }
        catch (IOException | RuntimeException e) {
          throw new InputFailure(e);
        }
      }
    };
  }

  /**
   * @return The HTTP status of a failed read of an input that a retry cannot fix (403, 404 or 412), null for a transient one
   */
  private static Integer inputStatus(InputFailure failure) {
    if (failure.getCause() instanceof S3Exception s3Exception) {
      int status = s3Exception.statusCode();
      if (status == 403 || status == 404 || status == 412)
        return status;
    }
    return null;
  }

  static boolean isTransient(Throwable e) {
    if (e instanceof S3Exception s3Exception)
      return s3Exception.statusCode() >= 500 || s3Exception.statusCode() == 429;
    return e instanceof SdkClientException || e instanceof IOException;
  }

  private static String describe(Throwable e) {
    Throwable cause = e instanceof InputFailure && e.getCause() != null ? e.getCause() : e;
    String description = cause.getClass().getSimpleName() + (cause instanceof S3Exception s3Exception ? " (HTTP "
        + s3Exception.statusCode() + ")" : "") + ": " + cause.getMessage();
    return description.length() > 300 ? description.substring(0, 300) : description;
  }

  private static void abort(Upload upload) {
    if (upload != null)
      upload.abort();
  }

  private static void closeQuietly(AutoCloseable closeable) {
    if (closeable == null)
      return;
    try {
      closeable.close();
    }
    catch (Exception ignore) {}
  }

  private static boolean isBlank(String s) {
    return s == null || s.isBlank();
  }

  /**
   * A failure to read the input, as opposed to a failure to write the output.
   */
  private static class InputFailure extends IOException {
    InputFailure(Throwable cause) {
      super(cause);
    }
  }

  private static class MissingObjectException extends IOException {}
}

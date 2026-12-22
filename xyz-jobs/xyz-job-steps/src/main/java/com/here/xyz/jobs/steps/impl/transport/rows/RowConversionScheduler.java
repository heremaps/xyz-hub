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

import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.NOT_RUN;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.OK;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.TRANSIENT;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome.VERSION;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PROTOCOL_VERSION;

import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Entry;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Inflated;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Marker;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Outcome;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Result;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RoundOpen;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.RunId.Kind;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.SkipList;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.PlanB;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.PlanBInput;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionPlan.PlanInput;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionStorage.StoredObject;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Decides the next step of a conversion from what the current round left in S3, without any I/O: the plan, the round's
 * {@code open} object and skip list, the listing of the round's markers, its parsed {@code fail} results (and, while stage B is
 * not planned, its parsed inflate results) and the time.
 *
 * <p>A part or an inflate item is <i>converted</i> when it is on the skip list, belongs to an {@code ok} run of the round, or is
 * {@code OK} in a {@code fail} result of the round. A slot entry (a batch with its continuations) is <i>finished</i> when its last
 * run has a result without {@code NOT_RUN} parts, or when that run died. The rules, in this order:</p>
 * <ol>
 *   <li>a {@code CONTENT}, {@code LIMIT}, {@code INPUT} or {@code PROTOCOL} outcome: failed, not retryable;</li>
 *   <li>a {@code VERSION} outcome, or a {@code fail} result of another protocol version: failed, retryable;</li>
 *   <li>a part or item whose attempts ended {@code TRANSIENT}: run it alone with the next attempt; after the third attempt failed,
 *   retryable;</li>
 *   <li>a run started more than 960 s ago without a result died: its slot moves on, each of its parts or
 *   items runs alone with the next attempt; a part that died three times fails, not retryable;</li>
 *   <li>a run dispatched more than 6 h 15 min ago and never started was dropped by Lambda: dispatch it again,
 *   once; the second loss fails, retryable;</li>
 *   <li>a due slot run without a dispatched marker is dispatched: batch {@code k} if {@code k < W} or the slot entry of
 *   {@code k - W} is finished, a continuation after {@code NOT_RUN} parts;</li>
 *   <li>all inflate items converted and no stage B plan: the stage B plan, from the inflated sizes;</li>
 *   <li>every part converted: succeeded;</li>
 *   <li>otherwise running, with the due slot runs and the retries, the retries capped at {@code W} minus the runs in flight.</li>
 * </ol>
 */
public final class RowConversionScheduler {
  static final long DEAD_AFTER_MILLIS = 960_000;
  static final long LOST_AFTER_MILLIS = (6 * 60 + 15) * 60_000L;
  static final int MAX_ATTEMPTS = 3;

  public enum State {
    RUNNING,
    SUCCEEDED,
    FAILED
  }

  /**
   * @param subset The {@code fileNo}s or {@code inputNo}s for a continuation or a retry, null for a batch
   */
  public record Dispatch(RunId run, int attempt, List<Long> subset) {}

  /**
   * @param stageB The stage B plan to write before the next decision, otherwise null
   */
  public record Decision(State state, List<Dispatch> dispatches, double progress, String message, String code, boolean retryable,
      PlanB stageB) {
    static Decision failed(String message, String code, boolean retryable, double progress) {
      return new Decision(State.FAILED, List.of(), progress, message, code, retryable, null);
    }
  }

  /**
   * @param roundObjects The objects of the round, with keys relative to the round prefix {@code work/r<n>/}
   * @param results The parsed results of the round by their keys relative to the round prefix: every {@code fail} result and,
   *  while stage B is not planned, every result of an inflate run
   */
  public record Input(RowConversionPlan plan, RoundOpen open, SkipList skipList, List<StoredObject> roundObjects,
      Map<String, Result> results, long now) {}

  private enum Status {RESULT, DEAD, LOST, IN_FLIGHT}

  private RowConversionScheduler() {}

  public static Decision decide(Input in) {
    return new Evaluation(in).decide();
  }

  /**
   * @return Converted input bytes over all input bytes, see {@link Evaluation#progress()}
   */
  public static double progress(RowConversionPlan plan, Set<Long> convertedParts, Set<Integer> convertedItems) {
    long total = plan.totalBytes();
    if (total == 0)
      return 0;
    double converted = 0;
    Map<Integer, Long> stageBBytes = new HashMap<>();
    for (long fileNo : convertedParts) {
      if (fileNo <= plan.stageAParts())
        converted += plan.partLength(fileNo);
      else if (fileNo <= plan.stageAParts() + plan.stageBParts())
        stageBBytes.merge(plan.inputOfPart(fileNo), plan.partLength(fileNo), Long::sum);
    }
    for (PlanInput input : plan.gzipInputs()) {
      if (convertedItems.contains(input.inputNo()))
        converted += input.size() / 2d;
      if (plan.planB() != null) {
        PlanBInput inflated = plan.inflatedInput(input.inputNo());
        if (inflated.inflatedBytes() == 0)
          converted += input.size() / 2d;
        else
          converted += input.size() / 2d * stageBBytes.getOrDefault(input.inputNo(), 0L) / inflated.inflatedBytes();
      }
    }
    return Math.min(1, converted / total);
  }

  private static final class RunState {
    final RunId id;
    final TreeMap<Integer, Long> dispatched = new TreeMap<>();
    final TreeMap<Integer, Long> started = new TreeMap<>();
    final TreeMap<Integer, Boolean> results = new TreeMap<>();

    RunState(RunId id) {
      this.id = id;
    }

    TreeMap<Integer, Boolean> attempts() {
      TreeMap<Integer, Boolean> all = new TreeMap<>();
      dispatched.keySet().forEach(a -> all.put(a, true));
      started.keySet().forEach(a -> all.put(a, true));
      results.keySet().forEach(a -> all.put(a, true));
      return all;
    }
  }

  private static final class Evaluation {
    private final Input in;
    private final RowConversionPlan plan;
    private final int slots;
    private final Map<String, RunState> runs = new HashMap<>();
    private final Set<Long> parts = new HashSet<>();
    private final Set<Integer> items = new HashSet<>();
    private final Map<Integer, Inflated> sizes = new HashMap<>();
    private final Map<Integer, Inflated> skippedSizes = new HashMap<>();

    Evaluation(Input in) {
      this.in = in;
      this.plan = in.plan();
      this.slots = plan.plan().slots();
    }

    Decision decide() {
      readMarkers();
      readConverted();

      //Rules 1 and 2
      Decision failure = resultFailure();
      if (failure != null)
        return failure;

      //Rules 3 to 5: the attempts of each part or item that is not converted, and the runs in flight
      Map<Long, int[]> failedAttempts = new TreeMap<>();
      Set<Long> covered = new HashSet<>();
      int inFlight = 0;
      List<Dispatch> retries = new ArrayList<>();
      for (RunState run : runs.values()) {
        for (int attempt : run.attempts().keySet()) {
          Status status = status(run, attempt);
          if (status == Status.IN_FLIGHT) {
            inFlight++;
            for (long unit : units(run.id, members(run.id)))
              covered.add(unit);
          }
          else if (status == Status.DEAD) {
            for (long unit : units(run.id, members(run.id)))
              if (!isConverted(unit))
                failedAttempts.computeIfAbsent(unit, u -> new int[2])[1]++;
          }
          else if (status == Status.RESULT && Boolean.FALSE.equals(run.results.get(attempt))) {
            Result result = in.results().get(resultKey(run.id, attempt, false));
            if (result != null && result.entries() != null)
              for (Entry entry : result.entries())
                if (entry.outcome() == TRANSIENT && number(entry) != null)
                  failedAttempts.computeIfAbsent(unit(run.id, number(entry)), u -> new int[2])[0]++;
          }
        }
      }
      for (Map.Entry<Long, int[]> unit : failedAttempts.entrySet()) {
        long key = unit.getKey();
        if (isConverted(key) || covered.contains(key))
          continue;
        int transients = unit.getValue()[0], deaths = unit.getValue()[1];
        if (transients + deaths >= MAX_ATTEMPTS) {
          if (deaths >= MAX_ATTEMPTS)
            return Decision.failed(describeUnit(key) + " stopped the converter " + deaths + " times (likely a line too large for the "
                + "worker's memory)", "ROWS_WORKER_DIED", false, progress());
          return Decision.failed(describeUnit(key) + " failed in " + (transients + deaths) + " attempts with transient errors",
              "ROWS_TRANSIENT", true, progress());
        }
        RunId retry = key > 0 ? new RunId(plan.batchOfPart(key), Kind.PART_RETRY, key)
            : new RunId(plan.batchOfItem((int) -key), Kind.ITEM_RETRY, -key);
        RunState existing = runs.get(retry.toString());
        int attempt = Math.max(transients + deaths, existing == null ? 0 : existing.attempts().lastKey() + 1);
        retries.add(new Dispatch(retry, attempt, List.of(Math.abs(key))));
      }

      //Rule 5: lost runs are dispatched again, once
      for (RunState run : runs.values()) {
        if (!run.results.isEmpty())
          continue;
        int latest = run.attempts().lastKey();
        if (status(run, latest) != Status.LOST)
          continue;
        long lost = run.attempts().keySet().stream().filter(attempt -> status(run, attempt) == Status.LOST).count();
        if (lost >= 2)
          return Decision.failed("run " + run.id + " of the conversion was dropped by Lambda twice before it started", "ROWS_LOST", true,
              progress());
        retries.add(new Dispatch(run.id, latest + 1, run.id.kind() == Kind.BATCH ? null : members(run.id)));
      }

      //Rule 6: the due slot runs
      List<Dispatch> slotRuns = new ArrayList<>();
      boolean[] finished = new boolean[plan.batches()];
      for (int k = 0; k < plan.batches(); k++)
        finished[k] = slotEntry(k, finished, slotRuns);

      //Rule 7: the stage B plan
      if (plan.hasGzipInputs() && plan.planB() == null
          && plan.gzipInputs().stream().allMatch(input -> items.contains(input.inputNo()))) {
        Map<Integer, Inflated> inflated = new HashMap<>();
        for (PlanInput input : plan.gzipInputs()) {
          Inflated size = skippedSizes.containsKey(input.inputNo()) ? skippedSizes.get(input.inputNo()) : sizes.get(input.inputNo());
          if (size == null || size.inflatedBytes() == null)
            throw new IllegalStateException("The gzip input " + input.inputNo() + " is converted, but its inflated size is unknown.");
          inflated.put(input.inputNo(), size);
        }
        return new Decision(State.RUNNING, List.of(), progress(), null, null, false, RowConversionPlan.planB(plan.plan(), inflated));
      }

      //Rule 8
      boolean allParts = true;
      for (long fileNo = 1; fileNo <= plan.stageAParts() + plan.stageBParts() && allParts; fileNo++)
        allParts = parts.contains(fileNo);
      if (allParts && (!plan.hasGzipInputs() || plan.planB() != null))
        return new Decision(State.SUCCEEDED, List.of(), 1, null, null, false, null);

      //Rule 9
      List<Dispatch> dispatches = new ArrayList<>(slotRuns);
      int free = Math.max(0, slots - inFlight - slotRuns.size());
      dispatches.addAll(retries.subList(0, Math.min(free, retries.size())));
      return new Decision(State.RUNNING, dispatches, progress(), null, null, false, null);
    }

    //Whether the slot entry of batch k is finished; adds its due run
    private boolean slotEntry(int k, boolean[] finished, List<Dispatch> due) {
      RunId run = RunId.batch(k);
      while (true) {
        RunState state = runs.get(run.toString());
        if (state == null) {
          if (run.kind() == Kind.BATCH && (k < slots || finished[k - slots]))
            due.add(new Dispatch(run, 0, null));
          return false;
        }
        if (!state.results.isEmpty()) {
          int attempt = state.results.lastKey();
          if (state.results.get(attempt))
            return true;
          Result result = in.results().get(resultKey(run, attempt, false));
          List<Long> notRun = result == null || result.entries() == null ? List.of() : result.entries().stream()
              .filter(entry -> entry.outcome() == NOT_RUN && number(entry) != null).map(Evaluation::number).toList();
          if (notRun.isEmpty())
            return true;
          RunId continuation = new RunId(k, Kind.CONTINUATION, run.kind() == Kind.CONTINUATION ? run.number() + 1 : 1);
          if (!runs.containsKey(continuation.toString())) {
            due.add(new Dispatch(continuation, 0, notRun));
            return false;
          }
          run = continuation;
          continue;
        }
        return status(state, state.attempts().lastKey()) == Status.DEAD;
      }
    }

    private Decision resultFailure() {
      Decision version = null;
      for (Map.Entry<String, Result> keyed : new TreeMap<>(in.results()).entrySet()) {
        Result result = keyed.getValue();
        Marker marker = Marker.parse(keyed.getKey());
        if (!Integer.valueOf(PROTOCOL_VERSION).equals(result.protocolVersion())) {
          if (marker != null && Boolean.FALSE.equals(marker.ok()) && version == null)
            version = versionFailure();
          continue;
        }
        if (result.entries() == null)
          continue;
        for (Entry entry : result.entries()) {
          Outcome outcome = entry.outcome();
          if (outcome == null)
            continue;
          if (outcome.isFatal())
            return Decision.failed(fatalMessage(result, entry), fatalCode(entry), false, progress());
          if (outcome == VERSION && version == null)
            version = versionFailure();
        }
      }
      return version;
    }

    private Decision versionFailure() {
      return Decision.failed("the converter was redeployed during the conversion; resume the job", "ROWS_VERSION", true, progress());
    }

    private String fatalMessage(Result result, Entry entry) {
      return switch (entry.outcome()) {
        case CONTENT -> entry.fileNo() != null
            ? "input " + entry.inputKey() + ", byte offset " + entry.byteOffset() + " (line " + entry.lineNo() + " of part "
                + entry.part() + "): " + entry.message()
            : "input " + entry.inputKey() + ": " + entry.message();
        case PROTOCOL -> "the converter rejected run " + result.run() + " as malformed: " + entry.message();
        default -> entry.message();
      };
    }

    private static String fatalCode(Entry entry) {
      return switch (entry.outcome()) {
        case CONTENT -> "ROWS_CONTENT";
        case LIMIT -> entry.rule() != null ? entry.rule() : entry.fileNo() != null ? "ROWS_PART_LIMIT" : "ROWS_GZIP_LIMIT";
        case INPUT -> "ROWS_INPUT";
        default -> "ROWS_PROTOCOL";
      };
    }

    private void readMarkers() {
      for (StoredObject object : in.roundObjects()) {
        Marker marker = Marker.parse(object.key());
        if (marker == null)
          continue;
        RunState run = runs.computeIfAbsent(marker.run().toString(), id -> new RunState(marker.run()));
        switch (marker.type()) {
          case DISPATCHED -> run.dispatched.put(marker.attempt(), object.lastModified());
          case STARTED -> run.started.put(marker.attempt(), object.lastModified());
          case RESULT -> run.results.merge(marker.attempt(), marker.ok(), (a, b) -> a || b);
        }
      }
    }

    private void readConverted() {
      SkipList skip = in.skipList();
      if (skip != null) {
        if (skip.fileNos() != null)
          parts.addAll(skip.fileNos());
        if (skip.inflated() != null)
          for (Inflated inflated : skip.inflated()) {
            items.add(inflated.inputNo());
            skippedSizes.put(inflated.inputNo(), inflated);
          }
      }
      int rulesVersion = in.open() == null || in.open().rulesVersion() == null ? -1 : in.open().rulesVersion();
      for (Result result : in.results().values()) {
        if (!Integer.valueOf(PROTOCOL_VERSION).equals(result.protocolVersion())
            || !Integer.valueOf(rulesVersion).equals(result.rulesVersion()) || result.entries() == null)
          continue;
        for (Entry entry : result.entries()) {
          if (entry.outcome() != OK)
            continue;
          if (entry.fileNo() != null)
            parts.add(entry.fileNo());
          else if (entry.inputNo() != null) {
            items.add(entry.inputNo());
            sizes.putIfAbsent(entry.inputNo(), new Inflated(entry.inputNo(), entry.inflatedBytes(), entry.etag()));
          }
        }
      }
      for (RunState run : runs.values())
        if (run.results.containsValue(true))
          for (long unit : units(run.id, members(run.id)))
            if (unit > 0)
              parts.add(unit);
            else
              items.add((int) -unit);
    }

    /**
     * @return The {@code fileNo}s or {@code inputNo}s a run covers
     */
    private List<Long> members(RunId run) {
      return switch (run.kind()) {
        case BATCH -> run.batch() < plan.batches() ? plan.members(run.batch()) : List.of();
        case PART_RETRY, ITEM_RETRY -> List.of(run.number());
        case CONTINUATION -> {
          RunId predecessor = run.number() == 1 ? RunId.batch(run.batch()) : new RunId(run.batch(), Kind.CONTINUATION, run.number() - 1);
          RunState state = runs.get(predecessor.toString());
          if (state != null)
            for (int attempt : state.results.descendingKeySet()) {
              Result result = in.results().get(resultKey(predecessor, attempt, false));
              if (result != null && result.entries() != null)
                yield result.entries().stream().filter(entry -> entry.outcome() == NOT_RUN && number(entry) != null)
                    .map(Evaluation::number).toList();
            }
          yield List.of();
        }
      };
    }

    //Parts as positive fileNos, inflate items as negative inputNos
    private List<Long> units(RunId run, List<Long> members) {
      return members.stream().map(member -> unit(run, member)).toList();
    }

    private long unit(RunId run, long member) {
      return plan.isInflateBatch(run.batch()) ? -member : member;
    }

    private boolean isConverted(long unit) {
      return unit > 0 ? parts.contains(unit) : items.contains((int) -unit);
    }

    private String describeUnit(long unit) {
      if (unit < 0)
        return "the inflation of gzip input " + plan.input((int) -unit).key();
      return "part " + plan.partIndex(unit) + " of " + (unit <= plan.stageAParts() ? plan.keyOfPart(unit)
          : "the inflated input " + plan.keyOfPart(unit));
    }

    private Status status(RunState run, int attempt) {
      if (run.results.containsKey(attempt))
        return Status.RESULT;
      Long started = run.started.get(attempt);
      if (started != null)
        return in.now() - started > DEAD_AFTER_MILLIS ? Status.DEAD : Status.IN_FLIGHT;
      Long dispatched = run.dispatched.get(attempt);
      if (dispatched != null && in.now() - dispatched > LOST_AFTER_MILLIS)
        return Status.LOST;
      return Status.IN_FLIGHT;
    }

    private static String resultKey(RunId run, int attempt, boolean ok) {
      return "r/" + run + "." + attempt + (ok ? ".ok.json" : ".fail.json");
    }

    private static Long number(Entry entry) {
      return entry.fileNo() != null ? entry.fileNo() : entry.inputNo() != null ? Long.valueOf(entry.inputNo()) : null;
    }

    double progress() {
      return RowConversionScheduler.progress(plan, parts, items);
    }
  }
}

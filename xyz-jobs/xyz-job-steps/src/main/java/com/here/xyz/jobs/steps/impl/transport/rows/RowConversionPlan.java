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

import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.MAX_BATCH_SIZE;
import static com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PLAN_FORMAT;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Batch;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.Inflated;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.ItemDescriptor;
import com.here.xyz.jobs.steps.impl.transport.rows.RowConversionMarkers.PartDescriptor;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The plan of a conversion: the inputs in the order of bucket and key, numbered {@code inputNo} from 1, each uncompressed input split
 * into parts of {@code T} bytes, and the gzip inputs grouped into inflate batches. The parts have dense {@code fileNo}s, first over the
 * uncompressed inputs (stage A), then over the inflated gzip inputs (stage B), which are planned when all of them are inflated.
 *
 * <p>All batches form one sequence {@code k} = 0, 1, ...: the inflate batches, then stage A's part batches, then stage B's. A stage
 * puts {@code b = clamp(ceil(P / (4 W)), 1, 32)} consecutive parts into a batch, {@code P} its parts and {@code W} the workers per
 * step, so each worker slot gets about four batches. The parts and the batches are computed from {@link Plan} and {@link PlanB},
 * which do not store them, so planning the same inputs twice gives the same objects.</p>
 */
public final class RowConversionPlan {
  public static final long MIN_PART_BYTES = 16L * 1024 * 1024;
  public static final long MAX_PART_BYTES = 256L * 1024 * 1024;
  public static final int DEFAULT_SLOTS = 100;
  /**
   * A gzip input of this compressed size or more is alone in its inflate batch.
   */
  static final long GZIP_ALONE_BYTES = 256L * 1024 * 1024;
  static final long GZIP_BATCH_BYTES = 1024L * 1024 * 1024;
  private final Plan plan;
  private final PlanB planB;
  private final String stepPrefix;
  private final String jobsBucket;
  //Per fileNo - 1 (stage A, then stage B): the input number and the part index
  private final int[] partInput;
  private final long[] partIndex;
  private final Map<Integer, PlanInput> inputs = new HashMap<>();
  private final Map<Integer, PlanBInput> inflatedInputs = new HashMap<>();
  private final int stageAParts;
  private final int stageBParts;

  /**
   * An input of the conversion.
   */
  public record Input(String bucket, String key, long size, boolean gzip) {}

  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record PlanInput(Integer inputNo, String bucket, String key, Long size, Boolean gzip, Long firstFileNo, Long parts) {}

  /**
   * {@code work/plan.json}, written once.
   *
   * @param inflateBatches The {@code inputNo}s of each inflate batch, the first batches of the sequence
   * @param partBatches The number of stage A's part batches, which follow the inflate batches
   * @param batchSize The parts per batch of stage A
   * @param slots The workers per step {@code W}
   * @param partBytes The part size {@code T}
   * @param producedAt The time of the import used for the timestamps that are not retained
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Plan(Integer planFormat, List<PlanInput> inputs, List<List<Integer>> inflateBatches, Integer partBatches,
      Integer batchSize, Integer slots, Long partBytes, Long producedAt) {}

  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record PlanBInput(Integer inputNo, Long inflatedBytes, String etag, Long firstFileNo, Long parts) {}

  /**
   * {@code work/plan-b.json}, the parts of the inflated gzip inputs, written once by the evaluation that finds all of them
   * inflated.
   *
   * @param firstBatch The index of stage B's first batch in the sequence
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record PlanB(Integer planFormat, List<PlanBInput> inputs, Integer firstBatch, Integer batches, Integer batchSize) {}

  public RowConversionPlan(Plan plan, PlanB planB, String stepPrefix, String jobsBucket) {
    this.plan = plan;
    this.planB = planB;
    this.stepPrefix = stepPrefix;
    this.jobsBucket = jobsBucket;
    long a = 0;
    for (PlanInput input : plan.inputs()) {
      inputs.put(input.inputNo(), input);
      if (!input.gzip())
        a += input.parts();
    }
    long b = 0;
    if (planB != null)
      for (PlanBInput input : planB.inputs()) {
        inflatedInputs.put(input.inputNo(), input);
        b += input.parts();
      }
    stageAParts = Math.toIntExact(a);
    stageBParts = Math.toIntExact(b);
    partInput = new int[stageAParts + stageBParts];
    partIndex = new long[stageAParts + stageBParts];
    for (PlanInput input : plan.inputs())
      if (!input.gzip())
        index(input.inputNo(), input.firstFileNo(), input.parts());
    if (planB != null)
      for (PlanBInput input : planB.inputs())
        index(input.inputNo(), input.firstFileNo(), input.parts());
  }

  private void index(int inputNo, long firstFileNo, long parts) {
    for (long j = 0; j < parts; j++) {
      partInput[(int) (firstFileNo + j - 1)] = inputNo;
      partIndex[(int) (firstFileNo + j - 1)] = j;
    }
  }

  /**
   * Plans the inputs.
   */
  public static Plan plan(List<Input> inputs, int slots, long partBytes, long producedAt) {
    List<Input> sorted = new ArrayList<>(inputs);
    sorted.sort(Comparator.comparing(Input::bucket).thenComparing(Input::key));
    List<PlanInput> planInputs = new ArrayList<>();
    List<List<Integer>> inflateBatches = new ArrayList<>();
    List<Integer> current = new ArrayList<>();
    long currentBytes = 0;
    long nextFileNo = 1;
    for (int i = 0; i < sorted.size(); i++) {
      Input input = sorted.get(i);
      int inputNo = i + 1;
      if (input.gzip()) {
        planInputs.add(new PlanInput(inputNo, input.bucket(), input.key(), input.size(), true, null, null));
        if (input.size() >= GZIP_ALONE_BYTES) {
          if (!current.isEmpty())
            inflateBatches.add(current);
          inflateBatches.add(List.of(inputNo));
          current = new ArrayList<>();
          currentBytes = 0;
          continue;
        }
        if (current.size() == MAX_BATCH_SIZE || currentBytes + input.size() > GZIP_BATCH_BYTES) {
          inflateBatches.add(current);
          current = new ArrayList<>();
          currentBytes = 0;
        }
        current.add(inputNo);
        currentBytes += input.size();
      }
      else {
        long parts = (input.size() + partBytes - 1) / partBytes;
        planInputs.add(new PlanInput(inputNo, input.bucket(), input.key(), input.size(), false, nextFileNo, parts));
        nextFileNo += parts;
      }
    }
    if (!current.isEmpty())
      inflateBatches.add(current);
    long stageAParts = nextFileNo - 1;
    int batchSize = batchSize(stageAParts, slots);
    return new Plan(PLAN_FORMAT, planInputs, inflateBatches, Math.toIntExact((stageAParts + batchSize - 1) / batchSize), batchSize,
        slots, partBytes, producedAt);
  }

  /**
   * Plans stage B from the inflated sizes of the gzip inputs.
   *
   * @param inflated The inflated size and ETag of every gzip input of the plan, by {@code inputNo}
   */
  public static PlanB planB(Plan plan, Map<Integer, Inflated> inflated) {
    long nextFileNo = 1;
    for (PlanInput input : plan.inputs())
      if (!input.gzip())
        nextFileNo += input.parts();
    List<PlanBInput> inputs = new ArrayList<>();
    for (PlanInput input : plan.inputs()) {
      if (!input.gzip())
        continue;
      Inflated size = inflated.get(input.inputNo());
      if (size == null || size.inflatedBytes() == null)
        throw new IllegalStateException("The inflated size of input " + input.inputNo() + " is missing.");
      long parts = (size.inflatedBytes() + plan.partBytes() - 1) / plan.partBytes();
      inputs.add(new PlanBInput(input.inputNo(), size.inflatedBytes(), size.etag(), nextFileNo, parts));
      nextFileNo += parts;
    }
    long stageBParts = inputs.stream().mapToLong(PlanBInput::parts).sum();
    int batchSize = batchSize(stageBParts, plan.slots());
    return new PlanB(PLAN_FORMAT, inputs, plan.inflateBatches().size() + plan.partBatches(),
        Math.toIntExact((stageBParts + batchSize - 1) / batchSize), batchSize);
  }

  static int batchSize(long parts, int slots) {
    long b = (parts + 4L * slots - 1) / (4L * slots);
    return (int) Math.max(1, Math.min(MAX_BATCH_SIZE, b));
  }

  public Plan plan() {
    return plan;
  }

  public PlanB planB() {
    return planB;
  }

  public boolean hasGzipInputs() {
    return !plan.inflateBatches().isEmpty();
  }

  public int inflateBatches() {
    return plan.inflateBatches().size();
  }

  /**
   * @return The batches of stage A, inflate batches included
   */
  public int stageABatches() {
    return plan.inflateBatches().size() + plan.partBatches();
  }

  /**
   * @return All batches that exist: stage A's and, once it is planned, stage B's
   */
  public int batches() {
    return stageABatches() + (planB == null ? 0 : planB.batches());
  }

  public int stageAParts() {
    return stageAParts;
  }

  public int stageBParts() {
    return stageBParts;
  }

  public boolean isInflateBatch(int k) {
    return k < plan.inflateBatches().size();
  }

  /**
   * @return The {@code fileNo}s of a part batch or the {@code inputNo}s of an inflate batch
   */
  public List<Long> members(int k) {
    if (isInflateBatch(k))
      return plan.inflateBatches().get(k).stream().map(Integer::longValue).toList();
    long first, last;
    if (k < stageABatches()) {
      int b = plan.batchSize();
      first = 1 + (long) (k - inflateBatches()) * b;
      last = Math.min(stageAParts, first + b - 1);
    }
    else {
      int b = planB.batchSize();
      first = stageAParts + 1 + (long) (k - planB.firstBatch()) * b;
      last = Math.min(stageAParts + stageBParts, first + b - 1);
    }
    List<Long> fileNos = new ArrayList<>();
    for (long fileNo = first; fileNo <= last; fileNo++)
      fileNos.add(fileNo);
    return fileNos;
  }

  /**
   * @return The batch of the part
   */
  public int batchOfPart(long fileNo) {
    if (fileNo <= stageAParts)
      return inflateBatches() + (int) ((fileNo - 1) / plan.batchSize());
    return planB.firstBatch() + (int) ((fileNo - stageAParts - 1) / planB.batchSize());
  }

  public int batchOfItem(int inputNo) {
    for (int k = 0; k < plan.inflateBatches().size(); k++)
      if (plan.inflateBatches().get(k).contains(inputNo))
        return k;
    throw new IllegalArgumentException("Input " + inputNo + " is not a gzip input of the plan.");
  }

  public PlanInput input(int inputNo) {
    return inputs.get(inputNo);
  }

  public List<PlanInput> gzipInputs() {
    return plan.inputs().stream().filter(PlanInput::gzip).toList();
  }

  public PlanBInput inflatedInput(int inputNo) {
    return inflatedInputs.get(inputNo);
  }

  public int inputOfPart(long fileNo) {
    return partInput[(int) (fileNo - 1)];
  }

  /**
   * @return The bytes of the input the part owns, {@code min(T, size - j T)}
   */
  public long partLength(long fileNo) {
    int inputNo = inputOfPart(fileNo);
    long size = fileNo <= stageAParts ? inputs.get(inputNo).size() : inflatedInputs.get(inputNo).inflatedBytes();
    return Math.min(plan.partBytes(), size - partIndex[(int) (fileNo - 1)] * plan.partBytes());
  }

  /**
   * @return The batch object of batch {@code k}
   */
  public Batch batch(int k) {
    if (isInflateBatch(k)) {
      List<ItemDescriptor> items = new ArrayList<>();
      for (int inputNo : plan.inflateBatches().get(k)) {
        PlanInput input = inputs.get(inputNo);
        items.add(new ItemDescriptor(input.bucket(), input.key(), inputNo, input.size()));
      }
      return new Batch(PLAN_FORMAT, k, "A", Batch.INFLATE, plan.partBytes(), null, items);
    }
    List<PartDescriptor> parts = new ArrayList<>();
    for (long fileNo : members(k))
      parts.add(part(fileNo));
    return new Batch(PLAN_FORMAT, k, k < stageABatches() ? "A" : "B", Batch.PARTS, plan.partBytes(), parts, null);
  }

  private PartDescriptor part(long fileNo) {
    int inputNo = inputOfPart(fileNo);
    long j = partIndex[(int) (fileNo - 1)];
    long offset = j * plan.partBytes();
    if (fileNo <= stageAParts) {
      PlanInput input = inputs.get(inputNo);
      return new PartDescriptor(input.bucket(), input.key(), offset, Math.min(plan.partBytes(), input.size() - offset), input.size(),
          fileNo, j);
    }
    PlanBInput input = inflatedInputs.get(inputNo);
    return new PartDescriptor(jobsBucket, RowConversionMarkers.inflated(stepPrefix, inputNo), offset,
        Math.min(plan.partBytes(), input.inflatedBytes() - offset), input.inflatedBytes(), fileNo, j);
  }

  /**
   * @return The key of the input that holds the part, for messages
   */
  public String keyOfPart(long fileNo) {
    return inputs.get(inputOfPart(fileNo)).key();
  }

  public long partIndex(long fileNo) {
    return partIndex[(int) (fileNo - 1)];
  }

  /**
   * @return The sum of the input sizes, compressed sizes for the gzip inputs
   */
  public long totalBytes() {
    return plan.inputs().stream().mapToLong(PlanInput::size).sum();
  }
}

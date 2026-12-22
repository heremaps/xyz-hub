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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The S3 layout and the JSON models of the conversion of GeoJSON inputs into row files ({@link ConvertGeoJsonToRows} and its
 * workers, {@link RowConversionWorker}).
 *
 * <p>Everything lives under the step prefix {@code <jobId>/<stepId>/} of the jobs bucket:</p>
 * <pre>
 *   outputs/rows/rows-&lt;fileNo, 11 digits&gt;.tsv   the row files, one per part with rows
 *   outputs/rows/_manifest.json              written last, by the coordinator
 *   work/plan.json, work/plan-b.json         the plan of the parts of stage A, and of stage B (inflated gzip inputs)
 *   work/batches/&lt;k&gt;.json                   the descriptors of batch k of the one batch sequence
 *   work/inflated/&lt;inputNo&gt;.geojsonl          the inflated gzip inputs
 *   work/r&lt;n&gt;/open                          round n: its encoder rules version, protocol version and start time
 *   work/r&lt;n&gt;/skip.json                     rounds above 0: what earlier rounds converted
 *   work/r&lt;n&gt;/d/&lt;run&gt;.&lt;attempt&gt;             dispatched
 *   work/r&lt;n&gt;/s/&lt;run&gt;.&lt;attempt&gt;             started
 *   work/r&lt;n&gt;/r/&lt;run&gt;.&lt;attempt&gt;.ok.json     result: every part or item OK or SKIPPED
 *   work/r&lt;n&gt;/r/&lt;run&gt;.&lt;attempt&gt;.fail.json   result with at least one other outcome
 *   work/r&lt;n&gt;/cancelled, work/r&lt;n&gt;/done
 * </pre>
 * <p>A run is one dispatched unit of work: a slot batch {@code <k>}, a continuation {@code <k>c<m>}, a single part retry
 * {@code <k>x<fileNo>} or a single inflate item retry {@code <k>g<inputNo>}.</p>
 *
 * <p>{@link #PROTOCOL_VERSION} covers the payload, the marker names, the result and the skip list. Their frozen fields never
 * change meaning: in the payload {@code protocolVersion}, {@code jobId}, {@code stepId}, {@code bucket}, {@code round},
 * {@code run}, {@code batch} and {@code attempt}; in the result {@code protocolVersion}, {@code rulesVersion} and, per entry,
 * {@code fileNo} or {@code inputNo}, {@code outcome}, {@code rows}, {@code bytes}, {@code etag} and {@code inflatedBytes}; the
 * {@code ok} or {@code fail} of the result key; in the skip list {@code fileNos} and, per entry of {@code inflated},
 * {@code inputNo}, {@code inflatedBytes} and {@code etag}. Fields may be added, and both sides ignore fields they do not know. A
 * change that cannot be made by adding a field raises the version.</p>
 */
public final class RowConversionMarkers {
  public static final int PROTOCOL_VERSION = 1;
  /**
   * The format of the plan objects and the batch objects.
   */
  public static final int PLAN_FORMAT = 1;
  public static final int MAX_SLOTS = 1_000;
  public static final int MAX_BATCH_SIZE = 32;
  public static final String ROWS_OUTPUT_SET = "rows";
  static final ObjectMapper MAPPER = JsonMapper.builder()
      .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
      .enable(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL)
      .serializationInclusion(NON_NULL)
      .build();
  private static final Pattern RUN = Pattern.compile("(0|[1-9][0-9]{0,9})(?:([cxg])([1-9][0-9]{0,17}))?");
  private static final Pattern MARKER = Pattern.compile("(d|s|r)/([0-9a-z]+)\\.(0|[1-9][0-9]{0,8})(\\.ok\\.json|\\.fail\\.json)?");

  private RowConversionMarkers() {}

  public static String stepPrefix(String jobId, String stepId) {
    return jobId + "/" + stepId + "/";
  }

  public static String rowsPrefix(String stepPrefix) {
    return stepPrefix + "outputs/" + ROWS_OUTPUT_SET + "/";
  }

  public static String rowFile(String stepPrefix, long fileNo) {
    return rowsPrefix(stepPrefix) + RowsManifest.fileName(fileNo);
  }

  public static String manifest(String stepPrefix) {
    return rowsPrefix(stepPrefix) + RowsManifest.MANIFEST_NAME;
  }

  public static String work(String stepPrefix) {
    return stepPrefix + "work/";
  }

  public static String plan(String stepPrefix) {
    return work(stepPrefix) + "plan.json";
  }

  public static String planB(String stepPrefix) {
    return work(stepPrefix) + "plan-b.json";
  }

  public static String batch(String stepPrefix, int k) {
    return work(stepPrefix) + "batches/" + k + ".json";
  }

  public static String inflated(String stepPrefix, int inputNo) {
    return work(stepPrefix) + "inflated/" + inputNo + ".geojsonl";
  }

  public static String round(String stepPrefix, int round) {
    return work(stepPrefix) + "r" + round + "/";
  }

  public static String open(String stepPrefix, int round) {
    return round(stepPrefix, round) + "open";
  }

  public static String skipList(String stepPrefix, int round) {
    return round(stepPrefix, round) + "skip.json";
  }

  public static String cancelled(String stepPrefix, int round) {
    return round(stepPrefix, round) + "cancelled";
  }

  public static String done(String stepPrefix, int round) {
    return round(stepPrefix, round) + "done";
  }

  public static String dispatched(String stepPrefix, int round, RunId run, int attempt) {
    return round(stepPrefix, round) + "d/" + run + "." + attempt;
  }

  public static String started(String stepPrefix, int round, RunId run, int attempt) {
    return round(stepPrefix, round) + "s/" + run + "." + attempt;
  }

  public static String result(String stepPrefix, int round, RunId run, int attempt, boolean ok) {
    return round(stepPrefix, round) + "r/" + run + "." + attempt + (ok ? ".ok.json" : ".fail.json");
  }

  /**
   * @return The number of the round of a key {@code work/r<n>/} relative to the work prefix, e.g. 3 for {@code r3/}, or -1
   */
  public static int roundOf(String relativePrefix) {
    Matcher m = Pattern.compile("r(0|[1-9][0-9]{0,8})/").matcher(relativePrefix);
    return m.matches() ? Integer.parseInt(m.group(1)) : -1;
  }

  static byte[] toJson(Object model) {
    try {
      return MAPPER.writeValueAsBytes(model);
    }
    catch (JsonProcessingException e) {
      throw new IllegalStateException("Could not serialize " + model.getClass().getSimpleName(), e);
    }
  }

  static <T> T fromJson(byte[] json, Class<T> type) throws IOException {
    T value = MAPPER.readValue(json, type);
    if (value == null)
      throw new IOException("The object is not a JSON object of " + type.getSimpleName());
    return value;
  }

  /**
   * The id of a run.
   *
   * @param batch The index {@code k} of the batch in the batch sequence
   * @param kind The kind of the run
   * @param number The {@code m} of a continuation, the {@code fileNo} of a part retry, the {@code inputNo} of an item retry; 0 for a
   *  batch
   */
  public record RunId(int batch, Kind kind, long number) {
    public enum Kind {
      BATCH(""),
      CONTINUATION("c"),
      PART_RETRY("x"),
      ITEM_RETRY("g");

      final String letter;

      Kind(String letter) {
        this.letter = letter;
      }
    }

    public static RunId batch(int k) {
      return new RunId(k, Kind.BATCH, 0);
    }

    /**
     * @return The run id, or null if the text is not one
     */
    public static RunId parse(String text) {
      if (text == null)
        return null;
      Matcher m = RUN.matcher(text);
      if (!m.matches())
        return null;
      long k = Long.parseLong(m.group(1));
      if (k > Integer.MAX_VALUE)
        return null;
      if (m.group(2) == null)
        return batch((int) k);
      Kind kind = switch (m.group(2)) {
        case "c" -> Kind.CONTINUATION;
        case "x" -> Kind.PART_RETRY;
        default -> Kind.ITEM_RETRY;
      };
      return new RunId((int) k, kind, Long.parseLong(m.group(3)));
    }

    /**
     * @return Whether the run holds the slot of its batch: a batch or a continuation, which hand the slot on when they end
     */
    public boolean isSlotRun() {
      return kind == Kind.BATCH || kind == Kind.CONTINUATION;
    }

    @Override
    public String toString() {
      return kind == Kind.BATCH ? Integer.toString(batch) : batch + kind.letter + number;
    }
  }

  /**
   * A marker key of a round, relative to the round prefix.
   *
   * @param ok For a result, whether it is an {@code ok} result; null for the other markers
   */
  public record Marker(Type type, RunId run, int attempt, Boolean ok) {
    public enum Type {DISPATCHED, STARTED, RESULT}

    /**
     * @return The marker, or null if the key is no marker key
     */
    public static Marker parse(String relativeKey) {
      Matcher m = MARKER.matcher(relativeKey);
      if (!m.matches())
        return null;
      RunId run = RunId.parse(m.group(2));
      if (run == null)
        return null;
      Type type = switch (m.group(1)) {
        case "d" -> Type.DISPATCHED;
        case "s" -> Type.STARTED;
        default -> Type.RESULT;
      };
      if ((type == Type.RESULT) != (m.group(4) != null))
        return null;
      return new Marker(type, run, Integer.parseInt(m.group(3)), type == Type.RESULT ? m.group(4).startsWith(".ok") : null);
    }
  }

  /**
   * The settings of the encoder for the whole conversion.
   *
   * @param entityPerLine {@code Feature} or {@code FeatureCollection}
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Settings(Boolean retainMetadata, Long producedAt, String entityPerLine) {}

  /**
   * The payload of a worker invocation, below 2 KB.
   *
   * @param run The run id, see {@link RunId}
   * @param batch The index {@code k} of the batch
   * @param slots The slot stride {@code W}: batch {@code k + W} is the slot's next batch
   * @param subset The {@code fileNo}s or {@code inputNo}s of the batch to run, for a continuation or a retry; null for a batch
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Payload(Integer protocolVersion, String jobId, String stepId, String bucket, Integer round, Integer rulesVersion,
      String run, Integer batch, Integer attempt, Integer slots, List<Long> subset, Settings settings) {}

  /**
   * One part of an uncompressed (or inflated) input: the lines whose first byte lies in {@code [offset, offset + length)}.
   *
   * @param part The index {@code j} of the part within its input
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record PartDescriptor(String bucket, String key, Long offset, Long length, Long objectSize, Long fileNo, Long part) {}

  /**
   * One gzip input to inflate into {@link #inflated(String, int)}.
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record ItemDescriptor(String bucket, String key, Integer inputNo, Long size) {}

  /**
   * A batch of the batch sequence, {@code work/batches/<k>.json}, written once.
   *
   * @param stage {@code A} or {@code B}
   * @param kind {@code PARTS} or {@code INFLATE}
   * @param partBytes The part size {@code T} of the plan
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Batch(Integer planFormat, Integer batch, String stage, String kind, Long partBytes, List<PartDescriptor> parts,
      List<ItemDescriptor> items) {
    public static final String PARTS = "PARTS";
    public static final String INFLATE = "INFLATE";
  }

  public enum Outcome {
    OK,
    CONTENT,
    LIMIT,
    INPUT,
    PROTOCOL,
    TRANSIENT,
    NOT_RUN,
    VERSION,
    SKIPPED,
    STOPPED;

    public boolean isFatal() {
      return this == CONTENT || this == LIMIT || this == INPUT || this == PROTOCOL;
    }

    public boolean isConverted() {
      return this == OK;
    }
  }

  /**
   * The outcome of one part or one inflate item in a result. A failure carries the rule, the input key, the byte offset and the
   * line number within the part, and a message, never feature content.
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Entry(Long fileNo, Integer inputNo, Outcome outcome, Long rows, Long bytes, String etag, Long inflatedBytes,
      Long skippedDeleted, Long generatedIds, Long invalidGeometries, Double seconds, String rule, String inputKey, Long byteOffset,
      Long lineNo, Long part, String message) {

    static Entry outcome(Long fileNo, Integer inputNo, Outcome outcome, String message) {
      return new Entry(fileNo, inputNo, outcome, null, null, null, null, null, null, null, null, null, null, null, null, null,
          message);
    }
  }

  /**
   * The result of a run, {@code work/r<n>/r/<run>.<attempt>.<ok|fail>.json}.
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Result(Integer protocolVersion, Integer rulesVersion, String run, Integer attempt, Long startedAt, Long endedAt,
      List<Entry> entries) {}

  /**
   * {@code work/r<n>/open}.
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record RoundOpen(Integer rulesVersion, Integer protocolVersion, Long startedAt) {}

  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Inflated(Integer inputNo, Long inflatedBytes, String etag) {}

  /**
   * {@code work/r<n>/skip.json}: the parts converted in earlier rounds of the same encoder rules version, and every gzip input
   * inflated in an earlier round, with its inflated size and ETag. Both lists are sorted and hold each number once.
   */
  @JsonInclude(NON_NULL)
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record SkipList(List<Long> fileNos, List<Inflated> inflated) {}
}

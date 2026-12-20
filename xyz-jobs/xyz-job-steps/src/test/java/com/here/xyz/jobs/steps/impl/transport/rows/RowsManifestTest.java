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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.impl.transport.rows.RowsManifest.RowsFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class RowsManifestTest {
  private static final RowsFile FILE_1 = new RowsFile("rows-00000000001.tsv", 1L, 3L, 300L);
  private static final RowsFile FILE_3 = new RowsFile("rows-00000000003.tsv", 3L, 2L, 200L);
  private static final RowsManifest VALID = new RowsManifest("rows_jsonb", 1, "xyz-job-steps ConvertGeoJsonToRows rules 1",
      1_765_843_200_000L, false, 5L, 1L, 2L, null, List.of(FILE_1, FILE_3));

  @Test
  void validManifestPassesAndSurvivesTheRoundTrip() {
    assertEquals(List.of(), validate(VALID));
    assertEquals(VALID, RowsManifest.parse(VALID.toJson()));
    assertFalse(new String(VALID.toJson(), UTF_8).contains("invalidGeometries"), "An absent optional field must not be written.");
  }

  @Test
  void manifestWithoutRowsPasses() {
    RowsManifest empty = new RowsManifest("rows_jsonb", 1, "p", 1L, false, 0L, 4L, 0L, 0L, List.of());
    assertEquals(List.of(), empty.validate(Map.of(), false, 1));
  }

  @Test
  void ignoresUnknownFieldsAndTheManifestObject() {
    RowsManifest manifest = RowsManifest.parse(("{\"format\":\"rows_jsonb\",\"formatVersion\":1,\"producer\":\"p\",\"producedAt\":1,"
        + "\"retainMetadata\":false,\"rowCount\":0,\"skippedDeleted\":0,\"generatedIds\":0,\"files\":[],\"future\":{\"a\":1}}")
        .getBytes(UTF_8));
    assertNull(manifest.invalidGeometries());
    assertEquals(List.of(), manifest.validate(Map.of(RowsManifest.MANIFEST_NAME, 400L), false, 1));
  }

  static Stream<Arguments> brokenRules() {
    return Stream.of(
        broken("format", m -> with(m, "format", "rows_csv"), "format is \"rows_csv\", expected \"rows_jsonb\"."),
        broken("format missing", m -> with(m, "format", null), "format is missing, expected \"rows_jsonb\"."),
        broken("formatVersion", m -> with(m, "formatVersion", 2), "formatVersion 2 is not supported, the import supports 1."),
        broken("formatVersion missing", m -> with(m, "formatVersion", null), "formatVersion is missing."),
        broken("producer", m -> with(m, "producer", "p".repeat(201)), "producer has 201 characters, more than 200."),
        broken("producer missing", m -> with(m, "producer", null), "producer is missing."),
        broken("producedAt", m -> with(m, "producedAt", 0L), "producedAt is 0, must be greater than 0."),
        broken("producedAt missing", m -> with(m, "producedAt", null), "producedAt is missing."),
        broken("retainMetadata", m -> with(m, "retainMetadata", true), "retainMetadata is true, but the import step has false."),
        broken("retainMetadata missing", m -> with(m, "retainMetadata", null), "retainMetadata is missing."),
        broken("rowCount negative", m -> with(m, "rowCount", -1L), "rowCount is -1, must not be negative."),
        broken("rowCount missing", m -> with(m, "rowCount", null), "rowCount is missing."),
        broken("skippedDeleted", m -> with(m, "skippedDeleted", -1L), "skippedDeleted is -1, must not be negative."),
        broken("generatedIds missing", m -> with(m, "generatedIds", null), "generatedIds is missing."),
        broken("invalidGeometries", m -> with(m, "invalidGeometries", -1L), "invalidGeometries is -1, must not be negative."),
        broken("rowCount sum", m -> with(m, "rowCount", 6L), "rowCount is 6, but the files have 5 rows."),
        broken("files missing", m -> with(m, "files", null), "files is missing."),
        //The objects of the files are still there
        broken("files empty with rows", m -> with(m, "files", List.of()), "files is empty, but rowCount is 5.",
            "The object rows-00000000001.tsv is not listed in files.", "The object rows-00000000003.tsv is not listed in files."),
        broken("files without rowCount", m -> with(m, "rowCount", 0L), "files has 2 entries, but rowCount is 0."),
        broken("file rows 0", m -> with(withFile(m, new RowsFile(FILE_3.name(), 3L, 0L, 200L)), "rowCount", 3L),
            "files[1] (rows-00000000003.tsv): rows is 0, must be between 1 and 16777215."),
        broken("file rows above 2^24 - 1", m -> with(withFile(m, new RowsFile(FILE_3.name(), 3L, 16_777_216L, 200L)), "rowCount",
            16_777_219L),
            "files[1] (rows-00000000003.tsv): rows is 16777216, must be between 1 and 16777215."),
        broken("file rows missing", m -> withFile(m, new RowsFile(FILE_3.name(), 3L, null, 200L)),
            "files[1] (rows-00000000003.tsv): rows is missing."),
        broken("fileNo 0", m -> withFile(m, new RowsFile(FILE_3.name(), 0L, 2L, 200L)),
            "files[1] (rows-00000000003.tsv): fileNo 0 is not between 1 and 34359738367."),
        broken("fileNo above 2^35 - 1", m -> withFile(m, new RowsFile(FILE_3.name(), 1L << 35, 2L, 200L)),
            "files[1] (rows-00000000003.tsv): fileNo 34359738368 is not between 1 and 34359738367."),
        //The second entry with fileNo 1 cannot have the name of that fileNo too, which is checked by nameListedTwice()
        broken("fileNo twice", m -> withFile(m, new RowsFile(FILE_3.name(), 1L, 2L, 200L)),
            "files[1] (rows-00000000003.tsv): fileNo 1 is listed more than once.",
            "files[1] (rows-00000000003.tsv): name does not match fileNo 1, expected rows-00000000001.tsv."),
        broken("name differs from fileNo", m -> withFile(m, new RowsFile(FILE_3.name(), 2L, 2L, 200L)),
            "files[1] (rows-00000000003.tsv): name does not match fileNo 2, expected rows-00000000002.tsv."),
        broken("name missing", m -> withFile(m, new RowsFile(null, 3L, 2L, 200L)), "files[1]: name is missing.",
            "The object rows-00000000003.tsv is not listed in files."),
        broken("uncompressedBytes 0", m -> withFile(m, new RowsFile(FILE_3.name(), 3L, 2L, 0L)),
            "files[1] (rows-00000000003.tsv): uncompressedBytes is 0, must be at least 1."),
        broken("size differs from the object", m -> withFile(m, new RowsFile(FILE_3.name(), 3L, 2L, 201L)),
            "files[1] (rows-00000000003.tsv): uncompressedBytes is 201, but the object has 200 bytes."),
        broken("file entry null", m -> with(with(m, "files", Arrays.asList(FILE_1, null)), "rowCount", 3L), "files[1] is null.",
            "The object rows-00000000003.tsv is not listed in files."));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("brokenRules")
  void eachBrokenRuleGivesItsMessage(String rule, RowsManifest manifest, List<String> expectedMessages) {
    assertEquals(expectedMessages, validate(manifest));
  }

  @Test
  void namesMustBeTheObjectsInBothDirections() {
    Map<String, Long> objects = new HashMap<>(objectsOf(VALID));
    objects.remove(FILE_3.name());
    objects.put("rows-00000000002.tsv", 10L);
    assertEquals(List.of("The listed file rows-00000000003.tsv has no object.",
        "The object rows-00000000002.tsv is not listed in files."), VALID.validate(objects, false, 1));
  }

  @Test
  void nameListedTwice() {
    RowsManifest manifest = with(with(VALID, "files", List.of(FILE_1, FILE_3, new RowsFile(FILE_3.name(), 4L, 1L, 200L))),
        "rowCount", 6L);
    assertEquals(List.of("files[2] (rows-00000000003.tsv): name is listed more than once.",
        "files[2] (rows-00000000003.tsv): name does not match fileNo 4, expected rows-00000000004.tsv."), validate(manifest));
  }

  @ParameterizedTest
  @ValueSource(strings = {"not json", "[]", "null", "{\"rowCount\": 1.5}", "{\"rowCount\": \"5\"}", "{} {}"})
  void unreadableManifestThrowsAnIllegalArgumentException(String json) {
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> RowsManifest.parse(json.getBytes(UTF_8)));
    assertTrue(e.getMessage().startsWith("The manifest is not"), e.getMessage());
  }

  @Test
  void manifestAbove16MiBThrowsAnIllegalArgumentException() {
    byte[] json = new byte[RowsManifest.MAX_MANIFEST_BYTES + 1];
    Arrays.fill(json, (byte) ' ');
    IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> RowsManifest.parse(json));
    assertEquals("The manifest has 16777217 bytes, more than the maximum of 16777216.", e.getMessage());
  }

  @Test
  void fileNameHasElevenDigits() {
    assertEquals("rows-00000000001.tsv", RowsManifest.fileName(1));
    assertEquals("rows-34359738367.tsv", RowsManifest.fileName(RowsManifest.MAX_FILE_NO));
  }

  private static Arguments broken(String rule, UnaryOperator<RowsManifest> change, String... expectedMessages) {
    return Arguments.of(rule, change.apply(VALID), List.of(expectedMessages));
  }

  /**
   * Validates against the objects of {@link #VALID}, so that only the changed rule breaks.
   */
  private static List<String> validate(RowsManifest manifest) {
    return manifest.validate(objectsOf(VALID), false, 1);
  }

  private static Map<String, Long> objectsOf(RowsManifest manifest) {
    Map<String, Long> objects = new HashMap<>();
    for (RowsFile file : manifest.files())
      objects.put(file.name(), file.uncompressedBytes());
    objects.put(RowsManifest.MANIFEST_NAME, 400L);
    return objects;
  }

  private static RowsManifest withFile(RowsManifest m, RowsFile second) {
    List<RowsFile> files = new ArrayList<>(m.files());
    files.set(1, second);
    return with(m, "files", files);
  }

  @SuppressWarnings("unchecked")
  private static RowsManifest with(RowsManifest m, String field, Object value) {
    return new RowsManifest(
        field.equals("format") ? (String) value : m.format(),
        field.equals("formatVersion") ? (Integer) value : m.formatVersion(),
        field.equals("producer") ? (String) value : m.producer(),
        field.equals("producedAt") ? (Long) value : m.producedAt(),
        field.equals("retainMetadata") ? (Boolean) value : m.retainMetadata(),
        field.equals("rowCount") ? (Long) value : m.rowCount(),
        field.equals("skippedDeleted") ? (Long) value : m.skippedDeleted(),
        field.equals("generatedIds") ? (Long) value : m.generatedIds(),
        field.equals("invalidGeometries") ? (Long) value : m.invalidGeometries(),
        field.equals("files") ? (List<RowsFile>) value : m.files());
  }
}

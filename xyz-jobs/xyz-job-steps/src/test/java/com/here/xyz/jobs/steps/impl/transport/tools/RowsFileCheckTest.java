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

package com.here.xyz.jobs.steps.impl.transport.tools;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.here.xyz.jobs.steps.impl.transport.tools.ImportFilesQuickValidator.RowsFileHead;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The checks of the start of a row file, without S3: the heads are built in the test.
 */
class RowsFileCheckTest {
  private static final String OBJECT = "rows-00000000001.tsv";
  private static final String ROW = "a1\t{\"id\": \"a1\", \"type\": \"Feature\"}\t\\N\t16777217";
  private static final String NEXT_ROW = "a2\t{\"id\": \"a2\", \"type\": \"Feature\"}\t\\N\t16777218\n";

  @Test
  void validFirstLinePasses() {
    assertEquals(List.of(), check(head(ROW + "\n" + NEXT_ROW, true, null)));
    //Only the first line is checked
    assertEquals(List.of(), check(head(ROW + "\n" + "broken", false, null)));
  }

  @Test
  void contentEncodingIsRejected() {
    assertEquals(List.of("Row file " + OBJECT + " has the metadata 'Content-Encoding: gzip', but row files must be uncompressed and "
        + "without it."), check(head(ROW + "\n", true, "gzip")));
  }

  @Test
  void gzipBytesAreRejected() {
    byte[] prefix = {0x1f, (byte) 0x8b, 0x08, 0x00};
    assertEquals(List.of("Row file " + OBJECT + " starts with the gzip bytes 1f 8b, but row files must be uncompressed."),
        check(new RowsFileHead(prefix, true, null)));
  }

  //The line endings are added by the test, as CSV values cannot end with one
  @ParameterizedTest(name = "{0}")
  @CsvSource(delimiter = '|', value = {
      "three fields|a1\t{}\t16777217|the line has 3 tab-separated fields, expected 4 (id, jsondata, geo, i).",
      "five fields|a1\t{}\t\\N\t16777217\tx|the line has 5 tab-separated fields, expected 4 (id, jsondata, geo, i).",
      "non-numeric i|a1\t{}\t\\N\tx1|the fourth field (i) is not a positive integer.",
      "zero i|a1\t{}\t\\N\t0|the fourth field (i) is not a positive integer.",
      "GeoJSON|{\"type\": \"Feature\", \"properties\": {}}|the line has 1 tab-separated fields, expected 4 (id, jsondata, geo, i)."})
  void brokenFirstLineGivesOneMessage(String rule, String file, String message) {
    assertEquals(List.of("Row file " + OBJECT + ": " + message), check(head(file + "\n", true, null)));
  }

  @Test
  void crlfLineEndingIsRejected() {
    assertEquals(List.of("Row file " + OBJECT + ": the line ends with \\r\\n, expected \\n."),
        check(head(ROW + "\r\n" + NEXT_ROW, true, null)));
  }

  @Test
  void wholeObjectWithoutLineEndingIsRejected() {
    assertEquals(List.of("Row file " + OBJECT + ": the last line does not end with \\n."), check(head(ROW, true, null)));
  }

  @Test
  void firstLineLongerThanThePrefixIsLeftToTheCopy() {
    byte[] prefix = new byte[4 * 1024 * 1024 + 1];
    Arrays.fill(prefix, (byte) 'a');
    assertEquals(List.of(), check(new RowsFileHead(prefix, false, null)));
  }

  @Test
  void lineWithoutLineEnding() {
    assertEquals(List.of("the line does not end with \\n."), ImportFilesQuickValidator.checkRowsLine(ROW));
  }

  private static List<String> check(RowsFileHead head) {
    return ImportFilesQuickValidator.checkRowsFileHead(OBJECT, head);
  }

  private static RowsFileHead head(String content, boolean wholeObject, String contentEncoding) {
    return new RowsFileHead(content.getBytes(UTF_8), wholeObject, contentEncoding);
  }
}

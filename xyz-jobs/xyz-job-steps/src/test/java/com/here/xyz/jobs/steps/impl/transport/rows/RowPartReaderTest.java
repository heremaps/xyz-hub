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
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.here.xyz.util.db.pg.rows.RowEncodingException;
import com.here.xyz.util.db.pg.rows.RowEncodingException.Rule;
import java.io.ByteArrayInputStream;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

public class RowPartReaderTest {
  //Lines of 9 bytes plus the newline: they start at 0, 10, 20, 30
  private static final byte[] FOUR_LINES = "line-0001\nline-0002\nline-0003\nline-0004\n".getBytes(UTF_8);

  @Test
  public void firstPart() throws Exception {
    assertEquals(List.of("0:line-0001", "10:line-0002"), read(FOUR_LINES, 0, 15));
  }

  @Test
  public void lastPartWithoutTheLineItSkipsInto() throws Exception {
    //Part [15, 40): the byte before it (14) is inside line 2, so the part starts with line 3
    assertEquals(List.of("20:line-0003", "30:line-0004"), read(FOUR_LINES, 15, 25));
  }

  @Test
  public void lineStartingExactlyOnTheBoundaryBelongsToThePart() throws Exception {
    //Byte 9 is the newline of line 1, so line 2 starting at 10 belongs to the part [10, 20)
    assertEquals(List.of("0:line-0001"), read(FOUR_LINES, 0, 10));
    assertEquals(List.of("10:line-0002"), read(FOUR_LINES, 10, 10));
  }

  @Test
  public void everyLineBelongsToExactlyOnePart() throws Exception {
    for (int partBytes = 1; partBytes <= FOUR_LINES.length; partBytes++) {
      List<String> lines = new ArrayList<>();
      for (int offset = 0; offset < FOUR_LINES.length; offset += partBytes)
        lines.addAll(read(FOUR_LINES, offset, Math.min(partBytes, FOUR_LINES.length - offset)));
      assertEquals(List.of("0:line-0001", "10:line-0002", "20:line-0003", "30:line-0004"), lines, "part size " + partBytes);
    }
  }

  @Test
  public void carriageReturnIsStrippedAndEmptyLinesSkipped() throws Exception {
    //a\r at 0, \r at 3 and nothing at 5 (both empty), b\r at 6, c at 9
    assertEquals(List.of("0:a", "6:b", "9:c"), read("a\r\n\r\n\nb\r\nc".getBytes(UTF_8), 0, 10));
  }

  @Test
  public void missingFinalNewline() throws Exception {
    byte[] input = "first\nlast".getBytes(UTF_8);
    assertEquals(List.of("0:first", "6:last"), read(input, 0, input.length));
    assertEquals(List.of("6:last"), read(input, 3, input.length - 3));
  }

  @Test
  public void lineLongerThanAPartBelongsToThePartItStartsIn() throws Exception {
    byte[] input = ("x".repeat(100) + "\nshort\n").getBytes(UTF_8);
    assertEquals(List.of("0:" + "x".repeat(100)), read(input, 0, 30));
    assertEquals(List.of(), read(input, 30, 30));
    assertEquals(List.of("101:short"), read(input, 90, 30));
  }

  @Test
  public void gzipBytesInTheFirstPartFail() {
    byte[] gzip = {(byte) 0x1f, (byte) 0x8b, 8, 0, 0, 0, 0, 0, 0, 0};
    RowEncodingException e = assertThrows(RowEncodingException.class, () -> read(gzip, 0, gzip.length));
    assertEquals(Rule.GZIP_BYTES, e.getRule());
  }

  @Test
  public void partSizeOfThePlan() throws Exception {
    //A part size of 16 MiB, as a plan with a smaller ROW_CONVERSION_PART_BYTES has it, over an input of a bit more than two parts
    int partBytes = 16 * 1024 * 1024;
    StringBuilder sb = new StringBuilder();
    int count = 0;
    while (sb.length() < 2 * partBytes + 1000)
      sb.append("{\"id\":\"").append(count++).append("\",\"padding\":\"").append("p".repeat(count % 300)).append("\"}\n");
    byte[] input = sb.toString().getBytes(UTF_8);
    int lines = 0;
    for (long offset = 0; offset < input.length; offset += partBytes)
      lines += read(input, offset, Math.min(partBytes, input.length - offset)).size();
    assertEquals(count, lines);
  }

  private static List<String> read(byte[] input, long offset, long length) throws Exception {
    int start = (int) (offset > 0 ? offset - 1 : 0);
    List<String> lines = new ArrayList<>();
    try (RowPartReader reader = new RowPartReader(new ByteArrayInputStream(input, start, input.length - start), offset, length, true)) {
      while (reader.next())
        lines.add(reader.lineOffset() + ":" + new String(reader.line(), 0, reader.lineLength(), UTF_8));
    }
    return lines;
  }
}

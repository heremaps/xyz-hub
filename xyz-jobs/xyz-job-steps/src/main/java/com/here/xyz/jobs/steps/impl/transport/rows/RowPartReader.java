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

import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.GZIP_BYTES;
import static com.here.xyz.util.db.pg.rows.RowEncodingException.Rule.LINE_TOO_LONG;

import com.here.xyz.util.db.pg.rows.RowEncoder;
import com.here.xyz.util.db.pg.rows.RowEncodingException;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

/**
 * Reads the lines of one part of an input: the lines whose first byte lies in {@code [offset, offset + length)}.
 *
 * <p>The stream must start at {@code offset - 1} for a part after the first, at 0 for the first one, and may go on to the end of
 * the object. If the byte at {@code offset - 1} is a {@code \n}, the first line of the part starts at {@code offset}, otherwise
 * after the next {@code \n}. The reader stops at the first line that starts at or after {@code offset + length}. A line longer
 * than a part belongs to the part it starts in; a part without a line start has no lines. Lines are split at {@code \n}, one
 * trailing {@code \r} is stripped, and empty lines are skipped.</p>
 */
public class RowPartReader implements Closeable {
  private static final int BUFFER_BYTES = 1 << 20;
  private final InputStream in;
  private final long offset;
  private final long end;
  private final boolean checkGzipMagic;
  private final byte[] buffer = new byte[BUFFER_BYTES];
  private int bufferPos;
  private int bufferLimit;
  //The position in the input of buffer[bufferPos]
  private long position;
  private boolean eof;
  private boolean started;
  private byte[] line = new byte[1 << 12];
  private int lineLength;
  private long lineOffset = -1;
  private long lineNumber;

  /**
   * @param checkGzipMagic Whether the first part of an input must not start with the gzip bytes {@code 1f 8b}
   */
  public RowPartReader(InputStream in, long offset, long length, boolean checkGzipMagic) {
    this.in = in;
    this.offset = offset;
    this.end = offset + length;
    this.checkGzipMagic = checkGzipMagic;
    this.position = offset > 0 ? offset - 1 : 0;
  }

  /**
   * Moves to the next non-empty line of the part.
   *
   * @return false if the part has no further line
   * @throws RowEncodingException If the input is gzip bytes, or a line is longer than {@link RowEncoder#MAX_LINE_BYTES}
   */
  public boolean next() throws IOException, RowEncodingException {
    if (!started) {
      started = true;
      if (offset > 0 && !skipToLineStart())
        return false;
      if (offset == 0 && checkGzipMagic && startsWithGzipMagic())
        throw new RowEncodingException(GZIP_BYTES, null);
    }
    while (true) {
      if (position >= end || !fill())
        return false;
      lineOffset = position;
      lineNumber++;
      readLine();
      if (lineLength > 0 && line[lineLength - 1] == '\r')
        lineLength--;
      if (lineLength > 0)
        return true;
    }
  }

  public byte[] line() {
    return line;
  }

  public int lineLength() {
    return lineLength;
  }

  /**
   * @return The position of the current line in the input
   */
  public long lineOffset() {
    return lineOffset;
  }

  /**
   * @return The number of the current line within the part, from 1, empty lines included
   */
  public long lineNumber() {
    return lineNumber;
  }

  @Override
  public void close() throws IOException {
    in.close();
  }

  private boolean skipToLineStart() throws IOException {
    if (!fill())
      return false;
    //The byte before the part decides whether a line starts at the part's offset
    if (buffer[bufferPos] == '\n') {
      consume(1);
      return true;
    }
    while (fill()) {
      int newline = indexOfNewline();
      if (newline >= 0) {
        consume(newline - bufferPos + 1);
        return true;
      }
      consume(bufferLimit - bufferPos);
    }
    return false;
  }

  private boolean startsWithGzipMagic() throws IOException {
    if (!fill())
      return false;
    if (bufferLimit - bufferPos < 2 && !eof) {
      //Move the one byte to the start and read more
      System.arraycopy(buffer, bufferPos, buffer, 0, bufferLimit - bufferPos);
      bufferLimit -= bufferPos;
      bufferPos = 0;
      int n = in.read(buffer, bufferLimit, buffer.length - bufferLimit);
      if (n < 0)
        eof = true;
      else
        bufferLimit += n;
    }
    return bufferLimit - bufferPos >= 2 && (buffer[bufferPos] & 0xFF) == 0x1F && (buffer[bufferPos + 1] & 0xFF) == 0x8B;
  }

  private void readLine() throws IOException, RowEncodingException {
    lineLength = 0;
    while (fill()) {
      int newline = indexOfNewline();
      int chunk = (newline >= 0 ? newline : bufferLimit) - bufferPos;
      append(chunk);
      consume(chunk);
      if (newline >= 0) {
        consume(1);
        return;
      }
    }
  }

  private void append(int chunk) throws RowEncodingException {
    if ((long) lineLength + chunk > RowEncoder.MAX_LINE_BYTES)
      throw new RowEncodingException(LINE_TOO_LONG, null);
    if (lineLength + chunk > line.length)
      line = Arrays.copyOf(line, (int) Math.min(Math.max((long) line.length * 2, lineLength + chunk), RowEncoder.MAX_LINE_BYTES));
    System.arraycopy(buffer, bufferPos, line, lineLength, chunk);
    lineLength += chunk;
  }

  private int indexOfNewline() {
    for (int i = bufferPos; i < bufferLimit; i++)
      if (buffer[i] == '\n')
        return i;
    return -1;
  }

  private void consume(int bytes) {
    bufferPos += bytes;
    position += bytes;
  }

  private boolean fill() throws IOException {
    if (bufferPos < bufferLimit)
      return true;
    if (eof)
      return false;
    bufferPos = 0;
    bufferLimit = 0;
    int n;
    do {
      n = in.read(buffer, 0, buffer.length);
    } while (n == 0);
    if (n < 0) {
      eof = true;
      return false;
    }
    bufferLimit = n;
    return true;
  }
}

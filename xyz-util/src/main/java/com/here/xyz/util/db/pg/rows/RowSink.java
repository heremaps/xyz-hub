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

package com.here.xyz.util.db.pg.rows;

import java.io.IOException;

/**
 * Receives the rows of one row file from the {@link RowEncoder} and counts them. The number of the next row ({@code rowNo}, from 1)
 * is the number of rows received so far plus one.
 */
public abstract class RowSink {
  /**
   * The rows of one file at most: {@code rowNo} must stay below 2^24.
   */
  public static final long MAX_ROWS = (1L << 24) - 1;
  private long rows;
  private long skippedDeleted;
  private long generatedIds;
  private long invalidGeometries;

  protected RowSink() {}

  /**
   * A sink that continues a file of which some rows were written before, so the next row gets the number
   * {@code rowsWrittenBefore + 1}.
   */
  protected RowSink(long rowsWrittenBefore) {
    if (rowsWrittenBefore < 0 || rowsWrittenBefore > MAX_ROWS)
      throw new IllegalArgumentException("The rows written before must be between 0 and " + MAX_ROWS + ".");
    rows = rowsWrittenBefore;
  }

  /**
   * @param row The bytes of the row, its final {@code \n} included
   */
  protected abstract void writeRow(byte[] row, int offset, int length) throws IOException;

  public long rows() {
    return rows;
  }

  public long skippedDeleted() {
    return skippedDeleted;
  }

  public long generatedIds() {
    return generatedIds;
  }

  public long invalidGeometries() {
    return invalidGeometries;
  }

  long nextRowNo() throws RowLimitExceededException {
    if (rows >= MAX_ROWS)
      throw new RowLimitExceededException();
    return rows + 1;
  }

  void accept(byte[] row, int length, boolean generatedId, boolean invalidGeometry) throws IOException {
    writeRow(row, 0, length);
    rows++;
    if (generatedId)
      generatedIds++;
    if (invalidGeometry)
      invalidGeometries++;
  }

  void skipDeleted() {
    skippedDeleted++;
  }
}

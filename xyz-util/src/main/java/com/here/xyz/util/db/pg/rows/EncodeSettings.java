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

/**
 * The settings of one row file of the {@link RowEncoder}.
 *
 * @param retainMetadata Whether createdAt and updatedAt of the input are retained where they are set
 * @param producedAt The epoch milliseconds used as createdAt and updatedAt where they are not retained, one value per import
 * @param entityPerLine Whether a line is one feature or a feature collection whose features are the input features
 * @param fileNo The number of the row file, the upper part of the column {@code i} of its rows
 */
public record EncodeSettings(boolean retainMetadata, long producedAt, EntityPerLine entityPerLine, long fileNo) {
  public static final long MAX_FILE_NO = (1L << 35) - 1;

  public EncodeSettings {
    if (producedAt <= 0)
      throw new IllegalArgumentException("producedAt must be greater than 0.");
    if (entityPerLine == null)
      throw new IllegalArgumentException("entityPerLine is missing.");
    if (fileNo < 1 || fileNo > MAX_FILE_NO)
      throw new IllegalArgumentException("fileNo must be between 1 and " + MAX_FILE_NO + ".");
  }

  public enum EntityPerLine {
    Feature,
    FeatureCollection
  }
}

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
 * A row file would get more than {@link RowSink#MAX_ROWS} rows. This is a limit of the conversion, not a content error: the input
 * meets the row format, but the fixed part of the input it was planned with holds too many features.
 */
public class RowLimitExceededException extends Exception {
  public RowLimitExceededException() {
    super("more than " + RowSink.MAX_ROWS + " rows in one row file");
  }
}

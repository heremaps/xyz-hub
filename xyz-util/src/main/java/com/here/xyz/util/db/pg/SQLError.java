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

package com.here.xyz.util.db.pg;

import java.util.Arrays;

public enum SQLError {
  ILLEGAL_ARGUMENT("XYZ40"),
  FEATURE_EXISTS("XYZ20"),
  FEATURE_NOT_EXISTS("XYZ44"),
  MERGE_CONFLICT_ERROR("XYZ48"),
  VERSION_CONFLICT_ERROR("XYZ49"),
  RETRYABLE_VERSION_CONFLICT("XYZ33"),
  XYZ_EXCEPTION("XYZ50"),
  //Raised by the guard triggers of the empty-space template, see LazySpaceTables
  EMPTY_TEMPLATE_WRITE("XYZ52"),
  //Raised by the prepare of the detached hashed head (XyzSpaceTableHelper#buildPrepareDetachedHashedHeadQuery) if the space
  //table or a detached head holds a row, so the import into an empty layer cannot load it
  IMPORT_TARGET_NOT_EMPTY("XYZ53"),
  //Raised by the statement task of the steps after a load into a hash-partitioned head (perform_statement_task() of the job
  //steps) if the unique index of a leaf cannot be built, because the leaf holds an id more than once
  DUPLICATE_IDS_AFTER_LOAD("XYZ54"),
  DUPLICATE_KEY("23505"),
  UNKNOWN("");

  public final String errorCode;

  SQLError(String errorCode) {
    this.errorCode = errorCode;
  }

  public String getErrorCode() {
    return errorCode;
  }

  public static SQLError fromErrorCode(String errorCode) {
    return Arrays.stream(values()).filter(error -> error.errorCode.equals(errorCode)).findFirst().orElse(UNKNOWN);
  }
}

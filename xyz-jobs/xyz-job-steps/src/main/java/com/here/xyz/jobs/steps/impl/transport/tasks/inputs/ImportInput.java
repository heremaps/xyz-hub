/*
 * Copyright (C) 2017-2025 HERE Europe B.V.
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
package com.here.xyz.jobs.steps.impl.transport.tasks.inputs;

import com.here.xyz.jobs.steps.impl.transport.tasks.TaskPayload;

/**
 * @param expectedRows The rows of the file as its manifest lists them, only for the row format; null for the other formats and for
 *     the task items of a step that ran with a previous version
 */
public record ImportInput(String s3Bucket, String s3Key, String s3Region, long fileByteSize, long targetVersion, Long expectedRows)
        implements TaskPayload {
  public ImportInput(String s3Bucket, String s3Key, String s3Region, long fileByteSize, long targetVersion) {
    this(s3Bucket, s3Key, s3Region, fileByteSize, targetVersion, null);
  }
}

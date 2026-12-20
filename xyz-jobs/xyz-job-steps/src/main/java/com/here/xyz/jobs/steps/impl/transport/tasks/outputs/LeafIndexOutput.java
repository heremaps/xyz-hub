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

package com.here.xyz.jobs.steps.impl.transport.tasks.outputs;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.here.xyz.jobs.steps.impl.transport.tasks.TaskPayload;

/**
 * The progress of the task of a leaf, as perform_statement_task() reports it.
 *
 * @param leaf The name of the leaf
 * @param progress The number of the last committed statement
 * @param total The number of statements of the task
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record LeafIndexOutput(String leaf, LeafIndexProgress progress, int total) implements TaskPayload {

  /**
   * @param endI The number of the last committed statement, starting at 1
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record LeafIndexProgress(long endI) {}
}

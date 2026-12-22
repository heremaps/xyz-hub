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

/**
 * Starts a run of the row conversion worker without waiting for it.
 */
public interface WorkerInvoker {
  /**
   * @param functionArn The worker function to invoke
   * @param payload The serialized {@link RowConversionMarkers.Payload}
   * @throws Exception If the invocation could not be queued; the run was not started then
   */
  void invoke(String functionArn, byte[] payload) throws Exception;
}

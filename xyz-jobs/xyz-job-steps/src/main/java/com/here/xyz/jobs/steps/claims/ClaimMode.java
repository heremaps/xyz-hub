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

package com.here.xyz.jobs.steps.claims;

/**
 * The way a job accesses a resource. See {@link AccessPlan#compatible(Claim, Claim)} for which modes may run concurrently.
 */
public enum ClaimMode {
  /**
   * Reads a fixed version V (for a version range, its end version) of the resource.
   */
  READ_SNAPSHOT,
  /**
   * Reads the current state (HEAD) of the resource, whichever version that is at execution time.
   */
  READ_HEAD,
  /**
   * Writes new versions above H, the HEAD at submit, i.e., the max version of the resource at submit.
   */
  WRITE_ABOVE,
  /**
   * Writes into the resource without a known HEAD at submit, so nothing is known about the versions that get written.
   */
  WRITE,
  /**
   * Changes the resource in a way that is not bound to versions, e.g., it replaces or restructures its table.
   */
  STRUCTURAL;

  /**
   * @return The mode with the provided name, or null for null or an unknown value
   */
  public static ClaimMode of(String value) {
    if (value == null)
      return null;

    try {
      return valueOf(value.toUpperCase());
    }
    catch (IllegalArgumentException e) {
      return null;
    }
  }
}

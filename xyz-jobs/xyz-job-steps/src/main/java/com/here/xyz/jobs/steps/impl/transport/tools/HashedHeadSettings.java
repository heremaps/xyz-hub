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

package com.here.xyz.jobs.steps.impl.transport.tools;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.StepException;
import java.util.regex.Pattern;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * The step settings of the index builds of a hash-partitioned head. The import checks them before its load and the index step
 * before its builds, both in the same step Lambda, so they see the same values.
 */
public final class HashedHeadSettings {
  private static final Logger logger = LogManager.getLogger();
  public static final String LEAF_MAINTENANCE_WORK_MEM_SETTING = "HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM";
  /**
   * The value of maintenance_work_mem of a leaf build if the setting is unset, the value the index builds of a hash-partitioned head
   * were measured with.
   */
  public static final String DEFAULT_LEAF_MAINTENANCE_WORK_MEM = "1GB";
  //The value is embedded into the text of the build's query, so it must be a plain amount with a unit
  private static final Pattern VALID_MAINTENANCE_WORK_MEM = Pattern.compile("[1-9][0-9]*(kB|MB|GB)");

  private HashedHeadSettings() {}

  /**
   * @return The configured value of maintenance_work_mem of a leaf build, or {@link #DEFAULT_LEAF_MAINTENANCE_WORK_MEM} if the
   *     setting is null or blank. Not checked, see {@link #checkLeafMaintenanceWorkMem(String, boolean)}.
   */
  public static String leafMaintenanceWorkMem() {
    String value = Config.instance == null ? null : Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM;
    return value == null || value.isBlank() ? DEFAULT_LEAF_MAINTENANCE_WORK_MEM : value;
  }

  /**
   * @return Whether the value is a positive integer with the unit kB, MB or GB
   */
  public static boolean isValidLeafMaintenanceWorkMem(String value) {
    return value != null && VALID_MAINTENANCE_WORK_MEM.matcher(value).matches();
  }

  /**
   * Fails with a StepException that carries the given retryable flag if the value is not valid, see
   * {@link #isValidLeafMaintenanceWorkMem(String)}.
   */
  public static void checkLeafMaintenanceWorkMem(String value, boolean retryable) {
    if (isValidLeafMaintenanceWorkMem(value))
      return;
    logger.error("Invalid value of the setting {}: \"{}\"", LEAF_MAINTENANCE_WORK_MEM_SETTING, value);
    throw new StepException("Invalid " + LEAF_MAINTENANCE_WORK_MEM_SETTING + " \"" + value
        + "\", expected a positive integer with the unit kB, MB or GB").withRetryable(retryable);
  }
}

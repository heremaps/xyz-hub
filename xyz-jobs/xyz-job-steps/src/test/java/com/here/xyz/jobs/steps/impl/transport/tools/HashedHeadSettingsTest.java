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

import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.checkLeafMaintenanceWorkMem;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.isValidLeafMaintenanceWorkMem;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.leafMaintenanceWorkMem;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.StepException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HashedHeadSettingsTest {
  private String previousValue;

  @BeforeEach
  void saveSetting() {
    if (Config.instance == null)
      new Config();
    previousValue = Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM;
  }

  @AfterEach
  void restoreSetting() {
    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = previousValue;
  }

  @Test
  void leafMaintenanceWorkMemDefaultsTo1GB() {
    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = null;
    assertEquals("1GB", leafMaintenanceWorkMem());
    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = " ";
    assertEquals("1GB", leafMaintenanceWorkMem());
    Config.instance.HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM = "512MB";
    assertEquals("512MB", leafMaintenanceWorkMem());
  }

  @ParameterizedTest
  @ValueSource(strings = {"1GB; DROP", "0GB", "1 GB", "1TB", "1gb", "GB"})
  void rejectsAnInvalidValue(String value) {
    assertFalse(isValidLeafMaintenanceWorkMem(value));
  }

  @ParameterizedTest
  @ValueSource(strings = {"512MB", "2GB", "65536kB"})
  void acceptsAValidValue(String value) {
    assertTrue(isValidLeafMaintenanceWorkMem(value));
  }

  @Test
  void checkFailsWithTheGivenRetryableFlag() {
    for (boolean retryable : new boolean[]{true, false}) {
      StepException e = assertThrows(StepException.class, () -> checkLeafMaintenanceWorkMem("1TB", retryable));
      assertEquals(retryable, e.isRetryable());
      assertTrue(e.getMessage().contains("HASHED_HEAD_LEAF_MAINTENANCE_WORK_MEM"), e.getMessage());
    }
    assertDoesNotThrow(() -> checkLeafMaintenanceWorkMem("1GB", false));
  }
}

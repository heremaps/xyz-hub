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

package com.here.xyz.jobs.steps.impl.transport;

import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.emptyLayerConcurrency;
import static com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep.INITIAL_THREAD_COUNT;
import static com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep.THREAD_SCALE_COOLDOWN_TIME;
import static com.here.xyz.jobs.steps.impl.transport.TaskedSpaceBasedStep.rampedThreadCount;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.EmptyLayerConcurrency;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.DoubleSupplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * An import into an empty layer that has requested the raised writer capacity runs with more tasks and without ramp-up, but only once
 * the minimum capacity and the current capacity of its writer have the raised value.
 */
class TaskedSpaceBasedStepConcurrencyTest {
  private static final int DEFAULT_MAX = 25;
  private static final int DEFAULT_INITIAL = INITIAL_THREAD_COUNT;
  private static final DoubleSupplier NOT_TO_BE_READ = () -> {
    fail("The current capacity must not be read");
    return -1;
  };

  /**
   * Creating a step reads the config. Do not rely on another test class in the same JVM having created it.
   */
  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  void unsetSettingsKeepTheDefaults() {
    assertDefaults(emptyLayerConcurrency(true, 128, () -> 200, null, null, null, DEFAULT_MAX, DEFAULT_INITIAL));
    assertDefaults(emptyLayerConcurrency(true, 128, () -> 200, 0, true, 128, DEFAULT_MAX, DEFAULT_INITIAL));
    assertDefaults(emptyLayerConcurrency(true, 128, () -> 200, 64, true, 0, DEFAULT_MAX, DEFAULT_INITIAL));
  }

  @Test
  void leaseWithRaisedMinimumAndCurrentCapacityRunsAllTasksFromTheStart() {
    EmptyLayerConcurrency concurrency = emptyLayerConcurrency(true, 128, () -> 130, 64, true, 128, DEFAULT_MAX, DEFAULT_INITIAL);
    assertTrue(concurrency.writerCapacityReached());
    assertEquals(64, concurrency.maxThreadCount());
    assertEquals(64, concurrency.initialThreadCount());
    assertEquals(64, rampedThreadCount(concurrency.maxThreadCount(), concurrency.initialThreadCount(), 0));
  }

  @Test
  void writerStillScalingKeepsTheDefaultsUntilItHasTheCapacity() {
    AtomicReference<Double> currentUnits = new AtomicReference<>(40d);
    DoubleSupplier writer = currentUnits::get;
    assertDefaults(emptyLayerConcurrency(true, 128, writer, 64, true, 128, DEFAULT_MAX, DEFAULT_INITIAL));

    //The next state check, after the writer has scaled up
    currentUnits.set(128d);
    EmptyLayerConcurrency concurrency = emptyLayerConcurrency(true, 128, writer, 64, true, 128, DEFAULT_MAX, DEFAULT_INITIAL);
    assertEquals(64, concurrency.maxThreadCount());
    //Also after the ramp-up has been running for a while
    assertEquals(64, rampedThreadCount(concurrency.maxThreadCount(), concurrency.initialThreadCount(), 3 * THREAD_SCALE_COOLDOWN_TIME));
  }

  @Test
  void unknownCurrentCapacityKeepsTheDefaults() {
    assertDefaults(emptyLayerConcurrency(true, 128, () -> -1, 64, true, 128, DEFAULT_MAX, DEFAULT_INITIAL));
  }

  @Test
  void importWithoutLeaseKeepsTheDefaults() {
    assertDefaults(emptyLayerConcurrency(false, 128, NOT_TO_BE_READ, 64, true, 128, DEFAULT_MAX, DEFAULT_INITIAL));
  }

  @Test
  void minimumCapacityBelowTheRaisedValueKeepsTheDefaultsWithoutReadingTheCurrentCapacity() {
    assertDefaults(emptyLayerConcurrency(true, 10, NOT_TO_BE_READ, 64, true, 128, DEFAULT_MAX, DEFAULT_INITIAL));
  }

  @Test
  void withRampUpTheTaskCountGrowsFromTheDefaultStart() {
    for (Boolean noRampUp : new Boolean[] {false, null}) {
      EmptyLayerConcurrency concurrency = emptyLayerConcurrency(true, 128, () -> 128, 64, noRampUp, 128, DEFAULT_MAX, DEFAULT_INITIAL);
      assertEquals(64, concurrency.maxThreadCount());
      assertEquals(DEFAULT_INITIAL, concurrency.initialThreadCount());
      assertEquals(3, rampedThreadCount(concurrency.maxThreadCount(), concurrency.initialThreadCount(), 0));
    }
  }

  @Test
  void taskCountIsCappedAt64() {
    EmptyLayerConcurrency concurrency = emptyLayerConcurrency(true, 128, () -> 128, 200, true, 128, DEFAULT_MAX, DEFAULT_INITIAL);
    assertEquals(64, concurrency.maxThreadCount());
    assertEquals(64, concurrency.initialThreadCount());
  }

  @Test
  void rampUpKeepsTodaysValues() {
    assertEquals(3, rampedThreadCount(25, INITIAL_THREAD_COUNT, 0));
    assertEquals(6, rampedThreadCount(25, INITIAL_THREAD_COUNT, 2 * 60 * 1000L));
    assertEquals(25, rampedThreadCount(25, INITIAL_THREAD_COUNT, 16 * 60 * 1000L));
    assertEquals(1, rampedThreadCount(0, INITIAL_THREAD_COUNT, 0));
  }

  @Test
  void importWithoutRequestKeepsTheDefaultsOfTheStep() {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace();
    assertEquals(DEFAULT_MAX, step.getMaxThreadCount());
    assertEquals(DEFAULT_INITIAL, step.getInitialThreadCount());
    assertEquals(DEFAULT_INITIAL, step.getCurrentMaxThreadCount(0));
    //A request without a cluster (e.g., a local database) does not change them
    step.withWriterCapacityRequested(true);
    assertEquals(DEFAULT_MAX, step.getMaxThreadCount());
  }

  private static void assertDefaults(EmptyLayerConcurrency concurrency) {
    assertFalse(concurrency.writerCapacityReached());
    assertEquals(DEFAULT_MAX, concurrency.maxThreadCount());
    assertEquals(DEFAULT_INITIAL, concurrency.initialThreadCount());
  }
}

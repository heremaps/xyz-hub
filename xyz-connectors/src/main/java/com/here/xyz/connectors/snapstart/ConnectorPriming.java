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

package com.here.xyz.connectors.snapstart;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * The SnapStart priming of a connector, run by {@link SnapStartPriming} before Lambda takes the snapshot: it runs the code paths of
 * the connector's first requests, so that the first request after a restore finds their classes loaded, initialized and compiled.
 * <p>
 * An implementation is listed in {@code META-INF/services/com.here.xyz.connectors.snapstart.ConnectorPriming} of the module of its
 * connector and needs a public constructor without arguments. Its steps must not open network connections, call AWS, resolve
 * credentials or DNS names, and must not leave anything behind which would be stale or shared by all execution environments
 * restored from the snapshot: connections, credentials, seeded random generators or time-dependent values (AWS: "Handling uniqueness
 * with Lambda SnapStart").
 */
public abstract class ConnectorPriming {
  private static final Logger logger = LogManager.getLogger(ConnectorPriming.class);

  /**
   * @return The name of the priming in the log
   */
  public abstract String name();

  /**
   * Runs the steps of the priming, each with {@link Steps#run(String, Step)}.
   */
  protected abstract void prime(Steps steps);

  /**
   * Runs the priming and logs its outcome. A failing step is logged, the other steps still run. It never throws.
   */
  public final Result run() {
    long start = System.currentTimeMillis();
    Steps steps = new Steps();
    try {
      prime(steps);
    }
    catch (Exception | LinkageError e) {
      steps.failures.add("prime: " + e);
      logger.warn("The SnapStart priming {} failed", name(), e);
    }
    Result result = new Result(name(), System.currentTimeMillis() - start, steps.stepMillis, steps.failures, steps.features);
    if (result.failures().isEmpty())
      logger.info("SnapStart priming {} took {} ms: {}, {} features read", result.name(), result.millis(), result.stepMillis(),
          result.features());
    else
      logger.warn("SnapStart priming {} took {} ms: {}, {} features read, failed steps: {}", result.name(), result.millis(),
          result.stepMillis(), result.features(), result.failures());
    return result;
  }

  /**
   * The outcome of a priming.
   *
   * @param name The name of the priming
   * @param millis The time of the priming
   * @param stepMillis The time of each step
   * @param failures The steps which failed, with their error
   * @param features The features which the responses of the priming contained
   */
  public record Result(String name, long millis, Map<String, Long> stepMillis, List<String> failures, int features) {}

  /**
   * The steps of a priming.
   */
  public static final class Steps {
    private final Map<String, Long> stepMillis = new LinkedHashMap<>();
    private final List<String> failures = new ArrayList<>();
    private int features;

    private Steps() {}

    /**
     * Runs a step. A failure is logged and recorded, it is not thrown.
     */
    public void run(String name, Step step) {
      long start = System.currentTimeMillis();
      try {
        step.run();
      }
      catch (Exception | LinkageError e) {
        failures.add(name + ": " + e);
        logger.warn("The SnapStart priming step {} failed", name, e);
      }
      finally {
        stepMillis.merge(name, System.currentTimeMillis() - start, Long::sum);
      }
    }

    /**
     * Counts features which a response of the priming contained.
     */
    public void addFeatures(int features) {
      this.features += features;
    }
  }

  @FunctionalInterface
  public interface Step {
    void run() throws Exception;
  }
}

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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Registers the SnapStart priming ({@link SnapStartPriming}) when Lambda initializes the function for a SnapStart snapshot.
 * <p>
 * This class does not use the CRaC API ({@code org.crac}), which only the Lambda jars contain: the Hub, which embeds the connectors,
 * loads it with every connector and never loads {@link SnapStartPriming}.
 */
public final class SnapStart {
  private static final Logger logger = LogManager.getLogger(SnapStart.class);
  /**
   * The environment variable in which Lambda tells how it initializes the function, {@value #SNAP_START} for a SnapStart snapshot
   */
  public static final String INITIALIZATION_TYPE = "AWS_LAMBDA_INITIALIZATION_TYPE";
  public static final String SNAP_START = "snap-start";

  private SnapStart() {}

  /**
   * Whether Lambda initializes the function for a SnapStart snapshot
   *
   * @param initializationType The value of {@value #INITIALIZATION_TYPE}
   */
  public static boolean snapStart(String initializationType) {
    return SNAP_START.equals(initializationType);
  }

  /**
   * Registers the SnapStart priming if {@value #INITIALIZATION_TYPE} is {@value #SNAP_START}, otherwise it does nothing. It never
   * throws.
   */
  public static void registerPriming() {
    if (!snapStart(System.getenv(INITIALIZATION_TYPE)))
      return;
    try {
      SnapStartPriming.register();
    }
    catch (RuntimeException | LinkageError e) {
      logger.warn("Unable to register the SnapStart priming", e);
    }
  }
}

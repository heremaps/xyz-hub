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

import com.here.xyz.connectors.snapstart.ConnectorPriming.Result;
import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.crac.Context;
import org.crac.Core;
import org.crac.Resource;

/**
 * Primes the Lambda function before Lambda SnapStart takes the snapshot of the initialized execution environment: a CRaC
 * {@code beforeCheckpoint} hook, which Lambda runs once per published version, before the snapshot. Without it the snapshot holds a
 * JVM that has run nothing, so the first request after each restore loads and initializes the classes of its code paths and runs
 * them in the interpreter.
 * <p>
 * The hook runs the {@link ConnectorPriming}s of the class path, which it finds with {@link ServiceLoader}: each Lambda jar primes
 * the connectors it contains. A failing priming is logged and never fails the snapshot.
 * <p>
 * {@link SnapStart#registerPriming()} registers it only if Lambda initializes the function for SnapStart. Embedded in the Hub, this
 * class is never loaded.
 */
public final class SnapStartPriming implements Resource {
  private static final Logger logger = LogManager.getLogger(SnapStartPriming.class);
  /**
   * The registered instance: the CRaC context only keeps a weak reference to it
   */
  private static SnapStartPriming registered;

  /**
   * Registers the priming with the global CRaC context, once.
   */
  static synchronized void register() {
    if (registered != null)
      return;
    registered = new SnapStartPriming();
    Core.getGlobalContext().register(registered);
    logger.info("Registered the SnapStart priming");
  }

  @Override
  public void beforeCheckpoint(Context<? extends Resource> context) {
    primeAll();
  }

  @Override
  public void afterRestore(Context<? extends Resource> context) {}

  /**
   * Runs the primings of the class path, one after the other. It never throws.
   *
   * @return The outcome of each priming that ran
   */
  public static List<Result> primeAll() {
    List<Result> results = new ArrayList<>();
    List<ServiceLoader.Provider<ConnectorPriming>> primings;
    try {
      primings = ServiceLoader.load(ConnectorPriming.class, SnapStartPriming.class.getClassLoader()).stream().toList();
    }
    catch (Throwable t) {
      //Nothing of the priming may fail the snapshot
      logger.warn("Unable to find the SnapStart primings", t);
      return results;
    }
    if (primings.isEmpty())
      logger.warn("No SnapStart priming found");
    for (ServiceLoader.Provider<ConnectorPriming> priming : primings) {
      try {
        results.add(priming.get().run());
      }
      catch (Throwable t) {
        logger.warn("The SnapStart priming {} failed", priming.type().getName(), t);
      }
    }
    return results;
  }
}

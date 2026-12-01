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

package com.here.xyz.connectors.snapstart.harness;

import java.util.ArrayList;
import java.util.List;

/**
 * A CRaC implementation for {@link SnapStartHarness}, with the methods of {@code jdk.crac.Core} which {@code org.crac} calls when the
 * system property {@code org.crac.Core.Compat} names this package. {@link #checkpointRestore()} runs the hooks of the registered
 * resources like a checkpoint and a restore, without taking a snapshot.
 */
public final class Core {
  private static final List<Resource> resources = new ArrayList<>();
  private static final Context<Resource> globalContext = new Context<>() {
    @Override
    public synchronized void register(Resource resource) {
      resources.add(resource);
    }

    @Override
    public void beforeCheckpoint(Context<? extends Resource> context) throws Exception {
      for (Resource resource : List.copyOf(resources))
        resource.beforeCheckpoint(this);
    }

    @Override
    public void afterRestore(Context<? extends Resource> context) throws Exception {
      for (Resource resource : List.copyOf(resources))
        resource.afterRestore(this);
    }
  };

  private Core() {}

  public static Context<Resource> getGlobalContext() {
    return globalContext;
  }

  public static void checkpointRestore() throws CheckpointException, RestoreException {
    try {
      globalContext.beforeCheckpoint(globalContext);
    }
    catch (Exception e) {
      CheckpointException checkpointException = new CheckpointException();
      checkpointException.addSuppressed(e);
      throw checkpointException;
    }
    try {
      globalContext.afterRestore(globalContext);
    }
    catch (Exception e) {
      RestoreException restoreException = new RestoreException();
      restoreException.addSuppressed(e);
      throw restoreException;
    }
  }

  static int registered() {
    return resources.size();
  }
}

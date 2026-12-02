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

package com.here.xyz.psql;

import com.here.xyz.events.Event;

/**
 * The PSQL connector of the SnapStart priming ({@link PsqlPriming}). It processes events like {@link PSQLXyzConnector}, but on the
 * database of the priming ({@link PrimingJdbc}) instead of the one of the ECPS connector param: it decrypts no ECPS and creates no
 * connection pool. Lazy space tables are off, so that no table of the priming is cached.
 * <p>
 * Lambda's entry point creates the connector of an event from its {@code className} connector param, so this class is public. It
 * only processes events while the priming runs, any other event fails.
 */
public class PrimingConnector extends PSQLXyzConnector {
  /**
   * The database of the running priming, null if no priming runs
   */
  private static volatile PrimingJdbc jdbc;

  static void start(PrimingJdbc database) {
    jdbc = database;
  }

  static void stop() {
    jdbc = null;
  }

  @Override
  protected void initialize(Event event) {
    PrimingJdbc database = jdbc;
    if (database == null)
      throw new IllegalStateException("The connector of the SnapStart priming only runs during the priming");
    dbSettings = database.settings();
    dataSourceProvider = database.provider();
  }

  @Override
  protected boolean lazyTablesSupported() {
    return false;
  }
}

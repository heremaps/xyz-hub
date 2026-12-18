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

package com.here.xyz.jobs.steps.impl;

import static com.here.xyz.jobs.steps.impl.CreateIndex.withMaintenanceWorkers;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import org.junit.jupiter.api.Test;

public class CreateIndexMaintenanceWorkersTest {
  private static final String SETTING = "max_parallel_maintenance_workers";

  private static SQLQuery systemIndexQuery() {
    return IndexHelper.buildSpaceTableIndexQuery("public", "tbl", SystemIndex.VIZ);
  }

  //Built as CreateIndex builds the query of an on-demand index
  private static SQLQuery onDemandIndexQuery() {
    return new SQLQuery(IndexHelper.buildOnDemandIndexCreationQuery("public", "tbl", "foo", true).toExecutableQueryString());
  }

  //Removes the labels comments with the random query IDs, which differ on every build of a query
  private static String textOf(SQLQuery query) {
    return query.substitute().text().replaceAll("/\\*labels\\(.*?\\)\\*/ ", "");
  }

  @Test
  public void unsetSendsNoSet() {
    SQLQuery query = systemIndexQuery();
    SQLQuery result = withMaintenanceWorkers(query, null);
    assertSame(query, result);
    assertFalse(result.substitute().text().contains(SETTING));
  }

  @Test
  public void negativeSendsNoSet() {
    SQLQuery query = systemIndexQuery();
    assertSame(query, withMaintenanceWorkers(query, -1));
  }

  @Test
  public void systemIndexGetsTheSetFirst() {
    assertEquals("SET LOCAL max_parallel_maintenance_workers = 8;\n" + textOf(systemIndexQuery()),
        textOf(withMaintenanceWorkers(systemIndexQuery(), 8)));
  }

  @Test
  public void onDemandIndexGetsTheSetFirst() {
    assertEquals("SET LOCAL max_parallel_maintenance_workers = 8;\n" + textOf(onDemandIndexQuery()),
        textOf(withMaintenanceWorkers(onDemandIndexQuery(), 8)));
  }

  @Test
  public void zeroIsSent() {
    assertEquals("SET LOCAL max_parallel_maintenance_workers = 0;\n" + textOf(systemIndexQuery()),
        textOf(withMaintenanceWorkers(systemIndexQuery(), 0)));
  }
}

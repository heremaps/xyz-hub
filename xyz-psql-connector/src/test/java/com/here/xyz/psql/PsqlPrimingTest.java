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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.connectors.snapstart.ConnectorPriming.Result;
import com.here.xyz.connectors.snapstart.SnapStartPriming;
import com.here.xyz.events.GetFeaturesByIdEvent;
import com.here.xyz.responses.ErrorResponse;
import com.here.xyz.responses.XyzError;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

public class PsqlPrimingTest {

  @Test
  public void primingRunsAllStepsWithoutADatabase() {
    DataSourceProvider defaultProvider = DataSourceProvider.getDefaultProvider();
    PsqlPriming priming = new PsqlPriming();
    Result result = priming.run();

    assertTrue(result.failures().isEmpty(), () -> "Failed steps: " + result.failures());
    assertEquals(List.of("events", "jdbc driver", "pool classes", "gzip", "cleanup"), List.copyOf(result.stepMillis().keySet()));
    assertTrue(result.features() > 0);

    //The SQL of the reads and writes was built and handed to the JDBC objects of the priming
    Set<String> sql = priming.jdbc().sql();
    assertTrue(sql.stream().anyMatch(text -> text.contains("ST_Intersects")), () -> "SQL: " + sql);
    assertTrue(sql.stream().anyMatch(text -> text.contains("xyz_simple_upsert")), () -> "SQL: " + sql);
    assertTrue(sql.stream().anyMatch(text -> text.contains("xyz_simple_update")), () -> "SQL: " + sql);
    assertTrue(sql.stream().anyMatch(text -> text.contains("xyz_simple_delete")), () -> "SQL: " + sql);
    assertTrue(sql.stream().anyMatch(text -> text.contains("ST_AsMVT")), () -> "SQL: " + sql);
    //The search needed no index list, so GetIndexList caches nothing for the priming table
    assertFalse(sql.stream().anyMatch(text -> text.contains("xyz_index_list_all_available")));

    //Nothing of the priming is left: no default provider, no cached answer for the priming tables
    assertSame(defaultProvider, DataSourceProvider.getDefaultProvider());
    assertFalse(DatabaseHandler.forgetUniqueTableConstraint(priming.jdbc().settings(), PsqlPriming.SPACE));
  }

  @Test
  public void theSnapStartHookRunsThePsqlPriming() {
    //The CRaC hook of the Lambda jar finds the priming of this module and no other one
    new SnapStartPriming().beforeCheckpoint(null);
    List<Result> results = SnapStartPriming.primeAll();

    assertEquals(List.of("psql"), results.stream().map(Result::name).toList());
    assertTrue(results.get(0).failures().isEmpty(), () -> "Failed steps: " + results.get(0).failures());
  }

  @Test
  public void thePrimingConnectorOnlyRunsDuringThePriming() throws Exception {
    GetFeaturesByIdEvent event = new GetFeaturesByIdEvent().withIds(List.of("a"));
    event.setConnectorParams(Map.of("connectorId", "test", "className", PrimingConnector.class.getName()));
    event.setStreamId("test");
    event.setSpace(PsqlPriming.SPACE);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new PSQLXyzConnector().handleRequest(new ByteArrayInputStream(event.serialize().getBytes(UTF_8)), out,
        new SimulatedContext("test", Map.of()));

    ErrorResponse response = XyzSerializable.deserialize(out.toByteArray());
    assertEquals(XyzError.EXCEPTION, response.getError());
  }
}

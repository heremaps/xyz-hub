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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.here.xyz.XyzSerializable;
import com.here.xyz.events.GetFeaturesByBBoxEvent;
import com.here.xyz.events.ModifyFeaturesEvent;
import com.here.xyz.events.PropertiesQuery;
import com.here.xyz.events.PropertyQuery;
import com.here.xyz.events.PropertyQuery.QueryOperation;
import com.here.xyz.events.PropertyQueryList;
import com.here.xyz.models.geojson.WebMercatorTile;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.models.geojson.implementation.Properties;
import com.here.xyz.models.geojson.implementation.XyzNamespace;
import com.here.xyz.util.Random;
import com.here.xyz.util.db.SQLQuery;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Property filters in quadbin clustering requests. The counts of a tile are estimated with a statement that is built from the filter
 * and which the database runs as dynamic SQL (EXPLAIN). The values of the filter must only ever be data in that statement.
 */
public class PSQLClusteringQuadbinFilterIT extends PSQLAbstractIT {
  private static final String SPACE = PSQLClusteringQuadbinFilterIT.class.getSimpleName().toLowerCase() + "_" + Random.randomAlpha(5)
      .toLowerCase();
  //Created by the injection attempts. It must never exist.
  private static final String CANARY_TABLE = "canary_" + Random.randomAlpha(8).toLowerCase();

  @BeforeAll
  public static void createFixture() throws Exception {
    invokeCreateTestSpace(defaultTestConnectorParams, SPACE);
    assertNotNull(invokeLambda(new ModifyFeaturesEvent()
        .withConnectorParams(defaultTestConnectorParams)
        .withSpace(SPACE)
        .withTransaction(true)
        //The handler modifies the list
        .withInsertFeatures(new ArrayList<>(List.of(
            point("f1", "type1"),
            point("f2", "type1"),
            point("f3", "type2"),
            //The quote must be handled as data in every case
            point("it's", "type1"))))));
  }

  @AfterAll
  public static void deleteSpace() throws Exception {
    invokeDeleteTestSpace(defaultTestConnectorParams, SPACE, null);
    new SQLQuery("DROP TABLE IF EXISTS ${canary}").withVariable("canary", CANARY_TABLE).write(LAMBDA.dataSourceProvider);
  }

  private static Feature point(String id, String type) {
    Properties properties = new Properties().withXyzNamespace(new XyzNamespace());
    properties.put("type", type);
    return new Feature()
        .withId(id)
        .withGeometry(new Point().withCoordinates(new PointCoordinates(8.5131, 50.2141)))
        .withProperties(properties);
  }

  private static GetFeaturesByBBoxEvent quadbinEvent(String countMode) {
    Map<String, Object> clusteringParams = new HashMap<>();
    if (countMode != null)
      clusteringParams.put("countmode", countMode);
    GetFeaturesByBBoxEvent event = new GetFeaturesByBBoxEvent();
    event.setBbox(WebMercatorTile.forWeb(7, 67, 43).getBBox(false));
    event.setClusteringType("quadbin");
    event.setClusteringParams(clusteringParams);
    event.setConnectorParams(defaultTestConnectorParams);
    event.setSpace(SPACE);
    return event;
  }

  /**
   * Sets a filter on the event that did not pass the sanitizing of {@link PropertyQuery}, which strips quotes and brackets from all keys
   * and values while a request is deserialized. The connector must not rely on that when it builds SQL.
   */
  private static void setRawFilter(GetFeaturesByBBoxEvent event, String key, Object value) throws Exception {
    PropertyQuery propertyQuery = new PropertyQuery().withOperation(QueryOperation.EQUALS);
    setField(propertyQuery, "key", key);
    setField(propertyQuery, "values", new ArrayList<>(List.of(value)));
    PropertyQueryList conjunctions = new PropertyQueryList();
    conjunctions.add(propertyQuery);
    PropertiesQuery propertiesQuery = new PropertiesQuery();
    propertiesQuery.add(conjunctions);
    event.setPropertiesQuery(propertiesQuery);
  }

  private static void setField(Object target, String fieldName, Object value) throws Exception {
    Field field = target.getClass().getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(target, value);
  }

  private static long totalCount(FeatureCollection response) throws Exception {
    assertNotNull(response);
    return response.getFeatures().stream()
        .mapToLong(feature -> ((Number) feature.getProperties().get("count")).longValue())
        .sum();
  }

  /**
   * The mode "estimated" returns the estimate of the query planner, which is not exact for such a small table. It is only checked that the
   * request succeeded.
   */
  private static void assertCount(String countMode, long expectedCount, FeatureCollection response) throws Exception {
    long count = totalCount(response);
    if (!"estimated".equals(countMode))
      assertEquals(expectedCount, count);
  }

  private static boolean canaryExists() throws Exception {
    return new SQLQuery("SELECT to_regclass(#{table}) IS NOT NULL")
        .withNamedParameter("table", CANARY_TABLE)
        .run(LAMBDA.dataSourceProvider, rs -> rs.next() && rs.getBoolean(1));
  }

  @ParameterizedTest
  @ValueSource(strings = {"real", "mixed", "estimated", "bool"})
  public void filteredQuadbinCountsMatchTheData(String countMode) throws Exception {
    GetFeaturesByBBoxEvent event = quadbinEvent(countMode);
    event.setPropertiesQuery(PropertiesQuery.fromString("p.type=type1", "", false));

    FeatureCollection response = XyzSerializable.deserialize(invokeLambda(event));

    //The mode "mixed" counts for real below 100 estimated rows
    assertCount(countMode, "bool".equals(countMode) ? 1 : 3, response);
  }

  @Test
  public void filteredQuadbinWithoutCountModeCountsLikeMixed() throws Exception {
    GetFeaturesByBBoxEvent event = quadbinEvent(null);
    event.setPropertiesQuery(PropertiesQuery.fromString("p.type=type1", "", false));

    assertEquals(3, totalCount(XyzSerializable.deserialize(invokeLambda(event))));
  }

  @ParameterizedTest
  @ValueSource(strings = {"estimated", "mixed"})
  public void filterValuesWithQuotesAreOnlyData(String countMode) throws Exception {
    GetFeaturesByBBoxEvent event = quadbinEvent(countMode);
    setRawFilter(event, "id", "it's");

    //Before the values were bound, the quote ended the literal inside of the EXPLAINed statement and the request failed with a syntax error
    FeatureCollection response = LAMBDA.processGetFeaturesByBBoxEvent(event);

    assertCount(countMode, 1, response);
  }

  @ParameterizedTest
  @ValueSource(strings = {"estimated", "mixed", ""})
  public void injectedStatementsAreNotExecuted(String countMode) throws Exception {
    GetFeaturesByBBoxEvent event = quadbinEvent(countMode.isEmpty() ? null : countMode);
    setRawFilter(event, "id", "x'::TEXT) OR \"hub.common\".require('jsonpath_rfc9535(); CREATE TABLE " + CANARY_TABLE
        + "(a int); --') IS NULL --");

    //No match, but also no error: the whole text is the value of the filter
    FeatureCollection response = LAMBDA.processGetFeaturesByBBoxEvent(event);

    assertCount(countMode.isEmpty() ? "mixed" : countMode, 0, response);
    assertFalse(canaryExists(), "The statement inside of the filter value was executed");
  }

  @Test
  public void keySegmentsWithQuotesAreOnlyData() throws Exception {
    GetFeaturesByBBoxEvent event = quadbinEvent("mixed");
    setRawFilter(event, "properties.a'b", "x");

    //The quote of the key must be handled as data. It would end the literal inside of the EXPLAINed statement otherwise.
    assertEquals(0, totalCount(LAMBDA.processGetFeaturesByBBoxEvent(event)));
  }
}

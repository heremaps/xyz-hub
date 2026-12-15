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

package com.here.xyz.psql.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.events.GetFeaturesByBBoxEvent;
import com.here.xyz.events.PropertiesQuery;
import com.here.xyz.events.PropertyQuery;
import com.here.xyz.events.PropertyQuery.QueryOperation;
import com.here.xyz.events.PropertyQueryList;
import com.here.xyz.events.SearchForFeaturesEvent;
import com.here.xyz.models.geojson.coordinates.BBox;
import com.here.xyz.util.db.SQLQuery;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class GetFeaturesByBBoxClusteredTest {

  private static GetFeaturesByBBoxEvent event(Map<String, Object> clusteringParams) {
    GetFeaturesByBBoxEvent event = new GetFeaturesByBBoxEvent();
    event.setSpace("test-space");
    event.setConnectorParams(Map.of("connectorId", "test-connector"));
    event.setBbox(new BBox(12, 51, 15, 54));
    event.setClusteringType("hexbin");
    event.setClusteringParams(clusteringParams);
    return event;
  }

  private static String sql(GetFeaturesByBBoxEvent event) throws Exception {
    GetFeaturesByBBoxClustered<GetFeaturesByBBoxEvent, ?> queryRunner = new GetFeaturesByBBoxClustered<>(event) {
      @Override
      protected String getSchema() {
        return "public";
      }
    };
    return queryRunner.buildQuery(event).substitute().text();
  }

  @Test
  void hexbinWithoutStatisticalProperty() throws Exception {
    assertTrue(sql(event(new HashMap<>())).contains("h3"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void hexbinWithStatisticalPropertyCanBeSubstituted(boolean pointMode) throws Exception {
    Map<String, Object> params = new HashMap<>(Map.of("property", "a.b", "absoluteResolution", 9));
    if (pointMode)
      params.put("pointmode", true);
    String sql = sql(event(params));
    assertTrue(sql.contains("jsonb_set('{}'::jsonb, "), sql);
    assertTrue(sql.contains("(jsondata#>> "), sql);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void hexbinUsesTheH3Extension(boolean pointMode) throws Exception {
    Map<String, Object> params = new HashMap<>(Map.of("absoluteResolution", 9));
    if (pointMode)
      params.put("pointmode", true);
    String sql = sql(event(params));
    for (String expected : new String[]{"h3_ext.h3_cell_to_boundary_geometry(cc.h3)", "h3_ext.h3_cell_to_geometry(cc.h3)",
        "h3_ext.h3_is_pentagon(cc.h3)", "h3_ext.h3_get_hexagon_edge_length_avg(", "xyz_h3_cover(", "OPERATOR(h3_ext.@)",
        "xyz_h3_buffered_bbox("})
      assertTrue(sql.contains(expected), expected + " missing in: " + sql);
    //No Polygon typmod (a cell split at the antimeridian is a MultiPolygon), no centroid of the boundary, no functions of the port,
    //no inline buffered envelope (it wraps around at the antimeridian)
    for (String unexpected : new String[]{"::geometry(Polygon", "bit(64)", "h3togeoboundarydeg", "coveringDeg", "edgeLengthM",
        "h3ToGeoDeg", "st_centroid(geo)", "st_envelope( st_buffer("})
      assertFalse(sql.contains(unexpected), unexpected + " found in: " + sql);
  }

  @Test
  void hexbinBboxAtTheAntimeridianUsesTheSameFilter() throws Exception {
    GetFeaturesByBBoxEvent event = event(new HashMap<>(Map.of("absoluteResolution", 5)));
    event.setBbox(new BBox(179, 0, 180, 2));
    String sql = sql(event);
    //The request bbox is passed unchanged, the split at the antimeridian happens in SQL
    String expected = "xyz_h3_buffered_bbox(179.00000000000000, 0.00000000000000, 180.00000000000000, 2.00000000000000, "
        + "2.5 * h3_ext.h3_get_hexagon_edge_length_avg(5, 'm'))";
    assertTrue(sql.contains(expected), expected + " missing in: " + sql);
  }

  private static GetFeaturesByBBoxEvent quadbinEvent(String countMode, String propertiesQuery) {
    Map<String, Object> params = new HashMap<>();
    if (countMode != null)
      params.put("countmode", countMode);
    GetFeaturesByBBoxEvent event = event(params);
    event.setClusteringType("quadbin");
    if (propertiesQuery != null)
      event.setPropertiesQuery(PropertiesQuery.fromString(propertiesQuery, "", false));
    return event;
  }

  private static SQLQuery quadbinQuery(GetFeaturesByBBoxEvent event) throws Exception {
    GetFeaturesByBBoxClustered<GetFeaturesByBBoxEvent, ?> queryRunner = new GetFeaturesByBBoxClustered<>(event) {
      @Override
      protected String getSchema() {
        return "public";
      }

      @Override
      protected void checkCanSearchFor(SearchForFeaturesEvent event) {
        //The index check needs a database, the integration tests cover it
      }
    };
    return queryRunner.buildQuery(event).substitute();
  }

  private static int count(String text, String part) {
    int count = 0;
    for (int i = text.indexOf(part); i != -1; i = text.indexOf(part, i + part.length()))
      count++;
    return count;
  }

  @ParameterizedTest
  @ValueSource(strings = {"estimated", "mixed"})
  void quadbinEstimatesTheFilteredCount(String countMode) throws Exception {
    assertTrue(quadbinQuery(quadbinEvent(countMode, "f.id=a")).text().contains("xyz_count_estimation("));
  }

  @Test
  void quadbinWithoutCountModeIsMixed() throws Exception {
    assertTrue(quadbinQuery(quadbinEvent(null, "f.id=a")).text().contains("xyz_count_estimation("));
  }

  @ParameterizedTest
  @ValueSource(strings = {"real", "bool"})
  void quadbinWithRealCountsDoesNotEstimate(String countMode) throws Exception {
    assertFalse(quadbinQuery(quadbinEvent(countMode, "f.id=a")).text().contains("xyz_count_estimation("));
  }

  @Test
  void quadbinWithoutFilterUsesTheTableEstimation() throws Exception {
    assertFalse(quadbinQuery(quadbinEvent("estimated", null)).text().contains("xyz_count_estimation("));
  }

  /**
   * Builds a filter whose key and value did not pass the sanitizing of {@link PropertyQuery}, which strips quotes and brackets from all
   * keys and values of a request. The connector must not rely on it when it builds SQL.
   */
  private static GetFeaturesByBBoxEvent quadbinEventWithRawFilter(String key, Object value) throws Exception {
    PropertyQuery propertyQuery = new PropertyQuery().withOperation(QueryOperation.EQUALS);
    setField(propertyQuery, "key", key);
    setField(propertyQuery, "values", new ArrayList<>(List.of(value)));
    PropertyQueryList conjunctions = new PropertyQueryList();
    conjunctions.add(propertyQuery);
    PropertiesQuery propertiesQuery = new PropertiesQuery();
    propertiesQuery.add(conjunctions);

    GetFeaturesByBBoxEvent event = quadbinEvent("estimated", null);
    event.setPropertiesQuery(propertiesQuery);
    return event;
  }

  private static void setField(Object target, String fieldName, Object value) throws Exception {
    Field field = target.getClass().getDeclaredField(fieldName);
    field.setAccessible(true);
    field.set(target, value);
  }

  private static String withoutLabels(String sql) {
    return sql.replaceAll("/\\*labels\\(.*?\\)\\*/ ", "");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "x'::TEXT) OR require('SELECT 1') IS NULL --",
      "x'||(select 1)||'",
      "a?b",
      "a\\'b",
      "$a$b"})
  void quadbinEstimationBindsFilterValues(String value) throws Exception {
    SQLQuery query = quadbinQuery(quadbinEventWithRawFilter("id", value));
    String text = query.text();

    //The request value must never become part of the SQL text, only a bound parameter
    assertFalse(text.contains("require("), text);
    assertFalse(text.contains("(select 1)"), text);
    assertFalse(text.contains("$a$b"), text);
    assertTrue(query.parameters().contains(value), "The raw value must be bound unchanged: " + query.parameters());

    //The estimation quotes its one bound value on the server. The real count paths of the outer query bind it directly.
    assertEquals(1, count(text, "quote_nullable("), text);
    //Every placeholder has a parameter, also if the value contains a question mark
    assertEquals(count(text, "?"), query.parameters().size(), text);
  }

  @Test
  void quadbinEstimationBindsKeySegments() throws Exception {
    SQLQuery query = quadbinQuery(quadbinEventWithRawFilter("properties.a'b", 1));
    assertFalse(query.text().contains("a'b"), query.text());
    assertFalse(query.text().contains("a''b"), query.text());
    assertTrue(query.parameters().contains("a'b"), String.valueOf(query.parameters()));
  }

  @Test
  void quadbinEstimationKeepsTheStructureOfBenignFilters() throws Exception {
    String benign = withoutLabels(quadbinQuery(quadbinEventWithRawFilter("properties.type", "type1")).text()),
        hostile = withoutLabels(quadbinQuery(quadbinEventWithRawFilter("properties.type", "ty'pe1')--")).text());
    assertEquals(benign, hostile);
  }
}

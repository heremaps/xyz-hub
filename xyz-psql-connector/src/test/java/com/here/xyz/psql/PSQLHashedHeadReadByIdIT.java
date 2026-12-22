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

import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static com.here.xyz.util.Random.randomAlpha;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_SUFFIX;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.here.xyz.events.GetFeaturesByIdEvent;
import com.here.xyz.events.LoadFeaturesEvent;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.hub.Space;
import com.here.xyz.psql.query.GetFeatureIds;
import com.here.xyz.psql.query.GetFeaturesById;
import com.here.xyz.psql.query.LoadFeatures;
import com.here.xyz.psql.query.helpers.FetchExistingIds;
import com.here.xyz.psql.query.helpers.FetchExistingIds.FetchIdsInput;
import com.here.xyz.psql.query.helpers.HashLeafIdGroups;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The read by ids on a space whose head is hash-partitioned by id (the fixture of {@link XyzSpaceTableHelper}), next to a space with
 * today's single head and the same rows: the ids are grouped by leaf, each leaf is probed only with its own ids, and the reads
 * return what they return on the single head.
 */
public class PSQLHashedHeadReadByIdIT extends PSQLAbstractIT {
  private static final String SCHEMA = "public";
  private static final String PREFIX = "psqlhashedheadreadbyidit_" + randomAlpha(5).toLowerCase(Locale.ROOT);
  private static final String SINGLE = PREFIX + "_s";
  private static final String HASHED = PREFIX + "_h";
  private static final String EXTENSION_OF_SINGLE = PREFIX + "_es";
  private static final String EXTENSION_OF_HASHED = PREFIX + "_eh";
  private static final int ROWS = 2_000;
  //90 present ids spread over the rows, and 10 missing ones
  private static final List<String> PRESENT = IntStream.range(0, 90).mapToObj(i -> "f" + (1 + 22 * i)).toList();
  private static final List<String> IDS = Stream.concat(PRESENT.stream(), IntStream.range(0, 10).mapToObj(i -> "missing" + i)).toList();
  //In the extensions: overrides and hidden base features among the present ids, and features of the extension only
  private static final List<String> OVERRIDDEN = PRESENT.subList(0, 20);
  private static final List<String> HIDDEN = PRESENT.subList(20, 30);
  private static final List<String> EXTENSION_ONLY = IntStream.range(0, 5).mapToObj(i -> "x" + i).toList();
  private static final List<String> spaces = new ArrayList<>();

  @BeforeAll
  public static void setup() throws Exception {
    createSpace(SINGLE, false);
    createSpace(HASHED, true);
    for (String table : List.of(SINGLE, HASHED))
      insertRows(table, 1, ROWS);
    for (String extension : List.of(createSpace(EXTENSION_OF_SINGLE, false), createSpace(EXTENSION_OF_HASHED, true))) {
      insertExtensionRows(extension, OVERRIDDEN, "U");
      insertExtensionRows(extension, HIDDEN, "H");
      insertExtensionRows(extension, EXTENSION_ONLY, "I");
    }
    execute("ANALYZE " + qualified(SINGLE));
    execute("ANALYZE " + qualified(HASHED));
  }

  @AfterAll
  public static void tearDown() throws Exception {
    for (String space : spaces)
      invokeDeleteTestSpace(defaultTestConnectorParams, space, Map.of(TABLE_NAME, space));
  }

  @Test
  public void idsAreGroupedOnlyOnTheHashedHead() {
    List<List<String>> groups = HashLeafIdGroups.load(LAMBDA.dataSourceProvider, false, SCHEMA, HASHED, IDS);
    assertNotNull(groups);
    assertTrue(groups.size() > 1 && groups.size() <= HASHED_HEAD_LEAF_COUNT, "groups " + groups.size());
    //Each id in exactly one group
    assertEquals(new TreeSet<>(IDS), new TreeSet<>(groups.stream().flatMap(List::stream).toList()));
    assertEquals(IDS.size(), groups.stream().mapToInt(List::size).sum());

    assertNull(HashLeafIdGroups.load(LAMBDA.dataSourceProvider, false, SCHEMA, SINGLE, IDS));
  }

  @Test
  public void readsByIdReturnTheSameIdsOnBothHeads() throws Exception {
    Set<String> expected = new TreeSet<>(PRESENT);
    for (String table : List.of(SINGLE, HASHED)) {
      assertEquals(expected, ids(getFeaturesById(table, params(table))), table);
      assertEquals(expected, new TreeSet<>(run(new GetFeatureIds(byIdEvent(table, params(table)))).getIds()), table);
      assertEquals(expected, ids(run(new LoadFeatures(loadEvent(table)))), table);
      List<String> existing = run(new FetchExistingIds(new FetchIdsInput(table, IDS)));
      assertEquals(expected.size(), existing.size(), table);
      assertEquals(expected, new TreeSet<>(existing), table);
    }
    //Same features, not only the same ids
    assertEquals(properties(getFeaturesById(SINGLE, params(SINGLE))), properties(getFeaturesById(HASHED, params(HASHED))));
  }

  @Test
  public void compositeReadsReturnTheSameFeaturesWithAHashedExtension() throws Exception {
    List<String> ids = Stream.concat(IDS.stream(), EXTENSION_ONLY.stream()).toList();
    Map<String, Map<String, Object>> results = new HashMap<>();
    for (String extension : List.of(EXTENSION_OF_SINGLE, EXTENSION_OF_HASHED)) {
      Map<String, Object> params = Map.of(TABLE_NAME, extension, "extends", Map.of("spaceId", SINGLE, TABLE_NAME, SINGLE));
      results.put(extension, properties(run(new GetFeaturesById(byIdEvent(extension, params).withIds(ids)))));
      Set<String> featureIds = run(new GetFeatureIds(byIdEvent(extension, params).withIds(ids))).getIds();
      assertEquals(results.get(extension).keySet(), new TreeSet<>(featureIds), extension);
    }
    assertNotNull(HashLeafIdGroups.load(LAMBDA.dataSourceProvider, true, SCHEMA, EXTENSION_OF_HASHED, ids));

    Map<String, Object> composite = results.get(EXTENSION_OF_HASHED);
    assertEquals(results.get(EXTENSION_OF_SINGLE), composite);
    Set<String> expected = new TreeSet<>(PRESENT);
    HIDDEN.forEach(expected::remove);
    expected.addAll(EXTENSION_ONLY);
    assertEquals(expected, composite.keySet());
    for (String id : OVERRIDDEN)
      assertEquals("extension", composite.get(id), id);
    assertEquals(PRESENT.get(30).substring(1), String.valueOf(composite.get(PRESENT.get(30))));
  }

  @Test
  public void idsAreNotGroupedOnceTheHeadIsASingleHeadAgain() throws Exception {
    String table = createSpace(PREFIX + "_r", true);
    insertRows(table, 1, 200);
    List<String> ids = IntStream.rangeClosed(1, 50).mapToObj(i -> "f" + i).toList();
    assertNotNull(HashLeafIdGroups.load(LAMBDA.dataSourceProvider, false, SCHEMA, table, ids));

    execute("DROP TABLE " + qualified(table + HEAD_TABLE_SUFFIX));
    execute("CREATE TABLE " + qualified(table + HEAD_TABLE_SUFFIX) + " PARTITION OF " + qualified(table)
        + " FOR VALUES FROM (max_bigint()) TO (MAXVALUE)");
    //Nothing was cached for the hashed head, so the next read sees today's single head
    assertNull(HashLeafIdGroups.load(LAMBDA.dataSourceProvider, false, SCHEMA, table, ids));
  }

  @Test
  public void eachLeafIsProbedOnlyWithItsOwnIds() throws Exception {
    GetFeaturesByIdEvent event = byIdEvent(HASHED, params(HASHED));
    ExposedGetFeaturesById runner = new ExposedGetFeaturesById(event);
    runner.setDataSourceProvider(LAMBDA.dataSourceProvider);
    SQLQuery query = runner.query(event);
    JsonNode plan = explain(query.toExecutableQueryString());

    //Leaf -> the number of ids in the condition of its scan
    Map<String, Integer> idsPerLeafScan = new TreeMap<>();
    List<String> leafScans = new ArrayList<>();
    collectLeafScans(plan, HASHED, leafScans, idsPerLeafScan);
    List<List<String>> groups = HashLeafIdGroups.load(LAMBDA.dataSourceProvider, false, SCHEMA, HASHED, IDS);
    //One arm per group, each scanning one leaf, every leaf at most once
    assertEquals(groups.size(), leafScans.size(), leafScans.toString());
    assertEquals(leafScans.size(), new TreeSet<>(leafScans).size(), leafScans.toString());
    //Each id is looked up once: today's query probes every leaf with all 100 ids
    assertEquals(IDS.size(), idsPerLeafScan.values().stream().mapToInt(Integer::intValue).sum(), idsPerLeafScan.toString());

    ExposedGetFeaturesById single = new ExposedGetFeaturesById(byIdEvent(SINGLE, params(SINGLE)));
    single.setDataSourceProvider(LAMBDA.dataSourceProvider);
    String singleText = single.query(byIdEvent(SINGLE, params(SINGLE))).substitute().text();
    assertFalse(singleText.contains(" UNION ALL "), singleText);
    assertTrue(singleText.contains("id = ANY("), singleText);
  }

  @Test
  public void aGenericPlanOfAnArmRunsOneLeaf() throws Exception {
    List<String> group = HashLeafIdGroups.load(LAMBDA.dataSourceProvider, false, SCHEMA, HASHED, IDS).get(0);
    String parameters = IntStream.rangeClosed(1, group.size()).mapToObj(i -> "$" + i).collect(Collectors.joining(", "));
    String types = group.stream().map(id -> "TEXT").collect(Collectors.joining(", "));
    String values = group.stream().map(id -> "'" + id + "'").collect(Collectors.joining(", "));
    JsonNode plan;
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement()) {
      try {
        statement.execute("SET plan_cache_mode = force_generic_plan");
        statement.execute("PREPARE arm(" + types + ") AS SELECT id FROM " + qualified(HASHED) + " WHERE id IN (" + parameters
            + ") AND next_version = max_bigint()");
        try (ResultSet result = statement.executeQuery("EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE arm(" + values + ")")) {
          result.next();
          plan = new ObjectMapper().readTree(result.getString(1));
        }
      }
      finally {
        statement.execute("DEALLOCATE ALL");
        statement.execute("RESET plan_cache_mode");
      }
    }

    List<String> leafScans = new ArrayList<>();
    collectLeafScans(plan, HASHED, leafScans, new HashMap<>());
    assertEquals(1, leafScans.size(), plan.toString());
    //The other leaves were removed when the execution started
    assertTrue(sum(plan, "Subplans Removed") >= HASHED_HEAD_LEAF_COUNT - 1, plan.toString());
  }

  private static class ExposedGetFeaturesById extends GetFeaturesById {
    ExposedGetFeaturesById(GetFeaturesByIdEvent event) throws Exception {
      super(event);
    }

    SQLQuery query(GetFeaturesByIdEvent event) throws Exception {
      return buildQuery(event);
    }
  }

  private static FeatureCollection getFeaturesById(String table, Map<String, Object> params) throws Exception {
    return run(new GetFeaturesById(byIdEvent(table, params)));
  }

  private static <R> R run(QueryRunner<?, R> runner) throws Exception {
    runner.setDataSourceProvider(LAMBDA.dataSourceProvider);
    return runner.run();
  }

  private static Map<String, Object> params(String table) {
    return Map.of(TABLE_NAME, table);
  }

  private static GetFeaturesByIdEvent byIdEvent(String table, Map<String, Object> params) {
    return new GetFeaturesByIdEvent()
        .withSpace(table)
        .withParams(params)
        .withConnectorParams(defaultTestConnectorParams)
        .withIds(IDS);
  }

  private static LoadFeaturesEvent loadEvent(String table) {
    Map<String, String> idsMap = new LinkedHashMap<>();
    IDS.forEach(id -> idsMap.put(id, null));
    return (LoadFeaturesEvent) new LoadFeaturesEvent()
        .withIdsMap(idsMap)
        .withSpace(table)
        .withParams(params(table))
        .withConnectorParams(defaultTestConnectorParams);
  }

  private static Set<String> ids(FeatureCollection features) throws Exception {
    return features.getFeatures().stream().map(Feature::getId).collect(Collectors.toCollection(TreeSet::new));
  }

  /**
   * @return Feature id -> the value of its property "n" (base rows) or "source" (extension rows)
   */
  private static Map<String, Object> properties(FeatureCollection features) throws Exception {
    Map<String, Object> properties = new TreeMap<>();
    for (Feature feature : features.getFeatures()) {
      Object value = feature.getProperties().get("source");
      properties.put(feature.getId(), value != null ? value : String.valueOf(feature.getProperties().<Object>get("n")));
    }
    return properties;
  }

  /**
   * Collects the scans of the leaves of the table's hashed head and the number of ids in the largest array of each scan's
   * conditions.
   */
  private static void collectLeafScans(JsonNode node, String table, List<String> leafScans, Map<String, Integer> idsPerLeafScan) {
    if (node.isArray())
      node.forEach(child -> collectLeafScans(child, table, leafScans, idsPerLeafScan));
    else if (node.isObject()) {
      JsonNode relation = node.get("Relation Name");
      if (relation != null && relation.asText().startsWith(table + HEAD_TABLE_SUFFIX + HASHED_HEAD_LEAF_SUFFIX)) {
        leafScans.add(relation.asText());
        Matcher array = Pattern.compile("'\\{([^}]*)\\}'").matcher(node.toString());
        int ids = 0;
        while (array.find())
          ids = Math.max(ids, array.group(1).split(",").length);
        idsPerLeafScan.merge(relation.asText(), ids, Integer::sum);
      }
      node.fields().forEachRemaining(field -> collectLeafScans(field.getValue(), table, leafScans, idsPerLeafScan));
    }
  }

  private static int sum(JsonNode node, String field) {
    int sum = 0;
    if (node.isObject() && node.has(field))
      sum += node.get(field).asInt();
    if (node.isContainerNode())
      for (JsonNode child : node)
        sum += sum(child, field);
    return sum;
  }

  private static JsonNode explain(String sql) throws Exception {
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery("EXPLAIN (FORMAT JSON) " + sql)) {
      result.next();
      return new ObjectMapper().readTree(result.getString(1));
    }
  }

  private static String createSpace(String table, boolean hashed) throws Exception {
    spaces.add(table);
    invokeCreateTestSpace(defaultTestConnectorParams, new Space().withId(table), Map.of(TABLE_NAME, table));
    if (hashed)
      for (SQLQuery query : XyzSpaceTableHelper.buildReplaceEmptyHeadWithHashedHeadQueries(SCHEMA, table, HASHED_HEAD_LEAF_COUNT, true))
        execute(query.substitute().text());
    return table;
  }

  private static void insertRows(String table, int from, int to) throws SQLException {
    execute("""
        INSERT INTO %s (id, version, operation, author, jsondata, geo)
          SELECT 'f' || g, 1, 'I', 'test', jsonb_build_object('id', 'f' || g, 'type', 'Feature', 'properties',
              jsonb_build_object('n', g, '@ns:com:here:xyz', jsonb_build_object('createdAt', 0, 'updatedAt', 0))),
            ST_Force3D(ST_SetSRID(ST_MakePoint(random() * 10, random() * 10), 4326))
          FROM generate_series(%d, %d) g
        """.formatted(qualified(table), from, to));
  }

  private static void insertExtensionRows(String table, List<String> ids, String operation) throws SQLException {
    execute("""
        INSERT INTO %s (id, version, operation, author, jsondata, geo)
          SELECT i, 1, '%s', 'test', jsonb_build_object('id', i, 'type', 'Feature', 'properties',
              jsonb_build_object('source', 'extension', '@ns:com:here:xyz', jsonb_build_object('createdAt', 0, 'updatedAt', 0))),
            ST_Force3D(ST_SetSRID(ST_MakePoint(1, 1), 4326))
          FROM unnest(ARRAY[%s]) i
        """.formatted(qualified(table), operation, ids.stream().map(id -> "'" + id + "'").collect(Collectors.joining(", "))));
  }

  private static String qualified(String table) {
    return "\"" + SCHEMA + "\".\"" + table + "\"";
  }

  private static void execute(String sql) throws SQLException {
    try (Connection connection = LAMBDA.dataSourceProvider.getWriter().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }
}

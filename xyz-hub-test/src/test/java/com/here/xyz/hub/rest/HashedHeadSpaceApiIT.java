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

package com.here.xyz.hub.rest;

import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.buildReplaceEmptyHeadWithHashedHeadQueries;
import static com.here.xyz.util.service.BaseHttpServerVerticle.HeaderValues.APPLICATION_GEO_JSON;
import static com.here.xyz.util.service.BaseHttpServerVerticle.HeaderValues.APPLICATION_JSON;
import static io.netty.handler.codec.http.HttpResponseStatus.BAD_REQUEST;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.NO_CONTENT;
import static io.netty.handler.codec.http.HttpResponseStatus.OK;
import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.here.xyz.util.db.SQLQuery;
import io.restassured.response.ValidatableResponse;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * REST reads, writes, statistics and storage reporting of spaces whose head partition is hash-partitioned by id into
 * {@link com.here.xyz.util.db.pg.XyzSpaceTableHelper#HASHED_HEAD_LEAF_COUNT} leaves, the head layout of new layers.
 * Each space is materialized by a first write, emptied and given a hashed head over JDBC. The per-feature behavior is covered
 * once here; the per-class REST suites cover it in depth on today's heads. The big space has more rows than the thresholds the
 * statistics and the search guard switch at (10,000), which no other REST suite reaches.
 */
public class HashedHeadSpaceApiIT extends TestSpaceWithFeature {

  private static final String DB_URL = System.getenv().getOrDefault("STORAGE_DB_URL", "jdbc:postgresql://localhost/postgres");
  private static final String DB_USER = System.getenv().getOrDefault("STORAGE_DB_USER", "postgres");
  private static final String DB_PASSWORD = System.getenv().getOrDefault("STORAGE_DB_PASSWORD", "password");
  //The schema of the local connector psql
  private static final String SCHEMA = "public";
  //The Hub removes the lazyTable flag asynchronously, after the response of the first write
  private static final Duration FLAG_CLEAR_TIMEOUT = Duration.ofSeconds(10);

  private static final String FEATURES_SPACE = "x-hashed-head-features" + TEST_SUFFIX;
  private static final String HISTORY_SPACE = "x-hashed-head-history" + TEST_SUFFIX;
  private static final String BIG_SPACE = "x-hashed-head-big" + TEST_SUFFIX;
  //Features of FEATURES_SPACE, which the read tests count on
  private static final int FEATURE_COUNT = 30;
  //Above the 10,000 rows at which full statistics are estimated and searches on non-indexed properties are rejected
  private static final int BIG_SPACE_ROWS = 20_000;

  @BeforeClass
  public static void setup() throws SQLException {
    for (String spaceId : List.of(FEATURES_SPACE, HISTORY_SPACE, BIG_SPACE))
      removeSpace(spaceId);

    createSpace(FEATURES_SPACE, 1, new JsonObject().put("name", true));
    createSpace(HISTORY_SPACE, 10, null);
    createSpace(BIG_SPACE, 1, null);
    for (String spaceId : List.of(FEATURES_SPACE, HISTORY_SPACE, BIG_SPACE))
      replaceHeadWithHashedHead(spaceId);

    postFeatures(FEATURES_SPACE, IntStream.range(0, FEATURE_COUNT)
        .mapToObj(i -> feature(featureId(i), 8 + i * 0.01, 50 + i * 0.01, new JsonObject().put("name", "n" + i % 3).put("other", i)))
        .toList());
    insertRows(tableName(BIG_SPACE), BIG_SPACE_ROWS);
    //Only the leaves, as autovacuum does: it never analyzes the partitioned head
    for (String leaf : leaves(tableName(BIG_SPACE)))
      execute("ANALYZE " + qualified(leaf));
  }

  @AfterClass
  public static void tearDown() {
    for (String spaceId : List.of(FEATURES_SPACE, HISTORY_SPACE, BIG_SPACE))
      removeSpace(spaceId);
  }

  @Test
  public void featuresAreSpreadOverTheLeaves() throws SQLException {
    assertEquals(HASHED_HEAD_LEAF_COUNT, leaves(tableName(FEATURES_SPACE)).size());
    assertTrue(queryInt("SELECT count(DISTINCT tableoid) FROM " + qualified(tableName(FEATURES_SPACE))) > 1);
  }

  @Test
  public void readById() {
    get(FEATURES_SPACE, "/features/" + featureId(5), APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("id", equalTo(featureId(5)))
        .body("properties.other", equalTo(5));
  }

  @Test
  public void readByManyIds() {
    String ids = IntStream.range(0, 20).mapToObj(i -> "id=" + featureId(i)).collect(Collectors.joining("&"));
    get(FEATURES_SPACE, "/features?" + ids + "&id=missing", APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.size()", equalTo(20));
  }

  @Test
  public void readByBBox() {
    get(FEATURES_SPACE, "/bbox?west=7&south=49&east=10&north=51", APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.size()", equalTo(FEATURE_COUNT));
  }

  @Test
  public void readByTile() {
    get(FEATURES_SPACE, "/tile/quadkey/1", APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.size()", equalTo(FEATURE_COUNT));
  }

  @Test
  public void readByBBoxWithHexbinClustering() {
    get(FEATURES_SPACE, "/bbox?west=7&south=49&east=10&north=51&clustering=hexbin", APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.properties.aggregation.qty.sum()", equalTo(FEATURE_COUNT));
  }

  @Test
  public void searchOnAnIndexedProperty() {
    get(FEATURES_SPACE, "/search?p.name=n1", APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.size()", equalTo(FEATURE_COUNT / 3));
  }

  @Test
  public void searchOnANonIndexedPropertyOfASmallSpace() {
    get(FEATURES_SPACE, "/search?p.other=7", APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.size()", equalTo(1))
        .body("features[0].id", equalTo(featureId(7)));
  }

  @Test
  public void iterateWithHandle() {
    int pageSize = FEATURE_COUNT * 2 / 3;
    ValidatableResponse firstPage = get(FEATURES_SPACE, "/iterate?limit=" + pageSize, APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.size()", equalTo(pageSize))
        .body("handle", notNullValue());
    ValidatableResponse lastPage = get(FEATURES_SPACE, "/iterate?limit=" + pageSize + "&handle="
        + firstPage.extract().path("handle"), APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("features.size()", equalTo(FEATURE_COUNT - pageSize))
        .body("handle", nullValue());

    Set<String> ids = new HashSet<>(firstPage.extract().path("features.id"));
    ids.addAll(lastPage.extract().path("features.id"));
    assertEquals(FEATURE_COUNT, ids.size());
  }

  @Test
  public void createUpdatePatchAndDelete() {
    String id = "written";
    postFeatures(FEATURES_SPACE, List.of(feature(id, -60, -40, new JsonObject().put("state", "created"))));
    postFeatures(FEATURES_SPACE, List.of(feature(id, -60, -40, new JsonObject().put("state", "updated"))));
    get(FEATURES_SPACE, "/features/" + id, APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("properties.state", equalTo("updated"));

    given()
        .contentType(APPLICATION_GEO_JSON)
        .accept(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(new JsonObject().put("type", "Feature").put("properties", new JsonObject().put("patched", true)).encode())
        .when()
        .patch(getSpacesPath() + "/" + FEATURES_SPACE + "/features/" + id)
        .then()
        .statusCode(OK.code())
        .body("properties.state", equalTo("updated"))
        .body("properties.patched", equalTo(true));

    deleteFeature(FEATURES_SPACE, id);
    get(FEATURES_SPACE, "/features/" + id, APPLICATION_GEO_JSON).statusCode(NOT_FOUND.code());
  }

  @Test
  public void writesWithHistoryAndChangesets() {
    String id = "versioned";
    long created = postFeatures(HISTORY_SPACE, List.of(feature(id, 1, 1, new JsonObject().put("state", "created"))));
    long updated = postFeatures(HISTORY_SPACE, List.of(feature(id, 1, 1, new JsonObject().put("state", "updated"))));
    given()
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .when()
        .delete(getSpacesPath() + "/" + HISTORY_SPACE + "/features/" + id)
        .then()
        .statusCode(NO_CONTENT.code());

    get(HISTORY_SPACE, "/features/" + id, APPLICATION_GEO_JSON).statusCode(NOT_FOUND.code());
    get(HISTORY_SPACE, "/features/" + id + "?version=" + created, APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("properties.state", equalTo("created"));
    get(HISTORY_SPACE, "/features/" + id + "?version=" + updated, APPLICATION_GEO_JSON)
        .statusCode(OK.code())
        .body("properties.state", equalTo("updated"));

    ValidatableResponse changesets = get(HISTORY_SPACE, "/changesets?startVersion=" + created, APPLICATION_JSON)
        .statusCode(OK.code());
    //The delete is the last write
    int deleted = changesets.extract().path("endVersion");
    changesets
        .body("versions." + created + ".inserted.features.id", equalTo(List.of(id)))
        .body("versions." + updated + ".updated.features.id", equalTo(List.of(id)))
        .body("versions." + deleted + ".deleted.features.id", equalTo(List.of(id)));
  }

  @Test
  public void fastStatisticsOfABigSpace() {
    get(BIG_SPACE, "/statistics?fastMode=true", APPLICATION_JSON)
        .statusCode(OK.code())
        .body("count.value", equalTo(BIG_SPACE_ROWS))
        .body("byteSize.value", greaterThan(0));
  }

  @Test
  public void fullStatisticsOfABigSpace() {
    JsonObject statistics = new JsonObject(get(BIG_SPACE, "/statistics", APPLICATION_JSON)
        .statusCode(OK.code())
        //Estimated from the rows of the leaves: the space is above the threshold of the exact statistics
        .body("count.estimated", equalTo(true))
        .body("byteSize.value", greaterThan(0))
        .extract()
        .asString());
    assertAboutBigSpaceRows("count", statistics.getJsonObject("count").getLong("value"));
    JsonArray properties = statistics.getJsonObject("properties").getJsonArray("value");
    for (String key : List.of("n", "cat"))
      assertAboutBigSpaceRows(key, properties.stream().map(property -> (JsonObject) property)
          .filter(property -> key.equals(property.getString("key"))).findFirst().orElseThrow().getLong("count"));
  }

  @Test
  public void storageReportingOfABigSpace() {
    given()
        .accept(APPLICATION_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ADMIN_STATISTICS))
        .when()
        .get("/admin/statistics/spaces/storage")
        .then()
        .statusCode(OK.code())
        .body("byteSizes." + BIG_SPACE + ".contentBytes.value", greaterThan(0));
  }

  @Test
  public void searchOnANonIndexedPropertyOfABigSpaceIsRejected() {
    get(BIG_SPACE, "/search?p.n=5", APPLICATION_GEO_JSON)
        .statusCode(BAD_REQUEST.code())
        .body("errorMessage", containsString("Search for the provided properties is not supported for this space."));
  }

  private static void assertAboutBigSpaceRows(String what, long count) {
    assertTrue(what + " " + count + " is not within 10% of " + BIG_SPACE_ROWS, Math.abs(count - BIG_SPACE_ROWS) <= BIG_SPACE_ROWS / 10);
  }

  private static void createSpace(String spaceId, int versionsToKeep, JsonObject searchableProperties) {
    JsonObject space = new JsonObject()
        .put("id", spaceId)
        .put("title", "Space with a hashed head")
        .put("storage", new JsonObject().put("id", "psql"))
        .put("versionsToKeep", versionsToKeep);
    if (searchableProperties != null)
      space.put("searchableProperties", searchableProperties);
    given()
        .contentType(APPLICATION_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(space.encode())
        .when()
        .post(getCreateSpacePath(spaceId))
        .then()
        .statusCode(OK.code());
  }

  /**
   * Materializes the table of the space with a first write, empties it and replaces its head by a hashed head.
   */
  private static void replaceHeadWithHashedHead(String spaceId) throws SQLException {
    postFeatures(spaceId, List.of(feature("materialize", 0, 0, new JsonObject())));
    await().atMost(FLAG_CLEAR_TIMEOUT).pollInterval(Duration.ofMillis(200))
        .until(() -> storageParams(spaceId).getValue("lazyTable") == null);
    String table = tableName(spaceId);
    execute("TRUNCATE " + qualified(table));
    for (SQLQuery query : buildReplaceEmptyHeadWithHashedHeadQueries(SCHEMA, table, HASHED_HEAD_LEAF_COUNT, true))
      execute(query.substitute().text());
    assertEquals("p", queryString("SELECT relkind::TEXT FROM pg_class WHERE oid = to_regclass(?)", qualified(table + HEAD_TABLE_SUFFIX)));
  }

  /**
   * Inserts rows of version 1 into the table directly, as an import does.
   */
  private static void insertRows(String table, int count) throws SQLException {
    execute("""
        INSERT INTO %s (id, version, operation, author, jsondata, geo)
          SELECT 'f' || g, 1, 'I', 'test', jsonb_build_object('id', 'f' || g, 'type', 'Feature', 'properties',
              jsonb_build_object('cat', g %% 10, 'n', g, '@ns:com:here:xyz',
                  jsonb_build_object('createdAt', 0, 'updatedAt', 0, 'version', 1))),
            ST_Force3D(ST_SetSRID(ST_MakePoint(g %% 100 * 0.1, g %% 97 * 0.1), 4326))
          FROM generate_series(1, %d) g
        """.formatted(qualified(table), count));
  }

  private static JsonObject feature(String id, double longitude, double latitude, JsonObject properties) {
    return new JsonObject()
        .put("type", "Feature")
        .put("id", id)
        .put("geometry", new JsonObject().put("type", "Point").put("coordinates", new JsonArray().add(longitude).add(latitude)))
        .put("properties", properties);
  }

  private static String featureId(int i) {
    return "f%02d".formatted(i);
  }

  /**
   * @return The version of the write
   */
  private static long postFeatures(String spaceId, List<JsonObject> features) {
    Number version = given()
        .contentType(APPLICATION_GEO_JSON)
        .accept(APPLICATION_GEO_JSON)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .body(new JsonObject().put("type", "FeatureCollection").put("features", new JsonArray(features)).encode())
        .when()
        .post(getSpacesPath() + "/" + spaceId + "/features")
        .then()
        .statusCode(OK.code())
        .extract()
        .path("features[0].properties.'@ns:com:here:xyz'.version");
    return version.longValue();
  }

  private static ValidatableResponse get(String spaceId, String path, String accept) {
    return given()
        .accept(accept)
        .headers(getAuthHeaders(AuthProfile.ACCESS_ALL))
        .when()
        .get(getSpacesPath() + "/" + spaceId + path)
        .then();
  }

  private static JsonObject storageParams(String spaceId) {
    JsonObject space = new JsonObject(get(spaceId, "", APPLICATION_JSON).statusCode(OK.code()).extract().asString());
    return space.getJsonObject("storage").getJsonObject("params", new JsonObject());
  }

  private static String tableName(String spaceId) {
    return storageParams(spaceId).getString("tableName");
  }

  private static List<String> leaves(String table) throws SQLException {
    try (Connection connection = connect(); PreparedStatement stmt = connection.prepareStatement(
        "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass(?) ORDER BY 1")) {
      stmt.setString(1, qualified(table + HEAD_TABLE_SUFFIX));
      try (ResultSet rs = stmt.executeQuery()) {
        List<String> leaves = new ArrayList<>();
        while (rs.next())
          leaves.add(rs.getString(1));
        return leaves;
      }
    }
  }

  private static String qualified(String table) {
    return "\"" + SCHEMA + "\".\"" + table.replace("\"", "\"\"") + "\"";
  }

  /**
   * @return A connection with the script schemas of the Hub on the search path, as the connector's (the fixture calls
   *     max_bigint())
   */
  private static Connection connect() throws SQLException {
    Connection connection = DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
    try (Statement stmt = connection.createStatement()) {
      stmt.execute("SELECT set_config('search_path', concat_ws(', ', 'public', string_agg(quote_ident(nspname), ', ')), false) "
          + "FROM pg_namespace WHERE nspname LIKE 'hub.%'");
    }
    catch (SQLException e) {
      connection.close();
      throw e;
    }
    return connection;
  }

  private static void execute(String sql) throws SQLException {
    try (Connection connection = connect(); Statement stmt = connection.createStatement()) {
      stmt.execute(sql);
    }
  }

  private static int queryInt(String sql) throws SQLException {
    return Integer.parseInt(queryString(sql));
  }

  private static String queryString(String sql, String... values) throws SQLException {
    try (Connection connection = connect(); PreparedStatement stmt = connection.prepareStatement(sql)) {
      for (int i = 0; i < values.length; i++)
        stmt.setString(i + 1, values[i]);
      try (ResultSet rs = stmt.executeQuery()) {
        rs.next();
        return rs.getString(1);
      }
    }
  }
}

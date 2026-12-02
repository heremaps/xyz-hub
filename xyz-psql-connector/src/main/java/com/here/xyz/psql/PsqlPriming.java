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

import static com.here.xyz.events.PropertyQuery.QueryOperation.EQUALS;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.here.xyz.Payload;
import com.here.xyz.XyzSerializable;
import com.here.xyz.connectors.snapstart.ConnectorPriming;
import com.here.xyz.connectors.snapstart.SnapStartPriming;
import com.here.xyz.events.BinaryEvent;
import com.here.xyz.events.Event;
import com.here.xyz.events.GetFeaturesByBBoxEvent;
import com.here.xyz.events.GetFeaturesByGeometryEvent;
import com.here.xyz.events.GetFeaturesByIdEvent;
import com.here.xyz.events.GetFeaturesByTileEvent;
import com.here.xyz.events.GetFeaturesByTileEvent.ResponseType;
import com.here.xyz.events.HealthCheckEvent;
import com.here.xyz.events.IterateFeaturesEvent;
import com.here.xyz.events.LoadFeaturesEvent;
import com.here.xyz.events.ModifyFeaturesEvent;
import com.here.xyz.events.PropertiesQuery;
import com.here.xyz.events.PropertyQuery;
import com.here.xyz.events.PropertyQueryList;
import com.here.xyz.events.SearchForFeaturesEvent;
import com.here.xyz.models.geojson.coordinates.BBox;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.responses.BinaryResponse;
import com.here.xyz.responses.ErrorResponse;
import com.here.xyz.responses.HealthStatus;
import com.here.xyz.responses.XyzError;
import com.here.xyz.responses.XyzResponse;
import com.here.xyz.util.db.datasource.DatabaseSettings;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.postgresql.Driver;
import org.postgresql.core.Encoding;
import org.postgresql.ssl.LibPQFactory;

/**
 * The SnapStart priming of the PSQL connector ({@link ConnectorPriming}, run by {@link SnapStartPriming} before Lambda takes the
 * snapshot). Without it the first request after each restore loads and initializes the classes of event parsing (Jackson, the
 * event classes), the connector, its query runners and SQL building, pgjdbc and the response serialization and runs their code in
 * the interpreter.
 * <p>
 * The priming:
 * <ul>
 *   <li>sends canned events through the Lambda handler, as Lambda does (event parsing, the connector, the response with its ETag):
 *   a health check, bbox, GeoJSON and MVT tile, radius, by-ID, iterate (with a page token), property search and load reads,
 *   transactional and non-transactional feature modifications, a gzipped event and a read of a missing table (error path). The
 *   events name {@link PrimingConnector}, which runs the query runners on {@link PrimingJdbc}: the SQL is built and handed to JDBC
 *   statements in the JVM, which execute nothing;</li>
 *   <li>initializes pgjdbc's driver, its URL and SQL parsing, the classes of its connection and statement path and its SSL factory
 *   (TLS context) without connecting;</li>
 *   <li>loads, without initializing them, the classes of the c3p0 connection pool;</li>
 *   <li>gzips a response.</li>
 * </ul>
 * Deliberately not done before the snapshot, as it would be stale, wrong or shared after a restore: no database connection, no
 * connection pool, no decryption of the ECPS connector param, no access to {@value DatabaseHandler#ECPS_PHRASE}, no AWS call and no
 * DNS resolution. Nothing of the priming is cached for a database of the connector params: the priming settings have their own ID,
 * check no scripts and are not the default data source provider; c3p0's registry, whose initialization registers MBeans and
 * creates the JVM's identity token, is not initialized.
 * <p>
 * Listed in {@code META-INF/services/com.here.xyz.connectors.snapstart.ConnectorPriming}, so it runs only in the Lambda jar, and only
 * if the function is initialized for SnapStart.
 */
public final class PsqlPriming extends ConnectorPriming {
  static final String SPACE = "snapstart-priming";
  private static final String CONNECTOR_ID = "snapstart-priming";
  private static final int ROUNDS = 3;
  private static final double MIN_LON = 8.5, MIN_LAT = 47.3;
  /**
   * The classes of the c3p0 connection pool, which the first request after a restore creates
   */
  private static final List<String> POOL_CLASSES = List.of(
      "com.here.xyz.util.db.datasource.PooledDataSources",
      "com.here.xyz.util.db.datasource.CachedPooledDataSources",
      "com.mchange.v2.c3p0.ComboPooledDataSource",
      "com.mchange.v2.c3p0.AbstractComboPooledDataSource",
      "com.mchange.v2.c3p0.C3P0Registry",
      "com.mchange.v2.c3p0.DriverManagerDataSource",
      "com.mchange.v2.c3p0.WrapperConnectionPoolDataSource",
      "com.mchange.v2.c3p0.PoolBackedDataSource",
      "com.mchange.v2.c3p0.impl.AbstractPoolBackedDataSource",
      "com.mchange.v2.c3p0.impl.C3P0ImplUtils",
      "com.mchange.v2.c3p0.impl.C3P0PooledConnectionPool",
      "com.mchange.v2.c3p0.impl.C3P0PooledConnectionPoolManager",
      "com.mchange.v2.c3p0.impl.NewPooledConnection",
      "com.mchange.v2.c3p0.impl.NewProxyPreparedStatement",
      "com.mchange.v2.c3p0.impl.NewProxyResultSet",
      "com.mchange.v2.resourcepool.BasicResourcePool");
  /**
   * The classes of pgjdbc's connection and statement path. Their initialization has no side effects outside the JVM.
   */
  private static final List<String> DRIVER_CLASSES = List.of(
      "org.postgresql.PGProperty",
      "org.postgresql.core.PGStream",
      "org.postgresql.core.v3.ConnectionFactoryImpl",
      "org.postgresql.core.v3.QueryExecutorImpl",
      "org.postgresql.core.v3.SimpleParameterList",
      "org.postgresql.core.v3.ScramAuthenticator",
      "org.postgresql.jdbc.PgConnection",
      "org.postgresql.jdbc.PgPreparedStatement",
      "org.postgresql.jdbc.PgResultSet",
      "org.postgresql.jdbc.PgArray",
      "org.postgresql.jdbc.TypeInfoCache",
      "org.postgresql.ssl.MakeSSL");

  private PrimingJdbc jdbc;

  @Override
  public String name() {
    return "psql";
  }

  @Override
  protected void prime(Steps steps) {
    jdbc = new PrimingJdbc(settings());
    PrimingConnector.start(jdbc);
    try {
      steps.run("events", () -> {
        for (int round = 0; round < ROUNDS; round++)
          steps.addFeatures(sendEvents());
      });
      steps.run("jdbc driver", this::primeDriver);
      steps.run("pool classes", PsqlPriming::loadPoolClasses);
      steps.run("gzip", () -> Payload.compress(new byte[64 * 1024]));
    }
    finally {
      PrimingConnector.stop();
      steps.run("cleanup", () -> {
        DatabaseHandler.forgetUniqueTableConstraint(jdbc.settings(), SPACE);
        DatabaseHandler.forgetUniqueTableConstraint(jdbc.settings(), PrimingJdbc.MISSING_TABLE);
      });
    }
  }

  /**
   * @return The database of the last priming, for tests
   */
  PrimingJdbc jdbc() {
    return jdbc;
  }

  /**
   * The settings of the priming database: their own ID, no host which exists and no script resource paths, so that no script check
   * runs for them.
   */
  static DatabaseSettings settings() {
    return new DatabaseSettings(CONNECTOR_ID)
        .withHost("snapstart-priming.invalid")
        .withPort(5432)
        .withDb("priming")
        .withSchema("public")
        .withUser("priming")
        .withApplicationName(CONNECTOR_ID);
  }

  /**
   * Sends the events of the priming through the Lambda handler, each once.
   *
   * @return The features which the responses contained
   */
  private static int sendEvents() throws Exception {
    int features = 0;
    expect(invoke(new HealthCheckEvent().withMinResponseTime(0), SPACE), null);
    BBox area = new BBox(MIN_LON, MIN_LAT, MIN_LON + 0.02, MIN_LAT + 0.015);
    features += expect(invoke(new GetFeaturesByBBoxEvent<>().withBbox(area).withLimit(1000), SPACE), null);
    //The bounds of the web mercator tile 16/34319/22950, as the Hub sends them with the tile
    BBox tile = new BBox(8.5198974609375, 47.37231462056693, 8.525390625, 47.376034633497575);
    features += expect(invoke(new GetFeaturesByTileEvent().withLevel(16).withX(34319).withY(22950).withMargin(0)
        .withResponseType(ResponseType.GEO_JSON).withBbox(tile).withLimit(1000), SPACE), null);
    features += expect(invoke(new GetFeaturesByTileEvent().withLevel(16).withX(34319).withY(22950).withMargin(0)
        .withResponseType(ResponseType.MVT).withBbox(tile).withLimit(1000), SPACE), null);
    Point point = new Point().withCoordinates(new PointCoordinates(MIN_LON + 0.004, MIN_LAT + 0.004));
    features += expect(invoke(new GetFeaturesByGeometryEvent().withGeometry(point).withRadius(200), SPACE), null);
    features += expect(invoke(new GetFeaturesByIdEvent().withIds(List.of(PrimingJdbc.FEATURE_ID)), SPACE), null);
    //A limit of 1 returns a page token for the one row of the priming database
    XyzResponse page = invoke(new IterateFeaturesEvent<>().withLimit(1), SPACE);
    features += expect(page, null);
    if (page instanceof FeatureCollection collection && collection.getNextPageToken() != null)
      features += expect(invoke(new IterateFeaturesEvent<>().withLimit(1).withNextPageToken(collection.getNextPageToken()), SPACE),
          null);
    //The id comes first, so that the search needs no index list of the table
    PropertiesQuery query = new PropertiesQuery();
    PropertyQueryList andList = new PropertyQueryList();
    andList.add(new PropertyQuery().withKey("id").withOperation(EQUALS).withValues(new ArrayList<>(List.of(PrimingJdbc.FEATURE_ID))));
    andList.add(new PropertyQuery().withKey("properties.name").withOperation(EQUALS).withValues(new ArrayList<>(List.of("priming"))));
    query.add(andList);
    features += expect(invoke(new SearchForFeaturesEvent<>().withPropertiesQuery(query).withLimit(50), SPACE), null);
    Map<String, String> ids = new HashMap<>();
    ids.put(PrimingJdbc.FEATURE_ID, null);
    features += expect(invoke(new LoadFeaturesEvent().withIdsMap(ids), SPACE), null);
    features += expect(invoke(modification(true), SPACE, Map.of("versionsToKeep", 1)), null);
    features += expect(invoke(modification(false), SPACE, Map.of("versionsToKeep", 10, "includeOldStates", true)), null);
    //A gzipped event, as the Hub sends large events
    Event<?> gzipped = prepare(new GetFeaturesByBBoxEvent<>().withBbox(area).withLimit(1000), SPACE, Map.of());
    features += expect(handle(Payload.compress(gzipped.serialize().getBytes(UTF_8))), null);
    //The error path: a table which does not exist
    expect(invoke(new GetFeaturesByIdEvent().withIds(List.of(PrimingJdbc.FEATURE_ID)), PrimingJdbc.MISSING_TABLE), XyzError.NOT_FOUND);
    return features;
  }

  /**
   * A feature modification: an insert, an upsert of the feature which the priming database has (an update) and a delete. The Hub
   * sends the features with their XYZ namespace.
   */
  private static ModifyFeaturesEvent modification(boolean transaction) throws Exception {
    Map<String, String> deletes = new HashMap<>();
    deletes.put("snapstart-priming-3", null);
    return new ModifyFeaturesEvent()
        .withInsertFeatures(new ArrayList<>(List.of(feature("snapstart-priming-2"))))
        .withUpsertFeatures(new ArrayList<>(List.of(feature(PrimingJdbc.FEATURE_ID))))
        .withDeleteFeatures(deletes)
        .withTransaction(transaction);
  }

  private static Feature feature(String id) throws Exception {
    return XyzSerializable.deserialize("{\"type\":\"Feature\",\"id\":\"" + id + "\",\"geometry\":{\"type\":\"Point\",\"coordinates\":["
        + (MIN_LON + 0.001) + "," + (MIN_LAT + 0.001) + "]},\"properties\":{\"name\":\"priming\",\"@ns:com:here:xyz\":{\"createdAt\":1,"
        + "\"updatedAt\":1}}}", Feature.class);
  }

  /**
   * Initializes pgjdbc's driver, URL and SQL parsing, the classes of its connection path and its SSL factory, without connecting.
   */
  private void primeDriver() throws Exception {
    Properties properties = Driver.parseURL(jdbc.settings().getJdbcUrl(false), null);
    if (properties == null)
      throw new IllegalStateException("pgjdbc does not accept the URL of the priming");
    for (String className : DRIVER_CLASSES)
      Class.forName(className, true, PsqlPriming.class.getClassLoader());
    Encoding.getDatabaseEncoding("UTF8").encode("priming");
    //The SSL factory of the default sslmode "prefer": its TLS context, no connection
    new LibPQFactory(properties);
  }

  /**
   * Loads the classes of the connection pool without initializing them: the initialization of c3p0's registry registers MBeans and
   * creates the identity token of the JVM, which would be the same in all restored execution environments.
   */
  private static void loadPoolClasses() throws ClassNotFoundException {
    for (String className : POOL_CLASSES)
      Class.forName(className, false, PsqlPriming.class.getClassLoader());
  }

  private static <T extends Event<?>> T prepare(T event, String space, Map<String, Object> params) {
    Map<String, Object> connectorParams = new HashMap<>();
    connectorParams.put("connectorId", CONNECTOR_ID);
    connectorParams.put("className", PrimingConnector.class.getName());
    connectorParams.put("mvtSupport", true);
    event.setConnectorParams(connectorParams);
    event.setParams(new HashMap<>(params));
    event.setStreamId(CONNECTOR_ID);
    event.setSpace(space);
    return event;
  }

  private static XyzResponse invoke(Event<?> event, String space) throws Exception {
    return invoke(event, space, Map.of());
  }

  private static XyzResponse invoke(Event<?> event, String space, Map<String, Object> params) throws Exception {
    return handle(prepare(event, space, params).serialize().getBytes(UTF_8));
  }

  /**
   * Sends the event through the Lambda handler, as Lambda does.
   */
  private static XyzResponse handle(byte[] event) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new PSQLXyzConnector().handleRequest(new ByteArrayInputStream(event), out, new SimulatedContext(CONNECTOR_ID, Map.of()));
    byte[] response = out.toByteArray();
    return BinaryEvent.isXyzBinaryPayload(response) ? BinaryResponse.fromByteArray(response) : XyzSerializable.deserialize(response);
  }

  /**
   * @param error The expected error, or null for a successful response
   * @return The features of a feature collection
   */
  private static int expect(XyzResponse response, XyzError error) {
    if (response instanceof ErrorResponse errorResponse) {
      if (errorResponse.getError() == error)
        return 0;
      throw new IllegalStateException("Unexpected error " + errorResponse.getError() + ": " + errorResponse.getErrorMessage());
    }
    if (error != null)
      throw new IllegalStateException("Expected the error " + error + " instead of " + response.getClass().getSimpleName());
    if (response instanceof HealthStatus || response instanceof BinaryResponse)
      return 0;
    if (!(response instanceof FeatureCollection collection))
      throw new IllegalStateException("Unexpected response " + response.getClass().getSimpleName());
    try {
      return collection.getFeatures().size();
    }
    catch (Exception e) {
      throw new IllegalStateException("Unable to read the features of the response", e);
    }
  }
}

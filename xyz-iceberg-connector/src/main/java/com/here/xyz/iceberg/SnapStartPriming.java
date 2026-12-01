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

package com.here.xyz.iceberg;

import static com.here.xyz.events.PropertyQuery.QueryOperation.EQUALS;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

import com.here.xyz.Payload;
import com.here.xyz.XyzSerializable;
import com.here.xyz.events.Event;
import com.here.xyz.events.GetFeaturesByBBoxEvent;
import com.here.xyz.events.GetFeaturesByGeometryEvent;
import com.here.xyz.events.GetFeaturesByTileEvent;
import com.here.xyz.events.GetFeaturesByTileEvent.ResponseType;
import com.here.xyz.events.GetStatisticsEvent;
import com.here.xyz.events.HealthCheckEvent;
import com.here.xyz.events.IterateFeaturesEvent;
import com.here.xyz.events.PropertiesQuery;
import com.here.xyz.events.PropertyQuery;
import com.here.xyz.events.PropertyQueryList;
import com.here.xyz.events.SearchForFeaturesEvent;
import com.here.xyz.models.geojson.coordinates.BBox;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.models.hub.IcebergLocation;
import com.here.xyz.responses.ErrorResponse;
import com.here.xyz.responses.XyzError;
import com.here.xyz.responses.XyzResponse;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.glue.GlueCatalog;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.crac.Context;
import org.crac.Core;
import org.crac.Resource;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.io.WKBWriter;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Primes the Lambda function before Lambda SnapStart takes the snapshot of the initialized execution environment: a CRaC
 * {@code beforeCheckpoint} hook, which Lambda runs once per published version, before the snapshot. Without it the snapshot holds a
 * JVM that has run nothing, so the first request after each restore loads and initializes the classes of event parsing, Iceberg,
 * Parquet, the AWS SDK and GeoTools (with its EPSG database) and runs their code in the interpreter.
 * <p>
 * The priming:
 * <ul>
 *   <li>writes a small table (2 data files, a deletion vector, a tag) into Iceberg's in-memory catalog;</li>
 *   <li>sends canned events through the Lambda handler (event parsing, the connector, the response): a health check, bbox, tile,
 *   radius (GeoTools EPSG init and buffer), property search and iterate reads (with a page token), a gzipped event and an
 *   unsupported event. The reads go through Iceberg's Glue catalog and S3FileIO with {@link PrimingAws} clients, which run the
 *   SDK's request pipeline against an HTTP client in this JVM. Spatial reads run on both paths of the two-step reader (small files
 *   read whole, page ranges), the others on the row-group reader;</li>
 *   <li>builds and closes the Glue and S3 clients of Iceberg's default client factory (Apache HTTP client, TLS context) without a
 *   request;</li>
 *   <li>gzips a response.</li>
 * </ul>
 * Deliberately not done before the snapshot, as it would be stale or shared after a restore: no request to AWS, no credentials
 * resolved, no connection opened and no DNS name resolved. The priming catalogs, their thread pools and caches are closed and the
 * in-memory table is dropped; the catalog of the connector params of the Hub is built by the first request after a restore.
 * <p>
 * {@link IcebergConnector} registers it only if the function is initialized for SnapStart. A failing step is logged and does not
 * fail the snapshot. Embedded in the Hub, this class is never loaded.
 */
final class SnapStartPriming implements Resource {

  private static final Logger logger = LogManager.getLogger(SnapStartPriming.class);
  static final String NAMESPACE = "snapstart_priming";
  static final String TABLE = "features";
  private static final String WAREHOUSE = "s3://snapstart-priming/warehouse";
  private static final String CATALOG_NAME = "snapstart-priming";
  private static final int ROUNDS = 3;
  private static final double MIN_LON = 8.5, MIN_LAT = 47.3;
  private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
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
    prime();
  }

  @Override
  public void afterRestore(Context<? extends Resource> context) {}

  /**
   * The outcome of a priming.
   *
   * @param stepMillis The time of each step
   * @param failures The steps which failed, with their error
   * @param features The features which the reads returned
   */
  record Result(long millis, Map<String, Long> stepMillis, List<String> failures, int features) {}

  /**
   * Runs the priming. It never throws.
   */
  static Result prime() {
    long start = System.currentTimeMillis();
    Map<String, Long> stepMillis = new LinkedHashMap<>();
    List<String> failures = new ArrayList<>();
    int[] features = {0};
    InMemoryCatalog writer = new InMemoryCatalog();
    TableIdentifier identifier = TableIdentifier.of(Namespace.of(NAMESPACE), TABLE);
    Map<String, Object> wholeFiles = connectorParams(CATALOG_NAME, Map.of());
    Map<String, Object> pageRanges = connectorParams(CATALOG_NAME + "-ranges", Map.of("smallFileBytes", 0));
    try {
      step("table", stepMillis, failures, () -> {
        writer.initialize(CATALOG_NAME, Map.of(CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE));
        Table table = writeTable(writer, identifier, 300);
        PrimingAws.TABLES.put(NAMESPACE + "." + TABLE, ((HasTableOperations) table).operations().current().metadataFileLocation());
      });
      IcebergLocation location = new IcebergLocation(NAMESPACE, TABLE, "v1");
      step("events", stepMillis, failures, () -> {
        for (int round = 0; round < ROUNDS; round++) {
          expect(invoke(new HealthCheckEvent(), wholeFiles, null), null);
          features[0] += readEvents(location, wholeFiles, true);
          features[0] += readEvents(location, pageRanges, false);
        }
        //The error response of an unsupported event
        expect(invoke(new GetStatisticsEvent(), wholeFiles, location), XyzError.NOT_IMPLEMENTED);
      });
      step("aws clients", stepMillis, failures, SnapStartPriming::buildDefaultClients);
      step("gzip", stepMillis, failures, () -> Payload.compress(new byte[64 * 1024]));
    }
    finally {
      step("cleanup", stepMillis, failures, () -> {
        IcebergTables.close(IcebergConnectorConfig.from(wholeFiles));
        IcebergTables.close(IcebergConnectorConfig.from(pageRanges));
        PrimingAws.TABLES.remove(NAMESPACE + "." + TABLE);
        if (writer.name() != null && writer.tableExists(identifier))
          writer.dropTable(identifier, true);
        writer.close();
      });
    }
    Result result = new Result(System.currentTimeMillis() - start, stepMillis, failures, features[0]);
    if (failures.isEmpty())
      logger.info("SnapStart priming took {} ms: {}, {} features read", result.millis(), stepMillis, result.features());
    else
      logger.warn("SnapStart priming took {} ms: {}, {} features read, failed steps: {}", result.millis(), stepMillis, result.features(),
          failures);
    return result;
  }

  /**
   * The read events of the priming, each once.
   *
   * @param all Whether to send all events, or only the spatial ones
   * @return The features which the reads returned
   */
  private static int readEvents(IcebergLocation location, Map<String, Object> params, boolean all) throws Exception {
    int features = 0;
    BBox area = new BBox(MIN_LON, MIN_LAT, MIN_LON + 0.02, MIN_LAT + 0.015);
    features += expect(invoke(new GetFeaturesByBBoxEvent<>().withBbox(area), params, location), null);
    features += expect(invoke(new GetFeaturesByTileEvent().withBbox(new BBox(MIN_LON, MIN_LAT, MIN_LON + 0.005, MIN_LAT + 0.005))
        .withMargin(0).withResponseType(ResponseType.GEO_JSON), params, location), null);
    Point point = new Point().withCoordinates(new PointCoordinates(MIN_LON + 0.004, MIN_LAT + 0.004));
    features += expect(invoke(new GetFeaturesByGeometryEvent().withGeometry(point).withRadius(200), params, location), null);
    if (!all)
      return features;
    PropertiesQuery query = new PropertiesQuery();
    PropertyQueryList andList = new PropertyQueryList();
    andList.add(new PropertyQuery().withKey("momType").withOperation(EQUALS).withValues(new ArrayList<>(List.of("Road"))));
    query.add(andList);
    features += expect(invoke(new SearchForFeaturesEvent<>().withPropertiesQuery(query).withLimit(50), params, location), null);
    XyzResponse page = invoke(new IterateFeaturesEvent<>().withLimit(100), params, location);
    features += expect(page, null);
    if (page instanceof FeatureCollection collection && collection.getNextPageToken() != null)
      features += expect(invoke(new IterateFeaturesEvent<>().withLimit(100).withNextPageToken(collection.getNextPageToken()), params,
          location), null);
    //A gzipped event, as the Hub sends large events
    Event<?> gzipped = prepare(new GetFeaturesByBBoxEvent<>().withBbox(area), params, location);
    features += expect(handle(Payload.compress(gzipped.serialize().getBytes(UTF_8))), null);
    return features;
  }

  /**
   * Builds the Glue and S3 clients of Iceberg's default client factory, with its Apache HTTP client, and closes them. It sends no
   * request and resolves no credentials.
   */
  private static void buildDefaultClients() {
    String region = System.getenv("AWS_REGION");
    AwsClientFactory factory = AwsClientFactories.from(Map.of(AwsClientProperties.CLIENT_REGION, region != null ? region : "eu-west-1"));
    try (GlueClient glue = factory.glue(); S3Client s3 = factory.s3()) {
      logger.debug("Built the {} and {} clients", glue.serviceName(), s3.serviceName());
    }
  }

  /**
   * The connector params of a priming catalog: Iceberg's Glue catalog and S3FileIO with the {@link PrimingAws} clients.
   */
  static Map<String, Object> connectorParams(String catalogName, Map<String, Object> overrides) {
    Map<String, Object> params = new HashMap<>();
    params.put("connectorId", CATALOG_NAME);
    params.put("className", IcebergConnector.class.getName());
    params.put("catalogName", catalogName);
    params.put("catalogProperties", Map.of(
        CatalogProperties.CATALOG_IMPL, GlueCatalog.class.getName(),
        CatalogProperties.WAREHOUSE_LOCATION, WAREHOUSE,
        CatalogProperties.FILE_IO_IMPL, S3FileIO.class.getName(),
        AwsProperties.CLIENT_FACTORY, PrimingAws.ClientFactory.class.getName()));
    params.putAll(overrides);
    return params;
  }

  /**
   * Writes a table of points with the columns which the connector reads: 2 data files, a deletion vector of the first one and the
   * tag {@code v1}.
   *
   * @param rows The rows of each data file
   */
  static Table writeTable(Catalog catalog, TableIdentifier identifier, int rows) throws IOException {
    if (catalog instanceof SupportsNamespaces namespaces && !namespaces.namespaceExists(identifier.namespace()))
      namespaces.createNamespace(identifier.namespace());
    Schema schema = new Schema(
        required(1, "id", Types.StringType.get()),
        optional(2, "mom_type", Types.StringType.get()),
        optional(3, "bbox", Types.StructType.of(
            optional(4, "xmin", Types.DoubleType.get()),
            optional(5, "ymin", Types.DoubleType.get()),
            optional(6, "xmax", Types.DoubleType.get()),
            optional(7, "ymax", Types.DoubleType.get()))),
        optional(8, "geometry", Types.BinaryType.get()),
        optional(9, "feature_json", Types.StringType.get()));
    Table table = catalog.buildTable(identifier, schema)
        .withPartitionSpec(PartitionSpec.unpartitioned())
        .withProperties(Map.of(
            "format-version", "3",
            "write.delete.mode", "merge-on-read",
            "write.parquet.compression-codec", "zstd",
            "write.parquet.page-row-limit", "50"))
        .create();
    //The table assigns its own field IDs
    schema = table.schema();
    List<DataFile> dataFiles = new ArrayList<>();
    WKBWriter wkbWriter = new WKBWriter(2);
    for (int file = 0; file < 2; file++) {
      DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(table.locationProvider().newDataLocation(
              "priming-" + file + "-" + UUID.randomUUID() + ".parquet")))
          .schema(schema)
          .createWriterFunc(GenericParquetWriter::create)
          .setAll(table.properties())
          .metricsConfig(MetricsConfig.forTable(table))
          .withSpec(table.spec())
          .overwrite()
          .build();
      try (writer) {
        for (int i = 0; i < rows; i++) {
          String id = "p" + file + "_" + i;
          double lon = MIN_LON + (i % 20) * 0.001 + file * 0.0005, lat = MIN_LAT + (i / 20) * 0.001;
          String momType = i % 2 == 0 ? "Road" : "Building";
          GenericRecord record = GenericRecord.create(schema);
          record.setField("id", id);
          record.setField("mom_type", momType);
          GenericRecord bbox = GenericRecord.create(schema.findField("bbox").type().asStructType());
          bbox.setField("xmin", lon);
          bbox.setField("ymin", lat);
          bbox.setField("xmax", lon);
          bbox.setField("ymax", lat);
          record.setField("bbox", bbox);
          record.setField("geometry", ByteBuffer.wrap(wkbWriter.write(GEOMETRY_FACTORY.createPoint(new Coordinate(lon, lat)))));
          record.setField("feature_json", "{\"type\":\"Feature\",\"id\":\"" + id + "\",\"momType\":\"" + momType
              + "\",\"geometry\":{\"type\":\"Point\",\"coordinates\":[" + lon + "," + lat + "]},\"properties\":{\"name\":\"" + id
              + "\"}}");
          writer.write(record);
        }
      }
      dataFiles.add(writer.toDataFile());
    }
    var append = table.newAppend();
    dataFiles.forEach(append::appendFile);
    append.commit();
    BaseDVFileWriter dvWriter = new BaseDVFileWriter(OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build(),
        path -> null);
    try (dvWriter) {
      dvWriter.delete(dataFiles.get(0).location(), 0, table.spec(), dataFiles.get(0).partition());
      dvWriter.delete(dataFiles.get(0).location(), 1, table.spec(), dataFiles.get(0).partition());
    }
    DeleteWriteResult deletes = dvWriter.result();
    RowDelta delta = table.newRowDelta();
    deletes.deleteFiles().forEach(delta::addDeletes);
    delta.commit();
    table.manageSnapshots().createTag("v1", table.currentSnapshot().snapshotId()).commit();
    return table;
  }

  private static <T extends Event<?>> T prepare(T event, Map<String, Object> params, IcebergLocation location) {
    if (location != null)
      event.setParams(Map.of(IcebergLocation.EVENT_PARAM, Map.of(IcebergLocation.EVENT_PARAM_LOCATION, location.toString())));
    event.setConnectorParams(params);
    event.setStreamId(CATALOG_NAME);
    event.setSpace(CATALOG_NAME);
    return event;
  }

  private static XyzResponse invoke(Event<?> event, Map<String, Object> params, IcebergLocation location) throws Exception {
    return handle(prepare(event, params, location).serialize().getBytes(UTF_8));
  }

  /**
   * Sends the event through the Lambda handler, as Lambda does.
   */
  private static XyzResponse handle(byte[] event) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new IcebergConnector().handleRequest(new ByteArrayInputStream(event), out, new SimulatedContext(CATALOG_NAME, Map.of()));
    return XyzSerializable.deserialize(out.toByteArray());
  }

  /**
   * @param error The expected error, or null for a successful response
   * @return The features of a feature collection
   */
  private static int expect(XyzResponse response, XyzError error) throws Exception {
    if (response instanceof ErrorResponse errorResponse) {
      if (errorResponse.getError() == error)
        return 0;
      throw new IllegalStateException("Unexpected error " + errorResponse.getError() + ": " + errorResponse.getErrorMessage());
    }
    if (error != null)
      throw new IllegalStateException("Expected the error " + error + " instead of " + response.getClass().getSimpleName());
    return response instanceof FeatureCollection collection ? collection.getFeatures().size() : 0;
  }

  @FunctionalInterface
  private interface Step {
    void run() throws Exception;
  }

  private static void step(String name, Map<String, Long> stepMillis, List<String> failures, Step step) {
    long start = System.currentTimeMillis();
    try {
      step.run();
    }
    catch (Exception | LinkageError e) {
      failures.add(name + ": " + e);
      logger.warn("The SnapStart priming step {} failed", name, e);
    }
    finally {
      stepMillis.put(name, System.currentTimeMillis() - start);
    }
  }
}

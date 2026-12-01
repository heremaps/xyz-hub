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

import static java.nio.charset.StandardCharsets.UTF_8;

import com.here.xyz.XyzSerializable;
import com.here.xyz.connectors.snapstart.ConnectorPriming.Result;
import com.here.xyz.connectors.snapstart.SnapStartPriming;
import com.here.xyz.events.Event;
import com.here.xyz.events.GetFeaturesByBBoxEvent;
import com.here.xyz.events.GetFeaturesByGeometryEvent;
import com.here.xyz.models.geojson.coordinates.BBox;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.models.hub.IcebergLocation;
import com.here.xyz.responses.XyzResponse;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.net.URLEncoder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.function.Function;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;

/**
 * Measures the first requests of a fresh JVM with and without the SnapStart priming ({@link IcebergPriming}, through the shared
 * hook {@link SnapStartPriming#primeAll()}), like the first requests after a SnapStart restore of a snapshot without and with the
 * priming (without the restore itself). Run it with the "lambda" jar and the JIT and GC settings of the Lambda java17 runtime:
 * <pre>
 * CP=target/test-classes:target/xyz-iceberg-connector-*-lambda.jar
 * java -cp $CP com.here.xyz.iceberg.SnapStartPrimingHarness setup /tmp/priming-harness
 * java -XX:TieredStopAtLevel=1 -XX:+UseSerialGC -cp $CP com.here.xyz.iceberg.SnapStartPrimingHarness cold /tmp/priming-harness
 * java -XX:TieredStopAtLevel=1 -XX:+UseSerialGC -cp $CP com.here.xyz.iceberg.SnapStartPrimingHarness primed /tmp/priming-harness
 * </pre>
 * {@code setup} writes a table of 2 x 5,000 points and the events in a JVM of its own, so that the measured JVMs neither write a
 * table nor build an event. The measured requests read it like the Lambda function: the event JSON through the handler, the
 * table through Iceberg's Glue catalog and S3FileIO, with the {@link PrimingAws} clients (no network, so the time of the AWS
 * requests and of opening connections is not included), and a catalog configuration of their own. Before the measured requests,
 * both modes load the handler class, as Lambda does when it initializes the function.
 */
public final class SnapStartPrimingHarness {

  private static final String BUCKET = "s3://harness/";
  private static final String NAMESPACE = "harness";
  private static final String TABLE = "features";

  private SnapStartPrimingHarness() {}

  public static void main(String[] args) throws Exception {
    Path dir = Path.of(args[1]);
    switch (args[0]) {
      case "setup" -> setup(dir);
      case "cold" -> measure(dir, false);
      case "primed" -> measure(dir, true);
      default -> throw new IllegalArgumentException("Unknown mode " + args[0]);
    }
    System.exit(0);
  }

  private static void setup(Path dir) throws Exception {
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize(NAMESPACE, Map.of(CatalogProperties.WAREHOUSE_LOCATION, BUCKET + "warehouse"));
    Table table = IcebergPriming.writeTable(catalog, TableIdentifier.of(Namespace.of(NAMESPACE), TABLE), 5_000);
    Files.createDirectories(dir.resolve("objects"));
    Field files = InMemoryFileIO.class.getDeclaredField("IN_MEMORY_FILES");
    files.setAccessible(true);
    for (Map.Entry<?, ?> file : ((Map<?, ?>) files.get(null)).entrySet())
      if (file.getKey().toString().startsWith(BUCKET))
        Files.write(dir.resolve("objects").resolve(URLEncoder.encode(file.getKey().toString(), UTF_8)), (byte[]) file.getValue());
    Files.writeString(dir.resolve("metadata-location"), ((HasTableOperations) table).operations().current().metadataFileLocation());
    IcebergLocation location = new IcebergLocation(NAMESPACE, TABLE, "v1");
    Map<String, Object> params = IcebergPriming.connectorParams(NAMESPACE, Map.of());
    Files.write(dir.resolve("bbox.json"), event(new GetFeaturesByBBoxEvent<>().withBbox(new BBox(8.5, 47.3, 8.51, 47.31)), params,
        location));
    Files.write(dir.resolve("radius.json"), event(new GetFeaturesByGeometryEvent().withGeometry(new Point()
        .withCoordinates(new PointCoordinates(8.505, 47.305))).withRadius(300), params, location));
  }

  private static void measure(Path dir, boolean primed) throws Exception {
    Function<String, byte[]> priming = PrimingAws.objects;
    PrimingAws.objects = location -> {
      if (!location.startsWith(BUCKET))
        return priming.apply(location);
      Path file = dir.resolve("objects").resolve(URLEncoder.encode(location, UTF_8));
      try {
        return Files.exists(file) ? Files.readAllBytes(file) : null;
      }
      catch (Exception e) {
        throw new IllegalStateException(e);
      }
    };
    PrimingAws.TABLES.put(NAMESPACE + "." + TABLE, Files.readString(dir.resolve("metadata-location")));
    byte[] bbox = Files.readAllBytes(dir.resolve("bbox.json")), radius = Files.readAllBytes(dir.resolve("radius.json"));
    //Lambda loads the handler class and creates an instance while it initializes the function, with or without the priming; this
    //also starts Log4j
    new IcebergConnector();

    long primingMs = primed ? SnapStartPriming.primeAll().stream().mapToLong(Result::millis).sum() : 0;
    long start = System.nanoTime();
    byte[] first = handle(bbox);
    long firstBBox = System.nanoTime();
    byte[] firstRadius = handle(radius);
    long radiusDone = System.nanoTime();
    handle(bbox);
    long secondBBox = System.nanoTime();
    System.out.println("priming-harness mode=" + (primed ? "primed" : "cold") + " primingMs=" + primingMs
        + " firstBBoxMs=" + (firstBBox - start) / 1_000_000 + " firstRadiusMs=" + (radiusDone - firstBBox) / 1_000_000
        + " secondBBoxMs=" + (secondBBox - radiusDone) / 1_000_000 + " bboxFeatures=" + features(first) + " radiusFeatures="
        + features(firstRadius));
  }

  private static byte[] event(Event<?> event, Map<String, Object> params, IcebergLocation location) {
    event.setParams(Map.of(IcebergLocation.EVENT_PARAM, Map.of(IcebergLocation.EVENT_PARAM_LOCATION, location.toString())));
    event.setConnectorParams(params);
    event.setStreamId("priming-harness");
    event.setSpace("priming-harness");
    return event.serialize().getBytes(UTF_8);
  }

  private static byte[] handle(byte[] event) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    new IcebergConnector().handleRequest(new ByteArrayInputStream(event), out, new SimulatedContext("priming-harness", Map.of()));
    return out.toByteArray();
  }

  private static int features(byte[] response) throws Exception {
    XyzResponse parsed = XyzSerializable.deserialize(response);
    if (!(parsed instanceof FeatureCollection collection))
      throw new IllegalStateException("Unexpected response " + new String(response, UTF_8));
    return collection.getFeatures().size();
  }
}

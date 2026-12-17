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

import static com.here.xyz.iceberg.TwoStepScanTest.box;
import static com.here.xyz.iceberg.TwoStepScanTest.pointFeature;
import static org.assertj.core.api.Assertions.assertThat;

import com.here.xyz.iceberg.IcebergTables.SnapshotFiles;
import com.here.xyz.iceberg.IcebergTestTables.Layout;
import com.here.xyz.iceberg.RecordingS3Client.Get;
import com.here.xyz.models.hub.IcebergLocation;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.locationtech.jts.geom.Geometry;

/**
 * Counts the S3 GETs per data file of spatial reads of the two-step reader, through Iceberg's S3InputStream (see
 * {@link S3ModelFileIO}), on two fixtures:
 * <ul>
 *   <li>{@code small_files}: 60 data files of 2 to 44 rows (a few tens of KB each), 24 of them with a deletion vector, in two
 *   Puffin files. Like a small, often versioned table (a tag of a sync's overwrite snapshot).</li>
 *   <li>{@code large_file}: one data file of several MB with a deletion vector.</li>
 * </ul>
 * A cold read starts with empty caches (a new catalog configuration), a warm read repeats it. Each read also runs with a wait of
 * {@link #LATENCY_MS} per GET, like the first byte of an S3 GET, so that its time shows the GETs which wait for each other. The
 * results are printed as {@code s3-requests} lines (with the system property {@code s3debug}, also every GET) and compared with
 * the row-group reader.
 */
class S3RequestsTest {

  private static final String NAMESPACE = "s3_requests";
  private static final String SMALL_FILES = "small_files";
  private static final String LARGE_FILE = "large_file";
  private static final int[] ROWS_PER_FILE = {2, 3, 4, 4, 5, 6, 8, 12, 20, 44};
  private static final long LATENCY_MS = 20;
  private static final AtomicInteger CATALOGS = new AtomicInteger();

  @TempDir
  static Path warehouseDir;
  private static String warehouse;
  private static String largeFileTarget;

  @BeforeAll
  static void writeTables() {
    warehouse = warehouseDir.toUri().toString();
    Catalog catalog = CatalogUtil.buildIcebergCatalog("writer", Map.of("type", "hadoop", "warehouse", warehouse), new Configuration());
    Random random = new Random(5);

    Table small = IcebergTestTables.createTable(catalog, id(SMALL_FILES), Layout.CELL, Map.of("write.parquet.page-row-limit", "2000"));
    List<String> deleted = new ArrayList<>();
    for (int file = 0; file < 60; file++) {
      List<String> features = new ArrayList<>();
      for (int i = 0; i < ROWS_PER_FILE[file % ROWS_PER_FILE.length]; i++)
        features.add(pointFeature(String.format("s%02d_%02d", file, i), "Road", 4.99 + random.nextDouble() * 0.02,
            49.99 + random.nextDouble() * 0.02, text(random, 12_000)));
      IcebergTestTables.append(small, null, features);
      if (file % 5 == 0 || file % 5 == 2)
        deleted.add(String.format("s%02d_00", file));
    }
    //Two syncs, each with one Puffin file of the deletion vectors of 12 data files
    IcebergTestTables.upsertAndDelete(small, null, List.of(), deleted.subList(0, 12));
    IcebergTestTables.upsertAndDelete(small, null, List.of(), deleted.subList(12, 24));
    IcebergTestTables.tag(small, "v1");

    Table large = IcebergTestTables.createTable(catalog, id(LARGE_FILE), Layout.CELL, Map.of("write.parquet.page-row-limit", "2000"));
    List<String> features = new ArrayList<>();
    for (int i = 0; i < 6000; i++)
      features.add(pointFeature(String.format("l%04d", i), "Road", 4.99 + random.nextDouble() * 0.02, 49.99 + random.nextDouble() * 0.02,
          text(random, 600)));
    IcebergTestTables.append(large, null, features);
    largeFileTarget = features.get(1234);
    IcebergTestTables.upsertAndDelete(large, null, List.of(), List.of("l0007"));
    IcebergTestTables.tag(large, "v1");
  }

  @Test
  void smallFiles() {
    Geometry tile = box(4.98, 49.98, 5.02, 50.02);
    for (long latency : new long[] {0, LATENCY_MS}) {
      IcebergTables tables = newTables(latency);
      SnapshotFiles files = resolve(tables, SMALL_FILES);
      assertThat(files.tasks()).hasSize(60);
      assertThat(files.tasks().stream().filter(task -> !task.deletes().isEmpty())).hasSize(24);
      List<String> expected = rowGroupReader(SMALL_FILES, tile, Long.MAX_VALUE);
      assertThat(expected).hasSize(648 - 24);

      Measurement cold = measure("small_files tile cold", tables, files, tile, Long.MAX_VALUE, latency);
      assertThat(cold.features).isEqualTo(expected);
      //Per file one GET of the whole file, and one of its deletion vector, in parallel: one round
      assertGets(cold, 60, 24, 1);
      Measurement warm = measure("small_files tile warm", tables, files, tile, Long.MAX_VALUE, latency);
      assertThat(warm.features).isEqualTo(expected);
      //The deletion vectors are cached
      assertGets(warm, 60, 0, 1);

      IcebergTables limitedTables = newTables(latency);
      SnapshotFiles limitedFiles = resolve(limitedTables, SMALL_FILES);
      List<String> expectedLimited = rowGroupReader(SMALL_FILES, tile, 50);
      Measurement limitedCold = measure("small_files tile limit 50 cold", limitedTables, limitedFiles, tile, 50, latency);
      assertThat(limitedCold.features).isEqualTo(expectedLimited).hasSize(50);
      //Only the files of the first groups: the files depend on the order of the file names, the GETs per file do not
      assertGets(limitedCold, limitedCold.filesTouched, limitedCold.dvGets, 1);
      Measurement limitedWarm = measure("small_files tile limit 50 warm", limitedTables, limitedFiles, tile, 50, latency);
      assertThat(limitedWarm.features).isEqualTo(expectedLimited);
      assertThat(limitedWarm.filesTouched).isEqualTo(limitedCold.filesTouched);
      assertGets(limitedWarm, limitedWarm.filesTouched, 0, 1);
    }
  }

  @Test
  void aLargeFile() {
    double[] xy = TwoStepScanTest.coordinates(largeFileTarget);
    Geometry small = box(xy[0] - 0.0001, xy[1] - 0.0001, xy[0] + 0.0001, xy[1] + 0.0001);
    for (long latency : new long[] {0, LATENCY_MS}) {
      IcebergTables tables = newTables(latency);
      SnapshotFiles files = resolve(tables, LARGE_FILE);
      assertThat(files.tasks()).hasSize(1);
      assertThat(files.tasks().get(0).file().fileSizeInBytes()).isGreaterThan(1024 * 1024);
      List<String> expected = rowGroupReader(LARGE_FILE, small, Long.MAX_VALUE);
      assertThat(expected).contains(largeFileTarget);

      Measurement cold = measure("large_file small bbox cold", tables, files, small, Long.MAX_VALUE, latency);
      assertThat(cold.features).isEqualTo(expected);
      //The end of the file with the footer and the page index, the bbox pages and the geometry and feature pages (2 ranges)
      assertGets(cold, 4, 1, 3);
      Measurement warm = measure("large_file small bbox warm", tables, files, small, Long.MAX_VALUE, latency);
      assertThat(warm.features).isEqualTo(expected);
      //Footer, page index and deletion vector are cached
      assertGets(warm, 3, 0, 2);
    }
  }

  @Test
  void pageRangesOfSmallFiles() {
    Geometry tile = box(4.98, 49.98, 5.02, 50.02);
    List<String> expected = rowGroupReader(SMALL_FILES, tile, Long.MAX_VALUE);
    for (long latency : new long[] {0, LATENCY_MS}) {
      //The files are not read whole: the page index comes from the footer read
      IcebergTables tables = newTables(latency, Map.of("smallFileBytes", 0));
      SnapshotFiles files = resolve(tables, SMALL_FILES);
      Measurement cold = measure("small_files tile page ranges cold", tables, files, tile, Long.MAX_VALUE, latency);
      assertThat(cold.features).isEqualTo(expected);
      assertGets(cold, 3 * 60, 24, 3);
      Measurement warm = measure("small_files tile page ranges warm", tables, files, tile, Long.MAX_VALUE, latency);
      assertThat(warm.features).isEqualTo(expected);
      assertGets(warm, 2 * 60, 0, 2);
    }
    //A footer read shorter than the footer reads the rest of the footer with a second bounded read, the page index with a third
    IcebergTables tables = newTables(0, Map.of("smallFileBytes", 0, "footerReadBytes", 8));
    SnapshotFiles files = resolve(tables, SMALL_FILES);
    Measurement cold = measure("small_files tile page ranges footerReadBytes 8 cold", tables, files, tile, Long.MAX_VALUE, 0);
    assertThat(cold.features).isEqualTo(expected);
    assertGets(cold, 5 * 60, 24, 3);
  }

  @Test
  void theRowGroupReaderReadsTheFooterWithOneGetAndCachesDeletionVectors() {
    Geometry tile = box(4.98, 49.98, 5.02, 50.02);
    IcebergTables tables = newTables(0);
    SnapshotFiles files = resolve(tables, SMALL_FILES);
    RecordingS3Client client = ((S3ModelFileIO) files.table().io()).client();
    List<String> expected = rowGroupReader(SMALL_FILES, tile, Long.MAX_VALUE);
    for (int read = 0; read < 2; read++) {
      client.clear();
      List<String> features = new FeatureScan(tables, files)
          .withBudget(new ReadBudget(Long.MAX_VALUE, Long.MAX_VALUE))
          .withGeometry(tile)
          .withTwoStepReads(false)
          .run()
          .features();
      assertThat(features).isEqualTo(expected);
      List<Get> gets = client.gets();
      assertThat(gets.stream().filter(get -> get.key.endsWith(".puffin"))).as("deletion vector GETs").hasSize(read == 0 ? 24 : 0)
          .allSatisfy(get -> assertThat(get.bounded()).isTrue());
      //The footer with one bounded GET at the first read, then the row groups with Parquet's sequential reads
      assertThat(gets.stream().filter(get -> get.key.endsWith(".parquet") && get.bounded())).as("bounded data file GETs")
          .hasSize(read == 0 ? 60 : 0);
    }
  }

  /**
   * The GETs of one read.
   *
   * @param filesRead The data files the read did not prune
   * @param filesTouched The data files with at least one GET
   * @param dataGets The GETs of data files
   * @param openEndedGets The GETs without an end of the range (sequential streams)
   * @param aborted The GETs whose connection was aborted before the end of the response
   * @param dvGets The GETs of deletion vectors (Puffin files)
   * @param rounds The rounds of parallel reads of the two-step reader
   */
  record Measurement(String scenario, List<String> features, int filesRead, int filesTouched, int dataGets, int openEndedGets, int aborted,
      int dvGets, long bytes, int rounds, long ms) {}

  private static void assertGets(Measurement measurement, int dataGets, int dvGets, int rounds) {
    assertThat(measurement.openEndedGets).as("open-ended GETs of " + measurement.scenario).isZero();
    assertThat(measurement.aborted).as("aborted GETs of " + measurement.scenario).isZero();
    assertThat(measurement.dataGets).as("data file GETs of " + measurement.scenario).isEqualTo(dataGets);
    assertThat(measurement.dvGets).as("deletion vector GETs of " + measurement.scenario).isEqualTo(dvGets);
    assertThat(measurement.rounds).as("rounds of " + measurement.scenario).isEqualTo(rounds);
  }

  private static Measurement measure(String scenario, IcebergTables tables, SnapshotFiles files, Geometry geometry, long limit,
      long latency) {
    RecordingS3Client client = ((S3ModelFileIO) files.table().io()).client();
    client.clear();
    long start = System.nanoTime();
    FeatureScan scan = new FeatureScan(tables, files)
        .withBudget(new ReadBudget(Long.MAX_VALUE, Long.MAX_VALUE))
        .withGeometry(geometry)
        .withLimit(limit)
        .withTwoStepReads(true);
    List<String> features = scan.run().features();
    long ms = (System.nanoTime() - start) / 1_000_000;
    List<Get> gets = client.gets();
    if (System.getProperty("s3debug") != null)
      gets.forEach(get -> System.out.println("DEBUG " + scenario + " " + get));
    int dataGets = 0, dvGets = 0, openEnded = 0, aborted = 0;
    Set<String> touched = new HashSet<>();
    long bytes = 0;
    for (Get get : gets) {
      if (get.key.endsWith(".puffin"))
        dvGets++;
      else {
        dataGets++;
        touched.add(get.key);
      }
      if (!get.bounded())
        openEnded++;
      if (get.aborted)
        aborted++;
      bytes += get.consumedBytes;
    }
    Measurement measurement = new Measurement(scenario, features, scan.stats().filesRead, touched.size(), dataGets, openEnded,
        aborted, dvGets, bytes, scan.stats().rounds, ms);
    System.out.println(String.format(Locale.ROOT, "s3-requests scenario=\"%s\" latencyMs=%d features=%d filesRead=%d "
            + "filesTouched=%d dataGets=%d dataGetsPerFile=%.2f dvGets=%d openEndedGets=%d aborted=%d bytes=%d rounds=%d reader=%s "
            + "ms=%d", scenario, latency, features.size(), measurement.filesRead, touched.size(), dataGets,
        (double) dataGets / Math.max(1, touched.size()), dvGets, openEnded, aborted, bytes, measurement.rounds, scan.stats().reader, ms));
    assertThat(scan.stats().reader).isEqualTo("TS");
    return measurement;
  }

  /**
   * The features of the row-group reader, read with caches of their own
   */
  private static List<String> rowGroupReader(String table, Geometry geometry, long limit) {
    IcebergTables tables = newTables(0);
    return new FeatureScan(tables, resolve(tables, table))
        .withBudget(new ReadBudget(Long.MAX_VALUE, Long.MAX_VALUE))
        .withGeometry(geometry)
        .withLimit(limit)
        .withTwoStepReads(false)
        .run()
        .features();
  }

  /**
   * A new catalog configuration, so the caches start empty.
   */
  private static IcebergTables newTables(long latencyMs) {
    return newTables(latencyMs, Map.of());
  }

  private static IcebergTables newTables(long latencyMs, Map<String, Object> overrides) {
    Map<String, Object> params = new HashMap<>(TwoStepScanTest.connectorParams(warehouse, overrides));
    params.put("catalogName", "s3_requests_" + CATALOGS.incrementAndGet());
    params.put("catalogProperties", Map.of("type", "hadoop", "warehouse", warehouse, "io-impl", S3ModelFileIO.class.getName(),
        S3ModelFileIO.LATENCY_PROPERTY, String.valueOf(latencyMs)));
    return IcebergTables.forConfig(IcebergConnectorConfig.from(params, name -> null));
  }

  private static SnapshotFiles resolve(IcebergTables tables, String table) {
    return tables.resolve(new IcebergLocation(NAMESPACE, table, "v1"));
  }

  private static TableIdentifier id(String table) {
    return TableIdentifier.of(Namespace.of(NAMESPACE), table);
  }

  private static String text(Random random, int length) {
    StringBuilder text = new StringBuilder(length);
    for (int i = 0; i < length; i++)
      text.append((char) ('a' + random.nextInt(26)));
    return text.toString();
  }
}

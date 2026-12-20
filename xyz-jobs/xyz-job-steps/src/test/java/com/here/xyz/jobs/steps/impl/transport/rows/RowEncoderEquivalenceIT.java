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

package com.here.xyz.jobs.steps.impl.transport.rows;

import static com.here.xyz.util.Random.randomAlpha;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportQueryBuilder;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.datasource.DatabaseSettings;
import com.here.xyz.util.db.datasource.DatabaseSettings.ScriptResourcePath;
import com.here.xyz.util.db.datasource.PooledDataSources;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import com.here.xyz.util.db.pg.rows.EncodeSettings;
import com.here.xyz.util.db.pg.rows.EncodeSettings.EntityPerLine;
import com.here.xyz.util.db.pg.rows.RowEncoder;
import com.here.xyz.util.db.pg.rows.RowEncodingException;
import com.here.xyz.util.db.pg.rows.RowSink;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestInstance.Lifecycle;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;

/**
 * The rows of the {@link RowEncoder} loaded with a plain {@code COPY} of the row format into a hash-partitioned head are the rows
 * today's import trigger for empty layers writes for the same features into a space table: equal {@code import_rows_checksum} of
 * both heads (row count, ids, version, next_version, operation, author, {@code jsondata::text} and the EWKB of {@code geo}). The
 * features with generated ids are compared as a multiset without the id. The clock timestamps are normalized on both sides: the
 * trigger's must lie within the time of its {@code COPY}, the encoder's must equal {@code producedAt}. The column {@code i} of the
 * new head is checked against the files it was loaded from, and the invalid geometries the encoder counted against
 * {@code ST_IsValid} on the trigger's rows. Every input that fails the trigger's {@code COPY} fails the encoder as well.
 *
 * <p>The corpus is the GeoJSON test files of this module plus {@code /rows/equivalence-corpus.geojsonl}, which covers the rules
 * of the enrichment, the snap and invalid geometries. Needs PostgreSQL only.</p>
 */
@TestInstance(Lifecycle.PER_CLASS)
public class RowEncoderEquivalenceIT {
  private static final String AUTHOR = "equivalence-author";
  private static final long VERSION = 1;
  //Far away from the time of the trigger's COPY and from every timestamp of the corpus
  private static final long PRODUCED_AT = 1_700_000_000_000L;
  private static final long CLOCK_MARGIN_MILLIS = 60_000;
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final List<String> TEST_FILES = List.of("/testFiles/file1.geojson", "/testFiles/file2.geojson",
      "/testFiles/file_with_deleted.geojson", "/testFiles/fileCtxTest1.geojson");
  private static final String RETAINED_TIMESTAMP_FAILURE = "{\"id\":\"f-ts\",\"properties\":{\"@ns:com:here:xyz\":"
      + "{\"createdAt\":\"abc\"}}}";
  private final String schema = "roweq_" + randomAlpha(6).toLowerCase();
  private DataSourceProvider dataSources;
  private Connection connection;
  private int tableCounter;

  @BeforeAll
  void setUp() throws Exception {
    dataSources = new PooledDataSources(new DatabaseSettings("testRowEncoderEquivalence")
        .withApplicationName(getClass().getSimpleName())
        .withHost(System.getProperty("pg.host", "localhost"))
        .withDb("postgres")
        .withUser("postgres")
        .withPassword("password")
        .withDbMaxPoolSize(2)
        .withScriptResourcePaths(List.of(new ScriptResourcePath("/sql", "jobs", "common"), new ScriptResourcePath("/jobs", "jobs"))));
    connection = dataSources.getWriter().getConnection();
    connection.setAutoCommit(true);
    execute("CREATE SCHEMA " + schema);
    execute(resource("/sql/import_rows_checksum.sql").replace("FUNCTION import_rows_checksum", "FUNCTION " + schema
        + ".import_rows_checksum"));
  }

  @AfterAll
  void tearDown() throws Exception {
    try {
      execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
    }
    finally {
      connection.close();
      dataSources.close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void encoderRowsEqualTriggerRows(boolean retainMetadata) throws Exception {
    List<String> withIds = new ArrayList<>();
    List<String> withoutIds = new ArrayList<>();
    for (String line : corpus()) {
      JsonNode id = JSON.readTree(line).get("id");
      (id == null || id.isNull() ? withoutIds : withIds).add(line);
    }

    Loaded trigger = loadThroughTrigger(withIds, retainMetadata);
    Loaded encoder = loadThroughEncoder(withIds, retainMetadata, 7);
    assertEquals(checksum(trigger), checksum(encoder), "The heads differ, " + diagnosis(trigger, encoder));
    assertTrue(trigger.rows >= 60, "The corpus must reach the heads, it gave " + trigger.rows + " rows");

    Loaded generatedTrigger = loadThroughTrigger(withoutIds, retainMetadata);
    Loaded generatedEncoder = loadThroughEncoder(withoutIds, retainMetadata, 9);
    assertEquals(multisetWithoutIds(generatedTrigger), multisetWithoutIds(generatedEncoder));
    assertEquals(generatedEncoder.rows, generatedEncoder.generatedIds);
    assertEquals(0, count("SELECT count(*) FROM " + generatedEncoder.table + " WHERE id !~ '^[0-9A-Za-z]{10}$' OR jsondata->>'id' <> id"));

    long invalidInTrigger = count("SELECT count(*) FROM (SELECT geo FROM " + trigger.table + " UNION ALL SELECT geo FROM "
        + generatedTrigger.table + ") g WHERE geo IS NOT NULL AND NOT ST_IsValid(geo)");
    assertEquals(invalidInTrigger, encoder.invalidGeometries + generatedEncoder.invalidGeometries);
    assertTrue(invalidInTrigger >= 6, "The corpus must hold invalid geometries, found " + invalidInTrigger);

    checkI(encoder);
    checkI(generatedEncoder);
    System.out.printf("%s retainMetadata=%s: %d rows with ids and %d with generated ids equal on both paths, %d deleted skipped, "
            + "%d invalid geometries%n", getClass().getSimpleName(), retainMetadata, encoder.rows, generatedEncoder.rows,
        encoder.skippedDeleted + generatedEncoder.skippedDeleted, invalidInTrigger);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void inputsThatFailTheTriggerFailTheEncoder(boolean retainMetadata) throws Exception {
    String table = triggerTable(retainMetadata);
    List<String> failures = new ArrayList<>(lines(resource("/rows/equivalence-failures.geojsonl")));
    if (retainMetadata)
      failures.add(RETAINED_TIMESTAMP_FAILURE);
    for (String line : failures) {
      assertThrows(SQLException.class, () -> copyThroughTrigger(table, List.of(line)), "The trigger accepted " + line);
      assertThrows(RowEncodingException.class, () -> encode(List.of(line), retainMetadata, 1), "The encoder accepted " + line);
    }
    if (!retainMetadata) {
      copyThroughTrigger(table, List.of(RETAINED_TIMESTAMP_FAILURE));
      encode(List.of(RETAINED_TIMESTAMP_FAILURE), false, 1);
    }
  }

  /**
   * A deliberate difference: the trigger keeps a valid geometry with another crs, because xyz_reduce_precision sets the SRID 4326 on
   * the snapped geometry, so the coordinates are stored as they are under SRID 4326. The encoder fails such a feature.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void crsOtherThanEpsg4326FailsOnlyTheEncoder(boolean retainMetadata) throws Exception {
    String line = "{\"id\":\"crs\",\"geometry\":{\"type\":\"Point\",\"coordinates\":[1000,2000],"
        + "\"crs\":{\"type\":\"name\",\"properties\":{\"name\":\"EPSG:3857\"}}}}";
    String table = triggerTable(retainMetadata);
    copyThroughTrigger(table, List.of(line));

    assertEquals(1, count("SELECT count(*) FROM " + schema + "." + table + " WHERE ST_SRID(geo) = 4326 AND ST_X(geo) = 1000"));
    RowEncodingException e = assertThrows(RowEncodingException.class, () -> encode(List.of(line), retainMetadata, 1));
    assertEquals(RowEncodingException.Rule.UNSUPPORTED_CRS, e.getRule());
  }

  private List<String> corpus() throws IOException {
    List<String> lines = new ArrayList<>(lines(resource("/rows/equivalence-corpus.geojsonl")));
    for (String file : TEST_FILES)
      lines.addAll(lines(resource(file)));
    for (JsonNode feature : JSON.readTree(resource("/testFeatureCollections/fcWithMixedGeometryTypes.geojson")).get("features"))
      lines.add(JSON.writeValueAsString(feature));
    return lines;
  }

  private record Loaded(String table, long fromMillis, long toMillis, long rows, long skippedDeleted, long generatedIds,
      long invalidGeometries, List<long[]> files) {}

  private Loaded loadThroughTrigger(List<String> lines, boolean retainMetadata) throws Exception {
    String table = triggerTable(retainMetadata);
    long from = System.currentTimeMillis();
    copyThroughTrigger(table, lines);
    long to = System.currentTimeMillis();
    return new Loaded(schema + "." + table, from, to, count("SELECT count(*) FROM " + schema + "." + table), 0, 0, 0, List.of());
  }

  private String triggerTable(boolean retainMetadata) throws Exception {
    String table = createSpaceTable("trigger");
    execute(new ImportQueryBuilder(new Space().withId(table), SpaceContext.DEFAULT, "s_equivalence", schema, table, null, 10)
        .buildCreateImportTriggerForEmptyLayers(AUTHOR, VERSION, retainMetadata).substitute().text());
    return table;
  }

  private void copyThroughTrigger(String table, List<String> lines) throws Exception {
    copy(schema + "." + table, "GEOJSON", (String.join("\n", lines) + "\n").getBytes(UTF_8));
  }

  /**
   * Encodes the lines into two files and loads them into a hash-partitioned head with COPY of the row format, the version, the
   * author and the operation coming from column defaults.
   */
  private Loaded loadThroughEncoder(List<String> lines, boolean retainMetadata, long firstFileNo) throws Exception {
    String table = createSpaceTable("rows");
    SQLQuery.batchOf(XyzSpaceTableHelper.buildReplaceEmptyHeadWithHashedHeadQueries(schema, table, 16, true)).writeBatch(dataSources);
    execute("ALTER TABLE " + schema + "." + table + HEAD_TABLE_SUFFIX + " ALTER COLUMN version SET DEFAULT " + VERSION
        + ", ALTER COLUMN author SET DEFAULT '" + AUTHOR + "', ALTER COLUMN operation SET DEFAULT 'I'");
    int half = lines.size() / 2;
    List<List<String>> fileLines = List.of(lines.subList(0, half), lines.subList(half, lines.size()));
    long rows = 0, deleted = 0, generated = 0, invalid = 0;
    List<long[]> files = new ArrayList<>();
    for (int f = 0; f < fileLines.size(); f++) {
      Encoded encoded = encode(fileLines.get(f), retainMetadata, firstFileNo + f);
      copy(schema + "." + table + HEAD_TABLE_SUFFIX, "ROWS_JSONB_V1", encoded.bytes);
      rows += encoded.sink.rows();
      deleted += encoded.sink.skippedDeleted();
      generated += encoded.sink.generatedIds();
      invalid += encoded.sink.invalidGeometries();
      if (encoded.sink.rows() > 0)
        files.add(new long[] {firstFileNo + f, encoded.sink.rows()});
    }
    assertEquals(rows, count("SELECT count(*) FROM " + schema + "." + table));
    return new Loaded(schema + "." + table, PRODUCED_AT, PRODUCED_AT, rows, deleted, generated, invalid, files);
  }

  private record Encoded(byte[] bytes, RowSink sink) {}

  private static Encoded encode(List<String> lines, boolean retainMetadata, long fileNo) throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    RowSink sink = new RowSink() {
      @Override
      protected void writeRow(byte[] row, int offset, int length) {
        out.write(row, offset, length);
      }
    };
    RowEncoder encoder = new RowEncoder();
    EncodeSettings settings = new EncodeSettings(retainMetadata, PRODUCED_AT, EntityPerLine.Feature, fileNo);
    for (String line : lines) {
      byte[] bytes = line.getBytes(UTF_8);
      encoder.encodeLine(bytes, 0, bytes.length, settings, sink);
    }
    return new Encoded(out.toByteArray(), sink);
  }

  private String createSpaceTable(String prefix) throws SQLException {
    String table = prefix + "_" + ++tableCounter;
    SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateSpaceTableQueriesForTests(schema, table)).writeBatch(dataSources);
    return table;
  }

  //COPY with the columns and options of the import for the format, as execute_import_from_s3 uses them
  private void copy(String target, String format, byte[] content) throws Exception {
    String columns, options;
    try (Statement statement = connection.createStatement();
        ResultSet config = statement.executeQuery("SELECT plugin_columns, plugin_options FROM s3_plugin_config('" + format + "')")) {
      config.next();
      columns = config.getString(1);
      options = config.getString(2);
    }
    connection.unwrap(PGConnection.class).getCopyAPI().copyIn("COPY " + target + " (" + columns + ") FROM STDIN WITH " + options,
        new ByteArrayInputStream(content));
  }

  /**
   * The checksum of the head with the clock timestamps replaced by a marker: the trigger's lie within the time of its COPY, the
   * encoder's are producedAt. A retained timestamp of the corpus is never in either range.
   */
  private String checksum(Loaded loaded) throws SQLException {
    String view = normalizedView(loaded);
    try (Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery("SELECT row_count, checksum FROM " + schema + ".import_rows_checksum('" + view
            + "'::REGCLASS, false)")) {
      rs.next();
      return rs.getLong(1) + "/" + rs.getString(2);
    }
  }

  private String multisetWithoutIds(Loaded loaded) throws SQLException {
    String view = normalizedView(loaded);
    try (Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery("SELECT count(*), md5(string_agg(m, '|' ORDER BY m)) FROM (SELECT md5(concat_ws(E'\\t', "
            + "version, next_version, operation, coalesce(author, ''), (jsondata - 'id')::TEXT, coalesce(encode(ST_AsEWKB(geo), 'hex'), "
            + "''))) AS m FROM " + view + ") r")) {
      rs.next();
      return rs.getLong(1) + "/" + rs.getString(2);
    }
  }

  private String normalizedView(Loaded loaded) throws SQLException {
    String view = loaded.table + "_normalized";
    long from = loaded.fromMillis == PRODUCED_AT ? PRODUCED_AT : loaded.fromMillis - CLOCK_MARGIN_MILLIS;
    long to = loaded.toMillis == PRODUCED_AT ? PRODUCED_AT : loaded.toMillis + CLOCK_MARGIN_MILLIS;
    String jsondata = "jsondata";
    for (String key : List.of("createdAt", "updatedAt")) {
      String path = "'{properties,@ns:com:here:xyz," + key + "}'";
      jsondata = "CASE WHEN jsonb_typeof(" + jsondata + " #> " + path + ") = 'number' AND (" + jsondata + " #>> " + path
          + ")::NUMERIC BETWEEN " + from + " AND " + to + " THEN jsonb_set(" + jsondata + ", " + path + ", '\"CLOCK\"') ELSE "
          + jsondata + " END";
    }
    execute("CREATE OR REPLACE VIEW " + view + " AS SELECT id, version, next_version, operation, author, " + jsondata
        + " AS jsondata, geo FROM " + loaded.table);
    return view;
  }

  //The check of i of the contract: unique, in range, and numbered 1 to rows within each file of the manifest
  private void checkI(Loaded loaded) throws SQLException {
    String manifestFiles = loaded.table + "_manifest_files";
    execute("CREATE TABLE " + manifestFiles + " (file_no BIGINT PRIMARY KEY, rows BIGINT NOT NULL)");
    for (long[] file : loaded.files)
      execute("INSERT INTO " + manifestFiles + " VALUES (" + file[0] + ", " + file[1] + ")");
    try (Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery("WITH f AS (SELECT i >> 24 AS file_no, count(*) AS n, count(DISTINCT i) AS n_distinct, "
            + "max(i & 16777215) AS max_row_no, bool_and(i >= 16777217 AND i < 576460752303423488 AND (i & 16777215) >= 1) AS in_range "
            + "FROM " + loaded.table + " GROUP BY 1) "
            + "SELECT coalesce(bool_and(f.n = f.n_distinct), true), coalesce(bool_and(f.in_range), true), "
            + "bool_and(f.file_no IS NULL OR m.file_no IS NOT NULL), "
            + "bool_and(coalesce(f.n, 0) = coalesce(m.rows, -1) AND coalesce(f.max_row_no, 0) = coalesce(m.rows, -1)) "
            + "FROM f FULL JOIN " + manifestFiles + " m ON m.file_no = f.file_no")) {
      rs.next();
      assertEquals(List.of(true, true, true, true), Arrays.asList(rs.getBoolean(1), rs.getBoolean(2), rs.getBoolean(3),
          rs.getBoolean(4)), "i check of " + loaded.table);
    }
  }

  private String diagnosis(Loaded trigger, Loaded encoder) throws SQLException {
    String o = normalizedView(trigger), n = normalizedView(encoder);
    StringBuilder sb = new StringBuilder();
    try (Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery("SELECT coalesce(o.id, n.id), (n.id IS NULL), (o.id IS NULL), "
            + "o.jsondata::TEXT IS DISTINCT FROM n.jsondata::TEXT, ST_AsEWKB(o.geo) IS DISTINCT FROM ST_AsEWKB(n.geo), "
            + "(o.version, o.next_version, o.operation, o.author) IS DISTINCT FROM (n.version, n.next_version, n.operation, n.author) "
            + "FROM " + o + " o FULL JOIN " + n + " n ON n.id = o.id COLLATE \"C\" WHERE n.id IS NULL OR o.id IS NULL "
            + "OR o.jsondata::TEXT IS DISTINCT FROM n.jsondata::TEXT OR ST_AsEWKB(o.geo) IS DISTINCT FROM ST_AsEWKB(n.geo) "
            + "OR (o.version, o.next_version, o.operation, o.author) IS DISTINCT FROM (n.version, n.next_version, n.operation, n.author) "
            + "LIMIT 20")) {
      while (rs.next())
        sb.append(String.format("[id %s: missing in new %s, extra in new %s, jsondata %s, geo %s, columns %s] ", rs.getString(1),
            rs.getBoolean(2), rs.getBoolean(3), rs.getBoolean(4), rs.getBoolean(5), rs.getBoolean(6)));
    }
    return sb.length() == 0 ? "no row differs" : sb.toString();
  }

  private long count(String query) throws SQLException {
    try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery(query)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private void execute(String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private static List<String> lines(String content) {
    return content.lines().filter(line -> !line.isBlank()).toList();
  }

  private static String resource(String path) throws IOException {
    try (InputStream stream = RowEncoderEquivalenceIT.class.getResourceAsStream(path)) {
      if (stream == null)
        fail("Missing test resource " + path);
      return new String(stream.readAllBytes(), UTF_8);
    }
  }
}

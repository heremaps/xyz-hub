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

package com.here.xyz.jobs.steps.impl.transport;

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_HEAD;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_SNAPSHOT;
import static com.here.xyz.models.hub.Ref.HEAD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ExportInput;
import com.here.xyz.jobs.util.test.StepTestBase;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.models.geojson.implementation.Properties;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Space.Extension;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * An export of a layer at version V that runs next to an import into the same layer: the export claims READ_SNAPSHOT@V and the
 * import WRITE_ABOVE@H with H = V, which are compatible. The export's tasks run before and after a write of a version W in the next
 * history partition that updates every exported feature, so every row of V moves into that partition and the new rows get new i
 * values. The export must still return exactly the content of V.
 * <p>
 * The write of W is done through each of the two write paths of an import, see {@link WritePath}:
 * <ul>
 *   <li>{@link WritePath#HUB}: one Hub write, which goes through the FeatureWriter ({@code write_features}), as a tasked import with
 *   the FeatureWriter does ({@code perform_import_from_tmp_table_task}).</li>
 *   <li>{@link WritePath#EXPRESS_IMPORT}: the express import batch ({@code execute_express_import_batch} of {@code transport.sql}),
 *   which first ends the HEAD rows of V with {@code UPDATE ... SET next_version} and then inserts the rows of W. It is called
 *   directly, as ExpressImportSqlIT and the Express*IT suites do. {@code perform_express_import_from_tmp_table_task}, which a tasked
 *   import runs, only wraps this call with the progress callback to the step lambda, which is left out.</li>
 * </ul>
 * A whole run of the import step is not covered, because its task items are finalized by the step lambda.
 * <p>
 * The negative control shows why the base of an unpinned composite is claimed READ_HEAD: its export reads the base at HEAD, so the
 * same write in between the tasks changes the result. It writes W through the Hub only.
 * <p>
 * Runs against the local Hub and postgres. No step lambda is involved: the content queries of the tasks are run directly.
 */
@TestInstance(PER_CLASS)
public class SnapshotExportConcurrentImportIT extends StepTestBase {
  private static final int VERSIONS_TO_KEEP = 1_000_000;
  private static final long PARTITION_SIZE = 100_000;
  private static final String SCHEMA = "public";
  private static final int FEATURE_COUNT = 200;
  private static final long MAX_BIGINT = Long.MAX_VALUE;
  /** The byte budget of one express import batch, large enough for all features of a write */
  private static final int EXPRESS_BATCH_MB = 10;

  /** Created spaces in creation order, deleted in reverse order, so that composites go before their base. */
  private final List<String> createdSpaces = new ArrayList<>();
  /** Takes the role of the temporary import table of the express import */
  private final String stagingTable = SPACE_ID + "_staging";

  /**
   * The ways the version W is written.
   */
  enum WritePath {
    /** One Hub write of all features, through the FeatureWriter */
    HUB("_hub"),
    /** The express import batch at one version, which a tasked import allocates beforehand */
    EXPRESS_IMPORT("_import");

    /** Makes the space ID unique per write path. Kept short, the version sequence's name of the space's table must fit 63 bytes */
    private final String spaceSuffix;

    WritePath(String spaceSuffix) {
      this.spaceSuffix = spaceSuffix;
    }
  }

  @AfterAll
  public void tearDown() throws Exception {
    for (int i = createdSpaces.size() - 1; i >= 0; i--)
      deleteSpace(createdSpaces.get(i));
    try (Connection connection = getTestDatabaseConnection(); Statement stmt = connection.createStatement()) {
      stmt.execute("DROP TABLE IF EXISTS " + qualified(stagingTable));
    }
  }

  @ParameterizedTest
  @EnumSource(WritePath.class)
  public void snapshotExportIsNotAffectedByAWriteBetweenItsTasks(WritePath writePath) throws Exception {
    String layerId = createHistorySpace(new Space().withId(SPACE_ID + writePath.spaceSuffix));
    putFeatureCollectionToSpace(layerId, features("layer", 0, FEATURE_COUNT / 2, 1));
    putFeatureCollectionToSpace(layerId, features("layer", FEATURE_COUNT / 2, FEATURE_COUNT, 1));
    long v = maxVersion(layerId);

    ExportSpaceToFiles export = preparedExport(layerId, null);
    assertEquals(v, export.getVersionRef().getVersion());
    List<Claim> claims = export.declareClaims();
    //Claim#equals ignores the resource key
    assertEquals(List.of(Claim.readSnapshot(layerId, v, VERSIONS_TO_KEEP)), claims);
    assertEquals(List.of(layerId), claims.stream().map(Claim::getResourceKey).toList());
    assertEquals(READ_SNAPSHOT, claims.get(0).getClaimMode());

    String table = getRootTableName(layerId);
    List<ExportInput> tasks = splitIRange(table);
    Map<String, String> baseline = runTasks(export, tasks);
    assertEquals(FEATURE_COUNT, baseline.size());

    Map<String, String> exported = new HashMap<>();
    List<String> exportedIds = new ArrayList<>();
    collect(runTask(export, tasks.get(0)), exported, exportedIds);

    long w = writeEveryFeatureInTheNextHistoryPartition(writePath, layerId, table, v, features("layer", 0, FEATURE_COUNT, 2));
    try (Connection connection = getTestDatabaseConnection(); Statement stmt = connection.createStatement()) {
      //Every HEAD row has version W, so every row of V moved into the history partition of W
      assertEquals(FEATURE_COUNT, count(stmt, "SELECT count(*) FROM " + qualified(table) + " WHERE next_version = " + MAX_BIGINT
          + " AND version = " + w));
      assertEquals(0, count(stmt, "SELECT count(*) FROM " + qualified(table) + " WHERE next_version = " + MAX_BIGINT
          + " AND version <> " + w));
      assertEquals(FEATURE_COUNT, count(stmt, "SELECT count(*) FROM " + qualified(table + "_p" + w / PARTITION_SIZE)));
    }

    collect(runTask(export, tasks.get(1)), exported, exportedIds);

    assertEquals(exportedIds.size(), exportedIds.stream().distinct().count(), "The tasks exported features twice");
    assertEquals(FEATURE_COUNT, exportedIds.size());
    assertEquals(baseline, exported, "Task 1 and task 2 together differ from the export of V without the write");
    assertEquals(baseline, runTasks(export, tasks), "The full export of V after the write differs from the one before");
  }

  @Test
  public void exportOfAnUnpinnedCompositeIsAffectedByAWriteIntoItsBase() throws Exception {
    String baseId = createHistorySpace(new Space().withId(SPACE_ID + "_base"));
    putFeatureCollectionToSpace(baseId, features("base", 0, FEATURE_COUNT, 1));
    String compositeId = createHistorySpace(new Space().withId(SPACE_ID + "_composite").withExtension(new Extension()
        .withSpaceId(baseId)));
    putFeatureCollectionToSpace(compositeId, features("composite", 0, FEATURE_COUNT / 4, 1));

    ExportSpaceToFiles export = preparedExport(compositeId, DEFAULT);
    List<Claim> claims = export.declareClaims();
    assertEquals(List.of(Claim.readSnapshot(compositeId, maxVersion(compositeId), VERSIONS_TO_KEEP), Claim.readHead(baseId)), claims);
    assertEquals(List.of(compositeId, baseId), claims.stream().map(Claim::getResourceKey).toList());
    assertEquals(READ_HEAD, claims.get(1).getClaimMode());

    String baseTable = getRootTableName(baseId);
    //The i values of both tables start at 1, the base ones go further
    List<ExportInput> tasks = splitIRange(baseTable);
    Map<String, String> baseline = runTasks(export, tasks);
    assertEquals(FEATURE_COUNT + FEATURE_COUNT / 4, baseline.size());

    Map<String, String> exported = new HashMap<>();
    List<String> exportedIds = new ArrayList<>();
    collect(runTask(export, tasks.get(0)), exported, exportedIds);
    writeEveryFeatureInTheNextHistoryPartition(WritePath.HUB, baseId, baseTable, maxVersion(baseId),
        features("base", 0, FEATURE_COUNT, 2));
    collect(runTask(export, tasks.get(1)), exported, exportedIds);

    assertNotEquals(baseline, exported, "A write into the HEAD of the base between the tasks does not change the export");
  }

  private String createHistorySpace(Space space) {
    assertNotNull(createSpace(space.withVersionsToKeep(VERSIONS_TO_KEEP), false), "The space " + space.getId() + " was not created");
    createdSpaces.add(space.getId());
    return space.getId();
  }

  private ExportSpaceToFiles preparedExport(String spaceId, SpaceContext context) throws Exception {
    ExportSpaceToFiles export = new ExportSpaceToFiles()
        .withSpaceId(spaceId)
        .withJobId(JOB_ID)
        .withVersionRef(new Ref(HEAD));
    export.setContext(context);
    export.prepare(null, null);
    return export;
  }

  private long maxVersion(String spaceId) {
    return getStatistics(spaceId).getMaxVersion().getValue();
  }

  /**
   * Writes the features through the write path at the first version W of the history partition after the one of version v.
   *
   * @return W
   */
  private long writeEveryFeatureInTheNextHistoryPartition(WritePath writePath, String spaceId, String table, long v,
      FeatureCollection features) throws Exception {
    long w = (v / PARTITION_SIZE + 1) * PARTITION_SIZE;
    try (Connection connection = getTestDatabaseConnection(); Statement stmt = connection.createStatement()) {
      stmt.execute("SELECT setval('" + SCHEMA + ".\"" + table + "_version_seq\"', " + (w - 1) + ")");
      //A tasked import creates the partition of its version before its tasks as well
      stmt.execute("SELECT xyz_create_history_partition('" + SCHEMA + "', '" + table + "', " + w / PARTITION_SIZE + ", "
          + PARTITION_SIZE + ")");
    }
    switch (writePath) {
      case HUB -> putFeatureCollectionToSpace(spaceId, features);
      case EXPRESS_IMPORT -> importWithTheExpressBatch(table, features);
    }
    assertEquals(w, maxVersion(spaceId), "The write did not get the version W");
    return w;
  }

  /**
   * Imports the features into the table with the express import batch, at one version taken from the table's version sequence. The
   * features are staged in a table of the shape of the temporary import table, and the batch is called with the arguments that
   * {@code perform_express_import_from_tmp_table_task} passes to it, until the staged range is finished. As in ExpressSpaceWriter, the
   * scripts of {@code /jobs} are installed by ExpressWriterDataSources.
   */
  private void importWithTheExpressBatch(String table, FeatureCollection features) throws Exception {
    try (DataSourceProvider dsp = ExpressWriterDataSources.getDataSourceProvider()) {
      //Same shape as ImportQueryBuilder.buildTemporaryDataTableForImportQuery creates it
      new SQLQuery("CREATE TABLE ${schema}.${table} (jsondata TEXT, i BIGSERIAL PRIMARY KEY)")
          .withVariable("schema", SCHEMA)
          .withVariable("table", stagingTable)
          .write(dsp);
      for (Feature feature : features.getFeatures())
        new SQLQuery("INSERT INTO ${schema}.${table} (jsondata) VALUES (#{jsondata})")
            .withVariable("schema", SCHEMA)
            .withVariable("table", stagingTable)
            .withNamedParameter("jsondata", feature.serialize())
            .write(dsp);

      long w = new SQLQuery("SELECT nextval(#{sequence})")
          .withNamedParameter("sequence", qualified(table + "_version_seq"))
          .run(dsp, rs -> rs.next() ? rs.getLong(1) : -1L);
      long rangeStart = 1;
      int importedCount = 0;
      while (true) {
        //Every call commits its batch, as every call of a task does
        BatchResult batch = new SQLQuery("""
            SELECT * FROM execute_express_import_batch(
                to_regclass(#{sourceTable}), to_regclass(#{targetTable}), NULL, 'DEFAULT', #{rangeStart}, #{targetMb}::NUMERIC,
                #{author}, #{currentVersion}, true)
            """)
            .withNamedParameter("sourceTable", qualified(stagingTable))
            .withNamedParameter("targetTable", qualified(table))
            .withNamedParameter("rangeStart", rangeStart)
            .withNamedParameter("targetMb", EXPRESS_BATCH_MB)
            .withNamedParameter("author", JOB_ID)
            .withNamedParameter("currentVersion", w)
            .run(dsp, rs -> rs.next()
                ? new BatchResult(rs.getInt("pulled_count"), rs.getLong("selected_range_end"), rs.getBoolean("finished"))
                : null);
        assertNotNull(batch, "The express import batch returned no result");
        if (batch.finished())
          break;
        importedCount += batch.pulledCount();
        //As TaskedImportFilesToSpace#onTaskProgress continues behind the last row of the previous batch
        rangeStart = batch.selectedRangeEnd() + 1;
      }
      assertEquals(features.getFeatures().size(), importedCount, "The express import did not import every feature");
    }
  }

  private record BatchResult(int pulledCount, long selectedRangeEnd, boolean finished) {}

  /**
   * Splits the i-range of the table into two task inputs.
   */
  private List<ExportInput> splitIRange(String table) throws SQLException {
    long minI, maxI;
    try (Connection connection = getTestDatabaseConnection(); Statement stmt = connection.createStatement();
        ResultSet rs = stmt.executeQuery("SELECT min(i), max(i) FROM " + qualified(table))) {
      rs.next();
      minI = rs.getLong(1);
      maxI = rs.getLong(2);
    }
    long mid = minI + (maxI - minI) / 2;
    return List.of(new ExportInput(0, minI, mid), new ExportInput(1, mid + 1, maxI));
  }

  private Map<String, String> runTasks(ExportSpaceToFiles export, List<ExportInput> tasks) throws Exception {
    Map<String, String> result = new HashMap<>();
    List<String> ids = new ArrayList<>();
    for (ExportInput task : tasks)
      collect(runTask(export, task), result, ids);
    assertEquals(ids.size(), result.size(), "The tasks exported features twice: " + ids.stream()
        .collect(Collectors.groupingBy(id -> id, Collectors.counting())));
    return result;
  }

  private static void collect(List<String[]> rows, Map<String, String> result, List<String> ids) {
    for (String[] row : rows) {
      ids.add(row[0]);
      result.put(row[0], row[1]);
    }
  }

  /**
   * Runs the content query of the task, as the export plugin would.
   *
   * @return The ID and the canonical content (jsondata and geometry) of each exported row
   */
  private List<String[]> runTask(ExportSpaceToFiles export, ExportInput task) throws Exception {
    String contentQuery = export.generateContentQueryForExportPlugin(task);
    List<String[]> rows = new ArrayList<>();
    try (Connection connection = getTestDatabaseConnection(); Statement stmt = connection.createStatement();
        ResultSet rs = stmt.executeQuery("SELECT q.id, q.jsondata::JSONB::TEXT || ' ' || coalesce(q.geo::TEXT, '') FROM ("
            + contentQuery + ") q")) {
      while (rs.next())
        rows.add(new String[]{rs.getString(1), rs.getString(2)});
    }
    return rows;
  }

  private static long count(Statement stmt, String query) throws SQLException {
    try (ResultSet rs = stmt.executeQuery(query)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static String qualified(String table) {
    return SCHEMA + ".\"" + table + "\"";
  }

  private static FeatureCollection features(String prefix, int from, int to, int round) {
    List<Feature> features = new ArrayList<>();
    for (int i = from; i < to; i++)
      features.add(new Feature()
          .withId(prefix + "-" + i)
          .withGeometry(new Point().withCoordinates(new PointCoordinates(8 + i * 0.001, 50, 0)))
          .withProperties(new Properties().with("name", prefix + "-" + i).with("round", round)));
    return new FeatureCollection().withFeatures(features);
  }
}

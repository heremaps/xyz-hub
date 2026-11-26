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
import static com.here.xyz.jobs.steps.claims.ClaimMode.LIVE;
import static com.here.xyz.jobs.steps.claims.ClaimMode.SNAPSHOT;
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

/**
 * An export of a layer at version V that runs next to an import into the same layer: the export claims SNAPSHOT@V and the import
 * EXCLUSIVE(H = V), which are compatible. The export's tasks run before and after a write of a version W in the next history
 * partition that updates every exported feature, so every row of V moves into that partition and the new rows get new i values.
 * The export must still return exactly the content of V.
 * <p>
 * The negative control shows why the base of an unpinned composite is claimed LIVE: its export reads the base at HEAD, so the same
 * write in between the tasks changes the result.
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

  /** Created spaces in creation order, deleted in reverse order, so that composites go before their base. */
  private final List<String> createdSpaces = new ArrayList<>();

  @AfterAll
  public void tearDown() {
    for (int i = createdSpaces.size() - 1; i >= 0; i--)
      deleteSpace(createdSpaces.get(i));
  }

  @Test
  public void snapshotExportIsNotAffectedByAWriteBetweenItsTasks() throws Exception {
    String layerId = createHistorySpace(new Space().withId(SPACE_ID + "_layer"));
    putFeatureCollectionToSpace(layerId, features("layer", 0, FEATURE_COUNT / 2, 1));
    putFeatureCollectionToSpace(layerId, features("layer", FEATURE_COUNT / 2, FEATURE_COUNT, 1));
    long v = maxVersion(layerId);

    ExportSpaceToFiles export = preparedExport(layerId, null);
    assertEquals(v, export.getVersionRef().getVersion());
    List<Claim> claims = export.declareClaims();
    //Claim#equals ignores the resource key
    assertEquals(List.of(Claim.snapshot(layerId, v, VERSIONS_TO_KEEP)), claims);
    assertEquals(List.of(layerId), claims.stream().map(Claim::getResourceKey).toList());
    assertEquals(SNAPSHOT, claims.get(0).getClaimMode());

    String table = getRootTableName(layerId);
    List<ExportInput> tasks = splitIRange(table);
    Map<String, String> baseline = runTasks(export, tasks);
    assertEquals(FEATURE_COUNT, baseline.size());

    Map<String, String> exported = new HashMap<>();
    List<String> exportedIds = new ArrayList<>();
    collect(runTask(export, tasks.get(0)), exported, exportedIds);

    long w = writeEveryFeatureInTheNextHistoryPartition(layerId, table, v, features("layer", 0, FEATURE_COUNT, 2));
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
    assertEquals(List.of(Claim.snapshot(compositeId, maxVersion(compositeId), VERSIONS_TO_KEEP), Claim.live(baseId)), claims);
    assertEquals(List.of(compositeId, baseId), claims.stream().map(Claim::getResourceKey).toList());
    assertEquals(LIVE, claims.get(1).getClaimMode());

    String baseTable = getRootTableName(baseId);
    //The i values of both tables start at 1, the base ones go further
    List<ExportInput> tasks = splitIRange(baseTable);
    Map<String, String> baseline = runTasks(export, tasks);
    assertEquals(FEATURE_COUNT + FEATURE_COUNT / 4, baseline.size());

    Map<String, String> exported = new HashMap<>();
    List<String> exportedIds = new ArrayList<>();
    collect(runTask(export, tasks.get(0)), exported, exportedIds);
    writeEveryFeatureInTheNextHistoryPartition(baseId, baseTable, maxVersion(baseId), features("base", 0, FEATURE_COUNT, 2));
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
   * Writes the features with one Hub write at the first version W of the history partition after the one of version v.
   *
   * @return W
   */
  private long writeEveryFeatureInTheNextHistoryPartition(String spaceId, String table, long v, FeatureCollection features)
      throws SQLException {
    long w = (v / PARTITION_SIZE + 1) * PARTITION_SIZE;
    try (Connection connection = getTestDatabaseConnection(); Statement stmt = connection.createStatement()) {
      stmt.execute("SELECT setval('" + SCHEMA + ".\"" + table + "_version_seq\"', " + (w - 1) + ")");
      stmt.execute("SELECT xyz_create_history_partition('" + SCHEMA + "', '" + table + "', " + w / PARTITION_SIZE + ", "
          + PARTITION_SIZE + ")");
    }
    putFeatureCollectionToSpace(spaceId, features);
    assertEquals(w, maxVersion(spaceId), "The write did not get the version W");
    return w;
  }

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

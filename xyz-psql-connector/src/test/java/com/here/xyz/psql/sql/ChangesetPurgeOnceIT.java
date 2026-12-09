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

package com.here.xyz.psql.sql;

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.psql.query.QueryTestBase;
import com.here.xyz.util.Random;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.pg.FeatureWriterQueryBuilder.FeatureWriterQueryContextBuilder;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The purge of old changesets at every 1000th version (DS-2911). All rows of a write share its version, so both write paths, the
 * plpgsql function {@code xyz_write_versioned_modification_operation} of the ModifyFeatures path and the FeatureWriter
 * ({@code write_features}), reach the purge once per row. A write must start only one purge session, not one per row.
 *
 * <p>The purge drops the history partitions below its minimum version. That needs an ACCESS EXCLUSIVE lock on the space table,
 * so the purge sessions wait until the transaction of the write ends, or until a blocker that reads the table ends its
 * transaction, and the test counts them while they wait.</p>
 *
 * <p>A waiting purge queues every later write to the table behind its lock request. The tests that start more purges while one
 * waits for a blocker therefore call {@code xyz_delete_changesets_async} directly, which does not touch the space table.</p>
 */
public class ChangesetPurgeOnceIT extends QueryTestBase {
  private static final long PARTITION_SIZE = 1_000;
  private static final int VERSIONS_TO_KEEP = 1_000;
  private static final long MAX_BIGINT = Long.MAX_VALUE;
  //asyncify() copies the labels of the calling statement into the purge and starts nothing without them. The queries of the connector carry them.
  private static final String LABELS = "/*labels({\"test\":\"ChangesetPurgeOnceIT\"})*/ ";
  private static final String VERSIONED_WRITE = LABELS + "SELECT xyz_write_versioned_modification_operation(?, ?::BIGINT, 'I', ?::JSONB, "
      + "NULL::GEOMETRY, 'public', ?, false, " + PARTITION_SIZE + "::BIGINT, " + VERSIONS_TO_KEEP + ", ?, NULL::BIGINT, -1::BIGINT)";
  private static final String PURGE_ASYNC = LABELS + "SELECT xyz_delete_changesets_async(?, ?, " + PARTITION_SIZE + "::BIGINT, ?::BIGINT, ?)";
  private static final long POLL_MILLIS = 50;
  //How long the count must stay at the expected value, so that surplus purge sessions of the same write show up
  private static final long QUIET_MILLIS = 500;
  private static final long AWAIT_TIMEOUT_MILLIS = 10_000;
  private static final List<String> TABLES = new ArrayList<>();
  private String table;

  @BeforeEach
  void createTable() throws Exception {
    table = newTable();
  }

  @AfterEach
  void waitForPurges() throws Exception {
    //A purge that still runs would block the drop of the table
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection connection = dsp.getWriter().getConnection()) {
      for (String table : TABLES)
        assertTrue(awaitCondition(() -> countPurgeSessions(connection, table) == 0),
            "The purge sessions of " + table + " must end within " + AWAIT_TIMEOUT_MILLIS + " ms");
    }
  }

  @AfterAll
  static void dropTables() throws Exception {
    for (String table : TABLES)
      dropTable(PG_SCHEMA, table);
  }

  @Test
  void versionedWriteStartsOnePurge() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(false);
      writeVersioned(writer, table, 3_000, 10);
      assertEquals(1, awaitPurgeSessions(observer, table, 1), "The purge must be started once per write, not per row");
      writer.rollback();
    }
  }

  @Test
  void versionedWriteStartsOnePurgePerVersion() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(false);
      writeVersioned(writer, table, 3_000, 5);
      writeVersioned(writer, table, 4_000, 5);
      assertEquals(2, awaitPurgeSessions(observer, table, 2), "A new purge version must start a new purge");
      writer.rollback();
    }
  }

  @Test
  void featureWriterStartsOnePurge() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(false);
      writeFeatures(writer, 3_000, 10);
      assertEquals(1, awaitPurgeSessions(observer, table, 1), "The purge must be started once per write, not per feature");
      writer.rollback();
    }
  }

  @Test
  void featureWriterStartsOnePurgePerVersion() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(false);
      writeFeatures(writer, 3_000, 5);
      writeFeatures(writer, 4_000, 5);
      assertEquals(2, awaitPurgeSessions(observer, table, 2), "A new purge version must start a new purge");
      writer.rollback();
    }
  }

  /**
   * The non-transactional ModifyFeatures path commits every row on its own, so the guard must survive the commit. Every row
   * calls {@code xyz_delete_changesets_async} in its own autocommitted statement, as done here directly.
   */
  @Test
  void guardSurvivesAutocommitStatements() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection();
        DataSourceProvider blockerDsp = getDataSourceProvider(); Connection blocker = blockerDsp.getWriter().getConnection()) {
      holdAccessShareLock(blocker, table);
      try {
        writer.setAutoCommit(true);
        for (int i = 0; i < 5; i++)
          purgeAsync(writer, table, 2_001);
        assertEquals(1, awaitPurgeSessions(observer, table, 1), "The purge must be started once per session, not per autocommitted row");
        purgeAsync(writer, table, 3_001);
        assertEquals(2, awaitPurgeSessions(observer, table, 2), "A new minimum version must start a new purge");
      }
      finally {
        blocker.rollback();
      }
    }
  }

  /**
   * The guard of a pooled connection must not skip the purge of another table at the same version.
   */
  @Test
  void guardIsPerTable() throws Exception {
    String otherTable = newTable();
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(false);
      writeVersioned(writer, table, 3_000, 5);
      writeVersioned(writer, otherTable, 3_000, 5);
      assertEquals(1, awaitPurgeSessions(observer, table, 1), "The first table must be purged once");
      assertEquals(1, awaitPurgeSessions(observer, otherTable, 1), "The second table must be purged as well");
      writer.rollback();
    }
  }

  /**
   * A rollback reverts the session-level guard, so the retry of a failed write starts the purge again. The purge of the failed
   * write runs anyway, it was started in a separate session.
   */
  @Test
  void rollbackRevertsTheGuard() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection();
        DataSourceProvider blockerDsp = getDataSourceProvider(); Connection blocker = blockerDsp.getWriter().getConnection()) {
      holdAccessShareLock(blocker, table);
      try {
        writer.setAutoCommit(false);
        writeVersioned(writer, table, 3_000, 5);
        assertEquals(1, awaitPurgeSessions(observer, table, 1));
        String guard = purgeGuard(writer);
        writer.rollback();
        assertNotEquals(guard, purgeGuard(writer), "The rollback must revert the guard");

        purgeAsync(writer, table, 2_001);
        writer.commit();
        assertEquals(2, awaitPurgeSessions(observer, table, 2), "The retry after the rollback must start the purge again");
      }
      finally {
        blocker.rollback();
      }
    }
  }

  /**
   * A committed write at a purge version must actually delete the changesets older than the versions to keep.
   */
  @Test
  void committedWritePurgesOldChangesets() throws Exception {
    long minVersion = 3_000 - VERSIONS_TO_KEEP + 1;
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(true);
      writeVersioned(writer, table, 100, List.of("X"));
      writeVersioned(writer, table, 1_200, List.of("X"));
      assertEquals(1, countChangesetsUpTo(writer, minVersion), "The first version of X must be in the history");

      writeVersioned(writer, table, 3_000, List.of("Y"));
      assertTrue(awaitCondition(() -> countChangesetsUpTo(writer, minVersion) == 0),
          "The purge must delete the changesets with a next_version up to " + minVersion);
      assertEquals(1_200, headVersion(writer, "X"), "The purge must keep the HEAD of X");
      assertEquals(3_000, headVersion(writer, "Y"), "The purge must keep the HEAD of Y");
    }
  }

  private static String newTable() throws Exception {
    String table = ChangesetPurgeOnceIT.class.getSimpleName() + "_" + Random.randomAlpha(5);
    TABLES.add(table);
    createSpaceTable(PG_SCHEMA, table);
    return table;
  }

  /**
   * Writes the specified number of new features at the specified version, each with its own call of the function, as the
   * ModifyFeatures path does.
   */
  private static void writeVersioned(Connection writer, String table, long version, int rows) throws SQLException {
    writeVersioned(writer, table, version, IntStream.range(0, rows).mapToObj(i -> "F" + version + "_" + i).toList());
  }

  private static void writeVersioned(Connection writer, String table, long version, List<String> ids) throws SQLException {
    try (PreparedStatement statement = writer.prepareStatement(VERSIONED_WRITE)) {
      for (String id : ids) {
        statement.setString(1, id);
        statement.setLong(2, version);
        statement.setString(3, "{\"type\":\"Feature\",\"id\":\"" + id + "\",\"properties\":{\"@ns:com:here:xyz\":{\"author\":\"test\"}}}");
        statement.setString(4, table);
        statement.setString(5, PG_PW);
        statement.execute();
      }
    }
  }

  /**
   * Writes the specified number of new features at the specified version with one call of write_features().
   */
  private void writeFeatures(Connection writer, long version, int features) throws SQLException {
    try (PreparedStatement context = writer.prepareStatement("SELECT context(?::JSONB)");
        PreparedStatement sequence = writer.prepareStatement("SELECT setval(?::REGCLASS, ?)")) {
      context.setString(1, XyzSerializable.serialize(new FeatureWriterQueryContextBuilder()
          .withSchema(PG_SCHEMA)
          .withTable(table)
          .withSpaceContext(DEFAULT)
          .withHistoryEnabled(true)
          .withBatchMode(true)
          .with("PARTITION_SIZE", PARTITION_SIZE)
          .with("versionsToKeep", VERSIONS_TO_KEEP)
          .with("minVersion", -1)
          .with("pw", PG_PW)
          .build()));
      context.execute();
      sequence.setString(1, qualified(table + "_version_seq"));
      sequence.setLong(2, version - 1);
      sequence.execute();
    }
    String input = IntStream.range(0, features)
        .mapToObj(i -> "{\"type\":\"Feature\",\"id\":\"a" + version + "_" + i + "\",\"properties\":{\"@ns:com:here:xyz\":{}}}")
        .collect(Collectors.joining(",", "[", "]"));
    try (PreparedStatement statement = writer.prepareStatement(LABELS + "SELECT write_features(?, 'Features', 'test', false)")) {
      statement.setString(1, input);
      statement.execute();
    }
  }

  private static void purgeAsync(Connection connection, String table, long minVersion) throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement(PURGE_ASYNC)) {
      statement.setString(1, PG_SCHEMA);
      statement.setString(2, table);
      statement.setLong(3, minVersion);
      statement.setString(4, PG_PW);
      statement.execute();
    }
  }

  private static String purgeGuard(Connection connection) throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery("SELECT current_setting('xyz.changeset_purge', true)")) {
      rs.next();
      return rs.getString(1);
    }
  }

  /**
   * Opens a transaction on the blocker that reads the space table and keeps its ACCESS SHARE lock until it is rolled back. The
   * purge waits for it, the writes don't.
   */
  private static void holdAccessShareLock(Connection blocker, String table) throws SQLException {
    blocker.setAutoCommit(false);
    try (Statement statement = blocker.createStatement(); ResultSet rs = statement.executeQuery("SELECT count(*) FROM " + qualified(table))) {
      rs.next();
    }
  }

  /**
   * Waits until at least the expected number of purge sessions of the table run, then for {@link #QUIET_MILLIS} more, so that
   * surplus sessions show up as well.
   *
   * @return The highest number of purge sessions seen
   */
  private static int awaitPurgeSessions(Connection observer, String table, int expected) throws Exception {
    int[] max = {0};
    awaitCondition(() -> (max[0] = Math.max(max[0], countPurgeSessions(observer, table))) >= expected);
    long quietEnd = System.currentTimeMillis() + QUIET_MILLIS;
    while (max[0] <= expected && System.currentTimeMillis() < quietEnd) {
      Thread.sleep(POLL_MILLIS);
      max[0] = Math.max(max[0], countPurgeSessions(observer, table));
    }
    return max[0];
  }

  private interface Condition {
    boolean met() throws SQLException;
  }

  /**
   * @return Whether the condition was met within {@link #AWAIT_TIMEOUT_MILLIS}
   */
  private static boolean awaitCondition(Condition condition) throws Exception {
    long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT_MILLIS;
    while (!condition.met()) {
      if (System.currentTimeMillis() >= deadline)
        return false;
      Thread.sleep(POLL_MILLIS);
    }
    return true;
  }

  /**
   * Counts the other sessions that run a purge of the specified table.
   */
  private static int countPurgeSessions(Connection connection, String table) throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement("SELECT count(*) FROM pg_stat_activity "
        + "WHERE pid <> pg_backend_pid() AND state <> 'idle' AND strpos(query, ?) > 0")) {
      statement.setString(1, "xyz_delete_changesets('" + PG_SCHEMA + "', '" + table + "'");
      try (ResultSet rs = statement.executeQuery()) {
        rs.next();
        return rs.getInt(1);
      }
    }
  }

  private long countChangesetsUpTo(Connection connection, long minVersion) throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement("SELECT count(*) FROM " + qualified(table) + " WHERE next_version <= ?")) {
      statement.setLong(1, minVersion);
      try (ResultSet rs = statement.executeQuery()) {
        rs.next();
        return rs.getLong(1);
      }
    }
  }

  private long headVersion(Connection connection, String id) throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement("SELECT version FROM " + qualified(table)
        + " WHERE id = ? AND next_version = ?")) {
      statement.setString(1, id);
      statement.setLong(2, MAX_BIGINT);
      try (ResultSet rs = statement.executeQuery()) {
        assertTrue(rs.next(), "The HEAD of " + id + " must exist");
        return rs.getLong(1);
      }
    }
  }

  private static String qualified(String table) {
    return PG_SCHEMA + ".\"" + table + "\"";
  }
}

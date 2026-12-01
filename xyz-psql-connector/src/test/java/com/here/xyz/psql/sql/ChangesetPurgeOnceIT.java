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

import com.here.xyz.XyzSerializable;
import com.here.xyz.psql.query.QueryTestBase;
import com.here.xyz.util.Random;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.pg.FeatureWriterQueryBuilder.FeatureWriterQueryContextBuilder;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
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
 * so the purge sessions wait until the transaction of the write ends, and the test counts them while they wait.</p>
 */
public class ChangesetPurgeOnceIT extends QueryTestBase {
  private static final long PARTITION_SIZE = 1_000;
  private static final int VERSIONS_TO_KEEP = 1_000;
  //asyncify() copies the labels of the calling statement into the purge and starts nothing without them. The queries of the connector carry them.
  private static final String LABELS = "/*labels({\"test\":\"ChangesetPurgeOnceIT\"})*/ ";
  private static final String VERSIONED_WRITE = LABELS + "SELECT xyz_write_versioned_modification_operation(?, ?::BIGINT, 'I', ?::JSONB, "
      + "NULL::GEOMETRY, 'public', ?, false, " + PARTITION_SIZE + "::BIGINT, " + VERSIONS_TO_KEEP + ", ?, NULL::BIGINT, -1::BIGINT)";
  //How long the purge sessions get to connect and reach the lock before they are counted
  private static final long SETTLE_MILLIS = 1_500;
  private static final long DRAIN_TIMEOUT_MILLIS = 10_000;
  private static final List<String> TABLES = new ArrayList<>();
  private String table;

  @BeforeEach
  void createTable() throws Exception {
    table = getClass().getSimpleName() + "_" + Random.randomAlpha(5);
    TABLES.add(table);
    createSpaceTable(PG_SCHEMA, table);
  }

  @AfterEach
  void waitForPurges() throws Exception {
    //A purge that still runs would block the drop of the table
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection connection = dsp.getWriter().getConnection()) {
      long deadline = System.currentTimeMillis() + DRAIN_TIMEOUT_MILLIS;
      while (countPurgeSessions(connection) > 0 && System.currentTimeMillis() < deadline)
        Thread.sleep(100);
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
      writeVersioned(writer, 3_000, 10);
      Thread.sleep(SETTLE_MILLIS);
      assertEquals(1, countPurgeSessions(observer), "The purge must be started once per write, not per row");
      writer.rollback();
    }
  }

  @Test
  void versionedWriteStartsOnePurgePerVersion() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(false);
      writeVersioned(writer, 3_000, 5);
      writeVersioned(writer, 4_000, 5);
      Thread.sleep(SETTLE_MILLIS);
      assertEquals(2, countPurgeSessions(observer), "A new purge version must start a new purge");
      writer.rollback();
    }
  }

  @Test
  void featureWriterStartsOnePurge() throws Exception {
    try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
        Connection observer = dsp.getWriter().getConnection()) {
      writer.setAutoCommit(false);
      writeFeatures(writer, 3_000, 10);
      Thread.sleep(SETTLE_MILLIS);
      assertEquals(1, countPurgeSessions(observer), "The purge must be started once per write, not per feature");
      writer.rollback();
    }
  }

  /**
   * Writes the specified number of new features at the specified version, each with its own call of the function, as the
   * ModifyFeatures path does.
   */
  private void writeVersioned(Connection writer, long version, int rows) throws SQLException {
    try (PreparedStatement statement = writer.prepareStatement(VERSIONED_WRITE)) {
      for (int i = 0; i < rows; i++) {
        String id = "F" + version + "_" + i;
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
      sequence.setString(1, PG_SCHEMA + ".\"" + table + "_version_seq\"");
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

  /**
   * Counts the other sessions that run a purge of the table of this test.
   */
  private int countPurgeSessions(Connection connection) throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement("SELECT count(*) FROM pg_stat_activity "
        + "WHERE pid <> pg_backend_pid() AND state <> 'idle' AND strpos(query, ?) > 0")) {
      statement.setString(1, "xyz_delete_changesets('" + PG_SCHEMA + "', '" + table + "'");
      try (ResultSet rs = statement.executeQuery()) {
        rs.next();
        return rs.getInt(1);
      }
    }
  }
}

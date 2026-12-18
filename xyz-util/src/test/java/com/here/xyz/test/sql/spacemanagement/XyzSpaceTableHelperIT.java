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

package com.here.xyz.test.sql.spacemanagement;

import static com.here.xyz.util.Random.randomAlpha;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.OLD_LAYOUT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HISTORY_PARTITION_LOCK_TIMEOUT;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.XyzSerializable;
import com.here.xyz.test.featurewriter.SpaceWriter;
import com.here.xyz.test.featurewriter.sql.SQLSpaceWriter;
import com.here.xyz.test.sql.base.SQLITBase;
import com.here.xyz.util.db.ConnectorParameters.TableLayout;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper.TableComment;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class XyzSpaceTableHelperIT extends SQLITBase {
    private final String SCHEMA = "public";
    private final String TABLE = getClass().getSimpleName() + "_" + randomAlpha(5);
    private final List<String> extraTables = new ArrayList<>();

    protected SpaceWriter spaceWriter = new SQLSpaceWriter(false, TABLE);

    @BeforeEach
    public void setup() throws Exception {
        spaceWriter.createSpaceResources();
    }

    @AfterEach
    public void tearDown() throws Exception {
        spaceWriter.cleanSpaceResources();
        try (DataSourceProvider dsp = getDataSourceProvider()) {
            for (String table : extraTables)
                SQLQuery.batchOf(XyzSpaceTableHelper.buildCleanUpQuery(SCHEMA, table, "_version_seq", OLD_LAYOUT)).writeBatch(dsp);
        }
    }

    @Test
    public void createTableComment() throws Exception {
      TableLayout v2 = TableLayout.NEW_LAYOUT;

      try (DataSourceProvider dsp = getDataSourceProvider()) {
          SQLQuery addTableComment = XyzSpaceTableHelper.buildAddTableCommentQuery(SCHEMA, TABLE, new TableComment(TABLE, v2));
          addTableComment.write(dsp);

          SQLQuery readTableComment = XyzSpaceTableHelper.buildReadTableCommentQuery(SCHEMA, TABLE);
          readTableComment.run(dsp, rs -> {
              if (rs.next()) {
                  TableComment comment;
                  try {
                      comment = XyzSerializable.deserialize(rs.getString("comment"), TableComment.class);
                      Assertions.assertEquals(TableLayout.NEW_LAYOUT, comment.tableLayout());
                      Assertions.assertEquals(TABLE, comment.spaceId());
                  } catch (JsonProcessingException e) {
                      throw new RuntimeException(e);
                  }
              } else {
                  Assertions.fail("Table comment not found for " + TABLE);
              }
              return null;
          });
      }
    }

    @Test
    @Tag("lazy-space-tables")
    public void fullSystemIndexListCreatesTheSameRelations() throws Exception {
        //All three names have the same length, so generated partition index names are truncated alike
        String defaultTable = newTable("d");
        String fullListTable = newTable("f");

        try (DataSourceProvider dsp = getDataSourceProvider()) {
            SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateSpaceTableQueries(SCHEMA, defaultTable, List.of(), defaultTable, OLD_LAYOUT))
                .writeBatch(dsp);
            SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateSpaceTableQueries(SCHEMA, fullListTable, List.of(), fullListTable, OLD_LAYOUT,
                IndexHelper.systemIndexes(OLD_LAYOUT))).writeBatch(dsp);

            Set<String> defaultRows = catalogRows(dsp, defaultTable);
            Assertions.assertFalse(defaultRows.isEmpty());
            Assertions.assertEquals(defaultRows, catalogRows(dsp, fullListTable));
            Assertions.assertEquals(systemIndexNames(List.of(SystemIndex.values())), rootSystemIndexNames(dsp, defaultTable));
        }
    }

    @Test
    @Tag("lazy-space-tables")
    public void systemIndexWhitelistCreatesOnlyThoseIndexes() throws Exception {
        String defaultTable = newTable("d");
        String whitelistTable = newTable("w");
        List<SystemIndex> whitelist = List.of(SystemIndex.VERSION_ID, SystemIndex.OPERATION);

        try (DataSourceProvider dsp = getDataSourceProvider()) {
            SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateSpaceTableQueries(SCHEMA, defaultTable, List.of(), defaultTable, OLD_LAYOUT))
                .writeBatch(dsp);
            SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateSpaceTableQueries(SCHEMA, whitelistTable, List.of(), whitelistTable,
                OLD_LAYOUT, whitelist)).writeBatch(dsp);

            Assertions.assertEquals(systemIndexNames(whitelist), rootSystemIndexNames(dsp, whitelistTable));

            //The relations other than indexes are the same as those of a default create
            Assertions.assertEquals(withoutIndexes(catalogRows(dsp, defaultTable)), withoutIndexes(catalogRows(dsp, whitelistTable)));
            //The constraint indexes stay
            Set<String> constraintIndexes = Set.of("<t>_primKey", "<t>_unique");
            Assertions.assertTrue(catalogRows(dsp, whitelistTable).stream()
                .filter(row -> row.startsWith("index:"))
                .map(row -> row.split(":")[1])
                .collect(Collectors.toSet())
                .containsAll(constraintIndexes));
        }
    }

    @Test
    @Tag("history-partition-lock-timeout")
    public void spareHistoryPartitionIsSkippedOnLockTimeout() throws Exception {
        try (DataSourceProvider dsp = getDataSourceProvider(); Connection reader = holdAccessShareLock(dsp);
            Connection writer = dsp.getWriter().getConnection(); Statement statement = writer.createStatement()) {
            //Fails the test instead of hanging if the lock wait were not bounded
            statement.setQueryTimeout(10);
            try {
                long start = System.currentTimeMillis();
                statement.execute(createHistoryPartition(5, true));
                Assertions.assertTrue(System.currentTimeMillis() - start < 5_000);
                Assertions.assertFalse(partitionExists(statement, 5));
            }
            finally {
                reader.rollback();
            }
        }
    }

    @Test
    @Tag("history-partition-lock-timeout")
    public void currentHistoryPartitionFailsOnLockTimeout() throws Exception {
        try (DataSourceProvider dsp = getDataSourceProvider(); Connection reader = holdAccessShareLock(dsp);
            Connection writer = dsp.getWriter().getConnection(); Statement statement = writer.createStatement()) {
            //Fails the test instead of hanging if the lock wait were not bounded
            statement.setQueryTimeout(10);
            try {
                SQLException exception = Assertions.assertThrows(SQLException.class,
                    () -> statement.execute(createHistoryPartition(5, false)));
                Assertions.assertEquals("55P03", exception.getSQLState());
            }
            finally {
                reader.rollback();
            }
            Assertions.assertFalse(partitionExists(statement, 5));
        }
    }

    @Test
    @Tag("history-partition-lock-timeout")
    public void historyPartitionCreationRestoresTheLockTimeout() throws Exception {
        try (DataSourceProvider dsp = getDataSourceProvider(); Connection writer = dsp.getWriter().getConnection();
            Statement statement = writer.createStatement()) {
            writer.setAutoCommit(false);
            try {
                statement.execute("SET LOCAL lock_timeout = '7s'");
                statement.execute(createHistoryPartition(5, false));
                Assertions.assertTrue(partitionExists(statement, 5));
                try (ResultSet result = statement.executeQuery("SHOW lock_timeout")) {
                    Assertions.assertTrue(result.next());
                    Assertions.assertEquals("7s", result.getString(1));
                }
                writer.commit();
            }
            finally {
                writer.setAutoCommit(true);
            }
        }
    }

    @Test
    @Tag("history-partition-lock-timeout")
    public void existingHistoryPartitionDoesNotWaitForTheLock() throws Exception {
        try (DataSourceProvider dsp = getDataSourceProvider(); Connection reader = holdAccessShareLock(dsp);
            Connection writer = dsp.getWriter().getConnection(); Statement statement = writer.createStatement()) {
            //Fails the test instead of hanging if the lock wait were not bounded
            statement.setQueryTimeout(10);
            try {
                Assertions.assertTrue(partitionExists(statement, 0));
                statement.execute(createHistoryPartition(0, false));
            }
            finally {
                reader.rollback();
            }
        }
    }

    private String createHistoryPartition(long partitionNo, boolean tolerateLockTimeout) {
        return XyzSpaceTableHelper.buildCreateHistoryPartitionQuery(SCHEMA, TABLE, partitionNo, HISTORY_PARTITION_LOCK_TIMEOUT,
            tolerateLockTimeout).substitute().text();
    }

    /**
     * Opens a transaction that reads the root table and keeps it open, so it holds an ACCESS SHARE lock on it.
     * The caller has to roll back and close the returned connection.
     */
    private Connection holdAccessShareLock(DataSourceProvider dsp) throws SQLException {
        Connection reader = dsp.getWriter().getConnection();
        reader.setAutoCommit(false);
        try (Statement statement = reader.createStatement()) {
            statement.execute("SELECT 1 FROM \"" + SCHEMA + "\".\"" + TABLE + "\" LIMIT 1");
        }
        return reader;
    }

    private boolean partitionExists(Statement statement, long partitionNo) throws SQLException {
        try (ResultSet result = statement.executeQuery("SELECT to_regclass('\"" + SCHEMA + "\".\"" + TABLE + "_p" + partitionNo
            + "\"') IS NOT NULL")) {
            result.next();
            return result.getBoolean(1);
        }
    }

    /**
     * A new space table of either layout gets the sequence of i without a cache. The cache query changes that sequence.
     */
    @ParameterizedTest
    @EnumSource(TableLayout.class)
    public void setTheCacheOfTheSequenceOfI(TableLayout layout) throws Exception {
        String table = newTable(layout == OLD_LAYOUT ? "o" : "n");
        try (DataSourceProvider dsp = getDataSourceProvider()) {
            SQLQuery.batchOf(XyzSpaceTableHelper.buildCreateSpaceTableQueries(SCHEMA, table, List.of(), table, layout)).writeBatch(dsp);
            Assertions.assertEquals(1, iSequenceCache(dsp, table));

            XyzSpaceTableHelper.buildSetISequenceCacheQuery(SCHEMA, table, 1000).write(dsp);
            Assertions.assertEquals(1000, iSequenceCache(dsp, table));

            XyzSpaceTableHelper.buildSetISequenceCacheQuery(SCHEMA, table, 1).write(dsp);
            Assertions.assertEquals(1, iSequenceCache(dsp, table));
        }
    }

    private long iSequenceCache(DataSourceProvider dsp, String table) throws SQLException {
        return new SQLQuery("SELECT seqcache FROM pg_sequence WHERE seqrelid = pg_get_serial_sequence(#{table}, 'i')::REGCLASS")
            .withNamedParameter("table", SCHEMA + ".\"" + table + "\"")
            .run(dsp, rs -> {
                Assertions.assertTrue(rs.next(), "No sequence for i in " + table);
                return rs.getLong(1);
            });
    }

    private String newTable(String suffix) {
        String table = TABLE + "_" + suffix;
        extraTables.add(table);
        return table;
    }

    private static Set<String> withoutIndexes(Set<String> rows) {
        return rows.stream()
            .filter(row -> !row.startsWith("index:") && !row.endsWith(":i") && !row.endsWith(":I"))
            .collect(Collectors.toCollection(TreeSet::new));
    }

    private static Set<String> systemIndexNames(List<SystemIndex> indexes) {
        return indexes.stream().map(index -> index.getIndexName("<t>")).collect(Collectors.toCollection(TreeSet::new));
    }

    private Set<String> rootSystemIndexNames(DataSourceProvider dsp, String table) throws SQLException {
        return new SQLQuery("""
            SELECT replace(ic.relname, #{table}, '<t>') AS name FROM pg_index i
              JOIN pg_class ic ON ic.oid = i.indexrelid
              JOIN pg_class c ON c.oid = i.indrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = #{schema} AND c.relname = #{table} AND starts_with(ic.relname, 'idx_')
            """)
            .withNamedParameter("schema", SCHEMA)
            .withNamedParameter("table", table)
            .run(dsp, rs -> {
                Set<String> names = new TreeSet<>();
                while (rs.next())
                    names.add(rs.getString("name"));
                return names;
            });
    }

    /**
     * Returns one row per relation (name and kind) and one per index (name, table and definition) of the given table, its
     * partitions and sequences, with the table name replaced by "<t>".
     */
    private Set<String> catalogRows(DataSourceProvider dsp, String table) throws SQLException {
        return new SQLQuery("""
            SELECT replace(c.relname, #{table}, '<t>') || ':' || c.relkind::TEXT AS row FROM pg_class c
              JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = #{schema} AND starts_with(c.relname, #{table})
            UNION ALL
            SELECT 'index:' || replace(ic.relname, #{table}, '<t>') || ':' || replace(c.relname, #{table}, '<t>') || ':'
                || replace(pg_get_indexdef(i.indexrelid), #{table}, '<t>') FROM pg_index i
              JOIN pg_class ic ON ic.oid = i.indexrelid
              JOIN pg_class c ON c.oid = i.indrelid
              JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = #{schema} AND starts_with(c.relname, #{table})
            """)
            .withNamedParameter("schema", SCHEMA)
            .withNamedParameter("table", table)
            .run(dsp, rs -> {
                Set<String> rows = new TreeSet<>();
                while (rs.next())
                    rows.add(rs.getString("row"));
                return rows;
            });
    }
}

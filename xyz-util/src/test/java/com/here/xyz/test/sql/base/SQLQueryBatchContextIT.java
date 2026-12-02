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

package com.here.xyz.test.sql.base;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Regression tests for SQLQuery.writeBatch() with batch entries that have a context.
 * pgjdbc 42.7.13 and later reject several statements in one batch entry, so writeBatch() runs the context of an entry
 * as a batch entry of its own. The failsafe execution integration-test-pgjdbc of xyz-util runs these tests with the
 * pgjdbc version in the property pgjdbc.batch-regression.version and sets the system property expectedPgjdbcVersion.
 * The query that batchOf() creates holds the batch and is its first entry, with an empty statement and the result 0.
 * So the results of a batchOf() batch start with that 0, followed by one result per query.
 */
@Tag("sql-query-batch")
public class SQLQueryBatchContextIT extends SQLITBase {

  private DataSourceProvider dsp;

  @BeforeEach
  public void createTable() throws SQLException {
    dsp = getDataSourceProvider();
    dropTmpTable(dsp);
    new SQLQuery("CREATE TABLE ${tableName} (entry INT, ctx TEXT)")
        .withVariable("tableName", getDefaultTmpTableName())
        .write(dsp);
  }

  @AfterEach
  public void dropTable() throws Exception {
    try {
      dropTmpTable(dsp);
    }
    finally {
      dsp.close();
    }
  }

  @Test
  public void runsAgainstTheExpectedDriverVersion() throws SQLException {
    String expectedVersion = System.getProperty("expectedPgjdbcVersion");
    assumeTrue(expectedVersion != null && !expectedVersion.isBlank(), "No expected pgjdbc version set");
    try (Connection connection = dsp.getWriter().getConnection()) {
      assertEquals(expectedVersion, connection.getMetaData().getDriverVersion());
    }
  }

  @Test
  public void eachEntryRunsWithItsOwnContext() throws SQLException {
    int[] results = SQLQuery.batchOf(
        insert(1, 1).withContext(Map.of("name", "first")),
        insert(2, 1).withContext(Map.of("name", "second")),
        insert(3, 1).withContext(Map.of("name", "third"))
    ).writeBatch(dsp);

    assertArrayEquals(new int[] {0, 1, 1, 1}, results);
    assertEquals(List.of("1:first", "2:second", "3:third"), rows());
  }

  @Test
  public void mixedEntriesWithAndWithoutContext() throws SQLException {
    int[] results = SQLQuery.batchOf(
        insertConstant(1, 1),
        insert(2, 1).withContext(Map.of("name", "second")),
        insertConstant(3, 1),
        insertConstant(4, 1),
        insert(5, 1).withContext(Map.of("name", "fifth")),
        insert(6, 1).withContext(Map.of("name", "sixth")),
        insertConstant(7, 1)
    ).writeBatch(dsp);

    assertArrayEquals(new int[] {0, 1, 1, 1, 1, 1, 1, 1}, results);
    assertEquals(List.of("1:none", "2:second", "3:none", "4:none", "5:fifth", "6:sixth", "7:none"), rows());
  }

  @Test
  public void firstQueryOfTheBatchRunsWithItsOwnContext() throws SQLException {
    SQLQuery batch = insert(1, 2).withContext(Map.of("name", "first"));
    batch.addBatch(insertConstant(2, 1));
    batch.addBatch(insert(3, 3).withContext(Map.of("name", "third")));

    assertArrayEquals(new int[] {2, 1, 3}, batch.writeBatch(dsp));
    assertEquals(List.of("1:first", "1:first", "2:none", "3:third", "3:third", "3:third"), rows());
  }

  @Test
  public void updateCountsCorrespondToTheQueries() throws SQLException {
    int[] results = SQLQuery.batchOf(
        insert(1, 3).withContext(Map.of("name", "a")),
        insertConstant(2, 0),
        insert(3, 5).withContext(Map.of("name", "b")),
        insertConstant(4, 2),
        new SQLQuery("UPDATE ${tableName} SET ctx = context()->>'name' WHERE entry = 4")
            .withVariable("tableName", getDefaultTmpTableName())
            .withContext(Map.of("name", "c")),
        new SQLQuery("DELETE FROM ${tableName} WHERE entry = 1")
            .withVariable("tableName", getDefaultTmpTableName())
    ).writeBatch(dsp);

    assertArrayEquals(new int[] {0, 3, 0, 5, 2, 2, 3}, results);
    assertEquals(List.of("3:b", "3:b", "3:b", "3:b", "3:b", "4:c", "4:c"), rows());
  }

  @Test
  public void failedBatchIsRolledBack() throws SQLException {
    SQLQuery batch = SQLQuery.batchOf(
        insert(1, 2).withContext(Map.of("name", "first")),
        insertConstant(2, 1),
        insert(3, 1).withContext(Map.of("name", "third")),
        new SQLQuery("INSERT INTO ${tableName} SELECT 1 / 0, context()->>'name'")
            .withVariable("tableName", getDefaultTmpTableName())
            .withContext(Map.of("name", "failing")),
        insertConstant(5, 1)
    );

    assertThrows(SQLException.class, () -> batch.writeBatch(dsp));
    assertEquals(List.of(), rows());

    //The connection pool must still provide usable connections after the rollback
    assertArrayEquals(new int[] {0, 1}, SQLQuery.batchOf(insert(1, 1).withContext(Map.of("name", "after"))).writeBatch(dsp));
    assertEquals(List.of("1:after"), rows());
  }

  /**
   * Inserts rowCount rows with the value of the context field "name".
   */
  private SQLQuery insert(int entry, int rowCount) {
    return new SQLQuery("INSERT INTO ${tableName} SELECT ${{entry}}, context()->>'name' FROM generate_series(1, ${{rowCount}})")
        .withVariable("tableName", getDefaultTmpTableName())
        .withQueryFragment("entry", "" + entry)
        .withQueryFragment("rowCount", "" + rowCount);
  }

  /**
   * Inserts rowCount rows without reading the context.
   */
  private SQLQuery insertConstant(int entry, int rowCount) {
    return new SQLQuery("INSERT INTO ${tableName} SELECT ${{entry}}, 'none' FROM generate_series(1, ${{rowCount}})")
        .withVariable("tableName", getDefaultTmpTableName())
        .withQueryFragment("entry", "" + entry)
        .withQueryFragment("rowCount", "" + rowCount);
  }

  private List<String> rows() throws SQLException {
    return new SQLQuery("SELECT entry, ctx FROM ${tableName} ORDER BY entry, ctx")
        .withVariable("tableName", getDefaultTmpTableName())
        .run(dsp, rs -> {
          List<String> rows = new ArrayList<>();
          while (rs.next())
            rows.add(rs.getInt("entry") + ":" + rs.getString("ctx"));
          return rows;
        });
  }
}

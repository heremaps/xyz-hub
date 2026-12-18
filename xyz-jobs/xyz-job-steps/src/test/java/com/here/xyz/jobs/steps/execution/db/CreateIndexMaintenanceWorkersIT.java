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

package com.here.xyz.jobs.steps.execution.db;

import static com.here.xyz.jobs.steps.impl.CreateIndex.withMaintenanceWorkers;
import static com.here.xyz.util.Random.randomAlpha;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.datasource.DatabaseSettings;
import com.here.xyz.util.db.datasource.DatabaseSettings.ScriptResourcePath;
import com.here.xyz.util.db.datasource.PooledDataSources;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Runs the index creation query of the CreateIndex step with {@link com.here.xyz.jobs.steps.impl.CreateIndex#withMaintenanceWorkers}
 * through the query wrapping of {@link DatabaseBasedStep} asynchronously, as the step does. The build then runs in the session
 * that asyncify() opens through dblink. The callbacks write into a log table instead of invoking the step lambda.
 */
public class CreateIndexMaintenanceWorkersIT {
  private static final String SCHEMA = "public";
  private static final String RUN_LABEL = "createIndexMaintenanceWorkersTestRun";
  private static final int ROW_COUNT = 1_000;
  private static final long WAIT_TIMEOUT_MILLIS = 60_000;
  private static final long POLL_INTERVAL_MILLIS = 100;

  //NOTE: Same connection coordinates as used by StepTestBase (which keeps them private).
  private static final DatabaseSettings DB_SETTINGS = new DatabaseSettings("testCreateIndexMaintenanceWorkers")
      .withApplicationName(CreateIndexMaintenanceWorkersIT.class.getSimpleName())
      .withHost(System.getProperty("pg.host", "localhost"))
      .withDb("postgres")
      .withUser("postgres")
      .withPassword("password")
      .withDbMaxPoolSize(2)
      .withScriptResourcePaths(List.of(
          new ScriptResourcePath("/sql", "jobs", "common"),
          new ScriptResourcePath("/jobs", "jobs")
      ));

  private final String runId = getClass().getSimpleName() + "_" + randomAlpha(5);
  private final String dataTable = runId + "_data";
  private final String logTable = runId + "_log";
  private DataSourceProvider dsp;
  private int baseline;

  @BeforeEach
  public void setup() throws SQLException {
    dsp = new PooledDataSources(DB_SETTINGS);
    new SQLQuery("""
        CREATE TABLE ${schema}.${dataTable} (i BIGINT, jsondata JSONB);
        CREATE TABLE ${schema}.${logTable} (kind TEXT, workers TEXT, error_code TEXT);
        """)
        .withVariable("schema", SCHEMA)
        .withVariable("dataTable", dataTable)
        .withVariable("logTable", logTable)
        .write(dsp);
    new SQLQuery("""
        INSERT INTO ${schema}.${dataTable}
          SELECT g, jsonb_build_object('properties', jsonb_build_object('foo', g)) FROM generate_series(1, #{rowCount}) g
        """)
        .withVariable("schema", SCHEMA)
        .withVariable("dataTable", dataTable)
        .withNamedParameter("rowCount", ROW_COUNT)
        .write(dsp);
    baseline = loadPooledSetting();
  }

  @AfterEach
  public void cleanup() throws Exception {
    if (dsp == null)
      return;
    try {
      new SQLQuery("DROP TABLE IF EXISTS ${schema}.${dataTable}; DROP TABLE IF EXISTS ${schema}.${logTable};")
          .withVariable("schema", SCHEMA)
          .withVariable("dataTable", dataTable)
          .withVariable("logTable", logTable)
          .write(dsp);
    }
    finally {
      dsp.close();
    }
  }

  @Test
  public void systemIndexBuildSeesTheSetting() throws Exception {
    int workers = baseline + 1;
    runIndexCreation(IndexHelper.buildSpaceTableIndexQuery(SCHEMA, dataTable, SystemIndex.VIZ), workers);

    assertBuildSawSetting(String.valueOf(workers));
    assertEquals(List.of(SystemIndex.VIZ.getIndexName(dataTable)), loadIndexNames());
  }

  @Test
  public void onDemandIndexBuildSeesTheSetting() throws Exception {
    int workers = baseline + 1;
    //Built as CreateIndex builds the query of an on-demand index on a table without partitions
    SQLQuery onDemandIndexQuery = SQLQuery.join(List.of(new SQLQuery(
        IndexHelper.buildOnDemandIndexCreationQuery(SCHEMA, dataTable, "foo", true).toExecutableQueryString())), ";");
    runIndexCreation(onDemandIndexQuery, workers);

    assertBuildSawSetting(String.valueOf(workers));
    assertEquals(1, loadIndexNames().size());
  }

  @Test
  public void unsetRunsNoSet() throws Exception {
    runIndexCreation(IndexHelper.buildSpaceTableIndexQuery(SCHEMA, dataTable, SystemIndex.VIZ), null);

    assertBuildSawSetting(String.valueOf(baseline));
    assertEquals(List.of(SystemIndex.VIZ.getIndexName(dataTable)), loadIndexNames());
  }

  private void assertBuildSawSetting(String expectedWorkers) throws Exception {
    waitForLogEntry("success");
    waitTillNotRunning();

    List<LogEntry> log = loadLog();
    assertEquals(List.of("step", "success"), log.stream().map(LogEntry::kind).sorted().toList(), "Log: " + log);
    LogEntry stepEntry = log.stream().filter(entry -> "step".equals(entry.kind())).findFirst().orElseThrow();
    assertEquals(expectedWorkers, stepEntry.workers());
    //Nothing leaks into the pooled connections
    assertEquals(baseline, loadPooledSetting());
  }

  private void runIndexCreation(SQLQuery indexCreationQuery, Integer maintenanceWorkers) throws SQLException {
    //Records the setting in the session and transaction of the build, right after the build
    SQLQuery stepQuery = new SQLQuery("""
        ${{indexCreation}};
        INSERT INTO ${schema}.${logTable} (kind, workers) VALUES ('step', current_setting('max_parallel_maintenance_workers'))
        """)
        .withQueryFragment("indexCreation", withMaintenanceWorkers(indexCreationQuery, maintenanceWorkers));
    SQLQuery successCallback = DatabaseBasedStep.deferAfterCommit(
        new SQLQuery("INSERT INTO ${schema}.${logTable} (kind) VALUES ('success')"));
    SQLQuery failureCallback = new SQLQuery("INSERT INTO ${schema}.${logTable} (kind, error_code) VALUES ('failure', SQLSTATE);");

    DatabaseBasedStep.wrapQuery(stepQuery, successCallback, failureCallback)
        .withVariable("schema", SCHEMA)
        .withVariable("logTable", logTable)
        .withAsync(true)
        .withLabel(RUN_LABEL, runId)
        .run(dsp);
  }

  private int loadPooledSetting() throws SQLException {
    return new SQLQuery("SHOW max_parallel_maintenance_workers").run(dsp, rs -> rs.next() ? Integer.parseInt(rs.getString(1)) : -1);
  }

  private List<String> loadIndexNames() throws SQLException {
    return new SQLQuery("SELECT indexname FROM pg_indexes WHERE schemaname = #{schema} AND tablename = #{table}")
        .withNamedParameter("schema", SCHEMA)
        .withNamedParameter("table", dataTable)
        .run(dsp, rs -> {
          List<String> names = new ArrayList<>();
          while (rs.next())
            names.add(rs.getString(1));
          return names;
        });
  }

  private void waitForLogEntry(String kind) throws Exception {
    long deadline = System.currentTimeMillis() + WAIT_TIMEOUT_MILLIS;
    while (loadLog().stream().noneMatch(entry -> kind.equals(entry.kind()))) {
      List<LogEntry> log = loadLog();
      assertTrue(System.currentTimeMillis() < deadline, "No " + kind + " entry after " + WAIT_TIMEOUT_MILLIS + "ms. Log: " + log);
      assertTrue(log.stream().noneMatch(entry -> "failure".equals(entry.kind())), "The build failed. Log: " + log);
      Thread.sleep(POLL_INTERVAL_MILLIS);
    }
  }

  private void waitTillNotRunning() throws Exception {
    long deadline = System.currentTimeMillis() + WAIT_TIMEOUT_MILLIS;
    while (SQLQuery.isRunning(dsp, false, RUN_LABEL, runId)) {
      assertTrue(System.currentTimeMillis() < deadline, "Queries still running after " + WAIT_TIMEOUT_MILLIS + "ms");
      Thread.sleep(POLL_INTERVAL_MILLIS);
    }
  }

  private List<LogEntry> loadLog() throws SQLException {
    return new SQLQuery("SELECT kind, workers, error_code FROM ${schema}.${logTable}")
        .withVariable("schema", SCHEMA)
        .withVariable("logTable", logTable)
        .run(dsp, rs -> {
          List<LogEntry> entries = new ArrayList<>();
          while (rs.next())
            entries.add(new LogEntry(rs.getString("kind"), rs.getString("workers"), rs.getString("error_code")));
          return entries;
        });
  }

  private record LogEntry(String kind, String workers, String errorCode) {}
}

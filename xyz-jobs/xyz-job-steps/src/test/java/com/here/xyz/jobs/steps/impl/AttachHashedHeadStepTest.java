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

package com.here.xyz.jobs.steps.impl;

import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.START_EXECUTION;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.INDEX_PLAN;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.hashedHeadLeafName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.here.xyz.jobs.steps.Step.InputSet;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The step AttachHashedHead after the step BuildHashedHeadIndexes on the detached hash-partitioned head of a loaded space, with the
 * deployed step lambda for the progress of the index builds.
 */
public class AttachHashedHeadStepTest extends StepTest {
  //Fewer concurrent leaves than in production, so that the local lambda starts fewer containers
  private static final int TEST_THREAD_COUNT = 4;
  private static final int FEATURES = 64;
  private static final String ON_DEMAND_PROPERTY = "p";

  @Test
  public void attachesTheHeadWithoutBuildingAnIndex() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, FEATURES, null);
    //The root without one of its system indexes, as after DropIndexes: its later creation must build nothing on the leaves
    execute("DROP INDEX public.\"" + SystemIndex.VIZ.getIndexName(table) + "\"");
    BuildHashedHeadIndexes build = runBuild(List.of(new OnDemandIndex().withPropertyPath(ON_DEMAND_PROPERTY)));
    //The defaults that the load of the head uses
    execute("ALTER TABLE " + head(table) + " ALTER COLUMN version SET DEFAULT 7, ALTER COLUMN author SET DEFAULT 'loader', "
        + "ALTER COLUMN operation SET DEFAULT 'I'");
    Map<String, Long> leafIndexes = leafIndexOids(table);

    AttachHashedHead attach = attachStep(build);
    sendLambdaStepRequestBlock(attach, true);

    assertTrue(headAttached(table), "The head must be attached");
    assertEquals(leafIndexes, leafIndexOids(table), "The attach must not build any index of a leaf");
    assertEquals(List.of(table + "_head_primKey", table + "_head_unique"),
        queryStrings("SELECT conname FROM pg_constraint WHERE conrelid = '" + head(table) + "'::REGCLASS AND contype IN ('u', 'p') "
            + "ORDER BY conname"));
    List<String> headIndexes = queryStrings("SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        + "WHERE i.indrelid = '" + head(table) + "'::REGCLASS AND i.indisvalid ORDER BY 1");
    assertEquals(2 + SystemIndex.values().length + 1, headIndexes.size(), "Unexpected indexes of the head: " + headIndexes);
    assertEquals(queryString("SELECT max(i) + 1 FROM public.\"" + table + "\""),
        queryString("SELECT nextval(pg_get_serial_sequence('public.\"" + table + "\"', 'i'))"), "The next i must follow the loaded ones");
    assertEquals("0", queryString("SELECT count(*) FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum "
        + "WHERE d.adrelid = '" + head(table) + "'::REGCLASS AND a.attname IN ('version', 'author', 'operation')"),
        "The defaults of the load must be dropped");
    assertEquals(String.valueOf(FEATURES), queryString("SELECT count(*) FROM public.\"" + table + "\""));

    //A second run finds the head attached
    sendLambdaStepRequestBlock(attachStep(build), true);
    assertTrue(headAttached(table));

    //The creation of the missing index of the root finds the index of the head and builds nothing on the leaves
    sendLambdaStepRequestBlock(new CreateIndex().withIndex(SystemIndex.VIZ).withSpaceId(SPACE_ID).withJobId(JOB_ID), true);
    assertEquals("true", queryString("SELECT i.indisvalid::TEXT FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        + "WHERE c.relname = '" + SystemIndex.VIZ.getIndexName(table) + "'"));
    assertEquals(leafIndexes, leafIndexOids(table), "The creation of the index of the root must not build any index of a leaf");
  }

  @Test
  public void attachesAHeadWithoutRows() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, 0, null);
    BuildHashedHeadIndexes build = runBuild(List.of());
    assertEquals(HASHED_HEAD_LEAF_COUNT * (2 + SystemIndex.values().length), leafIndexOids(table).size(),
        "All leaves of an empty head must have their indexes");

    sendLambdaStepRequestBlock(attachStep(build), true);

    assertTrue(headAttached(table));
    assertEquals("1", queryString("SELECT nextval(pg_get_serial_sequence('public.\"" + table + "\"', 'i'))"));
  }

  @Test
  public void anAutovacuumOfALeafDuringTheAttachDoesNotDeadlock() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, FEATURES, null);
    BuildHashedHeadIndexes build = runBuild(List.of());
    String leaf = "public.\"" + hashedHeadLeafName(table, 5) + "\"";
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try (Connection autovacuum = getTestDatabaseConnection(); Statement statement = autovacuum.createStatement()) {
      autovacuum.setAutoCommit(false);
      //An autovacuum of the freshly loaded leaf first locks the leaf ...
      statement.execute("LOCK TABLE " + leaf + " IN SHARE UPDATE EXCLUSIVE MODE");
      Future<?> attach = executor.submit(() -> {
        sendLambdaStepRequestBlock(attachStep(build), true);
        return null;
      });
      awaitLockWait(leaf, attach);
      //... and then the indexes of the leaf, here while the attach waits for the leaf
      statement.execute("ANALYZE " + leaf);
      autovacuum.commit();
      attach.get(60, TimeUnit.SECONDS);
    }
    finally {
      executor.shutdownNow();
    }
    assertTrue(headAttached(table), "The attach must not fail for the autovacuum of a leaf");
  }

  @Test
  public void aMissingLeafIndexFailsNotRetryableAndEmptiesTheLayer() throws Exception {
    String table = loadDetachedHashedHead(SPACE_ID, FEATURES, null);
    BuildHashedHeadIndexes build = runBuild(List.of());
    String missingIndex = IndexHelper.leafIndexNames(hashedHeadLeafName(table, 5), List.of(SystemIndex.values()), List.of()).get(4);
    execute("DROP INDEX public.\"" + missingIndex + "\"");

    AttachHashedHead attach = attachStep(build);
    //In a simulation, the failure of the execution is thrown
    RuntimeException e = assertThrows(RuntimeException.class, () -> sendLambdaStepRequest(attach, START_EXECUTION, true));
    StepException stepException = stepException(e);
    assertNotNull(stepException, "Expected a StepException as cause of " + e);
    assertFalse(stepException.isRetryable());
    assertTrue(stepException.getMessage().contains(missingIndex), stepException.getMessage());
    assertEquals("r", headRelkind(DB_URL, table), "The detached head is replaced by an empty single head");
    assertTrue(headAttached(table));
    assertEquals("0", queryString("SELECT count(*) FROM public.\"" + table + "\""));
  }

  private BuildHashedHeadIndexes runBuild(List<OnDemandIndex> onDemandIndexes) throws Exception {
    BuildHashedHeadIndexes build = new BuildHashedHeadIndexes()
        .withSpaceId(SPACE_ID)
        .withJobId(JOB_ID)
        .withOnDemandIndexes(onDemandIndexes)
        .withThreadCount(TEST_THREAD_COUNT);
    sendLambdaStepRequestBlock(build, true);
    return build;
  }

  private AttachHashedHead attachStep(BuildHashedHeadIndexes build) {
    return new AttachHashedHead()
        .withSpaceId(SPACE_ID)
        .withJobId(JOB_ID)
        .withInputSets(List.of(new InputSet(build.getOutputSet(INDEX_PLAN))));
  }

  /**
   * Waits until a session waits for a lock on the given relation, or fails if the given task ends before.
   */
  private void awaitLockWait(String relation, Future<?> task) throws Exception {
    long deadline = System.currentTimeMillis() + 30_000;
    while (!"true".equals(queryString("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = to_regclass('" + relation.replace("'", "''")
        + "') AND NOT granted)::TEXT"))) {
      if (task.isDone()) {
        task.get();
        fail("The attach ended without waiting for " + relation);
      }
      if (System.currentTimeMillis() > deadline)
        fail("Nothing waited for a lock on " + relation);
      Thread.sleep(50);
    }
  }

  private static StepException stepException(Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause())
      if (cause instanceof StepException stepException)
        return stepException;
    return null;
  }

  private static String head(String table) {
    return "public.\"" + table + "_head\"";
  }

  private String queryString(String sql) throws SQLException {
    List<String> values = queryStrings(sql);
    return values.isEmpty() ? null : values.get(0);
  }

  private List<String> queryStrings(String sql) throws SQLException {
    try (Connection connection = getTestDatabaseConnection(); Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      List<String> values = new ArrayList<>();
      while (rs.next())
        values.add(rs.getString(1));
      return values;
    }
  }

  private void execute(String sql) throws SQLException {
    try (Connection connection = getTestDatabaseConnection(); Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }
}

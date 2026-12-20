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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadIndexQueryBuilder;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The statement task of perform_statement_task() on a plain table that stands in for a leaf of a hash-partitioned head: each task
 * query commits one statement together with its number as the committed progress of the task, and a unique violation of the
 * unique index of a leaf fails with the duplicate-id error XYZ54.
 */
class LeafStatementTaskIT extends TaskReplayITBase {

  private record LeafTask(String leaf, String jobTable, HashedHeadIndexQueryBuilder queryBuilder) {}

  @Test
  void commitsOneStatementPerTaskQueryAndContinuesAfterAKilledCommit() throws Exception {
    LeafTask task = leafTask();
    String table = qualified(task.leaf());
    List<String> statements = List.of(
        "CREATE INDEX IF NOT EXISTS " + quote(task.leaf() + "_id") + " ON " + table + " (id)",
        //A statement with quotes
        "CREATE INDEX IF NOT EXISTS " + quote(task.leaf() + "_x") + " ON " + table + " ((jsondata->'properties'->'x'))",
        //A dollar-quoted block
        "DO $x$ BEGIN EXECUTE 'CREATE INDEX IF NOT EXISTS " + quote(task.leaf() + "_version") + " ON " + table
            + " (version)'; END $x$");

    for (int statementNo = 1; statementNo <= 2; statementNo++) {
      Report report = runTaskQuery(statementQuery(task, statementNo, statements, null), 1).get(0);
      assertEquals(statementNo, report.taskOutput().at("/progress/endI").asInt());
      assertEquals(3, report.taskOutput().get("total").asInt());
      assertEquals(task.leaf(), report.taskOutput().get("leaf").asText());
      assertEquals("LeafIndexOutput", report.taskOutput().get("type").asText());
      assertEquals(statementNo, indexCount(task), "Statement " + statementNo + " must have been committed.");
    }

    killAtCommit(task.jobTable(), statementQuery(task, 3, statements, null));
    assertEquals(2, indexCount(task), "The killed statement must not have been committed.");
    assertEquals("2", committedEndI(task), "The committed progress must stay at the last committed statement.");

    Report report = runTaskQuery(statementQuery(task, 3, statements, null), 1).get(0);
    assertEquals(3, report.taskOutput().at("/progress/endI").asInt());
    assertEquals(3, indexCount(task));
    assertEquals("3", committedEndI(task));
    assertEquals(List.of(), failures());
  }

  @Test
  void aDuplicateIdInTheUniqueIndexOfALeafFailsWithTheDuplicateIdError() throws Exception {
    LeafTask task = leafTask();
    execute("INSERT INTO " + qualified(task.leaf()) + " (id, version, next_version) VALUES ('a''b', 1, " + MAX_BIGINT + "), "
        + "('a''b', 2, " + MAX_BIGINT + "), ('c', 1, " + MAX_BIGINT + ")");
    List<String> statements = List.of("CREATE UNIQUE INDEX IF NOT EXISTS " + quote(task.leaf() + "_unique") + " ON "
        + qualified(task.leaf()) + " (id, next_version)");

    runTaskQuery(statementQuery(task, 1, statements, task.leaf()), 0);
    List<String> failures = failures();
    assertEquals(1, failures.size(), "Unexpected failures: " + failures);
    assertTrue(failures.get(0).startsWith("XYZ54: Duplicate ids in leaf " + task.leaf() + ":"), failures.get(0));
    assertTrue(failures.get(0).contains("a'b"), failures.get(0));

    //Without the leaf, the violation is reported as it is
    runTaskQuery(statementQuery(task, 1, statements, null), 0);
    failures = failures();
    assertEquals(2, failures.size(), "Unexpected failures: " + failures);
    assertTrue(failures.get(1).startsWith("23505: "), failures.get(1));
    assertEquals(0, indexCount(task));
  }

  private LeafTask leafTask() throws Exception {
    String leaf = nextName("leaf");
    String stepId = nextName("step");
    execute("CREATE TABLE " + qualified(leaf) + " (id TEXT, version BIGINT, next_version BIGINT, jsondata JSONB)");
    HashedHeadIndexQueryBuilder queryBuilder = new HashedHeadIndexQueryBuilder(new Space().withId(leaf), null, stepId, schema, leaf,
        null);
    execute(queryBuilder.buildTaskTableStatement().substitute().text());
    String jobTable = "job_data_" + stepId;
    execute("INSERT INTO " + qualified(jobTable) + " (task_input, started) VALUES ('{}', true)");
    return new LeafTask(leaf, jobTable, queryBuilder);
  }

  private SQLQuery statementQuery(LeafTask task, int statementNo, List<String> statements, String uniqueLeaf) {
    return task.queryBuilder().buildStatementTaskQuery(TASK_ID, task.leaf(), statementNo, statements, uniqueLeaf, STEP_PAYLOAD,
        LAMBDA_ARN, LAMBDA_REGION, failureCallback());
  }

  private long indexCount(LeafTask task) throws Exception {
    return queryLong("SELECT count(*) FROM pg_indexes WHERE schemaname = '" + schema + "' AND tablename = '" + task.leaf() + "'");
  }

  private String committedEndI(LeafTask task) throws Exception {
    return queryString("SELECT committed_output #>> '{progress,endI}' FROM " + qualified(task.jobTable()) + " WHERE task_id = "
        + TASK_ID);
  }
}

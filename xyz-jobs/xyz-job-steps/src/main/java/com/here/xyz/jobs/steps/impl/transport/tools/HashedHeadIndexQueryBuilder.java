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

package com.here.xyz.jobs.steps.impl.transport.tools;

import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;
import java.util.List;

/**
 * Builds the task queries of a step that runs a list of statements per task, one statement per task query, e.g., the index builds
 * of the leaves of a hash-partitioned head. Each task query runs perform_statement_task() of transport.sql, which stores the number
 * of the committed statement as the committed progress of the task ({@code progress.endI}), so a retry or resume of the task
 * continues after the last committed statement.
 */
public class HashedHeadIndexQueryBuilder extends TaskedSpaceBasedQueryBuilder {
  /**
   * The dollar-quote tags of perform_statement_task(). A literal cannot protect the dollar-quoted block of the function from its own
   * tags, so a statement must not contain them.
   */
  private static final List<String> RESERVED_DOLLAR_QUOTE_TAGS = List.of("$wrappedouter$", "$wrappedinner$");

  public HashedHeadIndexQueryBuilder(Space space, SpaceContext context, String stepId, String schema, String rootTable,
      String superRootTable) {
    super(space, context, stepId, schema, rootTable, superRootTable);
  }

  /**
   * Accepts a progress update only if it reports a later statement than the stored one, so a duplicate or late report does not
   * start a statement twice.
   */
  @Override
  protected SQLQuery buildTaskOutputUpdateCondition() {
    return new SQLQuery("""
        finalized = false
        AND (
          task_output IS NULL
          OR COALESCE((task_output #>> '{taskOutput,progress,endI}')::BIGINT, -1)
             < COALESCE((#{taskUpdate}::JSONB #>> '{taskOutput,progress,endI}')::BIGINT, -1)
        )
        """);
  }

  @Override
  protected boolean usesCommittedOutput() {
    return true;
  }

  /**
   * Builds the task query that runs one statement of a task.
   *
   * @param statementNo The number of the statement to run, starting at 1
   * @param statements All statements of the task, as executable texts
   * @param uniqueLeaf The leaf whose unique index the statement builds, or null for any other statement. A duplicate id then fails
   *     the task with SQL state XYZ54 instead of 23505.
   * @throws IllegalArgumentException If the statement contains a dollar-quote tag of perform_statement_task()
   */
  public SQLQuery buildStatementTaskQuery(int taskId, String leaf, int statementNo, List<String> statements, String uniqueLeaf,
      String stepPayload, String lambdaArn, String lambdaRegion, String failureCallback) {
    if (statementNo < 1 || statementNo > statements.size())
      throw new IllegalArgumentException("Statement " + statementNo + " does not exist, the task has " + statements.size());
    String statement = statements.get(statementNo - 1);
    for (String tag : RESERVED_DOLLAR_QUOTE_TAGS)
      if (statement.contains(tag))
        throw new IllegalArgumentException("A statement of a task must not contain the dollar-quote tag " + tag + ": " + statement);

    return new SQLQuery("SELECT perform_statement_task(#{taskId}, #{leaf}, #{statementNo}, #{statementCount}, #{statement}, "
        + "#{uniqueLeaf}::TEXT, #{stepPayload}::JSON->'step', #{lambdaFunctionArn}, #{lambdaRegion}, '${{failureCallback}}')")
        .withContext(getQueryContext())
        .withAsync(true)
        .withNamedParameter("taskId", taskId)
        .withNamedParameter("leaf", leaf)
        .withNamedParameter("statementNo", statementNo)
        .withNamedParameter("statementCount", statements.size())
        .withNamedParameter("statement", statement)
        .withNamedParameter("uniqueLeaf", uniqueLeaf)
        .withNamedParameter("stepPayload", stepPayload)
        .withNamedParameter("lambdaFunctionArn", lambdaArn)
        .withNamedParameter("lambdaRegion", lambdaRegion)
        .withQueryFragment("failureCallback", failureCallback);
  }
}

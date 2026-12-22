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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HashedHeadIndexQueryBuilderTest {
  private static final List<String> STATEMENTS = List.of("CREATE INDEX a ON t (id)", "CREATE INDEX b ON t ((jsondata->'x'))");
  private final HashedHeadIndexQueryBuilder queryBuilder = new HashedHeadIndexQueryBuilder(new Space().withId("space"), null,
      "step", "xyz", "root", null);

  @Test
  void passesTheStatementAndItsPositionAsParameters() {
    SQLQuery query = queryBuilder.buildStatementTaskQuery(3, "root_head_h3", 2, STATEMENTS, null, "{}", "arn", "region",
        "PERFORM 1;");
    Map<String, Object> parameters = query.getNamedParameters();
    assertEquals(3, parameters.get("taskId"));
    assertEquals("root_head_h3", parameters.get("leaf"));
    assertEquals(2, parameters.get("statementNo"));
    assertEquals(2, parameters.get("statementCount"));
    assertEquals("CREATE INDEX b ON t ((jsondata->'x'))", parameters.get("statement"));
    assertNull(parameters.get("uniqueLeaf"));
    assertTrue(query.text().startsWith("SELECT perform_statement_task("));
    assertTrue(query.isAsync());
  }

  @Test
  void passesTheSchemaAndStepIdInTheContext() {
    SQLQuery query = queryBuilder.buildStatementTaskQuery(1, "leaf", 1, STATEMENTS, "leaf", "{}", "arn", "region", "PERFORM 1;");
    assertEquals("xyz", query.getContext().get("schema"));
    assertEquals("step", query.getContext().get("stepId"));
    assertEquals("leaf", query.getNamedParameters().get("uniqueLeaf"));
  }

  @Test
  void rejectsAStatementWithADollarQuoteTagOfTheTaskFunction() {
    for (String tag : List.of("$wrappedinner$", "$wrappedouter$"))
      assertThrows(IllegalArgumentException.class, () -> queryBuilder.buildStatementTaskQuery(1, "leaf", 1,
          List.of("DO " + tag + " BEGIN END " + tag), null, "{}", "arn", "region", "PERFORM 1;"));
  }

  @Test
  void rejectsAStatementNumberOutsideTheStatements() {
    assertThrows(IllegalArgumentException.class, () -> queryBuilder.buildStatementTaskQuery(1, "leaf", 3, STATEMENTS, null, "{}",
        "arn", "region", "PERFORM 1;"));
  }
}

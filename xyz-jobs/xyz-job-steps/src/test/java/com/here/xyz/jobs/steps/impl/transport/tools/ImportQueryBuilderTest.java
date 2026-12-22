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

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.EXTENSION;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.SUPER;
import static com.here.xyz.events.UpdateStrategy.DEFAULT_UPDATE_STRATEGY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.events.UpdateStrategy;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ImportInput;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.FeatureWriterQueryBuilder.FeatureWriterQueryContextBuilder;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ImportQueryBuilderTest {

  @Test
  void buildsExpressQueryForCompositeDefaultContext() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10),
        DEFAULT,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    SQLQuery query = queryBuilder.buildExpressImportFromTmpTableTaskQuery(
        1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;"
    );

    assertEquals("xyz.\"extension_table\"", query.getNamedParameters().get("targetTable"));
    assertEquals("xyz.\"super_table\"", query.getNamedParameters().get("superTable"));
    assertEquals("DEFAULT", query.getNamedParameters().get("spaceContext"));
    assertTrue(query.substitute().text().contains("perform_express_import_from_tmp_table_task"));
  }

  @Test
  void bindsTheBaseTableToTheConfiguredExtensionVersion() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10).withExtension(new Space.Extension().withSpaceId("base").withVersion(7L)),
        DEFAULT,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    Map<String, Object> queryContext = queryBuilder.getQueryContext();

    assertEquals(List.of("super_table", "extension_table"), queryContext.get("tables"));
    //Positionally aligned with the tables: the base is bound to version 7, the write target is never bound
    assertEquals(Arrays.asList(7L, null), queryContext.get("tableBoundVersions"));
  }

  @Test
  void leavesTheBaseTableUnboundWithoutAConfiguredExtensionVersion() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10).withExtension(new Space.Extension().withSpaceId("base")),
        DEFAULT,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    assertNull(queryBuilder.getQueryContext().get("tableBoundVersions"),
        "An unbound composite has to keep the query context it produced before bound base versions existed");
  }

  @Test
  void leavesANonCompositeSpaceUnbound() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10),
        DEFAULT,
        "step",
        "xyz",
        "target_table",
        null,
        37
    );

    Map<String, Object> queryContext = queryBuilder.getQueryContext();

    assertEquals(List.of("target_table"), queryContext.get("tables"));
    assertNull(queryContext.get("tableBoundVersions"));
  }

  @Test
  void passesTheBoundBaseVersionToTheExpressImport() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10).withExtension(new Space.Extension().withSpaceId("base").withVersion(7L)),
        DEFAULT,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    SQLQuery query = queryBuilder.buildExpressImportFromTmpTableTaskQuery(
        1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;"
    );

    assertEquals(7L, query.getNamedParameters().get("superBoundVersion"));
  }

  @Test
  void passesNoBoundBaseVersionForAnUnboundComposite() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10).withExtension(new Space.Extension().withSpaceId("base")),
        DEFAULT,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    SQLQuery query = queryBuilder.buildExpressImportFromTmpTableTaskQuery(
        1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;"
    );

    assertNull(query.getNamedParameters().get("superBoundVersion"),
        "An unbound base has to keep being probed at its HEAD");
  }

  @Test
  void passesNoBoundBaseVersionForExtensionContext() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10).withExtension(new Space.Extension().withSpaceId("base").withVersion(7L)),
        EXTENSION,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    SQLQuery query = queryBuilder.buildExpressImportFromTmpTableTaskQuery(
        1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;"
    );

    assertNull(query.getNamedParameters().get("superTable"));
    assertNull(query.getNamedParameters().get("superBoundVersion"),
        "The base is not visible with context=EXTENSION, so there is nothing to bind");
  }

  @Test
  void requestsTheCountsOfTheFeatureWriterImportOnly() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(new Space().withVersionsToKeep(10), DEFAULT, "step", "xyz",
        "target_table", null, 37);

    SQLQuery featureWriterImport = queryBuilder.buildImportFromTmpTableTaskQuery(1, 1, "owner", 2, false,
        UpdateStrategy.DEFAULT_DELETE_STRATEGY, "{}", "lambda", "region", "PERFORM 1;");
    assertEquals(true, featureWriterImport.context(FeatureWriterQueryContextBuilder.COUNT_WRITTEN));

    //Other queries do not call write_features, and the shared query context must not be changed
    assertNull(queryBuilder.getQueryContext().get(FeatureWriterQueryContextBuilder.COUNT_WRITTEN));
  }

  @Test
  void rejectsSuperContext() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10),
        SUPER,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    assertThrows(IllegalArgumentException.class, () -> queryBuilder.buildExpressImportFromTmpTableTaskQuery(
        1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;"));
  }

  @Test
  void targetsExtensionTableForExtensionContext() {
    ImportQueryBuilder queryBuilder = new ImportQueryBuilder(
        new Space().withVersionsToKeep(10),
        EXTENSION,
        "step",
        "xyz",
        "extension_table",
        "super_table",
        37
    );

    SQLQuery query = queryBuilder.buildExpressImportFromTmpTableTaskQuery(
        1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;"
    );

    assertEquals("xyz.\"extension_table\"", query.getNamedParameters().get("targetTable"));
    assertNull(query.getNamedParameters().get("superTable"));
    assertEquals("EXTENSION", query.getNamedParameters().get("spaceContext"));
    assertTrue(queryBuilder.buildNextVersionQuery("extension_table")
        .substitute().text().contains("\"extension_table_version_seq\""));
  }

  @Test
  void passesSchemaAndStepIdInTheContextOfTheImportTaskQueries() {
    ImportQueryBuilder queryBuilder = importQueryBuilder();
    ImportInput input = new ImportInput("bucket", "key", "region", 10, 2);

    List<SQLQuery> queries = List.of(
        //Into an empty layer (insert trigger, replace_target_contents = false) and into the temporary table of the task
        queryBuilder.buildImportTaskQuery(Format.GEOJSON, 1, input, "{}", "lambda", "region", false, "PERFORM 1;"),
        queryBuilder.buildImportTaskQuery(Format.GEOJSON, 1, input, "{}", "lambda", "region", true, "PERFORM 1;"),
        queryBuilder.buildImportFromTmpTableTaskQuery(1, 1, "owner", 2, false, DEFAULT_UPDATE_STRATEGY, "{}", "lambda", "region",
            "PERFORM 1;"),
        queryBuilder.buildExpressImportFromTmpTableTaskQuery(1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;"));

    //store_committed_output() in transport.sql resolves the job table of the step from them
    for (SQLQuery query : queries) {
      assertEquals("xyz", query.getContext().get("schema"), query.text());
      assertEquals("step", query.getContext().get("stepId"), query.text());
    }
  }

  @Test
  void loadsTheRowFormatIntoTheHeadPartitionAndTheOtherFormatsAsBefore() {
    ImportQueryBuilder queryBuilder = importQueryBuilder();
    ImportInput input = new ImportInput("bucket", "key", "region", 10, 2);

    Map<String, Object> rows = queryBuilder.buildImportTaskQuery(Format.ROWS_JSONB_V1, 1, input, "{}", "lambda", "region", false,
        "PERFORM 1;").getNamedParameters();
    Map<String, Object> intoEmptyLayer = queryBuilder.buildImportTaskQuery(Format.GEOJSON, 1, input, "{}", "lambda", "region", false,
        "PERFORM 1;").getNamedParameters();
    Map<String, Object> intoTemporaryTable = queryBuilder.buildImportTaskQuery(Format.GEOJSON, 1, input, "{}", "lambda", "region",
        true, "PERFORM 1;").getNamedParameters();

    assertEquals("xyz.\"target_table_head\"", rows.get("targetTable"));
    assertEquals("ROWS_JSONB_V1", rows.get("format"));
    assertEquals(false, rows.get("replaceTargetContents"));
    assertEquals("xyz.\"target_table\"", intoEmptyLayer.get("targetTable"));
    assertEquals("GEOJSON", intoEmptyLayer.get("format"));
    assertEquals(false, intoEmptyLayer.get("replaceTargetContents"));
    assertEquals("xyz.\"" + queryBuilder.getTemporaryDataTableName(1) + "\"", intoTemporaryTable.get("targetTable"));
    assertEquals(true, intoTemporaryTable.get("replaceTargetContents"));
  }

  @Test
  void createsTheTaskTableWithACommittedOutputColumn() {
    assertTrue(importQueryBuilder().buildTaskTableStatement().substitute().text().contains("committed_output JSONB"));
  }

  @Test
  void restoresTheTaskOutputFromTheCommittedOutputOnRetryAndResume() {
    ImportQueryBuilder queryBuilder = importQueryBuilder();

    String resume = queryBuilder.buildResetTaskItemWhichAreNotFinalizedStatement().substitute().text();
    String retry = queryBuilder.buildResetTaskForRetryStatement(1).substitute().text();

    assertTrue(resume.contains("task_output = CASE WHEN committed_output IS NULL THEN NULL"), resume);
    assertTrue(retry.contains("task_output = CASE WHEN finalized THEN task_output ELSE CASE WHEN committed_output IS NULL"), retry);
  }

  @Test
  void keepsTheTaskOutputOnRetryAndResumeOfStepsWithoutCommittedOutput() {
    TaskedSpaceBasedQueryBuilder queryBuilder = new TaskedSpaceBasedQueryBuilder(new Space().withVersionsToKeep(10), DEFAULT,
        "step", "xyz", "t", null);

    String resume = queryBuilder.buildResetTaskItemWhichAreNotFinalizedStatement().substitute().text();
    String retry = queryBuilder.buildResetTaskForRetryStatement(1).substitute().text();

    assertFalse(resume.contains("committed_output"), resume);
    assertFalse(resume.contains("task_output"), resume);
    assertFalse(retry.contains("committed_output"), retry);
    assertFalse(retry.contains("task_output"), retry);
  }

  @Test
  void resendsACommittedTaskOutputWithoutStoringItAgain() {
    SQLQuery query = importQueryBuilder().buildResendCommittedOutputQuery(3, "{\"type\":\"ImportOutput\"}", "{}", "lambda", "region");

    assertEquals(3, query.getNamedParameters().get("taskId"));
    String text = query.substitute().text();
    assertTrue(text.contains("report_task_progress"), text);
    assertFalse(text.contains("store_committed_output"), text);
  }

  private static ImportQueryBuilder importQueryBuilder() {
    return new ImportQueryBuilder(new Space().withVersionsToKeep(10), DEFAULT, "step", "xyz", "target_table", null, 37);
  }

  @Test
  void dropsTheColumnDefaultsOfTheLoadOnTheHead() {
    assertEquals("ALTER TABLE \"xyz\".\"t_head\" ALTER COLUMN version DROP DEFAULT, ALTER COLUMN author DROP DEFAULT, "
        + "ALTER COLUMN operation DROP DEFAULT", ImportQueryBuilder.buildDropImportColumnDefaultsQuery("xyz", "t_head")
        .withLabelsEnabled(false).substitute().text());
  }

  @Test
  void setsTheColumnDefaultsOfTheLoadWithAnEscapedAuthor() {
    assertEquals("ALTER TABLE \"xyz\".\"t_head\" ALTER COLUMN version SET DEFAULT 7, ALTER COLUMN author SET DEFAULT 'o''wner', "
        + "ALTER COLUMN operation SET DEFAULT 'I'", ImportQueryBuilder.buildSetImportColumnDefaultsQuery("xyz", "t_head", 7, "o'wner")
        .withLabelsEnabled(false).substitute().text());
  }
}

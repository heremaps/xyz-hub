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

import com.here.xyz.events.ContextAwareEvent;
import com.here.xyz.events.UpdateStrategy;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ImportInput;
import com.here.xyz.models.hub.Space;
import com.here.xyz.util.db.SQLQuery;

import com.here.xyz.util.db.pg.FeatureWriterQueryBuilder.FeatureWriterQueryContextBuilder;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.SUPER;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.ROWS_JSONB_V1;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;

public class ImportQueryBuilder extends TaskedSpaceBasedQueryBuilder {
  private static final String TMP_TABLE_SUFFIX = "_tmp_tbl_";
  /**
   * The default maximum number of features per batch of a FeatureWriter import, see perform_import_from_tmp_table_task() in
   * transport.sql.
   */
  public static final int DEFAULT_FEATURE_WRITER_BATCH_MAX_FEATURES = 50_000;
  protected final double featureWriterBatchSizeInMb;
  protected final int featureWriterBatchMaxFeatures;

  public ImportQueryBuilder(Space space, ContextAwareEvent.SpaceContext context, String stepId,
                               String schema, String rootTable, String superRootTable, double featureWriterBatchSizeInMb) {
    this(space, context, stepId, schema, rootTable, superRootTable, featureWriterBatchSizeInMb,
        DEFAULT_FEATURE_WRITER_BATCH_MAX_FEATURES);
  }

  public ImportQueryBuilder(Space space, ContextAwareEvent.SpaceContext context, String stepId,
                               String schema, String rootTable, String superRootTable, double featureWriterBatchSizeInMb,
                               int featureWriterBatchMaxFeatures) {
    super(space, context, stepId, schema, rootTable, superRootTable);
    this.featureWriterBatchSizeInMb = featureWriterBatchSizeInMb;
    this.featureWriterBatchMaxFeatures = featureWriterBatchMaxFeatures;
  }

  @Override
  protected SQLQuery buildTaskOutputUpdateCondition() {
    //Missing progress represents phase 1, which is accepted only while no output has been stored.
    return new SQLQuery("""
        finalized = false
        AND (
          task_output IS NULL
          OR COALESCE((task_output #>> '{taskOutput,progress,endI}')::BIGINT, -1)
             < COALESCE((#{taskUpdate}::JSONB #>> '{taskOutput,progress,endI}')::BIGINT, -1)
        )
        """);
  }

  /**
   * Sums up the {@code written} of the batches. A batch is counted once, as {@link #buildTaskOutputUpdateCondition()} rejects
   * duplicate updates. store_committed_output() in transport.sql sums up the committed output the same way.
   */
  @Override
  protected SQLQuery buildTaskOutputMergeExpression() {
    return new SQLQuery("""
        (${{defaultMerge}}) || CASE
          WHEN (#{taskUpdate}::JSONB) #> '{taskOutput,written}' IS NULL THEN '{}'::JSONB
          ELSE jsonb_build_object('written', jsonb_build_object(
            'inserted', COALESCE((task_output #>> '{taskOutput,written,inserted}')::BIGINT, 0)
                      + COALESCE(((#{taskUpdate}::JSONB) #>> '{taskOutput,written,inserted}')::BIGINT, 0),
            'updated', COALESCE((task_output #>> '{taskOutput,written,updated}')::BIGINT, 0)
                      + COALESCE(((#{taskUpdate}::JSONB) #>> '{taskOutput,written,updated}')::BIGINT, 0),
            'deleted', COALESCE((task_output #>> '{taskOutput,written,deleted}')::BIGINT, 0)
                      + COALESCE(((#{taskUpdate}::JSONB) #>> '{taskOutput,written,deleted}')::BIGINT, 0),
            'rows', COALESCE((task_output #>> '{taskOutput,written,rows}')::BIGINT, 0)
                      + COALESCE(((#{taskUpdate}::JSONB) #>> '{taskOutput,written,rows}')::BIGINT, 0)
          ))
        END
        """)
        .withQueryFragment("defaultMerge", super.buildTaskOutputMergeExpression());
  }

  @Override
  protected boolean usesCommittedOutput() {
    return true;
  }

  public SQLQuery buildNextVersionQuery(String versionTable){
    return new SQLQuery("SELECT nextval('${schema}.${sequence}')")
            .withVariable("schema", schema)
            .withVariable("sequence", versionTable + "_version_seq");
  }

  public SQLQuery buildImportTaskQuery(Format format, Integer taskId, ImportInput taskInput, String serializedImportStep,
                                       String lambdaArn, String ownLambdaRegion,
                                       boolean useFeatureWriter, String failureCallback){

    //The row format holds final rows of an empty layer: they go directly into the head partition, never through the FeatureWriter
    boolean rows = format == ROWS_JSONB_V1;
    boolean intoTemporaryTable = useFeatureWriter && !rows;
    String targetTable = rows ?
            schema+".\"" + rootTable + HEAD_TABLE_SUFFIX + "\""
            : intoTemporaryTable ?
            schema+".\"" + getTemporaryDataTableName(taskId) + "\""
            : schema+".\"" + rootTable + "\"";

    return new SQLQuery(
            "SELECT perform_import_from_s3_task(#{taskId}, #{schema}, to_regclass(#{targetTable}), #{format}, " +
                    "#{s3Bucket}, #{s3Key}, #{s3Region}, #{filesize}, #{targetVersion}, #{replaceTargetContents}, "
                    + "#{stepPayload}::JSON->'step', " +
                    "#{lambdaFunctionArn}, #{lambdaRegion}, '${{failureCallback}}')")
            .withContext(getQueryContext())
            .withAsync(true)
            .withNamedParameter("taskId", taskId)
            .withNamedParameter("schema", schema)
            .withNamedParameter("targetTable", targetTable)
            .withNamedParameter("format", format.name())
            .withNamedParameter("s3Bucket", taskInput.s3Bucket())
            .withNamedParameter("s3Key", taskInput.s3Key())
            .withNamedParameter("s3Region", taskInput.s3Region())
            .withNamedParameter("filesize", taskInput.fileByteSize())
            .withNamedParameter("targetVersion",taskInput.targetVersion())
            .withNamedParameter("replaceTargetContents", intoTemporaryTable)
            .withNamedParameter("stepPayload", serializedImportStep)
            .withNamedParameter("lambdaFunctionArn", lambdaArn)
            .withNamedParameter("lambdaRegion", ownLambdaRegion)
            .withQueryFragment("failureCallback", failureCallback);
  }

  /**
   * Builds a task query which only resends the given, already committed task output, without writing any data.
   * It is used for a task whose work was committed, but whose progress report got lost. The output goes through a task
   * query and its regular progress callback on purpose: the step then finalizes the task in onAsyncUpdate() like any other
   * task, instead of needing a second way to finalize tasks and start the next ones.
   */
  public SQLQuery buildResendCommittedOutputQuery(int taskId, String serializedTaskOutput, String serializedImportStep,
                                                  String lambdaArn, String ownLambdaRegion) {
    return new SQLQuery("SELECT report_task_progress(#{lambdaFunctionArn}, #{lambdaRegion}, #{stepPayload}::JSON->'step', "
            + "#{taskId}, #{taskOutput}::JSONB)")
            .withContext(getQueryContext())
            .withAsync(true)
            .withNamedParameter("lambdaFunctionArn", lambdaArn)
            .withNamedParameter("lambdaRegion", ownLambdaRegion)
            .withNamedParameter("stepPayload", serializedImportStep)
            .withNamedParameter("taskId", taskId)
            .withNamedParameter("taskOutput", serializedTaskOutput);
  }

  /**
   * Drops the defaults of the columns version, author and operation of a head that an import into an empty layer loaded with them,
   * so that the head has the defaults of the space table again, which has none on these columns. On a partitioned head, it drops
   * them on all its leaves as well. Dropping a default that does not exist does nothing.
   */
  public static SQLQuery buildDropImportColumnDefaultsQuery(String schema, String headTable) {
    return new SQLQuery("ALTER TABLE ${schema}.${headTable} ALTER COLUMN version DROP DEFAULT, ALTER COLUMN author DROP DEFAULT, "
        + "ALTER COLUMN operation DROP DEFAULT")
        .withVariable("schema", schema)
        .withVariable("headTable", headTable);
  }

  /**
   * Sets the defaults of the columns version, author and operation of a head that an import of row files loads, which the row files
   * do not contain. On a partitioned head, they reach all its leaves. See {@link #buildDropImportColumnDefaultsQuery(String, String)}.
   */
  public static SQLQuery buildSetImportColumnDefaultsQuery(String schema, String headTable, long version, String author) {
    return new SQLQuery("ALTER TABLE ${schema}.${headTable} ALTER COLUMN version SET DEFAULT ${{version}}, "
        + "ALTER COLUMN author SET DEFAULT ${{author}}, ALTER COLUMN operation SET DEFAULT 'I'")
        .withVariable("schema", schema)
        .withVariable("headTable", headTable)
        .withQueryFragment("version", Long.toString(version))
        .withQueryFragment("author", author == null ? "NULL" : "'" + author.replace("'", "''") + "'");
  }

  /**
   * Reads the default of the column version of the given head as text, e.g. {@code 5}; no row if it has none.
   */
  public static SQLQuery buildLoadImportVersionDefaultQuery(String schema, String headTable) {
    return new SQLQuery("SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid = d.adrelid "
        + "AND a.attnum = d.adnum WHERE d.adrelid = to_regclass(#{head}) AND a.attname = 'version'")
        .withNamedParameter("head", "\"" + schema.replace("\"", "\"\"") + "\".\"" + headTable.replace("\"", "\"\"") + "\"");
  }

  public SQLQuery buildCreateImportTriggerForEmptyLayers(String targetAuthor, long targetSpaceVersion, boolean retainMetadata){
    return new SQLQuery("CREATE OR REPLACE TRIGGER insertTrigger BEFORE INSERT ON ${schema}.${table} "
            + "FOR EACH ROW EXECUTE PROCEDURE ${triggerFunction}('${{author}}', ${{spaceVersion}}, ${{retainMetadata}});")
            .withQueryFragment("spaceVersion", "" + targetSpaceVersion)
            .withQueryFragment("author", targetAuthor)
            .withQueryFragment("retainMetadata", "" + retainMetadata)
            .withVariable("triggerFunction", "tasked_import_from_s3_trigger_for_empty_layer")
            .withVariable("schema", schema)
            .withVariable("table", rootTable);
  }

  public SQLQuery buildTemporaryDataTableForImportQuery(int taskId){
    String tableFields ="  jsondata TEXT, i BIGSERIAL PRIMARY KEY";
    return new SQLQuery("CREATE TABLE IF NOT EXISTS ${schema}.${table} (${{tableFields}} )")
            .withQueryFragment("tableFields", tableFields)
            .withVariable("schema", schema )
            .withVariable("table", getTemporaryDataTableName(taskId));
  }

  public SQLQuery dropTemporaryDataTableForImportQuery(int taskId){
    return new SQLQuery("DROP TABLE IF EXISTS ${schema}.${table} ;")
            .withVariable("schema", schema )
            .withVariable("table", getTemporaryDataTableName(taskId));
  }

  public SQLQuery buildTriggerCleanUpStatement(){
    //Delete trigger - if present
   return new SQLQuery("DROP TRIGGER IF EXISTS insertTrigger ON ${schema}.${table};")
      .withVariable("schema", schema)
      .withVariable("table", rootTable);
  }

  //perpetration for finalCleanUp
  public SQLQuery buildDropAllTemporaryTablesByTaskItemCount(int taskItemCount) {
    if (taskItemCount <= 0) {
      return SQLQuery.batchOf(List.of());
    }

    List<SQLQuery> dropQueries = new java.util.ArrayList<>();
    for (int taskId = 1; taskId <= taskItemCount; taskId++) {
      dropQueries.add(dropTemporaryDataTableForImportQuery(taskId));
    }
    return SQLQuery.batchOf(dropQueries);
  }

  public String getTemporaryDataTableName(int taskId) {
    return getTemporaryJobTableName() + TMP_TABLE_SUFFIX + taskId;
  }

  /**
   * Builds a task query which imports features from the temporary trigger table using i-range reads.
   */
  public SQLQuery buildImportFromTmpTableTaskQuery(Integer taskId, long rangeStart,
                                                   String author, long currentVersion, boolean isPartial, UpdateStrategy updateStrategy,
                                                   String serializedImportStep, String lambdaArn, String ownLambdaRegion,
                                                   String failureCallback) {

    return new SQLQuery(
            "SELECT perform_import_from_tmp_table_task(#{taskId}, to_regclass(#{sourceTable}), #{rangeStart}, #{targetMb}, #{maxFeatures}, "
                    + "#{author}, #{currentVersion}, #{isPartial}, #{onExists}, #{onNotExists}, #{onVersionConflict}, "
                    + "#{onMergeConflict}, #{stepPayload}::JSON->'step', #{lambdaFunctionArn}, #{lambdaRegion}, '${{failureCallback}}')")
            .withContext(buildCountingQueryContext())
            .withAsync(true)
            .withNamedParameter("taskId", taskId)
            .withNamedParameter("sourceTable", getTemporaryDataTableName(taskId))
            .withNamedParameter("rangeStart", rangeStart)
            .withNamedParameter("targetMb", featureWriterBatchSizeInMb)
            .withNamedParameter("maxFeatures", featureWriterBatchMaxFeatures)
            .withNamedParameter("author", author)
            .withNamedParameter("currentVersion", currentVersion)
            .withNamedParameter("isPartial", isPartial)
            .withNamedParameter("onExists", updateStrategy.onExists() == null ? null : updateStrategy.onExists().name())
            .withNamedParameter("onNotExists", updateStrategy.onNotExists() == null ? null : updateStrategy.onNotExists().name())
            .withNamedParameter("onVersionConflict", updateStrategy.onVersionConflict() == null ? null : updateStrategy.onVersionConflict().name())
            .withNamedParameter("onMergeConflict", updateStrategy.onMergeConflict() == null ? null : updateStrategy.onMergeConflict().name())
            .withNamedParameter("stepPayload", serializedImportStep)
            .withNamedParameter("lambdaFunctionArn", lambdaArn)
            .withNamedParameter("lambdaRegion", ownLambdaRegion)
            .withQueryFragment("failureCallback", failureCallback);
  }

  private Map<String, Object> buildCountingQueryContext() {
    Map<String, Object> queryContext = new HashMap<>(getQueryContext());
    queryContext.put(FeatureWriterQueryContextBuilder.COUNT_WRITTEN, true);
    return queryContext;
  }

  /**
   * Builds the default import query which writes staged features directly with PostgreSQL.
   */
  public SQLQuery buildExpressImportFromTmpTableTaskQuery(Integer taskId, long rangeStart,
                                                          String author, long currentVersion, boolean historyEnabled,
                                                          String serializedImportStep, String lambdaArn,
                                                          String ownLambdaRegion, String failureCallback) {
    ContextAwareEvent.SpaceContext effectiveContext = context == null ? DEFAULT : context;
    if (effectiveContext == SUPER)
      throw new IllegalArgumentException("Importing data with context SUPER is not supported.");
    String visibleSuperTable = effectiveContext == DEFAULT ? superRootTable : null;
    //Only relevant while the base is actually visible, and only if it is bound to a specific version
    Long superBoundVersion = visibleSuperTable == null || space.getExtension() == null
            ? null : space.getExtension().getVersion();

    return new SQLQuery(
            "SELECT perform_express_import_from_tmp_table_task(#{taskId}, to_regclass(#{sourceTable}), "
                    + "to_regclass(#{targetTable}), to_regclass(#{superTable}), #{spaceContext}, "
                    + "#{rangeStart}, #{targetMb}, #{author}, #{currentVersion}, #{historyEnabled}, "
                    + "#{superBoundVersion}, "
                    + "#{stepPayload}::JSON->'step', #{lambdaFunctionArn}, #{lambdaRegion}, '${{failureCallback}}')")
            .withContext(getQueryContext())
            .withAsync(true)
            .withNamedParameter("taskId", taskId)
            .withNamedParameter("sourceTable", getTemporaryDataTableName(taskId))
            .withNamedParameter("targetTable", schema + ".\"" + rootTable + "\"")
            .withNamedParameter("superTable",
                    visibleSuperTable == null ? null : schema + ".\"" + visibleSuperTable + "\"")
            .withNamedParameter("spaceContext", effectiveContext.name())
            .withNamedParameter("rangeStart", rangeStart)
            .withNamedParameter("targetMb", featureWriterBatchSizeInMb)
            .withNamedParameter("author", author)
            .withNamedParameter("currentVersion", currentVersion)
            .withNamedParameter("historyEnabled", historyEnabled)
            .withNamedParameter("superBoundVersion", superBoundVersion)
            .withNamedParameter("stepPayload", serializedImportStep)
            .withNamedParameter("lambdaFunctionArn", lambdaArn)
            .withNamedParameter("lambdaRegion", ownLambdaRegion)
            .withQueryFragment("failureCallback", failureCallback);
  }

  /**
   * Builds a query to load the target version from one non-finalized task item.
   * <p>
   * During resume, non-finalized task items may have a newer target version than finalized ones.
   * Restricting the lookup to pending work ensures that resumed tasks keep writing with a consistent version.
   * </p>
   *
   * @return The SQL query selecting a single pending task item's {@code targetVersion}.
   */
  public SQLQuery buildLoadTargetVersionFromTaskInputStatement() {
    return new SQLQuery("""
            SELECT (task_input->>'targetVersion')::BIGINT AS target_version
                FROM ${schema}.${table}
            WHERE finalized = false
                LIMIT 1;
        """)
            .withVariable("schema", schema)
            .withVariable("table", getTemporaryJobTableName());
  }

  /**
   * Builds a query to update the target version in task inputs of all non-finalized task items.
   * <p>
   * Finalized items are intentionally excluded because their data was already written with their original version.
   * </p>
   *
   * @param targetVersion The new target version to store in pending task inputs.
   * @return The SQL query updating pending task items.
   */
  public SQLQuery buildUpdateTaskItemsTargetVersionStatement(long targetVersion) {
    return new SQLQuery("""
            UPDATE ${schema}.${table}
                SET task_input = jsonb_set(task_input, '{targetVersion}', to_jsonb(#{targetVersion}::BIGINT))
                WHERE finalized = false;
        """)
            .withVariable("schema", schema)
            .withVariable("table", getTemporaryJobTableName())
            .withNamedParameter("targetVersion", targetVersion);
  }
}

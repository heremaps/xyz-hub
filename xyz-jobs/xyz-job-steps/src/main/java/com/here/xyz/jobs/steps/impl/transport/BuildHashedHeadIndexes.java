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

import static com.here.xyz.jobs.steps.Step.Visibility.SYSTEM;
import static com.here.xyz.jobs.steps.impl.CreateIndex.withMaintenanceWorkers;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_EXECUTE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_ASYNC_FAILURE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_ASYNC_SUCCESS;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.checkLeafMaintenanceWorkMem;
import static com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadSettings.leafMaintenanceWorkMem;
import static com.here.xyz.util.db.pg.IndexHelper.buildLeafIndexQueries;
import static com.here.xyz.util.db.pg.IndexHelper.buildResolveOnDemandDatatypesQuery;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HASHED_HEAD_LEAF_COUNT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.buildLoadDuplicateIdsQuery;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.JobClientInfo;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.impl.tools.ResourceAndTimeCalculator;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.LeafIndexInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.LeafIndexOutput;
import com.here.xyz.jobs.steps.impl.transport.tools.HashedHeadIndexQueryBuilder;
import com.here.xyz.jobs.steps.outputs.HashedHeadIndexPlan;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper.Index;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.db.pg.SQLError;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper.HeadLayout;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * Builds the indexes and unique constraints of each leaf of the detached hash-partitioned head of a space table, after an import
 * into an empty layer has loaded it. Each leaf is one task, whose statements (see IndexHelper#buildLeafIndexQueries()) run one per
 * task query, so a resume continues after the last committed index. All leaves are built at the same time.
 * <p>
 * The step attaches nothing: the step AttachHashedHead builds the indexes of the head from those of the leaves and attaches the head.
 * The step registers the indexes it built as the output {@link #INDEX_PLAN} for it.
 * </p>
 * <p>
 * A duplicate id in a leaf fails its unique index with the SQL state XYZ54. That is not retryable: the step lists the duplicate ids
 * of the leaf in its error message and drops the detached head with its rows, so the layer is empty again.
 * </p>
 */
public class BuildHashedHeadIndexes extends TaskedSpaceBasedStep<BuildHashedHeadIndexes, LeafIndexInput, LeafIndexOutput> {
  /**
   * The indexes built on the leaves ({@link HashedHeadIndexPlan}), for the step that attaches the head.
   */
  public static final String INDEX_PLAN = "indexPlan";
  static final List<SystemIndex> SYSTEM_INDEXES = List.of(SystemIndex.values());
  static final String DUPLICATE_IDS_PREFIX = "Duplicate ids in leaf ";
  static final int MAX_LISTED_DUPLICATE_IDS = 100;
  private static final int DUPLICATE_LISTING_TIMEOUT_SECONDS = 120;
  //The statement of IndexHelper#buildLeafIndexQueries() that builds the unique index of a leaf, which fails on a duplicate id
  static final int UNIQUE_INDEX_STATEMENT_NO = 1;

  /**
   * The on-demand indexes to build, the searchable properties of the space.
   */
  @JsonView({Internal.class, Static.class})
  private List<OnDemandIndex> onDemandIndexes = List.of();

  @JsonView({Internal.class, Static.class})
  private int estimatedSeconds = -1;

  //The layout of the head and the datatypes of the on-demand indexes, as read by prepareExecution() for createTaskItems()
  @JsonIgnore
  private HeadLayout headLayout;
  @JsonIgnore
  private Map<String, String> onDemandDatatypes = Map.of();
  @JsonIgnore
  private HashedHeadIndexQueryBuilder queryBuilder;

  {
    //One task per leaf, all of them at the same time
    threadCount = HASHED_HEAD_LEAF_COUNT;
    addOutputSets(List.of(new OutputSet(INDEX_PLAN, SYSTEM, true)));
  }

  public List<OnDemandIndex> getOnDemandIndexes() {
    return onDemandIndexes;
  }

  public void setOnDemandIndexes(List<OnDemandIndex> onDemandIndexes) {
    this.onDemandIndexes = onDemandIndexes == null ? List.of() : onDemandIndexes;
  }

  public BuildHashedHeadIndexes withOnDemandIndexes(List<OnDemandIndex> onDemandIndexes) {
    setOnDemandIndexes(onDemandIndexes);
    return this;
  }

  /**
   * The step reads no version of the space, so it needs no version ref.
   */
  @Override
  public void prepare(String owner, JobClientInfo ownerAuth) throws ValidationException {}

  @Override
  protected boolean queryRunsOnWriter() {
    return true;
  }

  /**
   * All leaves start at once, without the ramp-up of the other tasked steps: the leaves are fewer than the cap of the concurrency.
   */
  @Override
  protected int getCurrentMaxThreadCount(long scalingElapsedMillis) {
    return Math.max(Math.min(threadCount, MAX_THREAD_COUNT), 1);
  }

  @Override
  protected void prepareExecution(boolean resume) throws SQLException, TooManyResourcesClaimed, WebClientException {
    //Checked before anything else, also on a resume. The import has checked the value before its load already, so this fails only if
    //the setting changed since. That is retryable: the loaded rows stay in the head.
    checkLeafMaintenanceWorkMem(leafMaintenanceWorkMem(), true);
    try {
      headLayout = loadHeadLayout();
      if (headLayout.exists() && headLayout.attached()) {
        infoLog(STEP_EXECUTE, "The head is attached already, there is nothing to build.");
        return;
      }
      if (!isDetachedHashedHead(headLayout))
        throw new StepException("The table of space " + getSpaceId() + " has no detached hash-partitioned head to build the indexes "
            + "of: " + headLayout).withRetryable(false);
      if (!resume) {
        //Resolved once for all leaves: the statements and datatypes are kept in the task items, so a resume builds the same indexes
        onDemandDatatypes = resolveOnDemandDatatypes();
        logHeadSize();
      }
    }
    catch (Exception e) {
      StepException transientFailure = toRetryableIfTransient("Unable to prepare the index builds of space " + getSpaceId(), e);
      if (transientFailure != null)
        throw transientFailure;
      throw e;
    }
  }

  private Map<String, String> resolveOnDemandDatatypes() throws WebClientException, SQLException, TooManyResourcesClaimed {
    if (onDemandIndexes.isEmpty())
      return Map.of();
    List<String> propertyPaths = onDemandIndexes.stream().map(OnDemandIndex::getPropertyPath).toList();
    return runReadQuerySync(buildResolveOnDemandDatatypesQuery(getSchema(dbWriter()), headTable(), propertyPaths), dbWriter(), 0,
        rs -> {
          Map<String, String> datatypes = new LinkedHashMap<>();
          while (rs.next())
            datatypes.put(rs.getString("property_path"), rs.getString("datatype"));
          return datatypes;
        });
  }

  private void logHeadSize() throws WebClientException, TooManyResourcesClaimed {
    try {
      long headBytes = runReadQuerySync(new SQLQuery("SELECT xyz_tree_total_relation_size(format('%I.%I', #{schema}::TEXT, "
          + "#{headTable}::TEXT)::REGCLASS)")
          .withNamedParameter("schema", getSchema(dbWriter()))
          .withNamedParameter("headTable", headTable()), dbWriter(), 0, rs -> rs.next() ? rs.getLong(1) : -1);
      infoLog(STEP_EXECUTE, "Building the indexes of " + headLayout.leaves().size() + " leaves. The head has " + headBytes
          + " bytes, the estimate of the input is " + getUncompressedUploadBytesEstimation() + " bytes.");
    }
    catch (SQLException e) {
      warnLog(STEP_EXECUTE, "Unable to read the size of the head: " + e.getMessage());
    }
  }

  private String headTable() throws WebClientException {
    return getRootTableName(space()) + HEAD_TABLE_SUFFIX;
  }

  @Override
  protected List<LeafIndexInput> createTaskItems() throws WebClientException, SQLException, TooManyResourcesClaimed {
    if (!isDetachedHashedHead(headLayout))
      return List.of();
    List<LeafIndexInput> items = new ArrayList<>();
    for (int remainder = 0; remainder < headLayout.leaves().size(); remainder++) {
      String leaf = headLayout.leaves().get(remainder);
      items.add(new LeafIndexInput(leaf, remainder, onDemandDatatypes));
    }
    return items;
  }

  /**
   * @return The executable statements that build the indexes and constraints of the leaf, unique index first. They are built for each
   *     task query instead of being kept in the task item: the text of a task item is inlined into its insert, which does not keep
   *     the backslashes of the escaped quotes of a statement in JSON.
   */
  static List<String> leafStatements(String schema, String leaf, Map<String, String> onDemandDatatypes) {
    //Without the labels of a query, which only the task query needs
    return buildLeafIndexQueries(schema, leaf, SYSTEM_INDEXES, onDemandDatatypes).stream()
        .map(query -> query.withLabelsEnabled(false).toExecutableQueryString())
        .toList();
  }

  @Override
  protected SQLQuery buildTaskQuery(Integer taskId, LeafIndexInput taskInput, String failureCallback)
      throws TooManyResourcesClaimed, WebClientException {
    LeafIndexOutput stored;
    try {
      stored = loadTaskOutput(taskId);
    }
    catch (SQLException e) {
      throw retryableStepFailure("Unable to load the progress of task " + taskId, e);
    }
    List<String> statements = leafStatements(taskInput);
    return leafTaskQuery(taskId, taskInput, statements, nextStatementNo(stored, statements.size()), failureCallback);
  }

  @Override
  protected void onTaskProgress(int taskId, LeafIndexOutput output) throws WebClientException, SQLException, TooManyResourcesClaimed {
    LeafIndexInput input = loadTaskInput(taskId);
    if (input == null)
      throw new StepException("The task " + taskId + " does not exist.");
    String failureCallback = buildFailureCallbackQuery().substitute().text().replaceAll("'", "''");
    List<String> statements = leafStatements(input);
    runReadQueryAsync(withTaskIdLabel(leafTaskQuery(taskId, input, statements, nextStatementNo(output, statements.size()),
        failureCallback), taskId), dbWriter(), 0, false);
  }

  @Override
  protected boolean isTaskFinalized(int taskId, LeafIndexOutput output) {
    return output.progress() != null && output.progress().endI() >= output.total();
  }

  /**
   * @return The number of the statement after the last committed one. If all are committed already (a report got lost), the last
   *     one: it builds nothing anymore, and its report finalizes the task.
   */
  static int nextStatementNo(LeafIndexOutput stored, int statementCount) {
    if (stored == null || stored.progress() == null)
      return 1;
    return (int) Math.min(stored.progress().endI() + 1, statementCount);
  }

  private List<String> leafStatements(LeafIndexInput input) throws WebClientException {
    return leafStatements(getSchema(dbWriter()), input.leaf(), input.onDemandDatatypes() == null ? Map.of() : input.onDemandDatatypes());
  }

  private SQLQuery leafTaskQuery(int taskId, LeafIndexInput input, List<String> statements, int statementNo, String failureCallback)
      throws WebClientException {
    return buildLeafTaskQuery(queryBuilder(), taskId, input, statements, statementNo, new LambdaStepRequest().withStep(this).serialize(),
        getwOwnLambdaArn().toString(), getwOwnLambdaArn().getRegion(), failureCallback, maintenanceWorkersSetting(),
        leafMaintenanceWorkMem());
  }

  /**
   * The task query of one statement of a leaf, with the settings of its database session in front: maintenance_work_mem and, if
   * set, max_parallel_maintenance_workers. The query runs in a session of its own in one transaction, so both cover exactly the one
   * statement.
   */
  static SQLQuery buildLeafTaskQuery(HashedHeadIndexQueryBuilder queryBuilder, int taskId, LeafIndexInput input, List<String> statements,
      int statementNo, String stepPayload, String lambdaArn, String lambdaRegion, String failureCallback, Integer maintenanceWorkers,
      String maintenanceWorkMem) {
    SQLQuery taskQuery = queryBuilder.buildStatementTaskQuery(taskId, input.leaf(), statementNo, statements,
        uniqueLeaf(input, statementNo), stepPayload, lambdaArn, lambdaRegion, failureCallback);
    return withLeafMaintenanceWorkMem(withMaintenanceWorkers(taskQuery, maintenanceWorkers), maintenanceWorkMem)
        //The context of a fragment is not taken over, the task function reads the job table from it
        .withContext(taskQuery.getContext())
        .withAsync(true);
  }

  /**
   * @return The leaf if the statement builds its unique index, otherwise null
   */
  static String uniqueLeaf(LeafIndexInput input, int statementNo) {
    return statementNo == UNIQUE_INDEX_STATEMENT_NO ? input.leaf() : null;
  }

  /**
   * Prepends a SET LOCAL of maintenance_work_mem to the query. The value is embedded into the text, because the query runs in the
   * session of asyncify(), so it is checked first.
   */
  static SQLQuery withLeafMaintenanceWorkMem(SQLQuery query, String maintenanceWorkMem) {
    checkLeafMaintenanceWorkMem(maintenanceWorkMem, true);
    return new SQLQuery("SET LOCAL maintenance_work_mem = '" + maintenanceWorkMem + "';\n${{query}}")
        .withQueryFragment("query", query);
  }

  private static Integer maintenanceWorkersSetting() {
    return Config.instance == null ? null : Config.instance.CREATE_INDEX_MAX_PARALLEL_MAINTENANCE_WORKERS;
  }

  /**
   * Only a duplicate id is fatal. Every other failure, e.g., a lost connection or a canceled build, is retried by a resume.
   */
  @Override
  protected boolean isRetryableAsyncFailure() {
    return !SQLError.DUPLICATE_IDS_AFTER_LOAD.errorCode.equals(getStatus().getErrorCode());
  }

  /**
   * Runs in the failure callback of the leaf with the duplicate id: stops the builds of the other leaves, lists the duplicate ids of
   * the leaf in the error message and drops the detached head. If another leaf has done so already, the head is gone and the error
   * message stays as the database reported it.
   */
  @Override
  protected void onFatalAsyncFailure() throws Exception {
    HeadLayout layout = loadHeadLayout();
    if (!isDetachedHashedHead(layout)) {
      infoLog(STEP_ON_ASYNC_FAILURE, "The detached head was removed already.");
      return;
    }
    String message = getStatus().getErrorMessage();
    String leaf = failingLeaf(message, layout.leaves());
    //So that the listing competes with no build
    killAsyncQueries(dbWriter());
    if (leaf != null)
      getStatus().setErrorMessage(listDuplicateIds(leaf, message));
    dropDetachedHashedHead();
  }

  /**
   * @return The leaf that the duplicate-id error of perform_statement_task() names, or null if it names none of the given leaves
   */
  static String failingLeaf(String message, List<String> leaves) {
    if (message == null)
      return null;
    return leaves.stream().filter(leaf -> message.contains(DUPLICATE_IDS_PREFIX + leaf + ":")).findFirst().orElse(null);
  }

  private String listDuplicateIds(String leaf, String message) throws WebClientException, TooManyResourcesClaimed {
    try {
      DuplicateIds duplicates = runReadQuerySync(buildLoadDuplicateIdsQuery(getSchema(dbWriter()), leaf, MAX_LISTED_DUPLICATE_IDS)
          .withTimeout(DUPLICATE_LISTING_TIMEOUT_SECONDS), dbWriter(), 0, rs -> {
        long count = 0;
        List<String> ids = new ArrayList<>();
        while (rs.next()) {
          count = rs.getLong("duplicate_ids");
          ids.add(rs.getString("id"));
        }
        return new DuplicateIds(count, ids);
      });
      return duplicates.ids().isEmpty() ? message : duplicateIdsMessage(leaf, duplicates.count(), duplicates.ids());
    }
    catch (SQLException e) {
      errorLog(STEP_ON_ASYNC_FAILURE, e, "Unable to list the duplicate ids of leaf " + leaf);
      return missingDuplicateIdsMessage(leaf, e.getSQLState(), message);
    }
  }

  private record DuplicateIds(long count, List<String> ids) {}

  static String duplicateIdsMessage(String leaf, long count, List<String> ids) {
    return DUPLICATE_IDS_PREFIX + leaf + ": " + count + " ids occur more than once. First " + ids.size() + " in byte order: "
        + XyzSerializable.serialize(ids) + ". Other leaves may hold further duplicates, which are not listed.";
  }

  /**
   * @param message The message of the database, which names one duplicate id
   */
  static String missingDuplicateIdsMessage(String leaf, String sqlState, String message) {
    String prefix = DUPLICATE_IDS_PREFIX + leaf + ": ";
    String detail = message != null && message.contains(prefix) ? message.substring(message.indexOf(prefix) + prefix.length())
        : message;
    return prefix + "the list of duplicate ids is missing (" + sqlState + "). " + detail;
  }

  @Override
  protected void processFinalizedTasks(List<FinalizedTaskItem<LeafIndexInput, LeafIndexOutput>> finalizedTaskItems)
      throws IOException, WebClientException {
    Map<String, String> datatypes = finalizedTaskItems.isEmpty() || finalizedTaskItems.get(0).input().onDemandDatatypes() == null
        ? Map.of() : finalizedTaskItems.get(0).input().onDemandDatatypes();
    HashedHeadIndexPlan plan = new HashedHeadIndexPlan()
        .withSystemIndexes(SYSTEM_INDEXES)
        .withOnDemandDatatypes(datatypes);
    //A second registration on a resume replaces the first
    plan.setFileName(INDEX_PLAN + ".json");
    infoLog(STEP_ON_ASYNC_SUCCESS, "The indexes of " + finalizedTaskItems.size() + " leaves are built: " + plan.serialize());
    try {
      registerOutputs(List.of(plan), INDEX_PLAN);
    }
    catch (Exception e) {
      StepException transientFailure = toRetryableIfTransient("Unable to register the index plan of space " + getSpaceId(), e);
      if (transientFailure != null)
        throw transientFailure;
      throw e;
    }
  }

  /**
   * Changes the space's table in a way that is not bound to versions.
   */
  @Override
  public List<Claim> declareClaims() {
    return List.of(Claim.structural(getSpaceId()));
  }

  @Override
  public List<Load> getNeededResources() {
    try {
      return List.of(new Load().withResource(db()).withEstimatedVirtualUnits(calculateOverallNeededACUs()));
    }
    catch (WebClientException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * All leaves build indexes of every kind at the same time, so the step needs the ACUs of all its indexes at once.
   */
  @Override
  protected double calculateOverallNeededACUs() {
    return neededAcus(getUncompressedUploadBytesEstimation(), onDemandIndexes);
  }

  static double neededAcus(long byteSize, List<OnDemandIndex> onDemandIndexes) {
    ResourceAndTimeCalculator calculator = ResourceAndTimeCalculator.getInstance();
    return indexes(onDemandIndexes).mapToDouble(index -> calculator.calculateNeededIndexAcus(byteSize, index)).sum();
  }

  private static Stream<Index> indexes(List<OnDemandIndex> onDemandIndexes) {
    return Stream.concat(SYSTEM_INDEXES.stream(), onDemandIndexes.stream());
  }

  @Override
  public int getTimeoutSeconds() {
    return 24 * 3600;
  }

  /**
   * The time of the builds of all indexes of the space, which the leaves share.
   */
  @Override
  public int getEstimatedExecutionSeconds() {
    if (estimatedSeconds < 0) {
      ResourceAndTimeCalculator calculator = ResourceAndTimeCalculator.getInstance();
      long byteSize = getUncompressedUploadBytesEstimation();
      estimatedSeconds = indexes(onDemandIndexes)
          .mapToInt(index -> calculator.calculateIndexCreationTimeInSeconds(getSpaceId(), byteSize, index)).sum()
          / HASHED_HEAD_LEAF_COUNT;
    }
    return estimatedSeconds;
  }

  @Override
  public String getDescription() {
    return "Builds the indexes of the leaves of the hash-partitioned head of space " + getSpaceId();
  }

  @Override
  protected HashedHeadIndexQueryBuilder createTaskQueryBuilder() {
    return queryBuilder();
  }

  private HashedHeadIndexQueryBuilder queryBuilder() {
    if (queryBuilder == null)
      queryBuilder = initQueryBuilder(HashedHeadIndexQueryBuilder::new);
    return queryBuilder;
  }
}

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
import static com.here.xyz.jobs.steps.execution.db.Database.DatabaseRole.WRITER;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_EXECUTE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_ASYNC_FAILURE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_ASYNC_SUCCESS;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_ASYNC_UPDATE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_STATE_CHECK;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.UNKNOWN;
import static com.here.xyz.util.web.XyzWebClient.WebClientException;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonView;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.here.xyz.XyzSerializable;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.JobClientInfo;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.ProcessUpdate;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.execution.db.Database;
import com.here.xyz.jobs.steps.impl.SpaceBasedStep;
import com.here.xyz.jobs.steps.impl.transport.tasks.TaskPayload;
import com.here.xyz.jobs.steps.impl.transport.tasks.TaskProgress;
import com.here.xyz.jobs.steps.impl.transport.tools.DatabaseStepQueryBuilder;
import com.here.xyz.jobs.steps.impl.transport.tools.TaskedSpaceBasedQueryBuilder;
import com.here.xyz.jobs.steps.outputs.Output;
import com.here.xyz.jobs.steps.outputs.S3Marker;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.models.geojson.exceptions.InvalidGeometryException;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.psql.query.QueryBuilder.QueryBuildingException;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.web.XyzWebClient;
import com.here.xyz.util.web.XyzWebClient.ErrorResponseException;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Abstract base class for space-based job steps that execute tasks in parallel.
 * <p>
 * Responsibilities:
 * <ul>
 *   <li>Manages task creation, execution, and progress tracking for distributed processing.</li>
 *   <li>Handles resource allocation and compute unit estimation.</li>
 *   <li>Provides hooks for subclasses to implement task-specific logic, SQL query building, and output processing.</li>
 *   <li>Supports asynchronous updates and finalization of tasks.</li>
 * </ul>
 *
 * @param <T> The concrete subclass type.
 * @param <I> The input payload type for each task.
 * @param <O> The output payload type for each task.
 */
public abstract class TaskedSpaceBasedStep<T extends TaskedSpaceBasedStep, I extends TaskPayload, O extends TaskPayload>
        extends SpaceBasedStep<T> {
  private static final Logger logger = LogManager.getLogger();
  /** Marker output-set key/file prefix used to indicate successful step finalization. */
  public static final String FINALIZATION_MARKER = "finalized_marker";
  /** Suffix of the label identifier used to tag task queries with their taskId in {@code pg_stat_activity}. */
  private static final String TASK_ID_LABEL_SUFFIX = "#taskId";
  /** Timeout of the query which counts the running task queries on a database, see {@link #getMaxTasksPerDatabase()}. */
  private static final int TASK_COUNT_QUERY_TIMEOUT_SECONDS = 10;
  /** Number of consecutive unknown running-query checks before a task is considered retryable. */
  public static final Integer MAX_UNKNOWN_TASK_QUERY_CHECKS = 3;
  /** Maximum number of retry attempts, for a server side killed single, before failing retry handling. */
  public static final Integer MAX_TASK_RETRY_ATTEMPTS = 3;
  /**
   * Hard ceiling for the concurrency of a single step, regardless of its configured {@link #threadCount}, unless the step overrides
   * {@link #getMaxThreadCount()}.
   */
  public static final int MAX_THREAD_COUNT = 25;
  /**
   * Number of tasks a step is allowed to run concurrently right after it was started or resumed. Never exceeds the
   * {@link #threadCount} configured for the step, see {@link #getCurrentMaxThreadCount(long)}.
   */
  public static final int INITIAL_THREAD_COUNT = 3;
  /** Time that has to pass before the concurrency limit is raised again. */
  public static final long THREAD_SCALE_COOLDOWN_TIME = 2 * 60 * 1000L;
  /** Number of threads the concurrency limit grows by, per elapsed cooldown interval. */
  public static final int THREAD_SCALE_INCREMENT = 3;
  /**
   * Time a step without task items waits for its success callback, before a STATE_CHECK reports the success instead.
   * See {@link #getExecutionState()}.
   */
  static final long NO_TASKS_SUCCESS_CALLBACK_TIMEOUT = 2 * 60 * 1000L;
  private TaskedSpaceBasedQueryBuilder taskedSpaceBasedQueryBuilder;

  {
    setOutputSets(List.of(new OutputSet(FINALIZATION_MARKER, SYSTEM, true)));
  }

  @JsonView({Internal.class, Static.class})
  protected int threadCount = 8;

  @JsonView({Internal.class, Static.class})
  private boolean noTasksCreated = false;

  //When a step without task items requested its success callback, 0 if it did not request one (see #getExecutionState()).
  //NOTE: status.startedAt can not be used instead, it gets reset by every RUNNING heartbeat of a STATE_CHECK.
  @JsonView({Internal.class, Static.class})
  private long successCallbackRequestedAt = 0;

  @JsonIgnore
  private boolean finalizedOnResume = false;

  @JsonView({Internal.class, Static.class})
  protected int taskItemCount = -1;
  @JsonView({Internal.class, Static.class})
  protected SpaceContext context;
  @JsonView({Internal.class, Static.class})
  protected Ref versionRef;
  @JsonView({Internal.class, Static.class})
  protected long spaceCreatedAt;
  @JsonView({Internal.class, Static.class})
  protected long minSpaceVersion = -1;
  @JsonView({Internal.class, Static.class})
  protected long maxSpaceVersion = -1;
  /**
   * The version B a composite space binds its base space to, or null if the space does not extend a specific base version.
   * Taken at submit from the same space snapshot that is persisted in the cached spaces and read by the query builders at execution.
   */
  @JsonView({Internal.class, Static.class})
  protected Long boundBaseVersion;
  //Whether the step got finalized (incl. its clean-up) while resetting the task items of a previous attempt
  @JsonIgnore
  private boolean finalizedOnTaskItemReset = false;

  public Ref getVersionRef() {
    return versionRef;
  }

  public void setVersionRef(Ref versionRef) {
    this.versionRef = versionRef;
  }

  public T withVersionRef(Ref versionRef) {
    setVersionRef(versionRef);
    return (T) this;
  }

  public long getSpaceCreatedAt() {
    return spaceCreatedAt;
  }

  public void setSpaceCreatedAt(long spaceCreatedAt) {
    this.spaceCreatedAt = spaceCreatedAt;
  }

  public T withSpaceCreatedAt(long spaceCreatedAt) {
    setSpaceCreatedAt(spaceCreatedAt);
    return (T) this;
  }

  public long getMinSpaceVersion() {
    return minSpaceVersion;
  }

  public void setMinSpaceVersion(long minSpaceVersion) {
    this.minSpaceVersion = minSpaceVersion;
  }

  public T withMinSpaceVersion(long minSpaceVersion) {
    setMinSpaceVersion(minSpaceVersion);
    return (T) this;
  }

  public long getMaxSpaceVersion() {
    return maxSpaceVersion;
  }

  public void setMaxSpaceVersion(long maxSpaceVersion) {
    this.maxSpaceVersion = maxSpaceVersion;
  }

  public T withMaxSpaceVersion(long maxSpaceVersion) {
    setMaxSpaceVersion(maxSpaceVersion);
    return (T) this;
  }

  public Long getBoundBaseVersion() {
    return boundBaseVersion;
  }

  public SpaceContext getContext() {
    return this.context;
  }

  public void setContext(SpaceContext context) {
    this.context = context;
  }

  public T withContext(SpaceContext context) {
    setContext(context);
    return (T) this;
  }

  public int getThreadCount() {
    return threadCount;
  }

  public void setThreadCount(int threadCount) {
    this.threadCount = threadCount;
  }

  public T withThreadCount(int threadCount) {
    setThreadCount(threadCount);
    return (T) this;
  }

  /**
   * Determines whether the SQL query for a task should run on the writer database.
   *
   * Implementations should return {@code true} if the query requires write access (e.g., modifies data),
   * or {@code false} if it can run on a read-only replica.
   *
   * @return {@code true} if the query must run on the writer DB, {@code false} otherwise.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws SQLException If a database access error occurs.
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   */
  protected abstract boolean queryRunsOnWriter()
          throws WebClientException, SQLException, TooManyResourcesClaimed;

  /**
   * Creates generic task items in the taskAndStatistic table.
   * {@code createTaskItems} is used to generate the task data for each thread.
   *
   * @return The number of task items created.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws SQLException If an error occurs while executing SQL queries.
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   * @throws QueryBuildingException If an error occurs while building the SQL query.
   */
  protected abstract List<I> createTaskItems()
          throws WebClientException, SQLException, TooManyResourcesClaimed, QueryBuildingException;

  /**
   * Builds the SQL query for processing a specific task.
   * <p>
   * Implementations should construct and return the SQLQuery required to execute the task logic
   * for the given schema, task ID, and input payload.
   * Please review the reference SQL function implementation {@code perform_example_task(..)} in transport.sql.
   * </p>
   *
   * @param taskId The unique identifier of the task.
   * @param taskInput The input payload for the task.
   * @return The SQLQuery to execute for the task.
   * @throws QueryBuildingException If an error occurs while building the SQL query.
   * @throws TooManyResourcesClaimed If too many resources are claimed during query construction.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws InvalidGeometryException If the input contains invalid geometry data.
   */
  protected abstract SQLQuery buildTaskQuery(Integer taskId, I taskInput, String failureCallback)
          throws QueryBuildingException, TooManyResourcesClaimed, WebClientException, InvalidGeometryException;

  /**
   * Processes the finalized task items after all parallel tasks have finalized.
   * Task outputs, inputs and ids are available.
   * <p>
   * This hook is invoked during asynchronous success handling to allow subclasses
   * to aggregate, transform, persist, or derive final statistics from the per-task
   * output payloads.
   * </p>
   *
   * <ul>
   *   <li>Called exactly once after all task rows are finalized.</li>
   *   <li>Implementations may perform I/O (e.g. serialization, storage, enrichment).</li>
   *   <li>May produce aggregated results for outputs.</li>
   * </ul>
   *
   * @param finalizedTaskItems The list of finalized taskItems<taskId,{@code I},{@code O}> .
   * @throws IOException If an I/O error occurs while processing or persisting outputs.
   */
  protected abstract void processFinalizedTasks(List<FinalizedTaskItem<I,O>> finalizedTaskItems)
          throws IOException, WebClientException;

  /**
   * Calculates the overall needed ACUs (Amazon Compute Units) for the job step based on the provided data.
   *
   * Implementations should estimate the total compute resources required to process all tasks,
   * using the input data (e.g. statistics, item count, or other relevant metrics).
   * The implementations should use this method in their getNeededResources() methods.
   *
   * @return The estimated total ACUs required for the job step.
   */
  protected abstract double calculateOverallNeededACUs();

  /**
   * Prepares an execution attempt of the step before its task items get created or reset.
   * <p>
   * Use this hook for decisions which have to be taken once per execution attempt, e.g., allocating the target
   * version a fresh execution writes with, or restoring such a decision from the task items on a resume.
   * </p>
   * <p>
   * <b>Do not create database objects here which the task queries rely on</b> (e.g., triggers, partitions or helper
   * tables). Create them in {@link #ensureDbResources()} instead, which the framework calls on every path that
   * starts tasks.
   * </p>
   * <p>
   * On a resume, the task table may not exist anymore. In that case the hook may fail with an {@link SQLException}
   * of state {@code 42P01}, upon which the framework falls back to a fresh execution and calls this hook once more
   * with {@code resume = false}.
   * </p>
   *
   * @param resume {@code true} when the step is resumed after a previous attempt; {@code false} for a fresh execution.
   * @throws SQLException If a database access error occurs.
   * @throws TooManyResourcesClaimed If too many resources are claimed during setup.
   * @throws WebClientException If an error occurs while interacting with the web client.
   */
  protected void prepareExecution(boolean resume) throws SQLException, TooManyResourcesClaimed, WebClientException {}

  /**
   * Materializes the lazy tables this step writes to, before anything touches them.
   * <p>
   * The framework calls this hook as the first statement of every {@link #execute(boolean)}, on a fresh execution and on a
   * resume, before {@link #prepareExecution(boolean)}. A failure is reported with its own retryable flag and is never taken for a
   * missing task table.
   * </p>
   * <p>
   * Default: nothing. Steps that only read resolve the readable table names in their query builders.
   * </p>
   *
   * @throws TooManyResourcesClaimed If too many resources are claimed while materializing.
   * @throws WebClientException If an error occurs while interacting with the web client.
   */
  protected void prepareLazyTables() throws WebClientException, TooManyResourcesClaimed {}

  /**
   * Ensures that all database objects the task queries rely on exist (e.g., triggers, partitions or helper tables).
   * <p>
   * The framework calls this hook right before it starts the first tasks - for a fresh execution as well as for
   * every resume. Implementations therefore must be idempotent (e.g., {@code CREATE OR REPLACE ...},
   * {@code CREATE ... IF NOT EXISTS}) and must <b>not</b> assume that objects created by a previous attempt still
   * exist. Between a failure and a resume such objects may have been removed outside of the step, e.g., by the cleanup
   * of an outdated SQL script version, which drops the script's functions together with all triggers using them.
   * </p>
   * <p>
   * The hook is called after {@link #prepareExecution(boolean)}, so it can rely on the state restored there.
   * It is not called if a resume detects that all task items are finalized already.
   * </p>
   *
   * @throws SQLException If a database access error occurs.
   * @throws TooManyResourcesClaimed If too many resources are claimed while creating the objects.
   * @throws WebClientException If an error occurs while interacting with the web client.
   */
  protected void ensureDbResources() throws SQLException, TooManyResourcesClaimed, WebClientException {}

  /**
   * Performs final cleanup after all tasks have completed.
   * <p>
   * This method can be overridden by subclasses to implement resource deallocation,
   * temporary data removal, or any other necessary cleanup logic at the end of the job step.
   * </p>
   *
   * @param noTasksCreated Information if tasks got created.
   *
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws SQLException If a database access error occurs.
   * @throws TooManyResourcesClaimed If too many resources are claimed during cleanup.
   */
  protected void finalCleanUp(boolean noTasksCreated) throws WebClientException, SQLException, TooManyResourcesClaimed, IOException {};

  /**
   * Hook invoked immediately before starting an individual task query.
   * <p>
   * Use this to prepare task-scoped resources (for example creating temporary helper tables)
   * that are required by the task query execution.
   * </p>
   *
   * @param taskId The id of the task about to be started.
   * @throws WebClientException If external calls fail.
   * @throws SQLException If DB preparation fails.
   * @throws TooManyResourcesClaimed If resource claiming exceeds configured limits.
   */
  protected void prepareTaskQuery(int taskId) throws WebClientException, SQLException, TooManyResourcesClaimed {}

  /**
   * Hook invoked when a non-final progress update for a running task is received.
   * If a async query is needed - always use callback=false!
   * <p>
   * This is the place to trigger follow-up async work (for example the next chunk query).
   * If a new async query is started here, it should use callback=false to avoid duplicate callback chains.
   * </p>
   * <p>
   * <b>Important:</b> Any new async query started here that represents the ongoing work of the task must be
   * labeled with the taskId via {@link #withTaskIdLabel(SQLQuery, int)} (or {@link #taskIdLabelIdentifier()}).
   * Otherwise the execution-state check ({@link SQLQuery#areRunning}) cannot find the running query in
   * {@code pg_stat_activity} and would wrongly consider the task to be in an unknown state and retry it.
   * </p>
   *
   * @param taskId The id of the task that reported progress.
   * @param output The current task output payload from the callback.
   * @throws WebClientException If external calls fail.
   * @throws SQLException If DB interaction fails.
   * @throws TooManyResourcesClaimed If resource claiming exceeds configured limits.
   */
  protected void onTaskProgress(int taskId, O output) throws WebClientException, SQLException, TooManyResourcesClaimed {}

  /**
   * Determines whether the received task update represents the final state of the task.
   * <p>
   * Returning {@code false} keeps the task in running state and routes the update through the
   * progress hook. Returning {@code true} triggers finalization flow.
   * </p>
   *
   * @param taskId The id of the task being evaluated.
   * @param output The task output payload from the callback.
   * @return {@code true} if the task is final and can be finalized; {@code false} otherwise.
   * @throws WebClientException If external calls fail during decision making.
   */
  protected boolean isTaskFinalized(int taskId, O output) throws WebClientException { return true; }

  /**
   * Hook invoked after a task is considered finalized and before the framework marks it finalized
   * in the process table and claims the next task.
   * <p>
   * Use this for task-level finalization work that must succeed before finalization is persisted
   * (for example deleting task-specific temporary artifacts).
   * </p>
   *
   * @param taskId The id of the task being finalized.
   * @throws WebClientException If external calls fail.
   * @throws SQLException If DB finalization work fails.
   * @throws TooManyResourcesClaimed If resource claiming exceeds configured limits.
   */
  protected void finalizeTaskQuery(int taskId) throws WebClientException, SQLException, TooManyResourcesClaimed {}

  /**
   * Prepares the process by resolving the version reference to an actual version.
   *
   * @param owner The owner of the job.
   * @param ownerAuth The authentication information of the job owner.
   * @throws ValidationException If the version reference is null or cannot be resolved.
   */
  @Override
  public void prepare(String owner, JobClientInfo ownerAuth) throws ValidationException {
    logger.info("[{}] Preparing step ...", getGlobalStepId());

    if (versionRef == null)
      throw new ValidationException("Version ref is required.");

    try {
      StatisticsResponse statistics = loadSpaceStatistics(getSpaceId(), context, true);
      setMinSpaceVersion(statistics.getMinVersion().getValue());
      setMaxSpaceVersion(statistics.getMaxVersion().getValue());
      Space space = space();
      boundBaseVersion = space.getExtension() == null ? null : space.getExtension().getVersion();

      try {
        setVersionRef(hubWebClient().resolveRef(getSpaceId(), context, versionRef));
        setSpaceCreatedAt(space(true).getCreatedAt());
      }
      catch (ErrorResponseException e) {
        handleErrorResponse(e);
      }
    }
    catch (WebClientException e) {
      throw handleWebClientException("Unable to resolve the provided version ref \"" + versionRef + "\" of " + getSpaceId() + ": "
          + e.getMessage(), e);
    }
    catch (StepException e) {
      throw new ValidationException("Unable to resolve the provided version ref \"" + versionRef + "\" of " + getSpaceId() + ": "
          + e.getMessage(), e);
    }

    logger.info("[{}] Completed preparation of step.", getGlobalStepId());
  }

  @Override
  public boolean validate() throws ValidationException {
    super.validate();
    //Validate versionRef
    if (versionRef == null)
      return true;

    if (versionRef.isSingleVersion()) {
      if (versionRef.getVersion() < minSpaceVersion)
        throw new ValidationException("Invalid VersionRef (" + versionRef + ")! Version is smaller than min available version '" +
            minSpaceVersion + "'!");
      if (versionRef.getVersion() > maxSpaceVersion)
        throw new ValidationException("Invalid VersionRef (" + versionRef + ")! Version is higher than max available version '" +
            maxSpaceVersion + "'!");
    }
    else if (versionRef.isRange()) {
      if (versionRef.getStart().getVersion() < minSpaceVersion - 1)
        throw new ValidationException("Invalid VersionRef! The first referenced version (" + (versionRef.getStart().getVersion() + 1)
            + ") by version range (" + versionRef + ") is smaller than min available version '" + minSpaceVersion
            + "'! [NOTE: The start version of a version range is exclusive, the end version however is inclusive]");
      if (versionRef.getEnd().getVersion() > maxSpaceVersion)
        throw new ValidationException("Invalid VersionRef (" + versionRef + ")! EndVersion is higher than max available version '"
            + maxSpaceVersion + "'!");
    }

    return true;
  }

  private ValidationException handleWebClientException(String message, WebClientException e) throws ValidationException {
    if (e instanceof XyzWebClient.ErrorResponseException err && err.getStatusCode() == 428)
      throw new ValidationException(getSpaceId() + " is deactivated!", e);
    throw new ValidationException(message, e);
  }

  /**
   * Calculates the number of tasks the step is allowed to run concurrently at the current point in time.
   * <p>
   * A step does not start with its configured {@link #threadCount} right away. It begins with
   * {@link #INITIAL_THREAD_COUNT} concurrent tasks and is allowed to grow by {@link #THREAD_SCALE_INCREMENT} for
   * every completed {@link #THREAD_SCALE_COOLDOWN_TIME} interval, until the configured thread count (capped at
   * {@link #MAX_THREAD_COUNT}) is reached. That gives the database time to adapt to the additional load instead of
   * being hit with the full parallelism of a step from the very first second.
   * </p>
   *
   * @param scalingElapsedMillis Milliseconds elapsed since the concurrency ramp-up of the step started.
   */
  protected int getCurrentMaxThreadCount(long scalingElapsedMillis) {
    return rampedThreadCount(getMaxThreadCount(), getInitialThreadCount(), scalingElapsedMillis);
  }

  /**
   * The concurrency limit the ramp-up of the step grows to. By default, the configured {@link #threadCount}, capped at
   * {@link #MAX_THREAD_COUNT}. It is evaluated again on every state check, so a step may return a value that changes over time.
   */
  protected int getMaxThreadCount() {
    return Math.min(threadCount, MAX_THREAD_COUNT);
  }

  /**
   * The concurrency limit at the start of the ramp-up. By default, {@link #INITIAL_THREAD_COUNT}.
   */
  protected int getInitialThreadCount() {
    return INITIAL_THREAD_COUNT;
  }

  /**
   * The concurrency limit of a ramp-up that starts with {@code initialThreadCount} tasks and grows by {@link #THREAD_SCALE_INCREMENT}
   * for every completed {@link #THREAD_SCALE_COOLDOWN_TIME} interval, up to {@code maxThreadCount}. Never less than 1.
   */
  public static int rampedThreadCount(int maxThreadCount, int initialThreadCount, long scalingElapsedMillis) {
    long elapsedIntervals = scalingElapsedMillis / THREAD_SCALE_COOLDOWN_TIME;
    long scaledThreadCount = initialThreadCount + elapsedIntervals * THREAD_SCALE_INCREMENT;

    return (int) Math.max(Math.min(maxThreadCount, scaledThreadCount), 1);
  }

  /**
   * Calculates how many additional tasks may be started right now.
   * <p>
   * Never returns more than the number of free concurrency slots, and never more than the number of tasks which are
   * actually still waiting to be started. Returns 0 if the concurrency limit is already reached or exceeded - the
   * limit only ever grows, but a running task is never interrupted because of it.
   * </p>
   *
   * @param currentMaxThreadCount The concurrency limit valid right now.
   * @param runningTasks The number of currently running (started but not finalized) tasks.
   * @param unstartedTasks The number of tasks which were not started yet.
   * @return The number of tasks that may additionally be started. Never negative.
   */
  public static int getStartableTaskCount(int currentMaxThreadCount, int runningTasks, int unstartedTasks) {
    return Math.max(Math.min(currentMaxThreadCount - runningTasks, unstartedTasks), 0);
  }

  /**
   * Limits the number of tasks to be started by the free task slots of the database the step runs on
   * (see {@link #getMaxTasksPerDatabase()}).
   * <p>
   * The concurrency limit of a step only applies to the step itself. Several steps (e.g., the imports of one job into
   * several layers) can run on the same database at the same time, so a step with a database limit is additionally limited
   * per database. The running task queries of all steps count towards that limit.
   * A step without running tasks may always start one task, also if the database limit is reached. Otherwise, its state
   * check would not find any running task and the step would fail after the heartbeat timeout
   * (see {@link #getExecutionState()}).
   * </p>
   *
   * @param startableTasks The number of tasks the step may start according to its own concurrency limit.
   * @param runningTasksOfStep The number of running tasks of the step.
   * @param maxTasksPerDb The maximum number of running task queries on the database, a value {@code <= 0} for no limit.
   * @param runningTasksOnDb The number of running task queries of all steps on the database, {@code null} if it is unknown.
   *  An unknown number is treated as if the limit was reached.
   * @return The number of tasks that may be started. Never negative and never more than {@code startableTasks}.
   */
  public static int limitByDatabaseTaskSlots(int startableTasks, int runningTasksOfStep, int maxTasksPerDb,
      Integer runningTasksOnDb) {
    if (startableTasks <= 0)
      return 0;
    if (maxTasksPerDb <= 0)
      return startableTasks;

    int freeSlots = runningTasksOnDb == null ? 0 : Math.max(maxTasksPerDb - runningTasksOnDb, 0);
    if (runningTasksOfStep <= 0)
      freeSlots = Math.max(freeSlots, 1);
    return Math.min(startableTasks, freeSlots);
  }

  /**
   * The maximum number of task queries that may run on the database of this step at the same time, up to which the step starts
   * additional tasks. The running task queries of all steps on the database are counted.
   * A step whose task queries are expensive for the database can return a limit.
   *
   * @return The limit, or null (the default) or a value {@code <= 0} for no limit. Without a limit, the running task queries are
   *  not counted at all.
   */
  protected Integer getMaxTasksPerDatabase() throws WebClientException {
    return null;
  }

  /**
   * Limits the number of tasks to be started by the free task slots of the database the step's task queries run on,
   * if the step has a database limit (see {@link #getMaxTasksPerDatabase()}).
   * See {@link #limitByDatabaseTaskSlots(int, int, int, Integer)}.
   */
  private int limitByDatabaseTaskSlots(int startableTasks, int runningTasksOfStep, LogPhase phase) throws WebClientException {
    if (startableTasks <= 0)
      return 0;
    Integer configuredLimit = getMaxTasksPerDatabase();
    int maxTasksPerDb = configuredLimit == null ? 0 : configuredLimit;
    if (maxTasksPerDb <= 0)
      return startableTasks;

    Integer runningTasksOnDb = null;
    String dbName = "the database";
    try {
      Database db = queryRunsOnWriter() ? dbWriter() : dbReader();
      dbName = db.getName() + ":" + db.getRole();
      runningTasksOnDb = SQLQuery.countRunningWithLabelSuffix(requestResource(db, 0d), db.getRole() != WRITER, TASK_ID_LABEL_SUFFIX,
          TASK_COUNT_QUERY_TIMEOUT_SECONDS);
    }
    catch (Exception e) {
      warnLog(phase, "Could not count the running task queries on " + dbName + ". Treating the database task limit as reached."
          + " Reason: " + e.getMessage());
    }

    int limitedTasks = limitByDatabaseTaskSlots(startableTasks, runningTasksOfStep, maxTasksPerDb, runningTasksOnDb);
    if (limitedTasks < startableTasks)
      infoLog(phase, "Database task limit: " + (runningTasksOnDb == null ? "unknown" : runningTasksOnDb) + " of " + maxTasksPerDb
          + " task queries are running on " + dbName + ". Starting " + limitedTasks + " instead of " + startableTasks + " task(s).");
    return limitedTasks;
  }

  /**
   * Starts the initial task set of the step.
   * <p>
   * Both a fresh execution and a resume restart the concurrency ramp-up beforehand, so this starts
   * {@link #INITIAL_THREAD_COUNT} tasks, or fewer (at least one) if the database task limit is reached
   * (see {@link #limitByDatabaseTaskSlots(int, int, int, Integer)}). The concurrency is raised from there during the periodic
   * state checks, see {@link #scaleUpConcurrency(TaskProgress)}.
   * </p>
   *
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   * @throws QueryBuildingException If an error occurs while building the SQL query.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws SQLException If an error occurs while executing SQL queries.
   */
  private void startInitialTasks() throws TooManyResourcesClaimed,
          QueryBuildingException, WebClientException, SQLException, InvalidGeometryException {
    List<TaskProgress<I>> claimedInitialTasks = new ArrayList<>();
    //No task of this step is running yet, also not on a resume, which resets the task items that were not finalized
    int currentMaxThreadCount = getCurrentMaxThreadCount(0);
    int initialThreadCount = limitByDatabaseTaskSlots(currentMaxThreadCount, 0, STEP_EXECUTE);

    infoLog(STEP_EXECUTE, "Starting with a concurrency of " + initialThreadCount + " (current maximum: " + currentMaxThreadCount
            + ", configured threadCount: " + threadCount + ")");

    //Claim the initial task set
    for (int i = 0; i < initialThreadCount; i++) {
      TaskProgress<I> taskProgressAndTaskItem = getTaskProgressAndNextTaskItem();
      if (taskProgressAndTaskItem.getTaskId() == -1)
        break;
      claimedInitialTasks.add(taskProgressAndTaskItem);
    }

    //Start initial tasks
    for (TaskProgress<I> claimedTask : claimedInitialTasks)
      startTask(claimedTask);
  }

  /**
   * Starts a task for the given task progress and item.
   * <p>
   * If not all tasks are started (taskId != -1), this method calculates the required compute units (ACUs)
   * for the task, logs the start, and executes the task asynchronously.
   * </p>
   *
   * @param taskProgressAndItem The task progress and item details.
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   * @throws QueryBuildingException If an error occurs while building the SQL query.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws SQLException If an error occurs while executing SQL queries.
   * @throws InvalidGeometryException If the input contains invalid geometry data.
   */
  private void startTask(TaskProgress<I> taskProgressAndItem) throws TooManyResourcesClaimed,
          QueryBuildingException, WebClientException, SQLException, InvalidGeometryException {

    //if taskId is -1 all tasks are already started
    if (taskProgressAndItem.getTaskId() != -1) {
      BigDecimal overallAcusBD = BigDecimal.valueOf(calculateOverallNeededACUs());
      BigDecimal itemCountBD = BigDecimal.valueOf(taskItemCount);

      // Perform precise division
      BigDecimal perItemAcus = overallAcusBD.divide(itemCountBD, 30, RoundingMode.HALF_UP);

      infoLog(STEP_EXECUTE,  "Start task[" +taskProgressAndItem.getTaskId() +  "] with input: " + taskProgressAndItem.getTaskInput()
              + " " + perItemAcus.stripTrailingZeros().toPlainString()
              + "/" + overallAcusBD.stripTrailingZeros().toPlainString());

      //We can`t use the default callback here because we are reporting success during onAsyncUpdate in Java.
      //The failureCallback is still needed to report failures from the DB-side
      String failureCallback = buildFailureCallbackQuery().substitute().text().replaceAll("'", "''");

      prepareTaskQuery(taskProgressAndItem.getTaskId());

      runReadQueryAsync(buildTaskQuery(taskProgressAndItem.getTaskId(), (I) taskProgressAndItem.getTaskInput(), failureCallback)
              .withLabel(taskIdLabelIdentifier(), String.valueOf(taskProgressAndItem.getTaskId())),
              queryRunsOnWriter() ? dbWriter() : dbReader(), 0d/*perItemAcus.doubleValue()*/,  false);
    }
  }

  /**
   * The label identifier used to tag task queries with their {@code taskId}, so that running task queries can be
   * discovered in {@code pg_stat_activity} (see {@link SQLQuery#areRunning}).
   * <p>
   * Every asynchronous query that represents the ongoing work of a task - including follow-up queries started from
   * hook methods such as {@link #onTaskProgress(int, TaskPayload)} - must be labeled with this identifier and the
   * according taskId. Otherwise the state check would not be able to find the running query and would wrongly
   * consider the task to be in an unknown state and retry it.
   * </p>
   *
   * @return The label identifier for the taskId label of this step.
   */
  protected final String taskIdLabelIdentifier() {
    return getId() + TASK_ID_LABEL_SUFFIX;
  }

  /**
   * Attaches the taskId label (see {@link #taskIdLabelIdentifier()}) for the given taskId to the provided query.
   * This must be used for every asynchronous query that represents the ongoing work of a task, so that the query
   * can be discovered as running during the execution-state check.
   *
   * @param query The query representing (part of) the work of a task.
   * @param taskId The id of the task the query belongs to.
   * @return The same query instance, for chaining.
   */
  protected final SQLQuery withTaskIdLabel(SQLQuery query, int taskId) {
    return query.withLabel(taskIdLabelIdentifier(), String.valueOf(taskId));
  }

  @Override
  public void execute(boolean resume) throws Exception {
    //Outside the resume handling below, so that a failing materialization is never taken for a missing task table
    prepareLazyTables();
    //The following code is running synchronously till the first task is getting started.
    if (!resume) {
      prepareExecution(false);
      createAndInsertTaskItems();
    }else{
      try {
        //we need to do the preparation here to be able to cover the case that the table does not already exists.
        prepareExecution(true);
        if (resetTaskItems()) return;
      }catch (SQLException e){
        if (e.getSQLState() != null && e.getSQLState().toUpperCase().equals("42P01")) {
          Optional<Output> marker = loadStepOutputs(getOutputSet(FINALIZATION_MARKER)).stream().findFirst();

          if(marker.isPresent()){
            //if the job_data table is not present anymore during a resume and the finalizationMarker is present
            //the step succeeded after der StateMaschnine was already canceled. In this case we only have to report success.
            infoLog(STEP_EXECUTE, "Outputs are already present -> finalize");
            finalizedOnResume = true;
            reportAsyncSuccess();
            return;
          }
          //Can not retrieve output - start from scratch
          infoLog(STEP_EXECUTE, "Reset of taskItems failed cause job_data table is missing! Recreating it!");
          prepareExecution(false);
          createAndInsertTaskItems();
        }else
          throw e;
      }
    }
    //A fresh execution may find the task table of a previous attempt with all items finalized. Then the step got
    //finalized and cleaned up already while resetting the task items, so nothing must be (re)created anymore.
    if (!finalizedOnTaskItemReset)
      ensureDbResources();

    startInitialTasks();
    noTasksCreated = taskItemCount == 0;

    //Without task items, no task callback will ever arrive. Let the database send the success callback right away, instead of
    //waiting for a STATE_CHECK, which only reports the success if this callback did not arrive (see #getExecutionState()).
    //NOTE: The success is not reported from within this request. The step function may only start to wait for it once this
    //request has returned and then miss it (LocalStack does so, the step then fails with a heartbeat timeout).
    //A step which got finalized while resetting the task items of a previous attempt has succeeded already.
    if (noTasksCreated && !finalizedOnTaskItemReset) {
      infoLog(STEP_EXECUTE, "No task items were created -> request the success callback.");
      successCallbackRequestedAt = System.currentTimeMillis();
      runWriteQueryAsync(new SQLQuery("PERFORM 1"), db(WRITER), 0);
    }
  }

  private boolean resetTaskItems() throws TooManyResourcesClaimed, SQLException, WebClientException {
    //Restart the concurrency ramp-up, so that a restarted step begins at INITIAL_THREAD_COUNT again instead of
    //continuing with the concurrency the previous attempt had already reached
    runWriteQuerySyncUnkillable(getQueryBuilder().buildResetScalingStartStatement(), db(WRITER), 0);

    //Reset all items which are not finalized to be able to restart them
    int resetItemCount = runWriteQuerySyncUnkillable(resetTaskItemWhichAreNotFinalized(), db(WRITER), 0);

    //If no item got reset, there is no restartable work left. If additionally all task items are already
    //finalized, nothing needs to be (re)started - just collect the produced outputs and succeed directly.
    if (resetItemCount == 0 && getTaskProgress().isComplete()) {
      infoLog(STEP_EXECUTE, "All task items are already finalized on resume -> collect outputs and finalize.");
      finalizedOnTaskItemReset = true;
      reportAsyncSuccess();
      return true;
    }
    return false;
  }

  private void createAndInsertTaskItems() throws SQLException, TooManyResourcesClaimed, QueryBuildingException, WebClientException {
    List<I> taskDataList = createTaskItems();
    taskItemCount = taskDataList.size();
    insertTaskItemsInTaskTable(taskDataList);
  }

  /**
   * Handles asynchronous updates during the process. The invocation happens from the
   * database if a task is finished. If unstarted task are present the next one gets started.
   *
   * @param processUpdate The process update containing information about the progress.
   * @return {@code true} if all tasks are complete, {@code false} otherwise.
   * @throws RuntimeException If an unexpected error occurs during the update process.
   */
  @Override
  protected boolean onAsyncUpdate(ProcessUpdate processUpdate) {
    try {
      //Update the task table and mark item as finalized
      SpaceBasedTaskUpdate update = (SpaceBasedTaskUpdate) processUpdate;
      infoLog(STEP_ON_ASYNC_UPDATE, "Received progress update: " + processUpdate.serialize());

      if (!isTaskFinalized(update.taskId, (O) update.taskOutput)){
        if (!updateQueryTaskItemOutput(update)) {
          infoLog(STEP_ON_ASYNC_UPDATE, "Ignoring duplicate or outdated progress update for taskId=" + update.taskId
              + ". No follow-up query gets started for it.");
          return false;
        }

        //The progress is stored already, so a resume continues after it
        if (!isTaskActiveInSfn()) {
          infoLog(STEP_ON_ASYNC_UPDATE, "The task of the step does not exist in SFN anymore. No follow-up query gets started"
              + " for taskId=" + update.taskId + ".");
          return false;
        }

        onTaskProgress(update.taskId, (O) update.taskOutput);  //hook method
      }else{
        finalizeTaskQuery(update.taskId); //hook method

        TaskProgress taskProgressAndItem = finalizeCurrentTaskAndGetTaskProgressAndNextTaskItem(update);

        //Calculate progress and set it on the step's status
        getStatus().setEstimatedProgress((float) taskProgressAndItem.getFinalizedTasks() / (float) taskProgressAndItem.getTotalTasks());

        if (taskProgressAndItem.isComplete()) {
          //All tasks are finalized - succeed!
          return true;
        }

        if (!taskProgressAndItem.hasTaskItem()) {
          infoLog(STEP_ON_ASYNC_UPDATE,"No claimable task. Waiting for running tasks to finish: " + taskProgressAndItem);
          return false;
        }

        /*
        The finished task is finalized already. The claimed task stays started without a query, a resume resets it like any
        other started task which is not finalized.
         */
        if (!isTaskActiveInSfn()) {
          infoLog(STEP_ON_ASYNC_UPDATE, "The task of the step does not exist in SFN anymore. The claimed task "
              + taskProgressAndItem.getTaskId() + " does not get started.");
          return false;
        }

        infoLog(STEP_ON_ASYNC_UPDATE,"Found existing tasks. Start new item: " + taskProgressAndItem);
        startTask(taskProgressAndItem);
        return false;
      }
      return false;
    }catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  protected void onAsyncSuccess() throws Exception {
    if (finalizedOnResume) {
      infoLog(STEP_ON_ASYNC_SUCCESS, "Step was already finalized during resume. Skip output collection.");
      cleanUpDbResources(STEP_ON_ASYNC_SUCCESS);
      return;
    }

    infoLog(STEP_ON_ASYNC_SUCCESS, "Reached onAsyncSuccess! Start collecting task outputs!");

    List<FinalizedTaskItem<I,O>> finalizedTaskItems;
    try {
      finalizedTaskItems = collectOutputs();
    }
    catch (SQLException e) {
      if (!"42P01".equalsIgnoreCase(e.getSQLState()) || !(noTasksCreated || isFinalizationMarkerPresent()))
        throw e;
      //The task table gets dropped only after the outputs were processed. So another success report (e.g., a late success
      //callback after the fallback of #getExecutionState()) has finalized the step already, and nothing must be processed twice.
      infoLog(STEP_ON_ASYNC_SUCCESS, "Task table does not exist anymore, the step was finalized already. Skip output collection.");
      return;
    }

    //Process the collected outputs
    processFinalizedTasks(finalizedTaskItems);

    infoLog(STEP_ON_ASYNC_SUCCESS, "End collecting task outputs!");
    //Clean up temporary resources
    cleanUpDbResources(STEP_ON_ASYNC_SUCCESS);
  }

  @Override
  protected boolean onAsyncFailure() {
    try {
      boolean isRetryable = isRetryableAsyncFailure();

      if (!isRetryable) {
        try {
          onFatalAsyncFailure();
        }
        catch (Exception e) {
          //The step fails as not retryable anyway, the clean-up below still runs
          errorLog(STEP_ON_ASYNC_FAILURE, e, "The handling of the fatal failure failed.");
        }
        cleanUpDbResources(STEP_ON_ASYNC_FAILURE);
      }

      return isRetryable;
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Decides whether an asynchronous failure of the step, e.g., the failure of one of its task queries, can be retried. The error
   * that the database reported is available in the status of the step ({@code getStatus().getErrorCode()} and
   * {@code getErrorMessage()}).
   * <p>
   * Default: every failure is retryable.
   * </p>
   *
   * @return {@code false} if the step must fail for good, then {@link #onFatalAsyncFailure()} and the clean-up of the step run
   */
  protected boolean isRetryableAsyncFailure() {
    return true;
  }

  /**
   * Hook invoked once for an asynchronous failure that {@link #isRetryableAsyncFailure()} classified as not retryable, before the
   * temporary resources of the step are cleaned up. It may change the error message in the status of the step, which is reported
   * afterwards. An exception thrown here is logged and does not change the result: the step still fails as not retryable.
   * <p>
   * Default: nothing.
   * </p>
   */
  protected void onFatalAsyncFailure() throws Exception {}

  private void cleanUpDbResources(LogPhase logPhase) throws WebClientException, SQLException, TooManyResourcesClaimed, IOException {
    try {
      infoLog(logPhase, "Executing cleanUp Hook");
      finalCleanUp(noTasksCreated);

      infoLog(logPhase, "Cleanup temporary table");
      runWriteQuerySyncUnkillable(getQueryBuilder().buildTemporaryJobTableDropStatement(), db(WRITER), 0);

      registerOutputs(List.of(new S3Marker()
              .withFinalized(true)
              .withFileName(FINALIZATION_MARKER + ".json")), FINALIZATION_MARKER);
    }catch (SQLException e){
      if (e.getSQLState() != null) {
        switch (e.getSQLState().toUpperCase()) {
          case "42P01":
            // relation does not exist
            warnLog(UNKNOWN, "Resource does not exist anymore. Ignore ");
            break;
          case "40P01":
            // deadlock detected
            warnLog(UNKNOWN, "Deadlock detected! Ignore ");
            break;
          default:
            errorLog(UNKNOWN, e);
            throw e;
        }
      } else {
        errorLog(UNKNOWN, e);
        throw e;
      }
    }
  }

  private List<FinalizedTaskItem<I,O>> collectOutputs() throws SQLException, TooManyResourcesClaimed, WebClientException {
    return runReadQuerySync(getQueryBuilder().buildRetrieveTaskOutputsQuery(), db(WRITER), 0, rs -> {
      try {
        List<FinalizedTaskItem<I,O>> finalizedTaskItems = new ArrayList<>();

        while (rs.next()){
          int taskId = rs.getInt("task_id");
          String taskInput = rs.getString("task_input");
          String taskOutput = rs.getString("task_output");

          if(taskOutput != null){
            I input = XyzSerializable.deserialize(taskInput, new TypeReference<I>() {});
            O output = XyzSerializable.deserialize(taskOutput, new TypeReference<O>() {});

            finalizedTaskItems.add(new FinalizedTaskItem<>(taskId, input, output));
          }else{
            infoLog(STEP_ON_ASYNC_SUCCESS,  "Empty task output found - skip.");
          }
        }
        return finalizedTaskItems;
      } catch (JsonProcessingException e) {
        throw new RuntimeException(e);
      }
    });
  }

  private boolean isFinalizationMarkerPresent() {
    return !loadStepOutputs(getOutputSet(FINALIZATION_MARKER)).isEmpty();
  }

  @Override
  public AsyncExecutionState getExecutionState() throws UnknownStateException {
    if (noTasksCreated)
      return getExecutionStateWithoutTasks();

    try {
      TaskProgress<?> taskProgress = getTaskProgress();
      return evaluateExecutionState(taskProgress);
    }
    catch (SQLException e) {
      throw mapSqlException(e);
    }catch (WebClientException e) {
      throw new UnknownStateException("WebClientException occurred during execution state check for step: " + getGlobalStepId() + " !");
    }
    catch (TooManyResourcesClaimed e) {
      throw new StepException("Unexpected error occurred during execution state check for step: " + getGlobalStepId() + " !", e);
    }
  }

  /**
   * A step without task items reports its success through the success callback, which gets requested in {@link #execute(boolean)}.
   * A STATE_CHECK only reports the success if that callback did not arrive within {@link #NO_TASKS_SUCCESS_CALLBACK_TIMEOUT},
   * e.g., because it got lost. Otherwise, both would run the success handling at the same time.
   * A step which did not request the callback (e.g., one started by a previous version) succeeds right away.
   */
  private AsyncExecutionState getExecutionStateWithoutTasks() {
    if (successCallbackRequestedAt <= 0) {
      infoLog(STEP_ON_STATE_CHECK, "No task items were created and no success callback was requested -> succeed.");
      return AsyncExecutionState.SUCCEEDED;
    }
    long waitingTime = System.currentTimeMillis() - successCallbackRequestedAt;
    if (waitingTime < NO_TASKS_SUCCESS_CALLBACK_TIMEOUT) {
      infoLog(STEP_ON_STATE_CHECK, "No task items were created. Waiting for the success callback.");
      return AsyncExecutionState.RUNNING;
    }
    infoLog(STEP_ON_STATE_CHECK, "No task items were created and the success callback did not arrive within "
        + NO_TASKS_SUCCESS_CALLBACK_TIMEOUT + "ms -> succeed.");
    return AsyncExecutionState.SUCCEEDED;
  }

  private AsyncExecutionState evaluateExecutionState(TaskProgress<?> taskProgress)
      throws UnknownStateException, SQLException, WebClientException, TooManyResourcesClaimed {
    if (taskProgress.isComplete()) {
      //Only log and return RUNNING to avoid double success handling;
      infoLog(STEP_ON_STATE_CHECK, "All tasks finalized!");
    }
    if (taskProgress.hasRunningTasks()) {
      Set<Integer> expectedTaskIds = taskProgress.getStartedNotFinalizedTaskIds();
      Set<String> expectedTaskIdStrings = expectedTaskIds.stream()
          .map(String::valueOf)
          .collect(Collectors.toSet());

      if (expectedTaskIdStrings.isEmpty()) {
        infoLog(STEP_ON_STATE_CHECK, "Started tasks are reported but started_not_finalized_task_ids is empty.");
        throw new UnknownStateException("No started-not-finalized task ids available for step: " + getGlobalStepId() + " !");
      }

      boolean runsOnWriter = queryRunsOnWriter();
      Database database = runsOnWriter ? dbWriter() : dbReader();
      //Check if all expected TaskQueries areRunning. Collect all taskIds where we are not able
      //to find a running query.
      Set<String> runningTaskIds = SQLQuery.areRunning(
          requestResource(database, 0d), database.getRole() != WRITER,
              taskIdLabelIdentifier(), expectedTaskIdStrings
      );

      Set<Integer> unknownStateTaskIds = expectedTaskIds.stream()
          .filter(taskId -> !runningTaskIds.contains(String.valueOf(taskId)))
          .collect(Collectors.toSet());

      if (unknownStateTaskIds.isEmpty())
        return AsyncExecutionState.RUNNING;

      Set<Integer> exceededTaskIds = incrementUnknownQueryStateForTasks(unknownStateTaskIds);
      for(int exceededTaskId : exceededTaskIds){
        infoLog(STEP_ON_STATE_CHECK, "Unknown queryState of taskId " + exceededTaskId + " has exceeded unknown query state threshold. Retry the task now!");
        try {
          TaskProgress<I> retryTaskProgress = resetTaskForRetry(exceededTaskId);
          if (retryTaskProgress == null) {
            throw new StepException("Retry threshold exceeded for taskId " + exceededTaskId + ".");
          }
          startTask(retryTaskProgress);
        } catch (StepException e1){
          throw e1;
        } catch (Exception e2){
          throw new StepException("Not able to retry taskId " + exceededTaskId, e2);
        }
      }

      return AsyncExecutionState.RUNNING;
    }
    if (taskProgress.hasNoRunningTasks()) {
      infoLog(STEP_ON_STATE_CHECK, "No running tasks detected. StartedTasks: " + taskProgress.getStartedTasks() + ","
          + " FinalizedTasks: " + taskProgress.getFinalizedTasks() + " !");
      throw new UnknownStateException("No running Tasks detected for step: " + getGlobalStepId() + " !");
    }
    return AsyncExecutionState.RUNNING;
  }

  /**
   * Raises the concurrency of the step towards the limit which is valid at the current point in time.
   */
  @Override
  protected void onStateCheck() {
    if (noTasksCreated)
      return;

    try {
      scaleUpConcurrency(getTaskProgress());
    }
    catch (Exception e) {
      warnLog(STEP_ON_STATE_CHECK, "Could not scale up the concurrency. Retrying on the next state check."
              + " Reason: " + e.getMessage());
    }
  }

  /**
   * Starts as many additional tasks as the concurrency limit valid right now allows for.
   * <p>
   * This is the only place where a step gains additional concurrency. Every other path which starts task work keeps
   * the number of running tasks flat, which is what keeps the step below
   * {@link #getCurrentMaxThreadCount(long)} without any further locking:
   * </p>
   * <ul>
   *   <li>{@link #onAsyncUpdate(ProcessUpdate)} finalizes its own task before claiming a replacement, so it frees its
   *       slot first - no matter how many callbacks are processed at the same time.</li>
   *   <li>The {@link #onTaskProgress(int, TaskPayload)} hook starts follow-up work for a task which is already
   *       counted as running, and which stays counted until it is finalized.</li>
   *   <li>The retry handling in {@link #getExecutionState()} restarts tasks whose query vanished. Those task items
   *       are still flagged as started, so restarting them restores a lost query instead of adding one.</li>
   * </ul>
   *
   * @param taskProgress The current task progress of the step.
   */
  private void scaleUpConcurrency(TaskProgress<?> taskProgress) throws WebClientException, SQLException,
          TooManyResourcesClaimed, QueryBuildingException, InvalidGeometryException {
    if (taskProgress == null)
      return;

    int currentMaxThreadCount = getCurrentMaxThreadCount(taskProgress.getScalingElapsedMillis());
    int runningTasks = taskProgress.getRunningTasks();
    int startableTasks = getStartableTaskCount(currentMaxThreadCount, runningTasks, taskProgress.getUnstartedTasks());
    startableTasks = limitByDatabaseTaskSlots(startableTasks, runningTasks, STEP_ON_STATE_CHECK);

    if (startableTasks == 0)
      return;

    infoLog(STEP_ON_STATE_CHECK, "Raising concurrency to " + currentMaxThreadCount + " (configured threadCount: "
        + threadCount + "): " + runningTasks + " tasks running, " + taskProgress.getUnstartedTasks()
        + " tasks unstarted, " + taskProgress.getScalingElapsedMillis() + "ms since the ramp-up started."
        + " Starting " + startableTasks + " additional task(s).");

    List<TaskProgress<I>> claimedTasks = new ArrayList<>();

    //Claim the additional task set
    for (int i = 0; i < startableTasks; i++) {
      TaskProgress<I> taskProgressAndTaskItem = getTaskProgressAndNextTaskItem();
      if (taskProgressAndTaskItem.getTaskId() == -1)
        break;
      claimedTasks.add(taskProgressAndTaskItem);
    }

    //Start additional tasks
    for (TaskProgress<I> claimedTask : claimedTasks)
      startTask(claimedTask);
  }

  private UnknownStateException mapSqlException(SQLException e) {
    if (e.getSQLState() != null && e.getSQLState().equalsIgnoreCase("42P01")) {
      // If we are here task table does not exist anymore. Could happen via getTaskProgress() or during check if queries are running.
      infoLog(STEP_ON_STATE_CHECK, "Task table does not exist anymore. Ignore.");
      return new UnknownStateException("Task table does not exist anymore " + getGlobalStepId() + " !");
    }
    errorLog(STEP_ON_STATE_CHECK, e);
    return new UnknownStateException("SQLException occurred " + getGlobalStepId() + " !");
  }

  /**
   * Retrieves the task progress and an unstarted task item (if present) from the database.
   *
   * @return The task progress and task item details.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws SQLException If an error occurs while executing SQL queries.
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   */
  private TaskProgress getTaskProgressAndNextTaskItem() throws WebClientException, SQLException, TooManyResourcesClaimed {
    return executeTaskItemQuery(getQueryBuilder().retrieveTaskItemAndStatisticsQuery(), null);
  }

  /**
   * Finalizes the current task item and atomically retrieves updated progress plus the next task item.
   * <p>
   * This method is used when an async task completion callback arrives. It persists the provided
   * task update (including task output and finalized flag), updates task statistics, and returns
   * the next unstarted task (if any) together with the current progress counters.
   * </p>
   *
   * @param update The callback payload containing the completed task id and output.
   * @return A {@link TaskProgress} instance containing total/started/finalized counters and the
   *         next task input; {@code taskId = -1} indicates that no further task is available.
   *         Duplicate callbacks return current counters without claiming another task.
   * @throws WebClientException If context-dependent metadata retrieval fails.
   * @throws SQLException If the underlying SQL function execution fails.
   * @throws TooManyResourcesClaimed If DB resource claiming exceeds allowed limits.
   */
  private TaskProgress finalizeCurrentTaskAndGetTaskProgressAndNextTaskItem(SpaceBasedTaskUpdate update)
          throws WebClientException, SQLException, TooManyResourcesClaimed {
    infoLog(STEP_ON_ASYNC_UPDATE, "Update process table and claim next task with: " + update.serialize());
    return executeTaskItemQuery(getQueryBuilder().buildRetrieveTaskItemAndStatisticsAfterUpdateQuery(update), update.taskId);
  }

  /**
   * Merges the task update into the task's {@code task_output} column.
   * <p>
   * The update is merged with the existing output to preserve any previously stored fields.
   * For example, if the existing output contains {@code fileBytes} and {@code importStatistics},
   * and the update contains a {@code progress} field, the result will contain all three fields.
   * Fields in the update override fields with the same name in the existing output.
   * </p>
   * <p>
   * The query builder may reject duplicate or outdated updates using an additional condition.
   * </p>
   *
   * @param update The in-progress task update carrying the complete payload.
   * @return {@code true} if the update was applied, {@code false} if it was a duplicate / outdated update.
   */
  private boolean updateQueryTaskItemOutput(SpaceBasedTaskUpdate update)
      throws WebClientException, SQLException, TooManyResourcesClaimed {
    return runWriteQuerySyncUnkillable(getQueryBuilder().buildUpdateTaskItemOutputStatement(update)
            , db(WRITER), 0) > 0;
  }

  private Set<Integer> incrementUnknownQueryStateForTasks(Set<Integer> unknownStateTaskIds)
      throws WebClientException, SQLException, TooManyResourcesClaimed {
    if (unknownStateTaskIds == null || unknownStateTaskIds.isEmpty())
      return Set.of();

    SQLQuery query = getQueryBuilder().buildIncrementUnknownQueryStateStatement(unknownStateTaskIds, MAX_UNKNOWN_TASK_QUERY_CHECKS);

    return runReadQuerySync(query, db(WRITER), 0, rs -> {
      Set<Integer> exceededTaskIds = new java.util.LinkedHashSet<>();
      while (rs.next())
        exceededTaskIds.add(rs.getInt("task_id"));
      return exceededTaskIds;
    });
  }

  private TaskProgress<I> resetTaskForRetry(int taskId) throws WebClientException, SQLException, TooManyResourcesClaimed {
    return runReadQuerySync(getQueryBuilder().buildResetTaskForRetryStatement(taskId), db(WRITER), 0, rs -> {
      if (!rs.next())
        throw new SQLException("Task for retry not found: taskId=" + taskId);

      int retryAttempt = rs.getInt("retry_attempts");
      if (retryAttempt > MAX_TASK_RETRY_ATTEMPTS)
        return null;

      try {
        return new TaskProgress<>(rs.getInt("task_id"),
                XyzSerializable.deserialize(rs.getString("task_input"), new TypeReference<I>() {}));
      }
      catch (JsonProcessingException e) {
        throw new StepException("Can not deserialize task_input for retry of taskId=" + taskId + "!", e);
      }
    });
  }

  private TaskProgress executeTaskItemQuery(SQLQuery query, Integer finalizedTaskId)
      throws WebClientException, SQLException, TooManyResourcesClaimed {
    TaskProgress taskProgress;
    try {
      taskProgress = runReadQuerySync(query, db(WRITER), 0,
          rs -> {
            if (!rs.next())
              return null;
            if (finalizedTaskId != null && !rs.getBoolean("update_applied"))
              infoLog(STEP_ON_ASYNC_UPDATE, "Finalization update not applied for taskId=" + finalizedTaskId
                  + " (duplicate callback or missing task). No further task claimed; checking completion from current counters.");
            try {
              return new TaskProgress(rs.getInt("total"), rs.getInt("started"), rs.getInt("finalized"),
                  rs.getInt("task_id"), XyzSerializable.deserialize(rs.getString("task_input"), new TypeReference<I>() {
              }));
            } catch (JsonProcessingException e) {
              throw new RuntimeException("Can not deserialize task_input!", e);
            }
          });
    } catch (SQLException e) {
      if (e.getSQLState() != null && e.getSQLState().equalsIgnoreCase("42P01")) {
        //If we are here a failure already happened and the task table does not exist anymore
        //To avoid overriding the original failure we just log this and return a completed TaskProgress
        infoLog(UNKNOWN, "Task table does not exist anymore. Ignore.");
        return new TaskProgress<>(-1);
      }
      errorLog(UNKNOWN, e);
      throw e;
    }
    return taskProgress;
  }

  private TaskProgress getTaskProgress() throws WebClientException, SQLException, TooManyResourcesClaimed {
    return runReadQuerySync(getQueryBuilder().retrieveTaskStatisticsQuery(), db(WRITER), 0,
              rs -> {
                if (!rs.next())
                  return null;
                return new TaskProgress(rs.getInt("total"), rs.getInt("started"), rs.getInt("finalized"),
                    getIntegerList(rs, "started_not_finalized_task_ids"), rs.getLong("scaling_elapsed_ms"));
              });
  }

  private Set<Integer> getIntegerList(ResultSet rs, String columnName) throws SQLException {
    Array sqlArray = rs.getArray(columnName);

    return sqlArray == null
            ? Set.of()
            : Arrays.stream((Object[]) sqlArray.getArray())
            .map(value -> ((Number) value).intValue())
            .collect(Collectors.toSet());
  }

  private SQLQuery resetTaskItemWhichAreNotFinalized() {
    infoLog(STEP_EXECUTE, "Reset task items for restart.");
    return getQueryBuilder().buildResetTaskItemWhichAreNotFinalizedStatement();
  }

  /**
   * Loads the previously stored {@code task_output.taskOutput} payload of a single task item, if available.
   * <p>
   * Returns {@code null} when no row matches the given {@code taskId} or when no output has been stored yet.
   * This helper is intended to support resume scenarios where a subclass needs to inspect the last
   * persisted state of a task before deciding which query to start next.
   * </p>
   *
   * @param taskId The id of the task whose output should be loaded.
   * @return The deserialized output payload of type {@code O}, or {@code null} if not available.
   */
  protected O loadTaskOutput(int taskId) throws WebClientException, SQLException, TooManyResourcesClaimed {
    return runReadQuerySync(getQueryBuilder().buildLoadOutputsQuery(taskId), db(WRITER), 0, rs -> {
      try {
        if (!rs.next()) return null;
        String taskOutput = rs.getString("task_output");
        if (taskOutput == null) return null;
        return XyzSerializable.deserialize(taskOutput, new TypeReference<O>() {});
      } catch (JsonProcessingException e) {
        throw new RuntimeException("Can not deserialize task_output for taskId=" + taskId, e);
      }
    });
  }

  /**
   * Loads the input of a single task item, e.g., to start the next query of a task in {@link #onTaskProgress(int, TaskPayload)}.
   *
   * @param taskId The id of the task whose input should be loaded.
   * @return The deserialized input payload of type {@code I}, or {@code null} if no task item matches the given {@code taskId}.
   */
  protected I loadTaskInput(int taskId) throws WebClientException, SQLException, TooManyResourcesClaimed {
    return runReadQuerySync(getQueryBuilder().buildLoadInputQuery(taskId), db(WRITER), 0, rs -> {
      try {
        if (!rs.next()) return null;
        String taskInput = rs.getString("task_input");
        if (taskInput == null) return null;
        return XyzSerializable.deserialize(taskInput, new TypeReference<I>() {});
      } catch (JsonProcessingException e) {
        throw new RuntimeException("Can not deserialize task_input for taskId=" + taskId, e);
      }
    });
  }

  private boolean insertTaskItemsInTaskTable(List<I> taskInputs)
          throws WebClientException, SQLException, TooManyResourcesClaimed {
    List<SQLQuery> insertQueries = new ArrayList<>();

    //TODO: this check can be removed after DS-936 is fixed.
    boolean tableAlreadyExists = false;
    try{
      //Create process table
      runWriteQuerySyncUnkillable(getQueryBuilder().buildTaskTableStatement(), db(WRITER), 0);
    }catch (SQLException e){
      if(e.getSQLState() != null && e.getSQLState().equalsIgnoreCase("42P07")) {
        infoLog(UNKNOWN,  "Task table already exists. Assume it was created in a failed attempt and continue.");
        tableAlreadyExists = true;
      }else {
        throw e;
      }
    }

    if(tableAlreadyExists) {
      //Reset all items which are not finalized to be able to restart them
      resetTaskItems();
    }else{
      infoLog(STEP_EXECUTE, "Add initial entries in process_table for " + taskInputs.size() + " tasks.");
      for (I taskInput : taskInputs)
        insertQueries.add(getQueryBuilder().buildInsertTaskItemStatement(taskInput.serialize()));

      if(!insertQueries.isEmpty()) {
        //Insert TaskItem into process table
        runBatchWriteQuerySyncUnkillable(SQLQuery.batchOf(insertQueries), db(WRITER), 0);
      }
    }
    return tableAlreadyExists;
  }

  private TaskedSpaceBasedQueryBuilder getQueryBuilder() {
    if (taskedSpaceBasedQueryBuilder == null)
      taskedSpaceBasedQueryBuilder = createTaskQueryBuilder();
    return taskedSpaceBasedQueryBuilder;
  }

  protected TaskedSpaceBasedQueryBuilder createTaskQueryBuilder() {
    return initQueryBuilder(TaskedSpaceBasedQueryBuilder::new);
  }

  /**
   * Creates a {@link DatabaseStepQueryBuilder} using the resources of this step. It centralizes the resolution of the
   * step's schema, root table and (optional) super root table so that the concrete step implementations only have to
   * provide the actual builder instantiation.
   *
   * @param factory the factory instantiating the concrete query builder
   * @param <B> the concrete query builder type
   * @return the newly created query builder
   */
  protected <B extends DatabaseStepQueryBuilder> B initQueryBuilder(QueryBuilderFactory<B> factory) {
    try {
      Space superSpace = superSpace();
      //A step that writes its space has materialized it in prepareLazyTables() before any query builder exists
      String rootTable = queryRunsOnWriter() ? getRootTableName(space()) : getReadableRootTableNameOrFail(space());
      String superRootTable = superSpace == null ? null : getReadableRootTableNameOrFail(superSpace, space());
      return factory.create(space(), context, getId(), getSchema(db()), rootTable, superRootTable);
    }
    catch (WebClientException | TooManyResourcesClaimed | SQLException e) {
      throw new StepException("Unable to load resource.", e);
    }
  }

  @FunctionalInterface
  protected interface QueryBuilderFactory<B extends DatabaseStepQueryBuilder> {
    B create(Space space, SpaceContext context, String stepId, String schema, String rootTable, String superRootTable)
            throws WebClientException;
  }

  public record FinalizedTaskItem<In extends TaskPayload, Out extends TaskPayload>(int taskId, In input, Out output) {}

  /**
   * Represents an update for a space-based task, containing the task ID and its output payload.
   *
   * @param <O> The type of the output payload, extending TaskPayload.
   */
  public static class SpaceBasedTaskUpdate<O extends TaskPayload> extends ProcessUpdate<SpaceBasedTaskUpdate<O>> {
    public int taskId;
    public O taskOutput;
  }
}

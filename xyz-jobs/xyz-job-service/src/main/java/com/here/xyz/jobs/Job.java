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

package com.here.xyz.jobs;

import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT;
import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL;
import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLED;
import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLING;
import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;
import static com.here.xyz.jobs.RuntimeInfo.State.NONE;
import static com.here.xyz.jobs.RuntimeInfo.State.NOT_READY;
import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.RuntimeInfo.State.RESUMING;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.RuntimeInfo.State.SUBMITTED;
import static com.here.xyz.jobs.RuntimeInfo.State.SUCCEEDED;
import static com.here.xyz.jobs.steps.Step.InputSet.DEFAULT_SET_NAME;
import static com.here.xyz.jobs.steps.inputs.Input.inputS3Prefix;
import static com.here.xyz.jobs.steps.resources.Load.addLoads;
import static com.here.xyz.jobs.steps.resources.ResourcesRegistry.fromStaticLoads;
import static com.here.xyz.jobs.steps.resources.ResourcesRegistry.toStaticLoads;
import static com.here.xyz.util.Random.randomAlpha;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.config.JobConfigClient.FilteredValues;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.datasets.PinRecord;
import com.here.xyz.jobs.datasets.streams.DynamicStream;
import com.here.xyz.jobs.processes.ProcessDescription;
import com.here.xyz.jobs.retriever.JobInputsRetriever;
import com.here.xyz.jobs.retriever.JobOutputsRetriever;
import com.here.xyz.jobs.service.JobService;
import com.here.xyz.jobs.steps.GroupPayloads;
import com.here.xyz.jobs.steps.JobCompiler;
import com.here.xyz.jobs.steps.JobPayloads;
import com.here.xyz.jobs.steps.SetPayloads;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.Step.Visibility;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.claims.AccessPlan;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.claims.ClaimDeclarations;
import com.here.xyz.jobs.steps.execution.JobExecutor;
import com.here.xyz.jobs.steps.inputs.Input;
import com.here.xyz.jobs.steps.inputs.ModelBasedInput;
import com.here.xyz.jobs.util.S3BatchOperations;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import com.here.xyz.jobs.steps.outputs.DownloadUrl;
import com.here.xyz.jobs.steps.outputs.Output;
import com.here.xyz.jobs.steps.resources.ExecutionResource;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.jobs.steps.resources.ResourcesRegistry.StaticLoad;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.util.Async;
import com.here.xyz.util.pagination.Page;
import com.here.xyz.util.pagination.PagedDataRetriever;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

@JsonInclude(NON_DEFAULT)
@JsonIgnoreProperties(ignoreUnknown = true)
public class Job implements XyzSerializable {
  //Framework defined properties:
  @JsonView({Public.class, Static.class})
  private String id;
  @JsonView(Static.class)
  private RuntimeStatus status;
  @JsonView({Public.class, Static.class})
  private long createdAt;
  @JsonView({Public.class, Static.class})
  private long updatedAt;
  @JsonView({Public.class, Static.class})
  private long keepUntil;
  @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
  private Map<String, Input> inputs;
  //Caller defined properties:
  @JsonView(Static.class)
  private String owner;
  @JsonView({Public.class, Static.class})
  private String description;
  @JsonView({Public.class, Static.class})
  private ProcessDescription process;
  @JsonView({Public.class, Static.class})
  private DatasetDescription source;
  @JsonView({Public.class, Static.class})
  private DatasetDescription target;
  //Framework derived properties:
  @JsonView(Static.class)
  private StepGraph steps;
  @JsonView(Static.class)
  private String executionId;
  @JsonView({Public.class, Static.class})
  private JobClientInfo clientInfo;
  @JsonView(Static.class)
  private Set<String> resourceKeys;
  /**
   * The claims of this job on its resources, computed at submit from the declarations of its steps and datasets.
   * It is null if the job has no plan (e.g., because one of its steps does not declare its claims).
   * It is not changed after submit, unless the job is compiled again right before its first start, see
   * {@link com.here.xyz.jobs.steps.execution.JobExecutor#startExecution(Job, String)}.
   */
  @JsonView(Static.class)
  private AccessPlan accessPlan;
  /**
   * The versions that the source's refs were pinned to at the first compilation.
   * Only jobs of compilers that support to be compiled again right before the start have one (see
   * {@link com.here.xyz.jobs.steps.compiler.JobCompilationInterceptor#supportsReplan()}). An empty record is stored as well.
   */
  @JsonView(Static.class)
  @JsonInclude(NON_NULL)
  private PinRecord pinRecord;
  /**
   * True on the copy of a stored job that is compiled again right before its first start, see {@link #replan()}.
   */
  @JsonIgnore
  private boolean replan;
  @JsonView(Static.class)
  private List<StaticLoad> calculatedResourceLoads;
  @JsonView({Internal.class, Static.class})
  private boolean reusable = true;

  private static final Async ASYNC = new Async(100, Job.class);
  private static final Logger logger = LogManager.getLogger();
  private static final long DEFAULT_JOB_TTL = TimeUnit.DAYS.toMillis(2 * 7); //2 weeks

  /**
   * Creates a new Job.
   * The new job will have the following properties being filled by the framework:
   *  - ID (auto-generated)
   *  - Initial status (with state NOT_READY)
   *  - Creation time
   *  - Initial updated time
   *
   * The following properties need to be defined by the user:
   *  - owner (Some ID identifying the user who owns & controls the job)
   *  - description (Some human-readable description for the purpose of the job)
   *  - source (A description of the source from which to "read" during the job execution)
   *  - target (A description of the target into which to "write" during the job execution)
   *
   * As the job is not complete after instantiation, it's not persisted yet.
   * Once all necessary properties have been defined, it can be submitted to the execution system by calling {@link Job#submit()}.
   * On success, that will also persist the job.
   * If the job should be persisted before submission, the {@link Job#store()} method can be used.
   */
  public Job() {}

  /**
   * Has to be called at the initial creation of a new job to initialize its ID, status and timestamps.
   *
   * @return This job instance for chaining
   */
  public Job create() {
    //Define the framework standard properties
    if (getId() == null)
      setId(randomAlpha());
    return withStatus(new RuntimeStatus().withState(NOT_READY))
        .withCreatedAt(Core.currentTimeMillis())
        .withUpdatedAt(getCreatedAt())
        .withKeepUntil(getKeepUntil() <= 0 ? getCreatedAt() + DEFAULT_JOB_TTL : getKeepUntil());
  }

  //TODO: Make sure also the step states are always set accordingly (prior to execution)

  /**
   * Used to submit this job to the job execution system in order to get it prepared & validated prior to its execution.
   * This method will do the following:
   *  - Compile the job into an executable flow
   *  - Validate if all preconditions are met (e.g. necessary user inputs are provided, all steps are configured properly, ...)
   *  - If all pre-conditions are met, transition the job to SUBMITTED state & store it, return false otherwise
   *  - Start the job and return true
   *
   * Submitting a job that was submitted already (e.g., by a concurrent request) does nothing and returns false.
   * In that case, the status of this job instance reflects the stored status.
   * @return Whether submission was done. If submission was not done, the Job remains in state NOT_READY or was submitted already.
   */
  public Future<Boolean> submit() {
    if (isSubmitted()) {
      logger.info("[{}] Job was submitted already, its state is {}. Not submitting it again.", getId(), getStatus().getState());
      return Future.succeededFuture(false);
    }

    logger.info("[{}] Submitting job ...", getId());
    //A job that was not started yet might have been submitted before, e.g., while waiting for its inputs. In that case, the stored steps of
    //the previous compilation are replaced by the ones of this compilation. Steps of started jobs may have been executed, they are kept.
    Set<String> replacedStepIds = getStatus().getState() == NOT_READY && getSteps() != null
        ? getSteps().stepStream().map(Step::getId).collect(Collectors.toSet())
        : Set.of();
    return compileSteps()
        .compose(stepGraph -> {
          setSteps(stepGraph);
          getStatus().setOverallStepCount((int) stepGraph.stepStream().count());
          Input.activateInputsCache(getId());
          return prepare().compose(v -> validate()).compose(isReady -> computeAccessPlan().map(isReady));
        })
        .compose(isReady -> {
          if (isPipeline() || isReady) {
            State previousState = getStatus().getState();
            getStatus().setState(SUBMITTED);
            return claimSubmission(previousState)
                .compose(claimed -> claimed
                    ? store().compose(v -> {
                      deleteReplacedSteps(replacedStepIds);
                      return start();
                    }).map(true)
                    : Future.succeededFuture(false));
          }
          else {
            Input.clearInputsCache(getId());
            logger.info("{}: Job is not ready for submission yet. Not all pre-conditions are met.", getId());
            return store().onSuccess(v -> deleteReplacedSteps(replacedStepIds)).map(false);
          }
        });
  }

  /**
   * Compiles the steps of this job.
   * If the compiler of the job supports to compile it again right before its start, the compilation runs against a copy of the
   * source in which the version refs are pinned to the versions recorded in the job's pin record. The record is created at the first
   * compilation, so a job that was compiled before without a record is never pinned later. After the compilation, the source holds
   * the submitted refs again.
   */
  private Future<StepGraph> compileSteps() {
    JobCompiler compiler = JobCompiler.getInstance();
    if (pinRecord == null && (getSteps() != null || !compiler.supportsReplan(this)))
      return compiler.compile(this);
    PinRecord pins = pinRecord != null ? pinRecord : new PinRecord();
    DatasetDescription submittedSource = getSource();
    DatasetDescription pinnedSource = submittedSource == null ? null
        : XyzSerializable.fromMap(submittedSource.toMap(Static.class), submittedSource.getClass());
    return (pinnedSource == null ? Future.<Void>succeededFuture() : pinnedSource.pin(pins))
        .compose(v -> {
          pinRecord = pins;
          setSource(pinnedSource);
          return compiler.compile(this);
        })
        .transform(ar -> {
          setSource(submittedSource);
          return ar.succeeded() ? Future.succeededFuture(ar.result()) : Future.failedFuture(ar.cause());
        });
  }

  /**
   * @return Whether this job is a copy of a stored job that is compiled again right before its first start, see {@link #replan()}
   */
  @JsonIgnore
  public boolean isReplan() {
    return replan;
  }

  /**
   * @return Whether this job is compiled again right before its first start: it has a pin record, was never switched to RUNNING (so
   *  also a resumed job is not compiled again, even if its execution ID was not stored), has no execution ID and its compiler still
   *  supports it. If the compiler of the job can not be determined, the job is started without replan.
   */
  @JsonIgnore
  public boolean isReplannable() {
    if (pinRecord == null || getExecutionId() != null || getStatus().getStartedAt() > 0)
      return false;
    try {
      return JobCompiler.getInstance().supportsReplan(this);
    }
    catch (RuntimeException e) {
      logger.warn("[{}] Could not determine whether the compiler of the job supports a replan. Starting the job without replan.",
          getId(), e);
      return false;
    }
  }

  /**
   * Compiles, prepares and validates a copy of this job as it is stored, against the source versions of its pin record, and computes
   * the access plan of the copy. {@link #isReplan()} is true on the copy and {@link Step#isReplan()} on its new steps.
   * This job instance is not changed and nothing is stored, see {@link #adoptReplan(Job)} and {@link #storeReplanned(Set)}.
   *
   * @return The replanned copy of this job, with its non-final steps in state PENDING. The future fails if the new steps are not
   *  ready for the execution. Like at the submission, the readiness of a pipeline is not checked, and as there, a step that is not
   *  ready fails the start, because it can not be switched from NOT_READY to PENDING.
   */
  public Future<Job> replan() {
    Job copy = XyzSerializable.fromMap(toMap(Static.class), Job.class);
    copy.replan = true;
    copy.calculatedResourceLoads = null;
    return copy.compileSteps()
        .compose(stepGraph -> {
          copy.setSteps(stepGraph);
          copy.getStatus().setOverallStepCount((int) stepGraph.stepStream().count());
          Input.activateInputsCache(copy.getId());
          return copy.prepare().compose(v -> copy.validate()).compose(isReady -> copy.computeAccessPlan().map(isReady));
        })
        .compose(isReady -> {
          if (!isReady && !copy.isPipeline())
            return Future.failedFuture(new IllegalStateException("The steps of the replanned job are not ready for the execution."));
          copy.nonFinalSteps().forEach(step -> step.getStatus().setState(PENDING));
          return Future.succeededFuture(copy);
        });
  }

  /**
   * Takes over the steps, the step count, the access plan and the resource loads of the replanned copy of this job.
   * Nothing is stored.
   *
   * @param replanned The copy of this job returned by {@link #replan()}
   */
  public void adoptReplan(Job replanned) {
    setSteps(replanned.getSteps());
    getStatus().setOverallStepCount(replanned.getStatus().getOverallStepCount());
    setAccessPlan(replanned.getAccessPlan());
    setCalculatedResourceLoads(replanned.calculatedResourceLoads);
  }

  /**
   * Stores this job after it took over its replan (see {@link #adoptReplan(Job)}) and deletes the stored steps of its previous step
   * graph. Must only be called after the state of the job was switched from PENDING by a conditional write, so that only the
   * request that started the job stores its replan.
   *
   * @param replacedStepIds The IDs of the steps of the step graph before the replan
   */
  public Future<Void> storeReplanned(Set<String> replacedStepIds) {
    return store().onSuccess(v -> deleteReplacedSteps(replacedStepIds));
  }

  /**
   * Deletes the stored steps of the step graph that was replaced by the newly compiled one, as the stored job does not reference them
   * anymore. This does not delay the job and does not fail the submission, because the steps expire together with the job anyway.
   *
   * @param replacedStepIds The IDs of the steps of the previously compiled step graph
   */
  private void deleteReplacedSteps(Set<String> replacedStepIds) {
    Set<String> currentStepIds = getSteps().stepStream().map(Step::getId).collect(Collectors.toSet());
    List<String> obsoleteStepIds = replacedStepIds.stream().filter(stepId -> !currentStepIds.contains(stepId)).toList();
    if (obsoleteStepIds.isEmpty())
      return;

    JobConfigClient.getInstance().deleteStepConfigs(getId(), obsoleteStepIds)
        .onFailure(t -> logger.warn("[{}] Could not delete the {} steps of the previous compilation of the job.", getId(),
            obsoleteStepIds.size(), t));
  }

  private boolean isSubmitted() {
    State state = getStatus().getState();
    return state == SUBMITTED || state == PENDING || state == RUNNING;
  }

  /**
   * Atomically transitions the stored job from the specified previous state to the SUBMITTED state, so that only one of several
   * concurrent submissions (e.g., by the job creation and a START request) stores and starts the job.
   *
   * @param previousState The state of the job before the submission
   * @return Whether this submission may proceed. If not, the status of this job instance is replaced by the stored one.
   */
  private Future<Boolean> claimSubmission(State previousState) {
    return storeStatus(previousState)
        .map(true)
        .recover(t -> {
          if (!JobConfigClient.isStateConflict(t))
            return Future.failedFuture(t);
          return load(getId()).map(storedJob -> {
            if (storedJob == null)
              //The job was not stored yet (e.g., it is being created), so no other request can know it
              return true;
            logger.info("[{}] Job was submitted by a concurrent request already. Not submitting it again.", getId());
            setStatus(storedJob.getStatus());
            return false;
          });
        });
  }

  private static <E, R> List<Future<R>> forEach(List<E> elements, Function<E, Future<R>> action) {
    List<Future<R>> futures = new ArrayList<>();
    for (E element : elements)
      futures.add(action.apply(element));
    return futures;
  }

  /**
   * Calls {@link Step#prepare(String, JobClientInfo)} on all steps belonging to this job.
   * @return
   */
  protected Future<Void> prepare() {
    logger.info("[{}] Preparing job ...", getId());
    return Future.all(
        Future.all(Job.forEach(getSteps().stepStream().collect(Collectors.toList()), step -> prepareStep(step))).mapEmpty(),
        prepareDatasetDescriptions()
    ).mapEmpty();
  }

  private Future<Void> prepareDatasetDescriptions() {
    if (resourceKeys != null)
      return Future.succeededFuture();

    List<Future<Void>> preparations =  new ArrayList<>();

    if (getSource() != null)
      preparations.add(getSource().prepare());
    if (getTarget() != null)
      preparations.add(getTarget().prepare());

    if (preparations.isEmpty())
      return Future.succeededFuture();

    return Future.all(preparations).map(v -> {
      resourceKeys = Stream.concat(
          getSource().getResourceKeys().stream(),
          getTarget() != null ? getTarget().getResourceKeys().stream() : Stream.empty()
      ).collect(Collectors.toSet());
      return null;
    });
  }

  /**
   * Computes the access plan of this job from its prepared steps and datasets, see {@link #buildAccessPlan}.
   * This never fails. If the plan can not be computed, the job has no plan and the scheduler applies the resource-key rule to it.
   */
  private Future<Void> computeAccessPlan() {
    return ASYNC.run(() -> {
      try {
        accessPlan = buildAccessPlan(getSteps(), getSource(), getTarget());
      }
      catch (RuntimeException e) {
        logger.warn("[{}] Could not compute the access plan of the job.", getId(), e);
        accessPlan = null;
      }
      if (accessPlan == null)
        logger.info("[{}] The job has no access plan.", getId());
      else
        logger.info("[{}] Computed the access plan of the job with {} claims.", getId(), accessPlan.getClaims().size());
      return null;
    });
  }

  /**
   * Builds the access plan of a job from the claims declared by its steps and datasets.
   * A declaration only counts if the exact class declares it, see {@link ClaimDeclarations}.
   *
   * @param steps The (prepared) steps of the job
   * @param source The source of the job, may be null
   * @param target The target of the job, may be null
   * @return The merged access plan, or null if any step or dataset does not declare its claims
   */
  public static AccessPlan buildAccessPlan(StepGraph steps, DatasetDescription source, DatasetDescription target) {
    if (steps == null)
      return null;
    List<Claim> allClaims = new ArrayList<>();
    for (Step<?> step : steps.stepStream().toList()) {
      if (!ClaimDeclarations.isDeclared(step)) {
        logger.info("[{}] The {}-step does not declare its claims.", step.getGlobalStepId(), step.getClass().getSimpleName());
        return null;
      }
      List<Claim> claims = step.declareClaims();
      if (claims == null)
        return null;
      allClaims.addAll(claims);
    }
    if (!addDatasetClaims(allClaims, source, false) || !addDatasetClaims(allClaims, target, true))
      return null;
    return AccessPlan.of(allClaims);
  }

  /**
   * @return false if the dataset is not null and does not declare its claims
   */
  private static boolean addDatasetClaims(List<Claim> allClaims, DatasetDescription dataset, boolean asTarget) {
    if (dataset == null)
      return true;
    if (!ClaimDeclarations.declaresItself(dataset.getClass(), "declareClaims", boolean.class))
      return false;
    List<Claim> claims = dataset.declareClaims(asTarget);
    if (claims == null)
      return false;
    allClaims.addAll(claims);
    return true;
  }

  private Future<Void> prepareStep(Step step) {
    return ASYNC.run(() -> {
      step.prepare(getOwner(), getClientInfo());
      return null;
    });
  }

  /**
   * Returns failed futures in case of validation errors.
   * @return true if the job is ready for execution, false otherwise
   */
  protected Future<Boolean> validate() {
    logger.info("[{}] Validating job ...", getId());
    //TODO: Collect exceptions and forward them accordingly as one exception object with (potentially) multiple error objects inside
    return Future.all(Job.forEach(nonFinalSteps().toList(), step -> validateStep(step)))
        .compose(cf -> Future.succeededFuture(cf.list().stream().allMatch(isReady -> (boolean) isReady)));
  }

  private static Future<Boolean> validateStep(Step step) {
    return ASYNC.run(() -> {
      logger.info("[{}] Validating {}-step ...", step.getGlobalStepId(), step.getClass().getSimpleName());
      boolean isReady = step.validate();
      logger.info("[{}] Validation of {}-step completed.", step.getGlobalStepId(), step.getClass().getSimpleName());
      State targetState = isReady ? SUBMITTED : NOT_READY;
      if (step.getStatus().getState() != targetState)
        step.getStatus().setState(targetState);
      return isReady;
    });
  }

  public Future<Void> start() {
    //Is this job ready to be started?
    if (getStatus().getState() != SUBMITTED)
      return Future.failedFuture(new IllegalStateException("Job can not be started as it's not in SUBMITTED state."));

    getStatus().setState(PENDING);
    nonFinalSteps().forEach(step -> step.getStatus().setState(PENDING));

    long t1 = Core.currentTimeMillis();
    return store()
        .compose(v -> startExecution(false))
        .onSuccess(v -> logger.info("Started job {}. Took {}ms.", getId(), Core.currentTimeMillis() - t1));
  }

  private Future<Void> startExecution(boolean resume) {
    logger.info("[{}] Starting job ...", getId());
    /*
    Execute the step graph of this job.
    From now on, the intrinsic state updates will be synchronized
    from the step executions back to the service and cached in the job's step graph.
     */
    return JobExecutor.getInstance().startExecution(this, resume ? getExecutionId() : null);
  }

  /**
   * Cancels the execution of this job.
   *
   * @return A future providing a boolean telling whether the action was performed already.
   */
  public Future<Boolean> cancel() {
    logger.info("[{}] Cancelling job ...", getId());
    getStatus().setState(CANCELLING);

    return storeStatus(null)
        //Cancel the execution in any case, to prevent race-conditions
        .compose(v -> {
          if (isPipeline()) {
            getStatus().setState(CANCELLED);
            return storeStatus(CANCELLING);
          }
          return JobExecutor.getInstance().cancel(getExecutionId(), "Cancelled as it was requested by the user");
        })
        /*
        NOTE: Cancellation is still in progress. The JobExecutor will now monitor the different step cancellations
        and update the Job to CANCELLED once all cancellations are completed.
         */
        .map(false);
  }

  /**
   * Retrieves the step from the Job matching the stepId
   * @param stepId
   * @return
   */
  public Step getStepById(String stepId) {
    return getSteps().getStep(stepId);
  }

  private Stream<Step> nonFinalSteps() {
    return getSteps().stepStream().filter(step -> !step.getStatus().getState().isFinal());
  }

  /**
   * Updates the status of a step at this job by replacing it with the specified one.
   * @param step
   * @return
   */
  public Future<Void> updateStep(Step step) {
    final Step existingStep = getStepById(step.getId());
    if (existingStep == null)
      throw new IllegalArgumentException("The provided step with ID " + step.getGlobalStepId() + " was not found.");

    return updateStep(step, existingStep.getStatus().getState(), true);
  }

  //NOTE: Updates a step from a status only, not from a full step payload: for EMR job run state change events and for the
  //status-only updates of async steps (e.g., a failure during STATE_CHECK, see JobAdminApi.postStepStatus).
  //For FAILED, the status's failedRetryable is applied, so a retryable failure makes the job resumable.
  public Future<Void> updateStepStatus(String stepId, RuntimeInfo status, boolean cancelOnFailure) {
    final Step step = getStepById(stepId);
    if (step == null)
      throw new IllegalArgumentException("The provided step with ID " + stepId + " was not found.");

    State existingStepState = step.getStatus().getState();

    //NOTE: This is a workaround for incoming events which try to set a step directly to CANCELLED without going through CANCELLING
    if (status.getState() == CANCELLED && !existingStepState.isValidSuccessor(status.getState())
        && existingStepState.isValidSuccessor(CANCELLING))
      step.getStatus().setState(CANCELLING);

    step.getStatus()
        .withState(status.getState())
        .withErrorCode(status.getErrorCode())
        .withErrorCause(status.getErrorCause())
        .withErrorMessage(status.getErrorMessage());
    if (status.getState() == FAILED)
      step.getStatus().setFailedRetryable(status.isFailedRetryable());

    return updateStep(step, existingStepState, cancelOnFailure);
  }

  private Future<Void> updateStep(Step step, State previousStepState, boolean cancelOnFailure) {
    State previousJobState = getStatus().getState();
    if (!applyStepUpdate(step, previousStepState))
      return Future.succeededFuture();

    return storeUpdatedStep(step)
        .compose(v -> storeStatusAfterStepUpdate(step, previousJobState, cancelOnFailure, true));
  }

  /**
   * Applies the update of the specified step to the step graph and the status of this job instance.
   *
   * @return false, if the update was ignored, because it was a non-final update for a step in a final state
   */
  private boolean applyStepUpdate(Step step, State previousStepState) {
    //TODO: Once the state was SUCCEEDED it should not be mutable at all anymore
    if (previousStepState != null && !step.getStatus().getState().isFinal() && previousStepState.isFinal())
      //In case the step was already marked to have a final state, ignore any subsequent non-final updates to it
      return false;

    if (step.getStatus().getState().isFinal())
      updatePreviousAttempts(step);

    boolean found = getSteps().replaceStep(step);
    if (!found)
      throw new IllegalArgumentException("The provided step with ID " + step.getGlobalStepId()
          + " could not be replaced in the StepGraph of job with ID " + getId() + " as it was not found.");

    recountSucceededSteps();

    //Update the job's progress with respect to the step's progress (weighted by the initial execution time estimation of each step)
    int completedWorkUnits = getSteps().stepStream()
        .mapToInt(s -> (int) (s.getEstimatedExecutionSeconds() * s.getStatus().getEstimatedProgress())).sum();
    int overallWorkUnits = getSteps().stepStream().mapToInt(s -> s.getEstimatedExecutionSeconds()).sum();
    getStatus().setEstimatedProgress((float) completedWorkUnits / (float) overallWorkUnits);

    //Update the job's state if applicable
    if (previousStepState != FAILED && step.getStatus().getState() == FAILED) {
      getStatus()
          .withState(FAILED)
          .withErrorMessage(step.getStatus().getErrorMessage())
          .withErrorCause(step.getStatus().getErrorCause())
          .withErrorCode(step.getStatus().getErrorCode());
    }
    return true;
  }

  private Future<Void> storeStatusAfterStepUpdate(Step step, State previousJobState, boolean cancelOnFailure, boolean retryOnConflict) {
    return storeStatus(previousJobState)
        .compose(v -> getStatus().getState() == FAILED && cancelOnFailure ?
            JobExecutor.getInstance().cancel(getExecutionId(), "Cancelled due to failed step \"" + step.getId() + "\"")
                .recover(t -> {
                  logger.error("[{}] Error cancelling the job execution. Was it already cancelled before?", getId(), t);
                  return Future.succeededFuture();
                })
            : Future.succeededFuture(),
            t -> retryOnConflict && JobConfigClient.isStateConflict(t)
                ? retryStatusUpdateAfterStepUpdate(step)
                : Future.failedFuture(t)
        );
  }

  /**
   * Applies the step update once more to the reloaded job, after the job's state was changed concurrently
   * (e.g., by the event of its state machine or by another step update), to store the job's updated progress and step count.
   * The state that was set concurrently is kept.
   */
  private Future<Void> retryStatusUpdateAfterStepUpdate(Step step) {
    logger.info("[{}] The state of the job was changed concurrently while updating step {}. Retrying with the reloaded job ...", getId(),
        step.getId());
    return load(getId()).compose(job -> {
      Step storedStep = job == null ? null : job.getStepById(step.getId());
      if (storedStep == null || storedStep.getStatus().getState() != step.getStatus().getState())
        //The step update was not stored (e.g., the step was in a final state already), so there is nothing to update at the job
        return Future.succeededFuture();
      State previousJobState = job.getStatus().getState();
      job.applyStepUpdate(step, storedStep.getStatus().getState());
      return job.storeStatusAfterStepUpdate(step, previousJobState, false, false);
    });
  }

  /**
   * Sets the number of succeeded steps at the status of this job to the number of SUCCEEDED steps in its step graph.
   * Should be called on a freshly loaded job before storing its status, because concurrent status updates
   * (e.g., of steps completing in parallel) may have overwritten each other's count.
   */
  public void recountSucceededSteps() {
    if (getSteps() != null)
      getStatus().setSucceededSteps((int) getSteps().stepStream().filter(s -> s.getStatus().getState() == SUCCEEDED).count());
  }

  private Future<Void> updatePreviousAttempts(Step step) {
    //TODO: Load & iterate event history and count the amount of TasKStateEntered events per step (Set it at step#previousAttempts)
    return Future.succeededFuture();
  }

  /**
   * Resumes this job after it has previously been canceled or failed, and the failure is retryable.
   * @return A future providing a boolean telling whether the action was performed already.
   */
  public Future<Boolean> resume() {
    logger.info("[{}] Resuming job ...", getId());
    if (isResumable()) {
      clearErrors();
      getStatus().setState(RESUMING);
      setStateOfResumableSteps(RESUMING);
      //TODO: Prepare steps to be re-executed here?
      return store()
          .compose(v -> {
            getStatus().setState(PENDING);
            setStateOfResumableSteps(PENDING);
            return store()
                .compose(v2 -> startExecution(true));
          }).map(true);
    }
    else
      return Future.failedFuture(new IllegalStateException("Job " + getId() + " is not resumable."));
  }

  /**
   * Sets the given state on all steps which can transition into it.
   * Steps with e.g. state SUCCEEDED must not be resumed, so they keep their state.
   */
  void setStateOfResumableSteps(State newState) {
    getSteps().stepStream()
        .filter(step -> step.getStatus().getState().isValidSuccessor(newState))
        .forEach(step -> step.getStatus().setState(newState));
  }

  /**
   * Clears all runtime error fields on the global job status and all step statuses.
   * That includes the failedRetryable flag, so only a failure of the resumed execution can make the job resumable again.
   */
  private void clearErrors() {
    if (getStatus() != null) {
      getStatus().clearErrors();
      getStatus().setFailedRetryable(false);
    }

    if (getSteps() != null)
      getSteps().stepStream().forEach(step -> {
        if (step.getStatus() != null) {
          step.getStatus().clearErrors();
          step.getStatus().setFailedRetryable(false);
        }
      });
  }

  public Future<Void> store() {
    //TODO: Validate changes on the job and make sure the job may be stored in the current state
    return JobConfigClient.getInstance().storeJob(this);
  }

  public Future<Void> storeStatus(State expectedPreviousState) {
    logger.info("[{}] Store Job-Status: {}", getId(), getStatus().getState());
    return JobConfigClient.getInstance().updateStatus(this, expectedPreviousState);
  }

  /**
   * Stores the status, the access plan and the resource loads of this job in one write, conditional on the stored state, so that
   * the start checks of other jobs see the access plan and the loads that belong to the stored state.
   *
   * @param expectedPreviousState The state that the stored job must have, see {@link JobConfigClient#updateStatus(Job, State)}
   */
  public Future<Void> storeStatusWithAccessPlan(State expectedPreviousState) {
    logger.info("[{}] Store Job-Status with the access plan: {}", getId(), getStatus().getState());
    return JobConfigClient.getInstance().updateStatusAndAccessPlan(this, expectedPreviousState);
  }

  /**
   * Stores why this PENDING job has to wait, together with the access plan of its replanned copy, in one write that is conditional on
   * the stored state being PENDING. The step graph and the resource loads are not stored, so they stay the ones before the replan.
   * If the write succeeds, this job instance takes over the reason and the access plan.
   *
   * @param replanned The copy of this job returned by {@link #replan()}
   * @param pendingReason Why the replanned job has to wait
   * @return A future which fails if the write failed, e.g., because the stored state is not PENDING anymore (see
   *  {@link JobConfigClient#isStateConflict(Throwable)})
   */
  public Future<Void> storePendingReasonWithAccessPlan(Job replanned, PendingReason pendingReason) {
    return JobConfigClient.getInstance().updatePendingReasonAndAccessPlan(replanned, pendingReason)
        .onSuccess(v -> {
          getStatus().setPendingReason(pendingReason);
          setAccessPlan(replanned.getAccessPlan());
        });
  }

  public Future<Void> storeUpdatedStep(Step<?> step) {
    logger.info("[{}] StoreUpdatedStep: {}", step.getGlobalStepId(), step.getStatus().getState());
    return JobConfigClient.getInstance().updateStep(this, step);
  }

  public static Future<Job> load(String jobId) {
    return JobConfigClient.getInstance().loadJob(jobId);
  }

  /**
   * Loads a single step directly by {@code jobId} + {@code stepId} without loading the whole job.
   */
  public static Future<Step> loadStep(String jobId, String stepId) {
    return JobConfigClient.getInstance().loadStep(jobId, stepId);
  }

  public static Future<List<Job>> load(State state, String resourceKey) {
    if (state == null && resourceKey == null)
      return loadAll();
    else
      return JobConfigClient.getInstance().loadJobs(resourceKey, state);
  }

  public static Future<List<Job>> load(FilteredValues<Long> newerThan, FilteredValues<Long> olderThan, FilteredValues<String> sourceType,
      FilteredValues<String> targetType, FilteredValues<String> processType, FilteredValues<String> resourceKeys,
      FilteredValues<State> stateTypes) {
    return JobConfigClient.getInstance().loadJobs(newerThan, olderThan, sourceType, targetType, processType, resourceKeys, stateTypes);
  }

  public static Future<Set<Job>> loadByResourceKey(String resourceKey) {
    return JobConfigClient.getInstance().loadJobsByPrimaryResourceKey(resourceKey);
  }

  public static Future<Set<Job>> loadByResourceKey(String resourceKey, FilteredValues<State> states) {
    return JobConfigClient.getInstance().loadJobsByPrimaryResourceKey(resourceKey, states);
  }

  public static Future<List<Job>> loadAll() {
    return JobConfigClient.getInstance().loadJobs();
  }

  public static Future<Void> delete(String jobId) {
    return load(jobId)
        //First delete all the inputs / outputs of the job
        .compose(job -> job.getStatus().getState() == RUNNING
            ? Future.failedFuture(new IllegalStateException("Job can not be deleted as it is in state RUNNING."))
            : job.deleteJobResources())
        //Now finally delete this job's configuration
        .compose(v -> JobConfigClient.getInstance().deleteJob(jobId).mapEmpty());
  }

  /*
  NOTE: This method should **only** be called by the ADMIN API as reaction to a deletion outside the service directly in the job config DB.
  E.g., when a job config was deleted due to a Dynamo TTL
   */
  public Future<Void> deleteJobResources() {
    return JobExecutor.getInstance()
        //Delete StateMachine if still existing
        .deleteExecution(getExecutionId())
        //Schedule this job's S3 inputs/outputs for deletion via a single S3 Batch Operations job (tags them so the
        //bucket's lifecycle rule removes them)
        .compose(b -> scheduleResourcesForDeletion());
  }

  private Future<Void> scheduleResourcesForDeletion() {
    return ASYNC.run(() -> {
      List<String> prefixes;
      if (Input.hasInputReferences(getId()))
        //Inputs are referenced by another job, delete only the output folders.
        prefixes = getSteps().stepStream().map(Step::getOutputS3Prefix).toList();
      else
        //If nothing under the job is shared with another job delete the whole job folder in one batch job.
        prefixes = List.of(getId() + "/");

      List<String> batchJobIds = S3BatchOperations.scheduleForDeletion(getId(), prefixes);
      if (!batchJobIds.isEmpty())
        logger.info("[{}] Created S3 Batch Operations job(s) {} to schedule resources for deletion.", getId(), batchJobIds);
      return null;
    });
  }


  private List<StaticLoad> getCalculatedResourceLoads() {
    if (getStatus() == null || getStatus().getState() == NONE || getStatus().getState() == NOT_READY)
      return null;
    return calculatedResourceLoads;
  }

  private void setCalculatedResourceLoads(List<StaticLoad> calculatedResourceLoads) {
    this.calculatedResourceLoads = calculatedResourceLoads;
  }

  /**
   * Calculates the overall loads (necessary resources) of this job by aggregating the resource loads of all steps of this job.
   * The aggregation of parallel steps is done in the way that all resource-loads of parallel running steps will be added, while
   * in the case of sequentially running steps always the maximum of the step's resources will be taken into account.
   *
   * @return A list of overall resource-loads being reserved by this job
   */
  public Future<List<Load>> calculateResourceLoads() {
    if (getCalculatedResourceLoads() != null)
      return fromStaticLoads(getCalculatedResourceLoads());
    return calculateResourceLoads(getSteps())
        .map(resourceLoads -> {
          List<Load> calculatedResourceLoads = resourceLoads.entrySet().stream()
              .map(e -> new Load().withResource(e.getKey()).withEstimatedVirtualUnits(e.getValue()))
              .toList();

          setCalculatedResourceLoads(toStaticLoads(calculatedResourceLoads));

          return calculatedResourceLoads;
        });
  }

  private Future<Map<ExecutionResource, Double>> calculateResourceLoads(StepGraph graph) {
    return Future.all(graph.getExecutions().stream()
        .map(execution -> execution instanceof Step step
            ? calculateResourceLoads(step)
            : calculateResourceLoads((StepGraph) execution)).toList())
        .map(cf -> {
          List<Map<ExecutionResource, Double>> loadsToAggregate = cf.list();
          Map<ExecutionResource, Double> loads = new HashMap<>();
          loadsToAggregate.forEach(load -> addLoads(loads, load, !graph.isParallel()));
          return loads;
        });
  }

  private Future<Map<ExecutionResource, Double>> calculateResourceLoads(Step step) {
    logger.info("Calculating resource loads for step {}.{} of type {} ...", getId(), step.getId(), step.getClass().getSimpleName());
    return ASYNC.run(() -> step.getAggregatedNeededResources());
  }

  public UploadUrl createUploadUrl(boolean compressed) {
    return createUploadUrl(compressed, DEFAULT_SET_NAME);
  }

  public UploadUrl createUploadUrl(boolean compressed, String setName) {
    return new UploadUrl()
        .withCompressed(compressed)
        .withS3Key(inputS3Prefix(getId(), setName) + "/" + UUID.randomUUID() + (compressed ? ".gz" : ""));
  }

  public Future<Void> consumeInput(ModelBasedInput input) {
    if (!isPipeline())
      return Future.failedFuture(new IllegalStateException("This job does not accept ModelBasedInputs."));
    final State state = getStatus().getState();
    if (state != RUNNING)
      return Future.failedFuture(new IllegalStateException("This job can not consume any input as it is not RUNNING. Current state: " + state));
    return JobExecutor.getInstance().sendInput(this, input);
  }

  public Future<List<Input>> loadInputs(String setName) {
    return ASYNC.run(() -> createInputsRetriever().getItems(new JobInputsRetriever.InputsParams().withSetName(setName)));
  }

  public Future<Page<Input>> loadInputs(String setName, String outputSetGroup, int limit, String nextPageToken) {
    return ASYNC.run(
        () -> createInputsRetriever().getPage(new JobInputsRetriever.InputsParams()
                .withSetName(setName)
                .withOutputSetGroup(outputSetGroup),
            limit, nextPageToken));
  }

  public Future<List<Output>> loadOutputs() {
    return ASYNC.run(() -> createOutputsRetriever().getItems(new JobOutputsRetriever.OutputsParams()));
  }

  public Future<List<Output>> loadAllOutputs() {
    return ASYNC.run(() -> getSteps().stepStream()
        .map(step -> (List<Output>) step.loadOutputs())
        .flatMap(List::stream)
        .collect(Collectors.toList()));
  }

  public Future<Page<Output>> loadOutputs(String setName, String outputSetGroup, int limit, String nextPageToken) {
    JobOutputsRetriever.OutputsParams params = new JobOutputsRetriever.OutputsParams(outputSetGroup, setName);
    return ASYNC.run(() -> createOutputsRetriever().getPage(params, limit, nextPageToken));
  }

  public Future<JobPayloads> composeInputsPreview() {
    return ASYNC.run(() -> Input.previewInputs(this.id));
  }

  public Future<GroupPayloads> composeInputGroupPreview(String outputSetGroup) {
    return ASYNC.run(() -> Input.previewInputGroups(this.id, outputSetGroup));
  }

  public Future<JobPayloads> composeOutputsPreview() {
    return ASYNC.run(() -> {
      final Map<String, GroupPayloads> groups = new HashMap<>();

      final List<Step> stepsList = getSteps().stepStream().collect(Collectors.toList());

      for (Step step : stepsList) {
        String group = step.effectiveOutputSetGroup();
        GroupPayloads groupSummary = groups.computeIfAbsent(group, g -> new GroupPayloads()
            .withSets(new HashMap<>())
            .withItemCount(0));
        for (Object osObj : step.getOutputSets()) {
          Step.OutputSet os = (Step.OutputSet) osObj;
          groupSummary.getSets().computeIfAbsent(os.name, s -> new SetPayloads()
              .withItemCount(0)
              .withByteSize(0));
        }
      }

      for (Map.Entry<String, GroupPayloads> entry : groups.entrySet()) {
        String group = entry.getKey();
        GroupPayloads groupSummary = entry.getValue();
        for (Map.Entry<String, SetPayloads> setEntry : groupSummary.getSets().entrySet()) {
          String setName = setEntry.getKey();
          AtomicLong itemCount = new AtomicLong();
          AtomicLong byteSize = new AtomicLong();
          stepsList.stream()
              .filter(step -> group.equals(step.effectiveOutputSetGroup()) && step.getOutputSetOrNull(setName) != null)
              .forEach(step -> {
                Page<?> page = step.loadOutputsPage(Visibility.USER, setName, Integer.MAX_VALUE, null);
                itemCount.addAndGet(page.getItems().size());
                for (Object item : page.getItems()) {
                  if (item instanceof DownloadUrl) {
                    byteSize.addAndGet(((DownloadUrl) item).getByteSize());
                  }
                }
              });
          setEntry.getValue().setItemCount(itemCount.get());
          setEntry.getValue().setByteSize(byteSize.get());
          groupSummary.setItemCount(groupSummary.getItemCount() + itemCount.get());
          groupSummary.setByteSize(groupSummary.getByteSize() + setEntry.getValue().getByteSize());
        }
      }

      long totalItems = groups.values().stream().mapToLong(GroupPayloads::getItemCount).sum();
      long totalBytes = groups.values().stream().mapToLong(GroupPayloads::getByteSize).sum();

      return new JobPayloads()
          .withGroups(groups)
          .withItemCount(totalItems)
          .withByteSize(totalBytes);
    });
  }

  public Future<GroupPayloads> composeOutputGroupPreview(String outputSetGroup) {
    return ASYNC.run(() -> {
      final Map<String, SetPayloads> sets = new HashMap<>();

      final java.util.List<Step> stepsList = getSteps().stepStream().collect(java.util.stream.Collectors.toList());

      for (Step step : stepsList) {
        if (outputSetGroup.equals(step.effectiveOutputSetGroup())) {
          List<Step.OutputSet> outputSets = step.getOutputSets();
          for (Step.OutputSet os : outputSets) {
            sets.computeIfAbsent(os.name, s -> new SetPayloads()
                .withItemCount(0)
                .withByteSize(0));
          }
        }
      }

      for (java.util.Map.Entry<String, SetPayloads> entry : sets.entrySet()) {
        String setName = entry.getKey();
        long itemCount = stepsList.stream()
            .filter(step -> outputSetGroup.equals(step.effectiveOutputSetGroup()) && step.getOutputSetOrNull(setName) != null)
            .mapToLong(step -> step.loadOutputsPage(Visibility.USER, setName, Integer.MAX_VALUE, null).getItems().size())
            .sum();
        entry.getValue().setItemCount(itemCount);
      }

      long totalItems = sets.values().stream().mapToLong(SetPayloads::getItemCount).sum();
      long totalBytes = sets.values().stream().mapToLong(SetPayloads::getByteSize).sum();

      return new GroupPayloads()
          .withSets(sets)
          .withItemCount(totalItems)
          .withByteSize(totalBytes);
    });
  }

  public PagedDataRetriever<Input, JobInputsRetriever.InputsParams> createInputsRetriever() {
    return new JobInputsRetriever(getId());
  }

  public PagedDataRetriever<Output, JobOutputsRetriever.OutputsParams> createOutputsRetriever() {
    return new JobOutputsRetriever(this);
  }

  @JsonView({Public.class})
  public boolean isResumable() {
    if (getStatus() == null || getSteps() == null)
      return false;
    return getStatus().getState().isValidSuccessor(RESUMING) && getSteps()
        .stepStream()
        .allMatch(step -> step.getStatus().getState() == CANCELLED
                || step.getStatus().getState() == SUCCEEDED
                || step.getStatus().getState() == FAILED && step.getStatus().isFailedRetryable());
  }

  public String getId() {
    return id;
  }

  public Job setId(String id) {
    this.id = id;
    return this;
  }

  public Job withId(String id) {
    setId(id);
    return this;
  }

  /**
   * This getter mainly exists for auth / reporting purposes
   * @return
   */
  @JsonView(Static.class)
  public String getResourceKey() {
    //Always use key from the source except when the source is Files
    if (getSource() == null)
      return null;
    return getSource() instanceof Files<?> ? getTarget().getKey() : getSource().getKey();
  }

  @JsonView(Static.class)
  public Set<String> getResourceKeys() {
    return resourceKeys;
  }

  private void setResourceKeys(Set<String> resourceKeys) {
    this.resourceKeys = resourceKeys;
  }

  @JsonView(Static.class)
  public AccessPlan getAccessPlan() {
    return accessPlan;
  }

  private void setAccessPlan(AccessPlan accessPlan) {
    this.accessPlan = accessPlan;
  }

  @JsonView(Static.class)
  public PinRecord getPinRecord() {
    return pinRecord;
  }

  private void setPinRecord(PinRecord pinRecord) {
    this.pinRecord = pinRecord;
  }

  /**
   * Looks up the submitted ref by its pinned value. If the source reads the same resource with several refs that were pinned to the
   * same version (e.g., <code>HEAD</code> and the number that HEAD resolved to), the lookup can not tell them apart and returns the
   * first of them in sorted order (see {@link PinRecord#getSubmittedRef(String, Ref)}). So for such a source, a rule that depends on
   * whether a dataset was submitted with <code>HEAD</code> applies to none of these datasets, and {@link #getPinRecord()} shows only
   * that both refs were submitted.
   *
   * @param key The resource key of a dataset of the source (e.g., the space ID)
   * @param versionRef The version ref of the dataset as the compiler sees it, which is the pinned ref for jobs with a pin record
   * @return The ref as it was submitted, or the specified ref if it was not pinned
   */
  public Ref getSubmittedVersionRef(String key, Ref versionRef) {
    Ref submittedRef = pinRecord == null ? null : pinRecord.getSubmittedRef(key, versionRef);
    return submittedRef != null ? submittedRef : versionRef;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public Job withDescription(String description) {
    setDescription(description);
    return this;
  }

  public long getCreatedAt() {
    return createdAt;
  }

  public Job setCreatedAt(long createdAt) {
    this.createdAt = createdAt;
    return this;
  }

  public Job withCreatedAt(long createdAt) {
    setCreatedAt(createdAt);
    return this;
  }

  public long getUpdatedAt() {
    return updatedAt;
  }

  public Job setUpdatedAt(long updatedAt) {
    this.updatedAt = updatedAt;
    return this;
  }

  public Job withUpdatedAt(long updatedAt) {
    setUpdatedAt(updatedAt);
    return this;
  }

  public long getKeepUntil() {
    return keepUntil;
  }

  public void setKeepUntil(long keepUntil) {
    if (keepUntil < 1704067200000l) //Smaller than 2024-01-01 (pre-release)
      //The value was specified in seconds. Translate it into ms.
      keepUntil *= 1000;
    //TODO: Check that the value is not larger than some allowed max period (e.g. 2yrs or so)
    this.keepUntil = keepUntil;
  }

  public Job withKeepUntil(long keepUntil) {
    setKeepUntil(keepUntil);
    return this;
  }

  public Map<String, Input> getInputs() {
    return inputs;
  }

  public void setInputs(Map<String, Input> inputs) {
    this.inputs = inputs;
  }

  public Job withInputs(Map<String, Input> inputs) {
    setInputs(inputs);
    return this;
  }

  public String getOwner() {
    return owner;
  }

  public Job setOwner(String owner) {
    this.owner = owner;
    return this;
  }

  public Job withOwner(String owner) {
    setOwner(owner);
    return this;
  }

  @JsonView(Static.class)
  public StepGraph getSteps() {
    return steps;
  }

  public Job setSteps(StepGraph steps) {
    this.steps = steps;
    return this;
  }

  public Job withSteps(StepGraph steps) {
    setSteps(steps);
    return this;
  }

  public String getExecutionId() {
    return executionId;
  }

  public Job setExecutionId(String executionId) {
    this.executionId = executionId;
    return this;
  }

  public Job withExecutionId(String executionId) {
    setExecutionId(executionId);
    return this;
  }

  public JobClientInfo getClientInfo() {
    return clientInfo;
  }

  public void setClientInfo(JobClientInfo clientInfo) {
    this.clientInfo = clientInfo;
  }

  public Job withClientInfo(JobClientInfo clientInfo) {
    setClientInfo(clientInfo);
    return this;
  }

  public ProcessDescription getProcess() {
    return process;
  }

  public void setProcess(ProcessDescription process) {
    this.process = process;
  }

  public Job withProcess(ProcessDescription process) {
    setProcess(process);
    return this;
  }

  public DatasetDescription getSource() {
    return source;
  }

  public Job setSource(DatasetDescription source) {
    this.source = source;
    return this;
  }

  public Job withSource(DatasetDescription source) {
    setSource(source);
    return this;
  }

  public DatasetDescription getTarget() {
    return target;
  }

  public Job setTarget(DatasetDescription target) {
    this.target = target;
    return this;
  }

  public Job withTarget(DatasetDescription target) {
    setTarget(target);
    return this;
  }

  public RuntimeStatus getStatus() {
    return status;
  }

  public Job setStatus(RuntimeStatus status) {
    this.status = status;
    return this;
  }

  public Job withStatus(RuntimeStatus status) {
    setStatus(status);
    return this;
  }

  @JsonIgnore
  public boolean isPipeline() {
    return getSource() instanceof DynamicStream;
  }

  public boolean isReusable() {
    return reusable;
  }

  public void setReusable(boolean reusable) {
    this.reusable = reusable;
  }

  public Job withReusable(boolean reusable) {
    setReusable(reusable);
    return this;
  }

  public void registerFinalizeObserver(Runnable finalizationObserver) {
    JobService.registerJobFinalizeObserver(new Consumer<>() {
      @Override
      public void accept(Job job) {
        try {
          finalizationObserver.run();
        }
        catch (Exception e) {
          logger.error("Error running finalization observer for job {}", job.id, e);
        }
        finally {
          JobService.deregisterJobFinalizeObserver(this);
        }
      }
    });
  }
}

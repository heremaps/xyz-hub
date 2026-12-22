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

package com.here.xyz.jobs.steps.execution;

import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLED;
import static com.here.xyz.jobs.RuntimeInfo.State.CANCELLING;
import static com.here.xyz.jobs.RuntimeInfo.State.FAILED;
import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.RuntimeInfo.State.SUCCEEDED;
import static com.here.xyz.jobs.steps.execution.GraphFusionTool.fuseGraphs;
import static com.here.xyz.jobs.steps.execution.JobExecutor.SchedulerState.SchedulerRuntimeState.PAUSED;
import static java.util.Comparator.comparingLong;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.PendingReason;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.config.JobConfigClient;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.JobCompiler.CompilationError;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.claims.AccessPlan;
import com.here.xyz.jobs.steps.claims.ClaimMode;
import com.here.xyz.jobs.steps.inputs.ModelBasedInput;
import com.here.xyz.jobs.steps.resources.ResourcesRegistry;
import com.here.xyz.util.service.Core;
import com.here.xyz.util.service.Initializable;
import io.vertx.core.Future;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public abstract class JobExecutor implements Initializable {
  private static final Logger logger = LogManager.getLogger();
  private static final ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor();
  private static final JobExecutor instance = new StateMachineExecutor();
  private static volatile boolean running;
  private static volatile boolean stopRequested;
  private static AtomicBoolean cancellationCheckRunning = new AtomicBoolean();
  /**
   * Live scheduler configuration.
   * <p>Defaults: state={@code RUNNING}, singleJobAllowedPoliciesEnabled={@code true},
   * singleJobPerResourceEnabled={@code false}, versionAwareConflictCheckEnabled={@code false} (set from
   * {@link Config#VERSION_AWARE_CONFLICT_CHECK_ENABLED} at startup, see {@link #initSchedulerState(Config)}).
   */
  private static volatile SchedulerState schedulerState = new SchedulerState(
      SchedulerState.SchedulerRuntimeState.RUNNING, true, true, false
  );
  private static final long CANCELLATION_TIMEOUT = 10 * 60 * 1_000; //10 min
  private static final long CANCELLATION_CHECK_RERUN_PERIOD = 10_000; //10 sec
  private static final long JOB_START_TIMEOUT = 60_000;
  private static Set<Predicate<Job>> singleJobAllowedPolicies = ConcurrentHashMap.newKeySet();

  public record SchedulerState(
          SchedulerRuntimeState state,
          boolean singleJobAllowedPoliciesEnabled,
          boolean singleJobPerResourceEnabled,
          boolean versionAwareConflictCheckEnabled
  ) implements XyzSerializable {
    public enum SchedulerRuntimeState {
      RUNNING,
      PAUSED
    }
  }

  /**
   * Partial update payload for {@link SchedulerState}. All fields are nullable; only non-null fields
   * are applied to the current state. This allows callers to update a single flag without having to
   * resend the complete state.
   */
  public record SchedulerStatePatch(
          SchedulerState.SchedulerRuntimeState state,
          Boolean singleJobAllowedPoliciesEnabled,
          Boolean singleJobPerResourceEnabled,
          Boolean versionAwareConflictCheckEnabled
  ) implements XyzSerializable {}

  {
    exec.scheduleWithFixedDelay(this::checkPendingJobs, 10, 60, SECONDS);
  }

  protected JobExecutor() {}

  public static JobExecutor getInstance() {
    return instance;
  }

  /**
   * Starts (or resumes) the execution of a PENDING job, if it may be executed now. Otherwise, the job stays PENDING and the reason
   * is recorded in its status.
   * <p>
   * A job that was not started yet and whose compiler supports a replan (see {@link Job#isReplannable()}) is compiled again right
   * before its start, in this order:
   * <ol>
   *   <li>Check whether the job may be executed with its current access plan and loads. If not, it stays PENDING.</li>
   *   <li>Compile, prepare and validate a copy of the stored job against its pinned source versions, see {@link Job#replan()}.</li>
   *   <li>Fuse the new step graph with the graphs of existing jobs, without storing it.</li>
   *   <li>Check again with the new access plan and loads. If the job has to wait now, it stays PENDING with its old step graph and
   *   loads. Only the new access plan is stored, together with the reason why the job waits, in a write that is conditional on the
   *   stored state being PENDING. So the start checks of newer jobs compare against the plan with which the job waits, and a newer
   *   job that conflicts only with the new plan waits behind it. The next start of the job compiles it again.</li>
   *   <li>Switch the job to RUNNING with a conditional write that also stores the new access plan and loads, then store the replanned
   *   job and delete its old steps, then start the execution. If the new graph has no steps to execute, the job is switched to
   *   SUCCEEDED instead and then stored.</li>
   * </ol>
   * The replanned job is stored only after the conditional switch from PENDING, and the new access plan of a job that has to wait
   * only by a write that is conditional on PENDING. So if the job was started concurrently (e.g., by another node), this call stores
   * nothing of its replan.
   * While the job is replanned, its stored access plan is the one it had before (the plan of its submission, or the plan with which
   * it waited the last time). A start check of another job during that time (e.g., at a submission or on another node) compares
   * against that plan, so a newer job that conflicts only with the new plan may start next to it.
   * A {@link CompilationError} of the replan fails the job, a transient error (see {@link TransientErrors}) keeps it PENDING, so that
   * the next check of the pending jobs repeats the replan. The pending reason of an earlier check is removed then, as it does not
   * tell why the job waits anymore. The transient errors in a row are counted in {@link Job#getTransientReplanFailures()}, which is
   * stored in a write that is conditional on the stored state being PENDING. The transient error that reaches
   * {@link Config#MAX_TRANSIENT_REPLAN_FAILURES} fails the job. A replan that completes without a transient error resets the number,
   * also if the job has to wait then.
   * <p>
   * Accepted risk, without a safeguard in the code: a replanned job that waits is stored with its old step graph and its new access
   * plan. If such a job is started later without a replan, which happens only if its compiler does not support the replan anymore
   * (e.g., after a rollback of the job service or after the opt-in of the compiler was switched off) or no compiler can be determined
   * for it, it executes the old step graph, while the start checks of other jobs compare against the new plan. Operational rule:
   * deployments and rollbacks run with the scheduler paused, and before a rollback or before an opt-in is switched off, the PENDING
   * jobs that have a pin record (property {@code pinRecord} of the jobs listed by {@code GET /admin/jobs?state=PENDING}) are
   * cancelled and resubmitted, or they are left to run first.
   *
   * @param job The PENDING job
   * @param formerExecutionId The ID of the execution to be resumed, null to start a new execution
   */
  public final Future<Void> startExecution(Job job, String formerExecutionId) {
    if (isSchedulingPaused()) {
      logger.info("[{}] Scheduler is paused. Job remains in PENDING and will not be started.", job.getId());
      return recordPendingReason(job, PendingReason.paused());
    }

    //The state of the job as it is stored, until this call stores the RUNNING state
    AtomicReference<State> storedState = new AtomicReference<>(PENDING);
    //TODO: Care about concurrency between nodes when it comes to resource-load calculation within this thread
    Future<Void> start = formerExecutionId == null && job.isReplannable()
        ? startWithReplan(job, storedState)
        : Future.succeededFuture()
            .compose(v -> formerExecutionId == null ? reuseExistingJobIfPossible(job) : Future.succeededFuture())
            .compose(v -> needsExecution(job))
            .compose(executionNeeded -> executionNeeded ? mayExecute(job) : Future.succeededFuture(false))
            .compose(shouldExecute -> {
              if (!shouldExecute)
                /*
                Two different cases:
                1. The job is complete already because all its steps are re-using old steps. In that case, the job is succeeded already.
                2. The job may currently not be executed because of short resources.
                  It remains in PENDING state and will be checked later again if it may be executed.
                 */
                return Future.succeededFuture();

              return switchToRunningAndExecute(job, formerExecutionId, storedState, null);
            });

    return start
        .onFailure(e -> {
          //E.g.: Resource got deleted during lifetime of job!
          logger.error("Error starting execution of job '{}'", job.getId(), e);
          job.getStatus()
              .withState(FAILED)
              .withErrorMessage("Unexpected error while trying to start the execution of the job.")
              .withErrorCause(e.getMessage());
          //Do not overwrite a state that was changed concurrently
          job.storeStatus(storedState.get())
              .onFailure(t -> logger.warn("[{}] Could not store the FAILED state of the job. Was its state changed concurrently?",
                  job.getId(), t));
        });
  }

  /**
   * Switches the job atomically to RUNNING to make sure no other node will try to start it, and starts (or resumes) its execution.
   * If the job was replanned, the switch also stores its new access plan and loads, and the replanned job is stored right after the
   * switch, before the state machine starts, because the status updates of the steps look the steps up in the stored job.
   *
   * @param replacedStepIds The IDs of the steps before the replan, null if the job was not replanned
   */
  private Future<Void> switchToRunningAndExecute(Job job, String formerExecutionId, AtomicReference<State> storedState,
      Set<String> replacedStepIds) {
    //Update the job status atomically to RUNNING to make sure no other node will try to start it.
    job.getStatus()
        .withState(RUNNING)
        .withPendingReason(null)
        .withInitialEndTimeEstimation(Core.currentTimeMillis()
            + job.getSteps().stepStream().mapToInt(step -> step.getEstimatedExecutionSeconds()).sum() * 1_000);

    //TODO: Update / invalidate the reserved unit maps?
    return (replacedStepIds != null ? job.storeStatusWithAccessPlan(PENDING) : job.storeStatus(PENDING))
        .compose(v -> {
          storedState.set(RUNNING);
          return (replacedStepIds != null ? job.storeReplanned(replacedStepIds) : Future.<Void>succeededFuture())
              .compose(v1 -> job.isPipeline() ? setStepsRunning(job) : Future.<Void>succeededFuture())
              .compose(v2 -> formerExecutionId != null ? resume(job, formerExecutionId) : execute(job))
              //Execution was started successfully, store the execution ID.
              .compose(executionId -> job.withExecutionId(executionId).store());
        }, t -> JobConfigClient.isStateConflict(t) ? reloadStatusOfConcurrentlyChangedJob(job) : Future.failedFuture(t));
  }

  /**
   * Starts a job that is compiled again right before its first start, see {@link #startExecution(Job, String)}.
   */
  private Future<Void> startWithReplan(Job job, AtomicReference<State> storedState) {
    return Future.succeededFuture()
        //Check with the current plan first, if the job has to wait, nothing changes
        .compose(v -> mayExecute(job))
        .compose(mayStart -> mayStart ? replanAndCheck(job) : Future.<Job>succeededFuture())
        .compose(replanned -> replanned == null ? Future.<Void>succeededFuture() : startReplanned(job, replanned, storedState));
  }

  /**
   * Replans the job, fuses the new step graph with the graphs of existing jobs and checks whether the job may be executed with the new
   * plan. Nothing is stored, except the reason why the job has to wait, together with its new access plan.
   *
   * @return The replanned copy of the job, or null if the job stays PENDING (it has to wait with the new plan, or the replan failed
   *  with a transient error) or was failed (the replan failed with a compilation error)
   */
  private Future<Job> replanAndCheck(Job job) {
    return Future.succeededFuture()
        .compose(v -> job.replan())
        .compose(replanned -> findFusedGraph(replanned).map(fusedGraph -> fusedGraph == null ? replanned : replanned.withSteps(fusedGraph)))
        .compose(replanned -> !hasStepsToExecute(replanned) ? Future.succeededFuture(replanned)
            : findPendingReason(replanned).compose(reason -> reason == null ? Future.succeededFuture(replanned)
                : recordPendingReasonWithAccessPlan(job, replanned, reason)
                    .compose(v -> resetTransientReplanFailures(job))
                    .map((Job) null)))
        .recover(t -> handleReplanFailure(job, t));
  }

  /**
   * Logs why the replanned job stays PENDING and stores the reason together with the new access plan, so that the start checks of
   * newer jobs compare against the plan with which the job waits (see {@link #olderPendingConflicts(Job, Collection)}).
   * The step graph and the resource loads are not stored, see {@link Job#storePendingReasonWithAccessPlan(Job, PendingReason)}.
   * The write is only performed as long as the job's stored state is PENDING. Failures are only logged, the returned future always
   * succeeds.
   */
  private static Future<Void> recordPendingReasonWithAccessPlan(Job job, Job replanned, PendingReason reason) {
    logger.info("[{}] Job stays PENDING with its new access plan: {}", job.getId(), reason);
    return Future.succeededFuture()
        .compose(v -> job.storePendingReasonWithAccessPlan(replanned, reason))
        .recover(t -> {
          if (JobConfigClient.isStateConflict(t))
            logger.info("[{}] Did not store why the job stays PENDING and its new access plan, because its state is not PENDING "
                + "anymore.", job.getId());
          else
            logger.warn("[{}] Could not store why the job stays PENDING and its new access plan.", job.getId(), t);
          return Future.succeededFuture();
        });
  }

  /**
   * Handles an error of the replan stage (compile, prepare, validate, fusion or the check with the new plan).
   *
   * @return A succeeded future with null if the job stays PENDING (transient error) or was failed (compilation error),
   *  otherwise the failed future, so the job is failed like for any other error during its start
   */
  private static Future<Job> handleReplanFailure(Job job, Throwable t) {
    if (TransientErrors.isTransient(t))
      return handleTransientReplanFailure(job, t).map((Job) null);

    CompilationError compilationError = findCompilationError(t);
    if (compilationError == null)
      return Future.failedFuture(t);

    logger.error("[{}] The job could not be compiled again right before its start.", job.getId(), t);
    return failReplannedJob(job, "The job could not be compiled again right before its start.", compilationError.getMessage());
  }

  /**
   * Counts the transient error of the replan, see {@link Job#getTransientReplanFailures()}. Below
   * {@link Config#MAX_TRANSIENT_REPLAN_FAILURES} failures in a row, the job stays PENDING, so that the next check of the pending jobs
   * repeats the replan. The failure that reaches the limit fails the job. If the job is not PENDING anymore, nothing is changed.
   */
  private static Future<Void> handleTransientReplanFailure(Job job, Throwable t) {
    int failures = job.getTransientReplanFailures() + 1;
    int maxFailures = Config.instance.MAX_TRANSIENT_REPLAN_FAILURES;
    return storeTransientReplanFailures(job, failures)
        .compose(pending -> {
          if (!pending)
            return Future.succeededFuture();
          if (failures < maxFailures) {
            logger.warn("[{}] Job stays PENDING, because compiling it again right before its start failed with an error that is "
                + "expected to go away ({} of {} attempts in a row). It is tried again at the next check of the pending jobs.",
                job.getId(), failures, maxFailures, t);
            return removePendingReason(job);
          }
          String lastError = t.getMessage() != null ? t.getMessage() : t.getClass().getSimpleName();
          String errorMessage = "The job could not be compiled again right before its start: " + failures + " attempts in a row "
              + "failed with a transient error. Last error: " + lastError;
          logger.error("[{}] {}", job.getId(), errorMessage, t);
          return failReplannedJob(job, errorMessage, lastError).mapEmpty();
        });
  }

  /**
   * Stores the number of transient replan failures of the job, in a write that is conditional on the stored state being PENDING.
   * Failures are only logged, the returned future always succeeds.
   *
   * @return A future with false if the job is not PENDING anymore, otherwise true (also if the write failed for another reason)
   */
  private static Future<Boolean> storeTransientReplanFailures(Job job, int failures) {
    return Future.succeededFuture()
        .compose(v -> JobConfigClient.getInstance().updateTransientReplanFailures(job, failures))
        .map(v -> {
          job.setTransientReplanFailures(failures);
          return true;
        })
        .recover(t -> {
          if (JobConfigClient.isStateConflict(t)) {
            logger.info("[{}] Did not store the number of transient replan failures of the job, because its state is not PENDING "
                + "anymore.", job.getId());
            return Future.succeededFuture(false);
          }
          logger.warn("[{}] Could not store the number of transient replan failures of the job.", job.getId(), t);
          return Future.succeededFuture(true);
        });
  }

  /**
   * Resets the stored number of transient replan failures of the job after a replan without a transient error, if it is not 0.
   * Failures are only logged, the returned future always succeeds.
   */
  private static Future<Void> resetTransientReplanFailures(Job job) {
    if (job.getTransientReplanFailures() == 0)
      return Future.succeededFuture();
    return storeTransientReplanFailures(job, 0).mapEmpty();
  }

  /**
   * Fails the job whose replan failed, with a write that is conditional on the stored state being PENDING.
   * Failures are only logged, the returned future always succeeds.
   */
  private static Future<Job> failReplannedJob(Job job, String errorMessage, String errorCause) {
    job.getStatus()
        .withState(FAILED)
        .withErrorMessage(errorMessage)
        .withErrorCause(errorCause);
    return job.storeStatus(PENDING)
        .transform(ar -> {
          if (ar.failed())
            logger.warn("[{}] Could not store the FAILED state of the job. Was its state changed concurrently?", job.getId(),
                ar.cause());
          return Future.succeededFuture();
        });
  }

  /**
   * Removes the stored pending reason of the job, if it has one. Failures are only logged, the returned future always succeeds.
   */
  private static Future<Void> removePendingReason(Job job) {
    if (job.getStatus().getPendingReason() == null)
      return Future.succeededFuture();
    return Future.succeededFuture()
        .compose(v -> JobConfigClient.getInstance().updatePendingReason(job, null))
        .onSuccess(v -> job.getStatus().setPendingReason(null))
        .recover(t -> {
          if (JobConfigClient.isStateConflict(t))
            logger.info("[{}] Did not remove the pending reason of the job, because its state is not PENDING anymore.", job.getId());
          else
            logger.warn("[{}] Could not remove the pending reason of the job.", job.getId(), t);
          return Future.succeededFuture();
        });
  }

  private static CompilationError findCompilationError(Throwable t) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable current = t; current != null && visited.add(current); current = current.getCause())
      if (current instanceof CompilationError compilationError)
        return compilationError;
    return null;
  }

  /**
   * Takes over the replan into the job and starts it. If the new graph has no steps to execute, the job succeeds without execution.
   */
  private Future<Void> startReplanned(Job job, Job replanned, AtomicReference<State> storedState) {
    Set<String> replacedStepIds = job.getSteps().stepStream().map(Step::getId).collect(Collectors.toSet());
    int previousStepCount = job.getStatus().getOverallStepCount();
    job.adoptReplan(replanned);
    job.recountSucceededSteps();
    //The replan completed without a transient error, the reset is stored together with the replanned job
    job.setTransientReplanFailures(0);
    logger.info("[{}] Compiled the job again right before its start. Steps before: {}, steps now: {}", job.getId(), previousStepCount,
        job.getStatus().getOverallStepCount());
    return hasStepsToExecute(job)
        ? switchToRunningAndExecute(job, null, storedState, replacedStepIds)
        : finishWithoutExecution(job, replacedStepIds);
  }

  /**
   * @return Whether the job has steps that did not succeed yet
   */
  private static boolean hasStepsToExecute(Job job) {
    long succeededSteps = job.getSteps().stepStream().filter(step -> step.getStatus().getState() == SUCCEEDED).count();
    return succeededSteps < job.getStatus().getOverallStepCount();
  }

  /**
   * Switches a replanned job without steps to execute atomically to SUCCEEDED, then stores the replanned job and deletes its old steps.
   */
  private static Future<Void> finishWithoutExecution(Job job, Set<String> replacedStepIds) {
    logger.info("[{}] The replanned job has no steps to execute. It succeeds without execution.", job.getId());
    job.getStatus().setState(SUCCEEDED);
    return job.storeStatus(PENDING)
        .compose(v -> job.storeReplanned(replacedStepIds)
            .recover(t -> {
              logger.error("[{}] Could not store the replanned job after it succeeded without execution.", job.getId(), t);
              return Future.succeededFuture();
            }),
            t -> {
              if (JobConfigClient.isStateConflict(t))
                return reloadStatusOfConcurrentlyChangedJob(job);
              logger.error("[{}] Could not store the SUCCEEDED state of the replanned job. It stays PENDING.", job.getId(), t);
              return Future.succeededFuture();
            });
  }

  /**
   * Called when the job's state was not PENDING anymore when trying to store it as RUNNING.
   * That means another request or node started (or cancelled) the job concurrently, so this call must not start it nor fail it.
   */
  private static Future<Void> reloadStatusOfConcurrentlyChangedJob(Job job) {
    logger.info("[{}] Not starting the job, because its state was changed concurrently, e.g., it was started or cancelled by another "
        + "request.", job.getId());
    return Job.load(job.getId())
        .map(storedJob -> {
          if (storedJob != null)
            job.setStatus(storedJob.getStatus());
          return null;
        });
  }

  private Future<Void> setStepsRunning(Job job) {
    job.getSteps().stepStream().forEach(step -> {
      if (!(step instanceof DelegateStep))
        step.getStatus().setState(RUNNING);
    });
    return job.store();
  }

  private void checkPendingJobs() {
    running = true;
    if (stopRequested) {
      //Do not start an execution if a stop was requested
      running = false;
      return;
    }

    if (isSchedulingPaused()) {
      running = false;
      logger.info("[checkPendingJobs] Scheduler is paused. Skipping check of pending jobs...");
      return;
    }

    try {
      JobConfigClient.getInstance().loadJobs(PENDING)
          .compose(pendingJobs -> {
            Future<Void> taskChain = Future.succeededFuture();
            try {
              pendingJobs = new ArrayList<>(pendingJobs);
              pendingJobs.sort(comparingLong(Job::getCreatedAt));
              logger.info("Checking {} PENDING jobs if they can be executed ...", pendingJobs.size());
              if (stopRequested)
                return Future.succeededFuture();

              //Now start one job after each other in the correct order
              for (Job pendingJob : pendingJobs)
                /*
                Add a delay to prevent starting a job 2 times. That could happen in rare cases because also in the
                normal starting procedure, the job is in PENDING state for a very short period. (But that should be normally some seconds at max)
                 */
                if (Core.currentTimeMillis() > pendingJob.getStatus().getUpdatedAt() + 60_000)
                  //Try to start the execution of the pending job
                  taskChain = taskChain.compose(v -> tryAndWaitForStart(pendingJob));
            }
            catch (Exception e) {
              logger.error("Error checking PENDING jobs", e);
            }
            /*
            The task chain is now fully created and will continue to be worked through, even if this thread ends now.
            The "running" variable will be set to false again after the completion of the task chain (see: #onComplete() call below)
            */
            return taskChain;
          })
          .onFailure(t -> logger.error("Error checking PENDING jobs", t))
          .onComplete(ar -> running = false);
    }
    catch (Exception e) {
      logger.error("Error checking PENDING jobs", e);
      running = false;
    }
  }

  private static long calculateEstimatedExecutionTime(Job job) {
    return job.getSteps().stepStream().mapToInt(step -> step.getEstimatedExecutionSeconds()).sum() * 1_000;
  }

  //TODO: integrate updatePendingTimeEstimations again.
  //    return updatePendingTimeEstimations(pendingJobs.stream().filter(job -> job.getStatus().getState() == PENDING)
  //            .collect(Collectors.toUnmodifiableList()));
  private Future<Void> updatePendingTimeEstimations(List<Job> pendingJobs) {
    return JobConfigClient.getInstance().loadJobs(RUNNING)
        .compose(runningJobs -> {
          if (runningJobs.isEmpty()) {
            //No jobs are running, but we have PENDING jobs, are the jobs trying to use too many resources of the system overall?
            logger.warn("Following jobs are PENDING, but there are no running jobs, does the system provide enough resources to "
                + "start these jobs at all? : {}", pendingJobs.stream().map(Job::getId).collect(Collectors.joining(", ")));
            //Set the estimated PENDING time to "unknown"
            pendingJobs.forEach(pendingJob -> pendingJob.getStatus().setEstimatedStartTime(-1));
            return Future.succeededFuture();
          }

          List<Job> activeJobs = new ArrayList<>(runningJobs);

          //NOTE: The following is an algorithm that only provides a very rough estimation of the start time
          for (Job pendingJob : pendingJobs) {
            Job earliestCompletingJob = activeJobs.stream().min(comparingLong(job -> job.getStatus().getEstimatedEndTime())).get();
            long estimatedStartTime = earliestCompletingJob.getStatus().getEstimatedEndTime();
            pendingJob.getStatus()
                .withEstimatedStartTime(estimatedStartTime)
                .withInitialEndTimeEstimation(estimatedStartTime + calculateEstimatedExecutionTime(pendingJob));
            //Replace the (already "consumed") active job by the consuming pending job for the calculation in the next loop iteration
            activeJobs.remove(earliestCompletingJob);
            activeJobs.add(pendingJob);
          }
          return Future.succeededFuture();
        });
  }

  /**
   *
   * @param pendingJob
   * @return A future that succeeds when the job was started and fails if there was an error starting the job or
   *  when there was a request to stop the PENDING-check thread
   */
  private Future<Void> tryAndWaitForStart(Job pendingJob) {
    //TODO: re-introduce starting timeout
    Future<Void> executionStarted = startExecution(pendingJob, pendingJob.getExecutionId());
    if (stopRequested)
      return executionStarted
              .compose(v -> Future.failedFuture(new RuntimeException("The PENDING-check thread has been stopped without completing.")));
    return executionStarted;
  }

  @Override
  public Future<Void> init() {
    exec.scheduleWithFixedDelay(JobExecutor::checkCancellations, 10, 60, SECONDS);
    return Initializable.super.init();
  }

  /**
   * Starts a process which performs the following actions *once*:
   *  - Check if there exist any jobs which are currently in CANCELLING state
   *  - For each job in CANCELLING state
   *    - wait until all its steps are in state CANCELLED
   *    - Once that is the case update the job to state CANCELLED
   *  - Complete the process once all the affected jobs are in state CANCELLED
   *  - If the affected jobs are not all in state CANCELLED after a specified timeout do the following:
   *    - Update the remaining jobs to the FAILED state and set them to be not resumable
   *    - Throw an exception to stop the process
   */
  protected static void checkCancellations() {
    if (cancellationCheckRunning.compareAndSet(false, true)) {
      logger.info("[checkCancellations] Starting process to check active cancellations ...");
      JobConfigClient.getInstance().loadJobs(CANCELLING)
          .compose(cancellingJobs -> {
            logger.info("[checkCancellations] The following jobs are currently in state CANCELLING:\n{}",
                cancellingJobs.stream().map(job -> "- " + job.getId()).collect(Collectors.joining("\n")));
            return Future.succeededFuture(cancellingJobs);
          })
          .compose(cancellingJobs -> Future.all(cancellingJobs.stream().map(job -> {
                if (job.getSteps().stepStream().map(step -> cancelNonRunningStep(job, step))
                    .allMatch(step -> step.getStatus().getState().isFinal())) {
                  job.getStatus().withState(CANCELLED).withDesiredAction(null);
                  return job.storeStatus(CANCELLING);
                }
                return Future.succeededFuture();
              }).toList())
              .map(cancellingJobs.stream().filter(job -> job.getStatus().getState() != CANCELLED).toList()))
          .compose(remainingJobs -> {
            if (remainingJobs.isEmpty())
              return Future.succeededFuture(false);

            logger.info("[checkCancellations] The following jobs remained in state CANCELLING:\n{}",
                remainingJobs.stream().map(job -> "- " + job.getId()).collect(Collectors.joining("\n")));

            //Fail all jobs of which the cancellation did not work within <CANCELLATION_TIMEOUT> ms
            List<Job> jobsToFail = remainingJobs
                .stream()
                .filter(job -> job.getStatus().getUpdatedAt() + CANCELLATION_TIMEOUT < Core.currentTimeMillis())
                .toList();

            logger.info("[checkCancellations] The following jobs could not be cancelled within {} ms and will be marked as FAILED:\n{}",
                CANCELLATION_TIMEOUT,
                jobsToFail.stream().map(job -> "- " + job.getId()).collect(Collectors.joining("\n")));

            jobsToFail.forEach(job -> {
              job.getStatus()
                  .withState(FAILED)
                  .withFailedRetryable(false)
                  .withErrorMessage("The cancellation of the job could not be completed within the specified amount of time.")
                  .withErrorCause("CANCELLATION_TIMEOUT")
                  .withDesiredAction(null);

              job.storeStatus(null);
            });

            //If there are still remaining jobs, run the cancellation check again
            return Future.succeededFuture(jobsToFail.size() < remainingJobs.size());
          })
          .onFailure(t -> logger.error("[checkCancellations] Error during the process:", t))
          .onSuccess(runAgain -> {
            if (runAgain) {
              logger.info("[checkCancellations] Starting another run of the process in {} ms ...", CANCELLATION_CHECK_RERUN_PERIOD);
              exec.schedule(() -> checkCancellations(), CANCELLATION_CHECK_RERUN_PERIOD, MILLISECONDS);
            }
          })
          .onComplete(ar -> {
            cancellationCheckRunning.set(false);
            logger.info("[checkCancellations] process completed.");
          });
    }
    else
      logger.info("[checkCancellations] Not starting the process again, as there is already one running.");
  }

  private static Step cancelNonRunningStep(Job job, Step step) {
    final State stepState = step.getStatus().getState();
    if (stepState != RUNNING && stepState.isValidSuccessor(CANCELLING)) {
      step.getStatus().withState(CANCELLING).withState(CANCELLED);
      job.storeUpdatedStep(step);
    }
    return step;
  }

  protected abstract Future<String> execute(Job job);

  protected abstract Future<String> execute(StepGraph formerGraph, Job job);

  public abstract Future<Void> sendInput(Job job, ModelBasedInput input);

  protected abstract Future<String> resume(Job job, String executionId);

  public abstract Future<Void> cancel(String executionId, String reason);

  /**
   * Deletes all execution resources of the specified execution ID.
   * @param executionId
   * @return Whether a deletion actually took place. (Resources could've been deleted before already)
   */
  public abstract Future<Boolean> deleteExecution(String executionId);

  /**
   * Checks whether the specified job may be executed, see {@link #findPendingReason(Job)}.
   * If not, the reason is recorded in the job's status, see {@link #recordPendingReason(Job, PendingReason)}.
   *
   * @param job The job to be checked
   * @return true, if the job may be executed / enough resources are free
   */
  private Future<Boolean> mayExecute(Job job) {
    return findPendingReason(job)
        .compose(reason -> reason == null ? Future.succeededFuture(true) : recordPendingReason(job, reason).map(false));
  }

  /**
   * Checks the execution policies, the resources used by other jobs and all resource-loads of the specified job.
   *
   * @param job The job to be checked
   * @return null, if the job may be executed, otherwise the first reason why the job has to stay PENDING
   */
  private Future<PendingReason> findPendingReason(Job job) {
    Set<Predicate<Job>> policiesToApply = isSingleJobAllowedPoliciesEnabled() ? findMatchingJobPolicies(job) : Set.of();
    boolean needRunningForPolicies = !policiesToApply.isEmpty();
    boolean needRunningForResources = isSingleJobPerResourceEnabled()
        && job.getResourceKeys() != null && !job.getResourceKeys().isEmpty();

    //Load RUNNING-jobs list once - only if needed.
    Future<List<Job>> runningJobsFuture = (needRunningForPolicies || needRunningForResources)
        ? JobConfigClient.getInstance().loadJobs(RUNNING)
        : Future.succeededFuture(List.of());

    return runningJobsFuture
        .compose(runningJobs -> executionPoliciesSatisfied(job, runningJobs, policiesToApply)
            .compose(policyReason -> {
              if (policyReason != null)
                return Future.succeededFuture(policyReason);
              return singleJobPerResourceSatisfied(job, runningJobs);
            })
            .compose(resourceReason -> {
              if (resourceReason != null)
                return Future.succeededFuture(resourceReason);
              return enoughResourcesAvailable(job);
            }));
  }

  /**
   * Logs why the job stays PENDING and stores the reason in the job's status, if it changed.
   * The reason is only stored as long as the job's stored state is PENDING, and the status' update time is not changed, see
   * {@link JobConfigClient#updatePendingReason(Job, PendingReason)}.
   * Failures are only logged, the returned future always succeeds.
   */
  private static Future<Void> recordPendingReason(Job job, PendingReason reason) {
    logger.info("[{}] Job stays PENDING: {}", job.getId(), reason);
    if (reason.equals(job.getStatus().getPendingReason()))
      return Future.succeededFuture();

    return Future.succeededFuture()
        .compose(v -> JobConfigClient.getInstance().updatePendingReason(job, reason))
        .onSuccess(v -> job.getStatus().setPendingReason(reason))
        .recover(t -> {
          if (JobConfigClient.isStateConflict(t))
            logger.info("[{}] Did not store why the job stays PENDING, because its state is not PENDING anymore.", job.getId());
          else
            logger.warn("[{}] Could not store why the job stays PENDING.", job.getId(), t);
          return Future.succeededFuture();
        });
  }

  /**
   * Selects the job that is reported as the blocker of a PENDING job: the oldest one by its creation time, then by its ID.
   *
   * @param blockers The jobs blocking a PENDING job, must not be empty
   * @return The blocker to be reported
   */
  static Job selectBlocker(Collection<Job> blockers) {
    return blockers.stream().min(comparingLong(Job::getCreatedAt).thenComparing(Job::getId)).orElseThrow();
  }

  /**
   * @param job The PENDING job
   * @param conflictingRunning The RUNNING jobs conflicting with the job, must not be empty
   * @return The reason with the blocker selected by {@link #selectBlocker(Collection)}
   */
  static PendingReason runningConflictReason(Job job, Collection<Job> conflictingRunning) {
    Job blocker = selectBlocker(conflictingRunning);
    return PendingReason.runningConflict(findResourceConflict(job, blocker), blocker.getId(), conflictingRunning.size() - 1);
  }

  /**
   * @param job The PENDING job
   * @param olderPendingConflicts The older PENDING jobs conflicting with the job, must not be empty
   * @return The reason with the blocker selected by {@link #selectBlocker(Collection)}
   */
  static PendingReason olderPendingReason(Job job, Collection<Job> olderPendingConflicts) {
    Job blocker = selectBlocker(olderPendingConflicts);
    return PendingReason.olderPending(findResourceConflict(job, blocker), blocker.getId(), olderPendingConflicts.size() - 1);
  }

  /**
   * @param matchingRunning The RUNNING jobs matching an execution policy of the PENDING job, must not be empty
   * @return The reason with the blocker selected by {@link #selectBlocker(Collection)}
   */
  static PendingReason policyReason(Collection<Job> matchingRunning) {
    return PendingReason.policy(selectBlocker(matchingRunning).getId(), matchingRunning.size() - 1);
  }

  /**
   * If the {@code singleJobPerResourceEnabled} flag is on, ensures no other RUNNING job occupies a
   * resource (source/target) of the given job. See {@link #resourcesConflict(Job, Job)} for the conflict semantics.
   *
   * @return A future that resolves to null if the job may execute, or to the reason if another RUNNING job
   *         already occupies one of its resources or an older PENDING job exists for overlapping
   *         resources (in which case the job remains in PENDING and is re-checked later).
   */
  private static Future<PendingReason> singleJobPerResourceSatisfied(Job job, List<Job> runningJobs) {
    if (!isSingleJobPerResourceEnabled())
      return Future.succeededFuture();

    Set<String> resourceKeys = job.getResourceKeys();
    if (resourceKeys == null || resourceKeys.isEmpty())
      return Future.succeededFuture();

    //Filter the pre-loaded RUNNING jobs to those conflicting
    //on at least one resource (and excluding the job itself)
    List<Job> conflictingRunning = runningJobs.stream()
        .filter(otherRunningJob -> !otherRunningJob.getId().equals(job.getId()))
        .filter(otherRunningJob -> resourcesConflict(job, otherRunningJob))
        .toList();

    if (!conflictingRunning.isEmpty()) {
      logger.info("[{}] Job can not be executed (yet) because the following RUNNING job(s) already occupy at least one of "
              + "its source/target resources: {}",
          job.getId(),
          conflictingRunning.stream().map(Job::getId).collect(Collectors.joining(", ")));
      return Future.succeededFuture(runningConflictReason(job, conflictingRunning));
    }

    //No RUNNING conflict exists. Enforce FIFO for pending jobs on overlapping resources.
    //NOTE: This check is still needed even though checkPendingJobs() sorts by createdAt, because:
    // 1. A job directly submitted via startExecution() (outside the poll loop) has no ordering guarantee.
    // 2. An older job blocked by insufficient virtual units stays PENDING while a newer job could otherwise jump ahead.
    //NOTE: All resource keys (incl. base resources) have to be used for loading. Otherwise, a PENDING job operating directly
    // on a base resource would be invisible for a job only inheriting that base resource. Jobs that merely share inherited
    // base resources are filtered out afterward.
    //The jobs are loaded without their steps, because only their IDs, creation times and resource keys are read.
    return JobConfigClient.getInstance().loadJobsWithoutSteps(resourceKeys, PENDING)
        .map(pendingJobs -> {
          List<Job> olderPendingConflicts = olderPendingConflicts(job, pendingJobs);

          if (olderPendingConflicts.isEmpty())
            return null;

          logger.info("[{}] Job can not be executed (yet) because older PENDING job(s) exist for overlapping resources: {}",
              job.getId(),
              olderPendingConflicts.stream().map(Job::getId).collect(Collectors.joining(", ")));
          return olderPendingReason(job, olderPendingConflicts);
        });
  }

  /**
   * Returns the PENDING jobs that are older than the given job and conflict with it on at least one resource.
   * See {@link #resourcesConflict(Job, Job)} for the conflict semantics. Only the jobs' IDs, creation times,
   * resource keys and access plans are read, so the pending jobs do not need to have their steps loaded.
   *
   * @param job The job to be checked
   * @param pendingJobs The PENDING jobs sharing at least one resource key with the job
   * @return The older conflicting PENDING jobs, sorted by their creation time (oldest first)
   */
  public static List<Job> olderPendingConflicts(Job job, Collection<Job> pendingJobs) {
    return pendingJobs.stream()
        .filter(other -> !job.getId().equals(other.getId()))
        .filter(other -> other.getCreatedAt() < job.getCreatedAt())
        .filter(other -> resourcesConflict(job, other))
        .sorted(comparingLong(Job::getCreatedAt))
        .toList();
  }

  /**
   * Checks whether two jobs must not run in parallel, see {@link #findResourceConflict(Job, Job)}.
   *
   * @return true, if the jobs must not run in parallel
   */
  static boolean resourcesConflict(Job job, Job otherJob) {
    return findResourceConflict(job, otherJob) != null;
  }

  /**
   * Finds the resource because of which two jobs must not run in parallel.
   * <p>
   * If the version-aware conflict check is enabled ({@link #isVersionAwareConflictCheckEnabled()}) and both jobs have a
   * supported access plan, the claims of both plans on their shared resources are compared, see {@link AccessPlan#findConflict}.
   * <p>
   * Otherwise, the resource keys of both jobs are compared:
   * A shared non-base resource is always a conflict.
   * A shared base resource (e.g., a global layer extended by composite layers) is only a conflict, if it is the primary
   * resource ({@link Job#getResourceKey()}) of at least one of both jobs. If both jobs only inherit it (e.g., jobs on two
   * different composite layers extending the same base layer), they may run in parallel.
   *
   * @return The first conflicting resource in sorted order, or null if the jobs may run in parallel
   */
  static ResourceConflict findResourceConflict(Job job, Job otherJob) {
    AccessPlan accessPlan = job.getAccessPlan();
    AccessPlan otherAccessPlan = otherJob.getAccessPlan();
    if (isVersionAwareConflictCheckEnabled() && accessPlan != null && accessPlan.isSupported()
        && otherAccessPlan != null && otherAccessPlan.isSupported()) {
      AccessPlan.Conflict conflict = accessPlan.findConflict(otherAccessPlan);
      return conflict == null ? null
          : new ResourceConflict(conflict.resourceKey(), conflict.own().getClaimMode(), conflict.other().getClaimMode());
    }
    return findResourceKeyConflict(job, otherJob);
  }

  private static ResourceConflict findResourceKeyConflict(Job job, Job otherJob) {
    Set<String> resourceKeys = job.getResourceKeys();
    Set<String> otherResourceKeys = otherJob.getResourceKeys();
    if (resourceKeys == null || otherResourceKeys == null)
      return null;
    String primaryResourceKey = job.getResourceKey();
    String otherPrimaryResourceKey = otherJob.getResourceKey();
    return resourceKeys.stream()
        .filter(otherResourceKeys::contains)
        .filter(sharedResourceKey -> !isBaseResource(sharedResourceKey)
            || sharedResourceKey.equals(primaryResourceKey)
            || sharedResourceKey.equals(otherPrimaryResourceKey))
        .sorted()
        .findFirst()
        .map(sharedResourceKey -> new ResourceConflict(sharedResourceKey, null, null))
        .orElse(null);
  }

  /**
   * @return Whether the scheduler compares the access plans of jobs. Initially {@link Config#VERSION_AWARE_CONFLICT_CHECK_ENABLED},
   *  changed at runtime by {@link #applySchedulerState(SchedulerStatePatch)}.
   */
  public static boolean isVersionAwareConflictCheckEnabled() {
    return schedulerState.versionAwareConflictCheckEnabled();
  }

  /**
   * A resource because of which two jobs must not run in parallel.
   *
   * @param resourceKey The key of the resource
   * @param ownMode The mode of the claim of the checked job on the resource, null if the resource keys were compared
   * @param otherMode The mode of the claim of the other job on the resource, null if the resource keys were compared
   */
  public record ResourceConflict(String resourceKey, ClaimMode ownMode, ClaimMode otherMode) {}

  private static boolean isBaseResource(String resourceKey) {
    //TODO: Remove this hotfix, once the base resource-keys were separated from the rest of the resource-keys
    return resourceKey.contains("-stable-");
  }

  /**
   * @return A future that resolves to null if all resource loads of the job can be fulfilled, or to the reason naming the first
   *  resource without enough free virtual units
   */
  private static Future<PendingReason> enoughResourcesAvailable(Job job) {
    //Check for all necessary resource loads whether they can be fulfilled
    logger.info("[{}] Checking whether there are enough resources to execute the job ...", job.getId());
    return ResourcesRegistry.getFreeVirtualUnits()
        .compose(freeVirtualUnits -> job.calculateResourceLoads()
            .map(neededResources -> neededResources.stream()
                .filter(load -> {
                  final boolean sufficientFreeUnits = freeVirtualUnits.containsKey(load.getResource())
                      && load.getEstimatedVirtualUnits() < freeVirtualUnits.get(load.getResource());
                  if (!sufficientFreeUnits)
                    logger.info("Job {} can not be executed (yet) as the resource {} is not available or there are not sufficient "
                            + "resource units available. Needed units: {}, currently available units: {}",
                        job.getId(), load.getResource(), load.getEstimatedVirtualUnits(), freeVirtualUnits.get(load.getResource()));
                  return !sufficientFreeUnits;
                })
                //Like before, only the first resource without enough free units is logged
                .findFirst()
                .map(load -> PendingReason.virtualUnits(String.valueOf(load.getResource())))
                .orElse(null)));
  }

  /**
   * @return A future that resolves to null if no RUNNING job matches one of the policies, or to the reason naming the oldest
   *  matching RUNNING job
   */
  private Future<PendingReason> executionPoliciesSatisfied(Job job, List<Job> runningJobs, Set<Predicate<Job>> policiesToApply) {
    if (policiesToApply.isEmpty())
      return Future.succeededFuture();

    logger.info("[{}] Checking all execution policies prior to executing the job ...", job.getId());

    //Check if there exists at least one other RUNNING job that matches one of the policies (if yes, the current job may not be executed)
    List<Job> matchingRunning = runningJobs.stream()
        .filter(runningJob -> policiesToApply.stream().anyMatch(policy -> policy.test(runningJob)))
        .toList();
    return Future.succeededFuture(matchingRunning.isEmpty() ? null : policyReason(matchingRunning));
  }

  private Future<Boolean> needsExecution(Job job) {
    return Future.succeededFuture()
        .compose(v -> {
          int succeededSteps = (int) job.getSteps().stepStream()
              .filter(step -> step.getStatus().getState().equals(SUCCEEDED))
              .count();
          job.getStatus().setSucceededSteps(succeededSteps);

          if (succeededSteps < job.getStatus().getOverallStepCount())
            return Future.succeededFuture(true);

          //All Steps are already succeeded - No need to execute the job
          job.getStatus().setState(SUCCEEDED);
          return job.store().map(false);
        });
  }

  /**
   * Tries to find other existing jobs, that are completed and that already performed parts of the
   * tasks that the provided job would have to perform.
   * If such jobs are found, the provided job's StepGraph will re-use these parts of the already executed
   * job and will be shrunk accordingly to lower its execution time and save cost.
   *
   * @param job The new job that is about to be started
   * @return An empty future (NOTE: If the job's graph was adjusted / shrunk, it will be also stored)
   */
  private Future<Void> reuseExistingJobIfPossible(Job job) {
    return findFusedGraph(job)
        .compose(fusedGraph -> fusedGraph == null ? Future.succeededFuture() : job.withSteps(fusedGraph).store());
  }

  /**
   * Fuses the step graph of the provided job with the graph of the completed job that already performed the largest part of its tasks.
   * The fused graph is not set at the job and nothing is stored.
   *
   * @param job The new job that is about to be started
   * @return The fused graph, or null if no existing job can be re-used
   */
  private Future<StepGraph> findFusedGraph(Job job) {
    logger.info("[{}] Checking for reusable existing jobs ...", job.getId());
    if (job.getResourceKeys().isEmpty() || job.getSteps().stepStream().anyMatch(step -> step instanceof DelegateStep))
      return Future.succeededFuture();
    return JobConfigClient.getInstance().loadJobs(job.getResourceKeys(), SUCCEEDED)
        .compose(candidates -> {
          Set<String> candidateIds = candidates.stream().map(candidate -> candidate.getId()).collect(Collectors.toSet());
          return Future.succeededFuture(candidates.stream()
              .filter(candidate -> candidate.isReusable())
              .filter(candidate -> !job.getId().equals(candidate.getId())) //Do not try to compare the job to itself
              .filter(candidate -> filterByExistingReferees(candidate, candidateIds))
              .map(candidate -> fuseGraphs(job, candidate.getSteps()))
              .max(comparingLong(candidateGraph -> candidateGraph.stepStream()
                  .filter(step -> step instanceof DelegateStep).count())) //Take the candidate with the largest matching subgraph
              .orElse(null));
        });
  }

  //TODO: Remove the following workaround once S3 reference-counting was fixed
  private boolean filterByExistingReferees(Job candidate, Set<String> allCandidateIds) {
    //Check for all DelegateSteps whether they are pointing to a job that actually still exists
    return candidate.getSteps().stepStream().allMatch(step -> !(step instanceof DelegateStep delegateStep)
        || allCandidateIds.contains(delegateStep.getDelegate().getJobId()));
  }

  public static void shutdown() throws InterruptedException {
    stopRequested = true;
    exec.shutdownNow();
    //Make sure to defer system shutdown until a potential run of #checkPendingJobs() is completed
    while (running)
      Thread.sleep(100);
  }

  public static void registerSingleJobAllowedPolicy(Predicate<Job> policy) {
    singleJobAllowedPolicies.add(policy);
  }

  public static boolean isSchedulingPaused() {
    return schedulerState.state() == PAUSED;
  }

  public static boolean isSingleJobAllowedPoliciesEnabled() {
    return schedulerState.singleJobAllowedPoliciesEnabled();
  }

  public static boolean isSingleJobPerResourceEnabled() {
    return schedulerState.singleJobPerResourceEnabled();
  }

  public static boolean applySchedulerState(SchedulerStatePatch patch) {
    if (patch == null
        || (patch.state() == null
            && patch.singleJobAllowedPoliciesEnabled() == null
            && patch.singleJobPerResourceEnabled() == null
            && patch.versionAwareConflictCheckEnabled() == null))
      return false;

    SchedulerState current = schedulerState;
    schedulerState = new SchedulerState(
        patch.state() != null ? patch.state() : current.state(),
        patch.singleJobAllowedPoliciesEnabled() != null
            ? patch.singleJobAllowedPoliciesEnabled() : current.singleJobAllowedPoliciesEnabled(),
        patch.singleJobPerResourceEnabled() != null
            ? patch.singleJobPerResourceEnabled() : current.singleJobPerResourceEnabled(),
        patch.versionAwareConflictCheckEnabled() != null
            ? patch.versionAwareConflictCheckEnabled() : current.versionAwareConflictCheckEnabled()
    );
    return true;
  }

  /**
   * Sets the parts of the scheduler state that are configured, once the configuration is loaded.
   * NOTE: The scheduler state lives in the memory of each node. A change by {@link #applySchedulerState(SchedulerStatePatch)}
   * applies to the node that receives it, until that node restarts.
   */
  public static void initSchedulerState(Config config) {
    applySchedulerState(new SchedulerStatePatch(null, null, null, config.VERSION_AWARE_CONFLICT_CHECK_ENABLED));
  }

  public static Future<SchedulerState> loadSchedulerState() {
    return Future.succeededFuture(schedulerState);
  }

  private static Set<Predicate<Job>> findMatchingJobPolicies(Job job) {
    return singleJobAllowedPolicies.stream().filter(policy -> policy.test(job)).collect(Collectors.toSet());
  }

  static {
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      try {
        shutdown();
      }
      catch (InterruptedException e) {
        //Nothing to do
      }
    }));
  }
}
